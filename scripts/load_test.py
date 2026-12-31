"""Sustained-load test of the PatternStudio v2 API (embedded and Kafka mode).

Needs ``pip install -e .[api,sdk]`` plus ``psutil`` (optional but strongly advised: without it
RSS and CPU are not sampled) and, for ``--mode kafka``, ``confluent-kafka`` and a reachable broker.
Uses only the standard library, httpx and the SDK. Nothing here is a product dependency.

    # embedded: ramp 1k..40k events/s (60 s per step), then 5 min at 70 % of the knee
    python scripts/load_test.py --mode embedded

    # Kafka: 2 workers + API against an existing broker, one worker killed at the soak midpoint
    python scripts/load_test.py --mode kafka --bootstrap 127.0.0.1:29092 --ramp-step-s 30

The token is random per run (or ``PATTERNSTUDIO_LOAD_TOKEN``) and only reaches the child
processes through their environment. Kafka topics are unique per run and deleted at the end;
the broker is never touched otherwise. Every process the script starts is stopped by PID.

The workload is built so that the number of alerts is computable (see ``Oracle``): five rules, one
user key space split between the client threads, so the events of one user keep their order.
Before the run the oracle is checked against the engine through ``/v2/dry-run``. A run is only
"exact" if every event was accepted; otherwise the expected count is a best effort and says so.
The count of the burst rule is always approximate (see ``EXACT_RULES``), so the Kafka totals and the
drain check leave it out.
"""

# ruff: noqa: E501
from __future__ import annotations

import argparse
import contextlib
import json
import math
import os
import random
import re
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx

try:
    import psutil
except ImportError:  # RSS / CPU are then not sampled, and the report says so
    psutil = None  # type: ignore[assignment]

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from patternstudio.sdk import Client

WINDOW_MS = 60_000  # tumbling window and sequence bound of the rules
BOT_RE = r"^bot-[a-z]{2,8}-\d+$"
RULE_IDS = ("seq-login-transfer", "burst-pay-fail", "big-transfer", "watch-logout", "bot-agent")
# The window of the burst rule follows the worker's clock, but the oracle only knows when an event
# was sent: a burst sent just before a minute ends and processed after it counts in the next window.
EXACT_RULES = tuple(r for r in RULE_IDS if r != "burst-pay-fail")
# weights of the units a client thread generates (events per unit in brackets)
UNITS = (("view", 0.80), ("seq", 0.04), ("fail", 0.02), ("logout", 0.14))  # 1, 2, 3, 1


# ------------------------------------------------------------------------------------ rules
def _cmp(field_: str, op: str, value: Any) -> dict[str, Any]:
    return {"kind": "cmp", "field": field_, "op": op, "value": value}


def _event(alias: str | None, where: dict[str, Any]) -> dict[str, Any]:
    return {"kind": "event", "alias": alias, "where": where}


def build_rules() -> dict[str, dict[str, Any]]:
    def base(rule_id: str, severity: str, pattern: dict[str, Any]) -> dict[str, Any]:
        return {"ir_version": 3, "id": rule_id, "name": rule_id, "severity": severity,
                "partition_by": ["user"], "pattern": pattern}  # fmt: skip

    return {
        # login then transfer of one user within a minute
        "seq-login-transfer": base("seq-login-transfer", "warning", {
            "kind": "sequence", "within_ms": WINDOW_MS,
            "steps": [{"event": _event("login", _cmp("type", "==", "login"))},
                      {"event": _event("transfer", _cmp("type", "==", "transfer"))}],
        }),
        # third failed payment of a user inside one tumbling minute
        "burst-pay-fail": base("burst-pay-fail", "critical", {
            "kind": "window", "where": _cmp("type", "==", "pay_fail"),
            "window": {"type": "tumbling", "size_ms": WINDOW_MS},
            "field": "amount", "agg": "count", "op": "==", "value": 3,
            "emit": "every_event",  # as in 2.1: the alert comes with the third pay_fail
        }),
        # simple filters
        "big-transfer": base("big-transfer", "info", _event(None, {
            "kind": "and", "items": [_cmp("type", "==", "transfer"), _cmp("amount", ">", 980)]})),
        "watch-logout": base("watch-logout", "info", _event(None, {
            "kind": "and", "items": [_cmp("type", "==", "logout"), _cmp("region", "==", "r7")]})),
        # a regex the safety check accepts (2 variable elements, no repeated group)
        "bot-agent": base("bot-agent", "info", _event(None, {
            "kind": "and", "items": [_cmp("type", "==", "view"), _cmp("ua", "regex", BOT_RE)]})),
    }  # fmt: skip


# ---------------------------------------------------------------------------------- workload
class Oracle:
    """Counts the alerts the five rules must give for the events that were accepted, in order.

    Valid because (a) every user belongs to one client thread, so its events arrive in the order
    they were generated, (b) a user's sequence events strictly alternate login, transfer, and
    (c) a user's three ``pay_fail`` events of a burst share one timestamp, so one window bucket;
    the worker may still put a burst in the next one (see ``EXACT_RULES``).
    """

    def __init__(self) -> None:
        self.open: set[str] = set()
        self.fails: Counter[tuple[str, int]] = Counter()
        self.counts: Counter[str] = Counter()
        self.bot = re.compile(BOT_RE)

    def apply(self, ev: dict[str, Any]) -> None:
        t, user = ev["type"], ev["user"]
        if t == "login":
            self.open.add(user)
        elif t == "transfer":
            if user in self.open:
                self.open.discard(user)
                self.counts["seq-login-transfer"] += 1
            if ev["amount"] > 980:
                self.counts["big-transfer"] += 1
        elif t == "pay_fail":
            key = (user, ev["timestamp"] // WINDOW_MS)
            self.fails[key] += 1
            if self.fails[key] == 3:
                self.counts["burst-pay-fail"] += 1
        elif t == "logout":
            if ev["region"] == "r7":
                self.counts["watch-logout"] += 1
        elif t == "view" and self.bot.search(ev["ua"]):
            self.counts["bot-agent"] += 1
        # fails of a closed bucket are never read again: keep memory flat
        if len(self.fails) > 50_000:
            newest = max(k[1] for k in self.fails)
            for k in [k for k in self.fails if k[1] < newest - 1]:
                del self.fails[k]


class Generator:
    """Events of one client thread; users ``u<i>`` with ``i % threads == index``."""

    def __init__(self, index: int, threads: int, users: int, seed: int, prefix: str = "u") -> None:
        self.users = [f"{prefix}{i}" for i in range(index, users, threads)]
        self.rng = random.Random(seed * 1000 + index)
        self.last_ts = 0
        self.regions = [f"r{i}" for i in range(20)]

    def _ev(self, user: str, type_: str, ts: int, **extra: Any) -> dict[str, Any]:
        return {"user": user, "type": type_, "timestamp": ts, "region": self.rng.choice(self.regions),
                "amount": self.rng.randint(1, 1000), "ua": "Mozilla/5.0 (X11; Linux x86_64)", **extra}  # fmt: skip

    def batch(self, size: int) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        rng = self.rng
        kinds = [k for k, _ in UNITS]
        weights = [w for _, w in UNITS]
        ts = max(self.last_ts, int(time.time() * 1000))
        self.last_ts = ts
        while len(out) < size:  # whole units only, so a user's events stay together
            user = rng.choice(self.users)
            kind = rng.choices(kinds, weights)[0]
            if kind == "view":
                ua = f"bot-{rng.choice('abcdefgh') * 4}-{rng.randint(1, 99)}" if rng.random() < 0.01 \
                    else "Mozilla/5.0 (X11; Linux x86_64)"  # fmt: skip
                out.append(self._ev(user, "view", ts, ua=ua))
            elif kind == "seq":
                out.append(self._ev(user, "login", ts))
                out.append(self._ev(user, "transfer", ts + 1))
            elif kind == "fail":
                out.extend(self._ev(user, "pay_fail", ts) for _ in range(3))
            else:
                out.append(self._ev(user, "logout", ts))
        return out


# ------------------------------------------------------------------------------------ stats
def pct(values: list[float], p: float) -> float:
    if not values:
        return float("nan")
    s = sorted(values)
    return s[min(len(s) - 1, max(0, math.ceil(p / 100 * len(s)) - 1))]


def lat_stats(values_s: list[float]) -> dict[str, float]:
    ms = [v * 1000 for v in values_s]
    return {"n": len(ms), "p50": pct(ms, 50), "p95": pct(ms, 95), "p99": pct(ms, 99),
            "max": max(ms) if ms else float("nan")}  # fmt: skip


def status_class(status: int) -> str:
    if status == 0:
        return "conn_error"
    if status in (429, 503):
        return str(status)
    return f"{status // 100}xx"


def slope(points: list[tuple[float, float]]) -> tuple[float, float]:
    """Least squares ``(slope per second, r2)``."""
    n = len(points)
    if n < 3:
        return float("nan"), float("nan")
    mx = sum(p[0] for p in points) / n
    my = sum(p[1] for p in points) / n
    sxx = sum((p[0] - mx) ** 2 for p in points)
    sxy = sum((p[0] - mx) * (p[1] - my) for p in points)
    syy = sum((p[1] - my) ** 2 for p in points)
    if sxx == 0:
        return float("nan"), float("nan")
    return sxy / sxx, (sxy * sxy / (sxx * syy) if syy else 0.0)


@dataclass
class Req:
    t: float  # monotonic, at the end
    phase: str
    status: int
    dur: float
    sent: int
    accepted: int
    rejected: int


@dataclass
class Recorder:
    reqs: list[Req] = field(default_factory=list)
    health: list[tuple[float, float, int]] = field(
        default_factory=list
    )  # t, dur, status (0 = failed)
    samples: list[dict[str, Any]] = field(default_factory=list)
    exc: Counter[str] = field(default_factory=Counter)
    rejected_reasons: Counter[str] = field(default_factory=Counter)
    inexact: Counter[str] = field(default_factory=Counter)


# --------------------------------------------------------------------------- client threads
class Worker:
    def __init__(self, index: int, args: argparse.Namespace, url: str, token: str, rec: Recorder):
        self.index, self.args, self.rec = index, args, rec
        self.gen = Generator(index, args.threads, args.users, args.seed)
        self.oracle = Oracle()
        self.http = httpx.Client(
            base_url=url, timeout=args.request_timeout_s,
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            limits=httpx.Limits(max_connections=2, max_keepalive_connections=2),
        )  # fmt: skip
        self.sent = self.accepted = 0
        self.late_batches = self.batches = 0

    def close(self) -> None:
        self.http.close()

    def run(self, phase: str, rate: float, until: float) -> None:
        per_thread = rate / self.args.threads
        nxt = time.monotonic() + self.index * (self.args.batch / per_thread) / self.args.threads
        while True:
            now = time.monotonic()
            if now >= until:
                return
            if nxt > now:
                time.sleep(min(nxt - now, until - now))
                continue
            events = self.gen.batch(self.args.batch)
            body = json.dumps({"stream": "default", "events": events}, separators=(",", ":"))
            t0 = time.perf_counter()
            status, accepted, rejected = 0, 0, []
            try:
                r = self.http.post("/v2/events", content=body)
                status = r.status_code
                if status == 202:
                    doc = r.json()
                    accepted, rejected = int(doc["accepted"]), doc.get("rejected", [])
            except Exception as exc:  # noqa: BLE001 - every failure is a data point
                self.rec.exc[type(exc).__name__] += 1
            dur = time.perf_counter() - t0
            self.batches += 1
            self.sent += len(events)
            self.accepted += accepted
            skip = {int(x["index"]) for x in rejected}
            for x in rejected:
                self.rec.rejected_reasons[str(x.get("reason"))[:60]] += 1
            if status == 202:
                for i, ev in enumerate(events):
                    if i not in skip:
                        self.oracle.apply(ev)
                if rejected:
                    self.rec.inexact["rejected_events"] += len(rejected)
            elif status in (400, 401, 404, 413, 422, 429):
                self.rec.inexact["refused_batches"] += 1  # definitely not ingested, but the
                # missing half of a unit can change what the rules see
            else:
                self.rec.inexact["ambiguous_batches"] += 1  # 5xx / timeout: may be ingested
            self.rec.reqs.append(
                Req(time.monotonic(), phase, status, dur, len(events), accepted, len(rejected))
            )
            nxt += len(events) / per_thread
            behind = time.monotonic() - nxt
            if behind > 1.0:
                self.late_batches += 1
                nxt = (
                    time.monotonic()
                )  # no infinite debt: the shortfall shows as achieved < offered

    def counts(self) -> Counter[str]:
        return self.oracle.counts


# ------------------------------------------------------------------------------- processes
def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class Managed:
    """A child process started by this script, stopped by PID (and the PIDs below it)."""

    def __init__(self, name: str, cmd: list[str], env: dict[str, str], log: Path) -> None:
        self.name = name
        self.log = log
        flags = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        self.fh = log.open("wb")
        self.popen = subprocess.Popen(cmd, env=env, cwd=REPO, stdout=self.fh,
                                      stderr=subprocess.STDOUT, creationflags=flags)  # fmt: skip
        self.pids = {self.popen.pid}

    def tree(self) -> list[Any]:
        if psutil is None:
            return []
        try:
            root = psutil.Process(self.popen.pid)
            procs = [root, *root.children(recursive=True)]
        except psutil.Error:
            return []
        self.pids |= {p.pid for p in procs}
        return procs

    def real(self) -> Any:
        """The interpreter that does the work: a venv launcher on Windows has it as a child."""
        procs = self.tree()
        if not procs:
            return None
        return max(procs, key=lambda p: _rss(p))

    def alive(self) -> bool:
        return self.popen.poll() is None

    def stop(self, graceful_s: float = 0.0, hard: bool = False) -> None:
        if graceful_s and not hard and self.alive() and hasattr(signal, "CTRL_BREAK_EVENT"):
            with contextlib.suppress(Exception):
                self.popen.send_signal(signal.CTRL_BREAK_EVENT)
            with contextlib.suppress(subprocess.TimeoutExpired):
                self.popen.wait(graceful_s)
        elif graceful_s and not hard and self.alive():
            self.popen.terminate()
            with contextlib.suppress(subprocess.TimeoutExpired):
                self.popen.wait(graceful_s)
        for p in self.tree():
            with contextlib.suppress(Exception):
                p.kill()
        with contextlib.suppress(Exception):
            self.popen.kill()
            self.popen.wait(20)
        self.fh.close()

    def leftovers(self) -> list[int]:
        if psutil is None:
            return []
        return [pid for pid in self.pids if psutil.pid_exists(pid)]


def _rss(p: Any) -> int:
    try:
        return int(p.memory_info().rss)
    except Exception:  # noqa: BLE001
        return 0


def child_env(token: str, extra: dict[str, str] | None = None) -> dict[str, str]:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(REPO) + os.pathsep + env.get("PYTHONPATH", "")
    env["PATTERNSTUDIO_API_TOKENS"] = token
    env["PYTHONUNBUFFERED"] = "1"
    env.update(extra or {})
    return env


# -------------------------------------------------------------------------- Kafka helpers
class KafkaTopics:
    def __init__(self, bootstrap: str, run: str) -> None:
        from confluent_kafka.admin import AdminClient, NewTopic

        self.bootstrap = bootstrap
        self.names = {n: f"ps-load-{run}-{n}" for n in ("events", "rules", "alerts", "state")}
        self.group = f"ps-load-{run}-group"
        self.admin = AdminClient({"bootstrap.servers": bootstrap})
        spec: dict[str, tuple[int, dict[str, str]]] = {
            "events": (4, {}),
            "rules": (1, {"cleanup.policy": "compact"}),
            "alerts": (3, {}),
            "state": (4, {"cleanup.policy": "compact", "segment.ms": "600000"}),
        }
        futures = self.admin.create_topics([
            NewTopic(self.names[n], num_partitions=p, replication_factor=1, config=c)
            for n, (p, c) in spec.items()
        ])  # fmt: skip
        for f in futures.values():
            f.result(timeout=30)

    def delete(self) -> None:
        for f in self.admin.delete_topics(list(self.names.values())).values():
            try:
                f.result(timeout=30)
            except Exception as exc:  # noqa: BLE001
                print(f"topic cleanup failed: {exc}")


class AlertsTap:
    """Reads the alerts topic from the start: every message, by rule and ``match_id``."""

    def __init__(self, bootstrap: str, topic: str) -> None:
        import confluent_kafka as ck

        self.c = ck.Consumer({"bootstrap.servers": bootstrap, "group.id": f"tap-{uuid.uuid4().hex}",
                              "auto.offset.reset": "earliest", "enable.auto.commit": False})  # fmt: skip
        self.c.subscribe([topic])
        self.msgs: Counter[str] = Counter()
        self.ids: dict[str, set[str]] = defaultdict(set)
        self.arrivals: list[tuple[float, float, str]] = []  # wall seconds, lag ms, rule
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.thread = threading.Thread(target=self._run, daemon=True, name="alerts-tap")
        self.thread.start()

    def _run(self) -> None:
        while not self.stop.is_set():
            m = self.c.poll(0.2)
            if m is None or m.error():
                continue
            now = time.time()
            try:
                d = json.loads(m.value())
            except ValueError:
                continue
            rule = d.get("rule_id", "?")
            with self.lock:
                self.msgs[rule] += 1
                self.ids[rule].add(d.get("match_id", ""))
                self.arrivals.append((now, now * 1000 - float(d.get("ts_ms", 0)), rule))

    def close(self) -> None:
        self.stop.set()
        self.thread.join(10)
        with contextlib.suppress(Exception):
            self.c.close()

    def unique(self, rule: str) -> int:
        with self.lock:
            return len(self.ids[rule])


# ------------------------------------------------------------------------------ monitors
def parse_metrics(text: str) -> dict[str, float]:
    out: dict[str, float] = {}
    for line in text.splitlines():
        if line.startswith("#") or "_bucket{" in line or "_sum{" in line or "_count{" in line:
            continue
        name, _, value = line.rpartition(" ")
        if name.startswith("patternstudio_"):
            with contextlib.suppress(ValueError):
                out[name[len("patternstudio_") :]] = float(value)
    return out


class Monitors:
    """Health probe (own thread, own connection per probe) and a sampler every ``sample_s``."""

    def __init__(self, args: argparse.Namespace, url: str, token: str, rec: Recorder,
                 server: Managed, others: list[Managed]) -> None:  # fmt: skip
        self.args, self.url, self.token, self.rec = args, url, token, rec
        self.server, self.others = server, others
        self.stop = threading.Event()
        self.threads = [threading.Thread(target=self._health, daemon=True, name="health"),
                        threading.Thread(target=self._sample, daemon=True, name="sampler")]  # fmt: skip
        self.me = psutil.Process() if psutil else None

    def start(self) -> None:
        for t in self.threads:
            t.start()

    def close(self) -> None:
        self.stop.set()
        for t in self.threads:
            t.join(15)

    def _health(self) -> None:
        limits = httpx.Limits(max_keepalive_connections=0)  # a new connection per probe
        while not self.stop.is_set():
            status = 0
            c = httpx.Client(timeout=10.0, limits=limits)  # built outside the timing (TLS setup)
            t0 = time.perf_counter()
            try:
                status = c.get(f"{self.url}/v2/health").status_code
            except Exception:  # noqa: BLE001
                status = 0
            dur = time.perf_counter() - t0
            c.close()
            self.rec.health.append((time.monotonic(), dur, status))
            self.stop.wait(self.args.health_interval_s)

    def _sample(self) -> None:
        srv = self.server.real()
        if psutil and srv is not None:
            srv.cpu_percent(None)
        if self.me:
            self.me.cpu_percent(None)
        if psutil:
            psutil.cpu_percent(None)
        procs = {m.name: m.real() for m in self.others}
        for p in procs.values():
            if p is not None:
                p.cpu_percent(None)
        c = httpx.Client(timeout=10.0, headers={"Authorization": f"Bearer {self.token}"})
        while not self.stop.wait(self.args.sample_s):
            s: dict[str, Any] = {"t": time.monotonic(), "wall": time.time()}
            if psutil and srv is not None:
                with contextlib.suppress(Exception):
                    s["rss_mb"] = srv.memory_info().rss / 2**20
                    s["cpu"] = srv.cpu_percent(None)  # % of one core
                    s["threads"] = srv.num_threads()
                    s["handles"] = (
                        srv.num_handles() if hasattr(srv, "num_handles") else srv.num_fds()
                    )
            if psutil:
                s["sys_cpu"] = psutil.cpu_percent(None)
                if self.me:
                    s["loadgen_cpu"] = self.me.cpu_percent(None)
                for name, p in procs.items():
                    if p is not None:
                        with contextlib.suppress(Exception):
                            s[f"{name}_rss_mb"] = p.memory_info().rss / 2**20
                            s[f"{name}_cpu"] = p.cpu_percent(None)
            try:
                s["metrics"] = parse_metrics(c.get(f"{self.url}/v2/metrics").text)
            except Exception as exc:  # noqa: BLE001
                s["metrics_error"] = type(exc).__name__
            self.rec.samples.append(s)
            m = s.get("metrics", {})
            print(f"  [sample] rss={s.get('rss_mb', float('nan')):.0f}MB cpu={s.get('cpu', float('nan')):.0f}% "
                  f"sys={s.get('sys_cpu', float('nan')):.0f}% emitted={m.get('alerts_emitted_total', float('nan')):.0f}", flush=True)  # fmt: skip
        c.close()


class SseTap:
    """One alert-stream client through the SDK: counts alerts, seq gaps, lag to the event time."""

    def __init__(self, url: str, token: str) -> None:
        self.client = Client(url, token)
        self.received: Counter[str] = Counter()
        self.ids: set[str] = set()
        self.dup = self.gaps = self.missing = 0
        self.last_seq: int | None = None
        self.lags: list[tuple[float, float]] = []  # monotonic, ms
        self.error: str | None = None
        self.stopping = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True, name="sse")
        self.thread.start()

    def _run(self) -> None:
        try:
            for ev in self.client.stream_alerts(max_reconnects=1000):
                now = time.time()
                if ev.get("event") == "gap":
                    self.gaps += 1
                    continue
                seq = ev.get("seq")
                if isinstance(seq, int):
                    if self.last_seq is not None and seq > self.last_seq + 1:
                        self.missing += seq - self.last_seq - 1
                    self.last_seq = seq
                mid = ev.get("match_id", "")
                if mid in self.ids:
                    self.dup += 1
                self.ids.add(mid)
                self.received[ev.get("rule_id", "?")] += 1
                self.lags.append(
                    (time.monotonic(), now * 1000 - float(ev.get("ts_ms", now * 1000)))
                )
        except Exception as exc:  # noqa: BLE001
            if not self.stopping.is_set():
                self.error = type(exc).__name__

    def close(self) -> None:
        self.stopping.set()
        self.client.close()
        self.thread.join(10)


# --------------------------------------------------------------------------- the run itself
class Run:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.id = uuid.uuid4().hex[:8]
        self.token = os.environ.get("PATTERNSTUDIO_LOAD_TOKEN") or secrets.token_urlsafe(24)
        self.workdir = (
            Path(args.workdir) if args.workdir else Path(tempfile.mkdtemp(prefix="ps-load-"))
        )
        self.workdir.mkdir(parents=True, exist_ok=True)
        self.rec = Recorder()
        self.managed: list[Managed] = []
        self.workers: list[Worker] = []
        self.phases: list[dict[str, Any]] = []
        self.tap: AlertsTap | None = None
        self.sse: SseTap | None = None
        self.topics: KafkaTopics | None = None
        self.url = ""
        self.fault: dict[str, Any] = {}
        self.client: Client | None = None
        self.mon: Monitors | None = None
        self.expected_total: Counter[str] = Counter()

    # -------- lifecycle
    def start(self) -> None:
        a = self.args
        port = free_port()
        self.url = f"http://127.0.0.1:{port}"
        cmd = [sys.executable, "-m", "patternstudio.api", "serve", "--port", str(port)]
        extra: dict[str, str] = {}
        if a.mode == "embedded":
            cmd += ["--embedded"]
        else:
            self.topics = KafkaTopics(a.bootstrap, self.id)
            t = self.topics.names
            extra["PATTERNSTUDIO_API_EVENT_KEY_FIELDS"] = "user"
            for i in (1, 2):
                self.managed.append(self.start_worker(f"worker{i}", port_metrics=True))
            cmd += ["--bootstrap", a.bootstrap, "--events-topic", f"{t['events']}=default",
                    "--rules-topic", t["rules"], "--alerts-topic", t["alerts"]]  # fmt: skip
        cmd += ["--db", str(self.workdir / f"rules-{self.id}.db")]
        self.api = Managed(
            "api", cmd, child_env(self.token, extra), self.workdir / f"api-{self.id}.log"
        )
        self.managed.append(self.api)
        deadline = time.time() + 90
        while time.time() < deadline:
            if not self.api.alive():
                raise RuntimeError(f"API exited early, see {self.api.log}")
            with contextlib.suppress(Exception):
                if httpx.get(f"{self.url}/v2/health", timeout=2).status_code == 200:
                    break
            time.sleep(0.3)
        else:
            raise RuntimeError("API did not become healthy in 90 s")
        self.client = Client(self.url, self.token, timeout_s=30)

    def start_worker(self, name: str, port_metrics: bool = False) -> Managed:
        assert self.topics is not None
        t = self.topics.names
        cmd = [sys.executable, "-m", "patternstudio.runtime", "worker",
               "--bootstrap", self.args.bootstrap, "--events", f"{t['events']}=default",
               "--rules-topic", t["rules"], "--alerts-topic", t["alerts"], "--group", self.topics.group,
               *(("--state-topic", t["state"]) if self.args.state == "topic"
                 else ("--state-dir", str(self.workdir / f"state-{self.id}"))),
               "--consumer-config", f"session.timeout.ms={self.args.session_timeout_ms}",
               "--consumer-config", "heartbeat.interval.ms=1000", "--log-level", "INFO"]  # fmt: skip
        mport = free_port()
        cmd += ["--metrics-port", str(mport)]
        m = Managed(name, cmd, child_env(self.token), self.workdir / f"{name}-{self.id}.log")
        m.metrics_port = mport  # type: ignore[attr-defined]
        return m

    def stop_all(self) -> list[int]:
        if self.sse:
            self.sse.close()
        if self.mon:
            self.mon.close()
        if self.tap:
            self.tap.close()
        for w in self.workers:
            w.close()
        if self.client:
            self.client.close()
        for m in reversed(self.managed):
            m.stop(graceful_s=30 if m.name == "api" else 0)
        if self.topics:
            self.topics.delete()
        return [pid for m in self.managed for pid in m.leftovers()]

    # -------- set-up
    def create_rules(self) -> None:
        assert self.client
        for rule in build_rules().values():
            out = self.client.rules.create(rule)
            if out["deploy_status"] != "deployed":
                raise RuntimeError(f"rule {rule['id']} not deployed: {out['deploy_status']}")

    def preflight(self) -> dict[str, Any]:
        """The oracle against the engine: the same generator, replayed through ``/v2/dry-run``."""
        assert self.client
        gen = Generator(0, 1, 300, self.args.seed + 7, prefix="cal")
        events: list[dict[str, Any]] = []
        for _ in range(12):
            events += gen.batch(250)
        events = events[:9000]
        oracle = Oracle()
        for ev in events:
            oracle.apply(ev)
        result: dict[str, Any] = {"events": len(events), "rules": {}, "ok": True}
        for rule_id, rule in build_rules().items():
            dry = self.client.dry_run(rule, events)
            got, want = len(dry["matches"]), oracle.counts[rule_id]
            result["rules"][rule_id] = {"engine": got, "oracle": want}
            result["ok"] &= got == want
        return result

    def settle_kafka(self) -> None:
        """Wait for both workers, then prove the pipeline end to end with a canary rule."""
        assert self.client and self.tap
        deadline = time.time() + 120
        for m in self.managed:
            port = getattr(m, "metrics_port", None)
            if port is None:
                continue
            while time.time() < deadline:
                if not m.alive():
                    raise RuntimeError(f"{m.name} exited, see {m.log}")
                with contextlib.suppress(Exception):
                    if httpx.get(f"http://127.0.0.1:{port}/healthz", timeout=2).status_code == 200:
                        break
                time.sleep(0.5)
            else:
                raise RuntimeError(f"{m.name} not healthy")
        canary = {"ir_version": 3, "id": "canary", "name": "canary", "partition_by": ["user"],
                  "pattern": _event(None, _cmp("type", "==", "canary"))}  # fmt: skip
        self.client.rules.create(canary)
        time.sleep(5)
        n = 64
        self.client.ingest([{"user": f"canary{i}", "type": "canary", "timestamp": int(time.time() * 1000)}
                            for i in range(n)])  # fmt: skip
        end = time.time() + 120
        while self.tap.unique("canary") < n:
            if time.time() > end:
                raise RuntimeError(f"canary: {self.tap.unique('canary')}/{n} alerts after 120 s")
            time.sleep(0.5)
        self.client.rules.delete("canary")
        time.sleep(3)

    # -------- phases
    def run_phase(self, name: str, rate: float, duration: float,
                  hook: Any = None) -> dict[str, Any]:  # fmt: skip
        a = self.args
        print(f"== phase {name}: offered {rate:.0f} ev/s for {duration:.0f}s", flush=True)
        assert self.mon
        base_rule = Counter()
        for w in self.workers:
            base_rule.update(w.counts())
        base = self._emitted()
        sent0 = sum(w.sent for w in self.workers)
        late0 = sum(w.late_batches for w in self.workers)
        n_req0 = len(self.rec.reqs)
        samples0 = len(self.rec.samples)
        health0 = len(self.rec.health)
        t_start = time.monotonic()
        until = t_start + duration
        ths = [threading.Thread(target=w.run, args=(name, rate, until), name=f"client{w.index}")
               for w in self.workers]  # fmt: skip
        for t in ths:
            t.start()
        hook_thread = None
        if hook:
            hook_thread = threading.Thread(target=hook, args=(t_start, duration), daemon=True)
            hook_thread.start()
        for t in ths:
            t.join()
        t_end = time.monotonic()
        if hook_thread:
            hook_thread.join()
        dur = t_end - t_start
        expected = Counter()
        for w in self.workers:
            expected.update(w.counts())
        expected.subtract(base_rule)
        reqs = self.rec.reqs[n_req0:]
        samples = self.rec.samples[samples0:]
        hl = [h for h in self.rec.health[health0:]]
        res = self._summarise(name, rate, dur, reqs, samples, hl, sent0)
        res["late_batches"] -= late0
        res["t_start"], res["t_end"] = t_start, t_end
        res["expected_alerts_phase"] = dict(expected)
        res["expected_alerts_phase_total"] = sum(expected.values())
        res["emitted_delta_embedded"] = None
        self.expected_total = Counter()
        for w in self.workers:
            self.expected_total.update(w.counts())
        drain = self._drain(
            sum(self.expected_total[r] for r in EXACT_RULES), a.drain_s if a.mode == "kafka" else 15
        )
        res["drain"] = drain
        if a.mode == "embedded":
            res["emitted_delta_embedded"] = (self._emitted() or 0) - (base or 0)
        res["pass"] = self._passed(res)
        self.phases.append(res)
        self._print_phase(res)
        return res

    def _emitted(self) -> float | None:
        assert self.client
        try:
            c = httpx.Client(timeout=15, headers={"Authorization": f"Bearer {self.token}"})
            m = parse_metrics(c.get(f"{self.url}/v2/metrics").text)
            c.close()
            return m.get("alerts_emitted_total")
        except Exception:  # noqa: BLE001
            return None

    def _drain(self, expected_total: int, limit_s: float) -> dict[str, Any]:
        """Time until the alerts seen reach the expected total (Kafka), or the metric settles."""
        t0 = time.monotonic()
        last, last_change = -1, t0
        while time.monotonic() - t0 < limit_s:
            if self.tap:
                have = sum(self.tap.unique(r) for r in EXACT_RULES)
            else:
                have = int(self._emitted() or 0)
            if self.tap and have >= expected_total:
                return {"complete": True, "s": time.monotonic() - t0, "have": have}
            if have != last:
                last, last_change = have, time.monotonic()
            elif time.monotonic() - last_change > (20 if self.tap else 2):
                break
            time.sleep(0.5)
        have = (
            sum(self.tap.unique(r) for r in EXACT_RULES) if self.tap else int(self._emitted() or 0)
        )
        return {
            "complete": self.tap is not None and have >= expected_total,
            "s": time.monotonic() - t0,
            "have": have,
        }

    def _summarise(self, name: str, offered: float, dur: float, reqs: list[Req],
                   samples: list[dict[str, Any]], hl: list[tuple[float, float, int]],
                   sent0: int) -> dict[str, Any]:  # fmt: skip
        classes = Counter(status_class(r.status) for r in reqs)
        accepted = sum(r.accepted for r in reqs)
        sent = sum(r.sent for r in reqs)
        ok = [r.dur for r in reqs if r.status == 202]
        health_ok = [d for _, d, s in hl if s == 200]
        rss = [(s["t"], s["rss_mb"]) for s in samples if "rss_mb" in s]
        cpu = [s["cpu"] for s in samples if "cpu" in s]
        res: dict[str, Any] = {
            "phase": name, "offered_eps": offered, "duration_s": dur, "requests": len(reqs),
            "events_sent": sent, "events_accepted": accepted, "accepted_eps": accepted / dur,
            "rejected_events": sum(r.rejected for r in reqs), "status_classes": dict(classes),
            "latency_ms": lat_stats(ok), "health_ms": lat_stats(health_ok),
            "health_probes": len(hl), "health_failed": sum(1 for _, _, s in hl if s != 200),
            "server_cpu_avg": sum(cpu) / len(cpu) if cpu else None, "server_cpu_max": max(cpu) if cpu else None,
            "loadgen_cpu_avg": _avg([s.get("loadgen_cpu") for s in samples]),
            "sys_cpu_avg": _avg([s.get("sys_cpu") for s in samples]),
            "rss_start_mb": rss[0][1] if rss else None, "rss_end_mb": rss[-1][1] if rss else None,
            "late_batches": sum(w.late_batches for w in self.workers),
            "batches": sum(w.batches for w in self.workers),
        }  # fmt: skip
        if self.sse is not None:
            res["sse_received_so_far"] = sum(self.sse.received.values())
        if self.args.mode == "kafka":
            res["workers_cpu_avg"] = {m.name: _avg([s.get(f"{m.name}_cpu") for s in samples])
                                      for m in self.managed if m.name.startswith("worker")}  # fmt: skip
        return res

    def _passed(self, r: dict[str, Any]) -> bool:
        a = self.args
        ok = r["accepted_eps"] >= 0.95 * r["offered_eps"]
        ok &= set(r["status_classes"]) <= {"2xx"}
        ok &= r["latency_ms"]["p99"] <= a.slo_p99_ms
        ok &= r["health_failed"] == 0 and (r["health_ms"]["p99"] or 0) <= a.slo_p99_ms
        if a.mode == "kafka":
            ok &= bool(r["drain"]["complete"]) and r["drain"]["s"] <= a.slo_drain_s
        return bool(ok)

    def _print_phase(self, r: dict[str, Any]) -> None:
        lat, h = r["latency_ms"], r["health_ms"]
        print(f"   accepted {r['accepted_eps']:.0f}/s of {r['offered_eps']:.0f} offered; "
              f"ingest p50/p95/p99/max {lat['p50']:.1f}/{lat['p95']:.1f}/{lat['p99']:.1f}/{lat['max']:.1f} ms; "
              f"health p99 {h['p99']:.1f} ms ({r['health_failed']} failed); status {r['status_classes']}; "
              f"cpu avg {r['server_cpu_avg']}; drain {r['drain']}; PASS={r['pass']}", flush=True)  # fmt: skip

    # -------- Kafka fault
    def fault_hook(self, t_start: float, duration: float) -> None:
        a = self.args
        wait = t_start + duration / 2 - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        victim = next(m for m in self.managed if m.name == "worker1")
        self.fault["kill_wall"] = time.time()
        self.fault["killed_pids"] = sorted(victim.pids | {p.pid for p in victim.tree()})
        victim.stop(hard=True)
        print(f"   !! worker1 killed (pids {self.fault['killed_pids']})", flush=True)
        time.sleep(a.replace_after_s)
        repl = self.start_worker("worker3")
        self.managed.append(repl)
        self.fault["replace_wall"] = time.time()
        print("   !! replacement worker3 started", flush=True)

    # -------- everything
    def execute(self) -> dict[str, Any]:
        a = self.args
        report: dict[str, Any] = {
            "mode": a.mode,
            "run": self.id,
            "started": time.strftime("%Y-%m-%dT%H:%M:%S"),
        }
        try:
            self.start()
            assert self.client
            report["health"] = self.client.health()
            report["preflight"] = self.preflight()
            print("preflight oracle vs engine:", report["preflight"], flush=True)
            if not report["preflight"]["ok"]:
                report["aborted"] = "oracle does not match the engine"
                return report
            if a.mode == "kafka":
                self.tap = AlertsTap(a.bootstrap, self.topics.names["alerts"])  # type: ignore[union-attr]
                time.sleep(2)
            self.create_rules()
            if a.mode == "kafka":
                self.settle_kafka()
            self.workers = [Worker(i, a, self.url, self.token, self.rec) for i in range(a.threads)]
            others = [m for m in self.managed if m.name.startswith("worker")]
            self.mon = Monitors(a, self.url, self.token, self.rec, self.api, others)
            self.mon.start()
            self.sse = None if a.no_sse else SseTap(self.url, self.token)
            time.sleep(3)
            # warm-up: unmeasured, below the first step, lets imports/JIT-less caches settle
            self.run_phase("warmup", min(500, a.warmup_rate), 5)
            self.phases.pop()  # keep its oracle counts, not its numbers
            knee = None
            if not a.skip_ramp:
                best = None
                for rate in a.ramp_steps:
                    res = self.run_phase(f"ramp-{int(rate)}", rate, a.ramp_step_s)
                    if res["pass"]:
                        best = res
                    else:
                        report["first_failing_step"] = rate
                        break
                knee = best
                if best is None:
                    report["aborted"] = "the first ramp step already fails the criteria"
                    return report
            soak_rate = a.soak_rate or (0.7 * knee["accepted_eps"] if knee else 0)
            if soak_rate <= 0:
                raise SystemExit("--skip-ramp needs --soak-rate")
            report["knee_accepted_eps"] = knee["accepted_eps"] if knee else None
            report["knee_offered_eps"] = knee["offered_eps"] if knee else None
            report["soak_offered_eps"] = soak_rate
            soak = self.run_phase(
                "soak",
                soak_rate,
                a.soak_s,
                hook=self.fault_hook if a.mode == "kafka" and not a.no_fault else None,
            )
            report["soak_t"] = (soak["t_start"], soak["t_end"])
            report["final"] = self.finalise()
            report["phases"] = self.phases
            report["fault"] = self.analyse_fault() if self.fault else None
            report["memory"] = self.memory(soak["t_start"], soak["t_end"])
            report["timeline"] = self.timeline(soak["t_start"], soak["t_end"])
            report["rejected_reasons"] = dict(self.rec.rejected_reasons)
            report["request_exceptions"] = dict(self.rec.exc)
            report["inexact"] = dict(self.rec.inexact)
            return report
        finally:
            report["phases"] = self.phases
            report["leftover_pids"] = self.stop_all()
            report["logs"] = self.log_scan()

    def log_scan(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for m in self.managed:
            try:
                text = m.log.read_text(errors="replace")
            except OSError:
                continue
            lines = text.splitlines()
            out[m.name] = {"file": str(m.log), "lines": len(lines),
                           "error_lines": [ln[:200] for ln in lines if " ERROR " in ln or "Traceback" in ln][:8]}  # fmt: skip
        return out

    def finalise(self) -> dict[str, Any]:
        expected = Counter()
        for w in self.workers:
            expected.update(w.counts())
        out: dict[str, Any] = {"expected": dict(expected), "expected_total": sum(expected.values()),
                               "exact": not self.rec.inexact}  # fmt: skip
        if self.sse is not None:
            time.sleep(3)
            s = self.sse
            out["sse"] = {"received_by_rule": dict(s.received), "received": sum(s.received.values()),
                          "gap_events": s.gaps, "seq_missing": s.missing, "duplicates": s.dup,
                          "error": s.error, "lag_ms": lat_stats([v / 1000 for _, v in s.lags])}  # fmt: skip
        if self.tap is not None:
            self.tap.stop.set()
            time.sleep(1)
            t = self.tap
            per: dict[str, Any] = {}
            for r in RULE_IDS:
                uniq, msgs = len(t.ids[r]), t.msgs[r]
                per[r] = {"expected": expected[r], "unique": uniq, "messages": msgs,
                          "missing": max(0, expected[r] - uniq), "unexpected": max(0, uniq - expected[r]),
                          "duplicates": msgs - uniq}  # fmt: skip
            out["kafka_alerts"] = per
            out["kafka_alerts_total"] = {k: sum(per[r][k] for r in EXACT_RULES)
                                         for k in ("expected", "unique", "messages", "missing", "unexpected", "duplicates")}  # fmt: skip
            out["canary_ids"] = len(t.ids.get("canary", ()))
        else:
            out["metrics_alerts_emitted_total"] = self._emitted()
        return out

    def analyse_fault(self) -> dict[str, Any]:
        assert self.tap
        f = dict(self.fault)
        k = f["kill_wall"]
        arr = list(self.tap.arrivals)
        bins: Counter[int] = Counter(int(t - k) for t, _, _ in arr)  # second offsets from the kill
        pre = [bins[i] for i in range(-30, 0)]
        base = sum(pre) / len(pre) if pre else 0.0
        lag_pre = [lag for t, lag, _ in arr if k - 30 <= t < k]
        base_lag = pct(lag_pre, 50)
        stall = cur = 0
        for i in range(90):
            cur = cur + 1 if bins[i] < 0.2 * base else 0
            stall = max(stall, cur)
        rec = None
        for i in range(150):
            win = [bins[j] for j in range(i, i + 5)]
            lags = [lag for t, lag, _ in arr if k + i <= t < k + i + 5]
            if base and sum(win) / 5 >= 0.8 * base and (not lags or pct(lags, 50) <= max(2000.0, 3 * base_lag)) \
               and all(bins[j] >= 0.5 * base for j in range(i, i + 5)):  # fmt: skip
                rec = i
                break
        peak = max((lag for t, lag, _ in arr if k <= t < k + 120), default=float("nan"))
        f.update({"baseline_alerts_per_s": base, "baseline_median_e2e_ms": base_lag,
                  "longest_stall_s_below_20pct": stall, "recovery_s_after_kill": rec,
                  "peak_e2e_ms_after_kill": peak,
                  "replace_started_s_after_kill": f.get("replace_wall", float("nan")) - k,
                  "per_second": {str(i): bins[i] for i in range(-10, 60)}})  # fmt: skip
        return f

    def memory(self, t0: float, t1: float) -> dict[str, Any]:
        pts = [
            (s["t"] - t0, s["rss_mb"])
            for s in self.rec.samples
            if "rss_mb" in s and t0 <= s["t"] <= t1
        ]
        if len(pts) < 6:
            return {
                "samples": len(pts),
                "note": "too few samples (psutil missing or soak too short)",
            }
        warm = self.args.warmup_s
        steady = [p for p in pts if p[0] >= warm]
        half = len(steady) // 2
        s_all, r2 = slope(steady)
        s1, _ = slope(steady[:half])
        s2, _ = slope(steady[half:])
        flag = (s_all * 60 > self.args.leak_mb_per_min) and (s2 * 60 > self.args.leak_mb_per_min)
        return {"samples": len(pts), "start_mb": pts[0][1], "after_warmup_mb": steady[0][1] if steady else None,
                "end_mb": pts[-1][1], "max_mb": max(p[1] for p in pts),
                "slope_mb_per_min": s_all * 60, "r2": r2, "slope_first_half_mb_per_min": s1 * 60,
                "slope_second_half_mb_per_min": s2 * 60, "warmup_s": warm,
                "leak_suspected": bool(flag), "threshold_mb_per_min": self.args.leak_mb_per_min}  # fmt: skip

    def timeline(self, t0: float, t1: float) -> list[dict[str, Any]]:
        """Per sample interval of the soak: ingest figures, RSS, CPU, health, alerts emitted."""
        out = []
        ss = [s for s in self.rec.samples if t0 <= s["t"] <= t1]
        prev_t, prev_emit = t0, None
        for s in ss:
            lo, hi = prev_t, s["t"]
            rq = [r for r in self.rec.reqs if lo < r.t <= hi]
            hl = [d for t, d, st in self.rec.health if lo < t <= hi and st == 200]
            emit = s.get("metrics", {}).get("alerts_emitted_total")
            row = {"t": round(hi - t0, 1), "eps": sum(r.accepted for r in rq) / (hi - lo),
                   "p50": lat_stats([r.dur for r in rq if r.status == 202])["p50"],
                   "p95": lat_stats([r.dur for r in rq if r.status == 202])["p95"],
                   "p99": lat_stats([r.dur for r in rq if r.status == 202])["p99"],
                   "errors": sum(1 for r in rq if r.status != 202), "health_p99": pct([d * 1000 for d in hl], 99),
                   "rss_mb": s.get("rss_mb"), "cpu": s.get("cpu"), "emitted": emit,
                   "emitted_delta": None if emit is None or prev_emit is None else emit - prev_emit}  # fmt: skip
            out.append(row)
            prev_t, prev_emit = hi, emit if emit is not None else prev_emit
        return out


def _avg(values: list[Any]) -> float | None:
    v = [x for x in values if x is not None]
    return sum(v) / len(v) if v else None


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--mode", choices=("embedded", "kafka"), default="embedded")
    p.add_argument("--bootstrap", default="127.0.0.1:29092", help="Kafka mode: broker HOST:PORT")
    p.add_argument("--ramp-steps", type=lambda s: [float(x) for x in s.split(",")],
                   default=[1000, 2000, 5000, 10000, 20000, 40000], help="offered events/s per step")  # fmt: skip
    p.add_argument("--ramp-step-s", type=float, default=60)
    p.add_argument("--skip-ramp", action="store_true")
    p.add_argument("--soak-s", type=float, default=300)
    p.add_argument("--soak-fraction", type=float, default=0.7, help="of the knee (accepted/s)")
    p.add_argument(
        "--soak-rate", type=float, default=0, help="offered events/s; overrides the knee"
    )
    p.add_argument("--threads", type=int, default=8, help="client threads")
    p.add_argument("--batch", type=int, default=100, help="events per request")
    p.add_argument("--users", type=int, default=5000, help="distinct users (partition keys)")
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--request-timeout-s", type=float, default=30)
    p.add_argument("--health-interval-s", type=float, default=0.5)
    p.add_argument("--sample-s", type=float, default=5)
    p.add_argument(
        "--warmup-s", type=float, default=60, help="soak seconds excluded from the memory slope"
    )
    p.add_argument("--warmup-rate", type=float, default=500)
    p.add_argument("--leak-mb-per-min", type=float, default=2.0)
    p.add_argument("--slo-p99-ms", type=float, default=1000, help="a ramp step passes below this")
    p.add_argument(
        "--slo-drain-s", type=float, default=30, help="Kafka: alerts must catch up in this time"
    )
    p.add_argument("--drain-s", type=float, default=120, help="Kafka: longest wait for the alerts")
    p.add_argument("--no-sse", action="store_true")
    p.add_argument("--state", choices=("topic", "directory"), default="topic",
                   help="Kafka: where the workers keep their state")  # fmt: skip
    p.add_argument("--no-fault", action="store_true", help="Kafka: skip the worker kill")
    p.add_argument("--replace-after-s", type=float, default=10)
    p.add_argument(
        "--session-timeout-ms", type=int, default=6000, help="Kafka workers' session timeout"
    )
    p.add_argument("--workdir", help="logs, rule db and snapshots (default: a new temp dir)")
    p.add_argument("--out", help="JSON report path (default: <workdir>/load-<mode>-<run>.json)")
    a = p.parse_args(argv)
    if a.threads < 1 or a.batch < 1 or a.users < a.threads:
        p.error("need threads >= 1, batch >= 1, users >= threads")
    if psutil is None:
        print("WARNING: psutil is not installed: RSS and CPU are NOT sampled", file=sys.stderr)
    return a


def main(argv: list[str] | None = None) -> int:
    a = parse_args(argv)
    run = Run(a)
    cores = os.cpu_count()
    print(f"run {run.id}: mode={a.mode} cores={cores} workdir={run.workdir}", flush=True)
    try:
        report = run.execute()
    finally:
        pass
    report["machine"] = {"cores": cores, "platform": sys.platform, "python": sys.version.split()[0],
                         "psutil": psutil.__version__ if psutil else None}  # fmt: skip
    report["args"] = {k: v for k, v in vars(a).items()}
    out = Path(a.out) if a.out else run.workdir / f"load-{a.mode}-{run.id}.json"
    out.write_text(json.dumps(report, indent=1, default=str))
    print(f"report: {out}")
    print("leftover pids:", report.get("leftover_pids"))
    fin = report.get("final", {})
    print("final:", json.dumps({k: v for k, v in fin.items() if k != "sse"}, default=str)[:1500])
    return 0 if not report.get("aborted") and not report.get("leftover_pids") else 1


if __name__ == "__main__":
    sys.exit(main())

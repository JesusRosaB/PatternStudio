"""3.0 against the 2.1.0 release on the same machine: the performance targets of design 13.

    python tests/benchmarks/compare_2_1.py --oracle-python PATH --rounds 7 \
        [--kafka 127.0.0.1:19092] [--out tests/benchmarks/results/compare_2_1.csv]

``--oracle-python`` is the Python of an environment with 2.1.0 installed (with the extras
``kafka`` and ``api``, and ``psutil``): the wheel of the release, or a package built from the
source of the tag ``v2.1.0``, which is the same code (the package is pure Python). The candidate
is this repository, run by ``--candidate-python`` (default: this Python; it needs ``google-re2``
and ``psutil``). Every measure runs in a fresh process of its own, one side after the other, and
the order changes with every round: 2.1.0 first in odd rounds, the candidate first in even ones
(``.env.json`` records it). The table gives for each row the median of the rounds of each side,
their ratio (candidate / 2.1.0) and whether it meets its target. It also gives the median of the
ratios of the two runs of each round (``paired_ratio``), which is less moved by a drift of the
machine during the run and by the order when the rounds are odd; the verdict stays on the ratio of
the medians, the measure of design 13, and a row near its bound is read with both. The workloads are those of
``engine_bench.py`` and ``runtime_bench.py``, imported from this repository by both sides: a child
of 2.1.0 imports ``patternstudio`` from its environment before this repository is on its path (and
checks that it did).

Groups (``--groups``; ``kafka`` needs ``--kafka``):

``engine``    ``engine_bench`` with its default workload (rules 10, 50, 100, 250; scenarios a, a2, b,
              c, d and r, the one with a regex rule), events/s of each row: at least 0.95.
``worker``    ``runtime_bench`` with its default workload (250 rules, scenarios a2 and a, the five
              variants), events/s: at least 0.95. The candidate runs ``dedup_file`` and
              ``nodedup_mem`` again with ``--event-ids`` (an ``Idempotency-Key`` on every event):
              at least 0.90 of 2.1.0 without them.
``server``    one server (``EmbeddedBackend``, ``engine_bench --embedded``/``--db``): a2 and a with
              250 rules, b with 50, and ``quiet`` (``engine_bench.quiet_rules``: 250 rules, about
              one alert per 10 events); default configuration at least 0.95 of 2.1.0, and the
              candidate with the alert log and snapshots (``--db``) at least 0.95 of 2.1.0
              without ``--db``. 2.1.0 keeps only its rules and streams in the file of ``--db``, which an
              ingestion never touches, so its run without the file is the same measure.
``latency``   one server, default configuration: one event per ``ingest``, ``LATENCY_RATE`` a
              second, 250 rules of a2 (each event alerts); from the call to the publication of the
              last alert of the event, p99 at most 1.10. The candidate with ``--db`` is shown too
              (no target: 2.1.0 has no alert log; its alerts are published after they are written).
``memory``    one engine, ``MEMORY_KEYS`` keys by ``partition_by``, bytes per key that Python
              allocates (``tracemalloc``): a sliding window of 60 s with 3 events per key; a
              sequence ``a -> b`` within 10 min with one ``a`` per key (one open sequence). At
              most 1.0. The growth of the RSS per key is shown too: it takes one of two values on
              either side, as the arenas of the allocator fall, so its median is no measure.
``startup``   ``python -m patternstudio.api serve --embedded`` until ``/v2/health`` answers 200
              (at most 1.05), and its RSS (the process and its children, as the venv launcher
              starts one on Windows) a second later (at most 1.10).
``kafka``     a worker (``python -m patternstudio.runtime worker``, defaults, ``--state-dir``) on
              fresh topics of one partition (rules compacted, events with ``LogAppendTime`` as
              in the stack): start-up until the first alert of a probe event,
              then ``KAFKA_EVENTS`` events at ``KAFKA_RATE`` a second through it, 250 rules of a2;
              p99 from the produce call to the first alert read back (at most 1.10), and the RSS
              of the worker at the end (at most 1.10).

``--out`` writes the table as CSV (the values of every round in extra columns), and next to it a
``.env.json`` with the machine and the parameters. Exit code 1 if a row misses its target.
"""

from __future__ import annotations

import argparse
import contextlib
import csv
import gc
import json
import os
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
GROUPS = ("engine", "worker", "server", "latency", "memory", "startup", "kafka")
SIDES = ("oracle", "candidate")
LATENCY_RATE = 500
LATENCY_EVENTS = 3000
MEMORY_KEYS = 50_000
KAFKA_RATE = 200
KAFKA_EVENTS = 6000
SERVER_WORKLOADS = (("a2", 250), ("a", 250), ("b", 50), ("quiet", 250))
STARTUP_TIMEOUT_S = 60.0
KAFKA_TIMEOUT_S = 120.0
API_TOKEN = "bench-token-" + "x" * 40  # a bare token: admin in 3.0, a token in 2.1


# ============================================================================ child side
def _import_side(side: str) -> None:
    """Import ``patternstudio`` of ``side`` and put this repository on the path for the workloads.

    The oracle imports its own (installed) package first, so the repository that comes after it
    cannot shadow it; the candidate puts the repository first."""
    if side == "candidate":
        sys.path.insert(0, str(ROOT))
    import patternstudio

    here = Path(patternstudio.__file__).resolve()
    inside = ROOT in here.parents
    if inside != (side == "candidate"):
        raise SystemExit(f"{side}: patternstudio comes from {here}")
    if side == "oracle":
        import patternstudio.ir

        # ``tests.rules`` writes this number; 2.1.0 has it only as the default of ``Rule``
        if not hasattr(patternstudio.ir, "IR_VERSION"):
            patternstudio.ir.IR_VERSION = 2  # type: ignore[attr-defined]
        sys.path.append(str(ROOT))


def _rss() -> int:
    import psutil

    gc.collect()
    return int(psutil.Process().memory_info().rss)


def child_engine(events: int) -> dict[str, float]:
    from tests.benchmarks import engine_bench

    rows = engine_bench.run_all([10, 50, 100, 250], events, 1, 20, 42)
    return {f"engine {r['scenario']} {r['rules']}": float(r["events_per_s"]) for r in rows}


def child_worker(events: int, side: str) -> dict[str, float]:
    from tests.benchmarks import runtime_bench as rb

    out: dict[str, float] = {}
    scenarios = list(rb.SCENARIOS)
    for row in rb.run_all(250, events, 1, 20, 42, scenarios, list(rb.VARIANTS), 1000):
        out[f"worker {row['scenario']} {row['variant']}"] = float(row["events_per_s"])
    if side == "candidate":
        keyed = rb.Timing(event_ids=True)
        variants = ["dedup_file", "nodedup_mem"]
        for row in rb.run_all(250, events, 1, 20, 42, scenarios, variants, 1000, keyed):
            out[f"worker {row['scenario']} {row['variant']} keys"] = float(row["events_per_s"])
    return out


def child_server(events: int, side: str, scratch: Path) -> dict[str, float]:
    from tests.benchmarks import engine_bench as eb

    paper = eb.build_events(events + eb.WARMUP, 20, 42, "paper")
    mixed = eb.build_events(events + eb.WARMUP, 20, 42, "random")
    out: dict[str, float] = {}
    for scenario, n_rules in SERVER_WORKLOADS:
        if scenario == "a2":
            rules, evs = eb.calibrated_rules(n_rules, "a2"), paper
        elif scenario == "a":
            rules, evs = eb.load_static_rules(n_rules), paper
        elif scenario == "quiet":
            rules, evs = eb.quiet_rules(n_rules, "quiet"), paper
        else:
            rules, evs = eb.mixed_rules(n_rules), mixed
        name = f"server {scenario} {n_rules}"
        out[name] = eb.measure_embedded(rules, evs, None).events_per_s
        if side == "candidate":
            out[f"{name} db"] = eb.measure_embedded(rules, evs, scratch).events_per_s
    return out


def event_n(alert: dict[str, Any]) -> int:
    """The field ``n`` of the (first) event of an alert; ``events`` maps each alias to a list."""
    events = alert["events"]
    first = next(iter(events.values()))[0] if isinstance(events, dict) else events[0]
    return int(first["n"])


def _latency(db_dir: Path | None) -> float:
    """p99 in µs from an ``ingest`` of one event to the publication of its last alert."""
    from patternstudio.api.embedded import EmbeddedBackend
    from tests.benchmarks import engine_bench as eb

    opened: list[Callable[[], None]] = []
    kwargs: dict[str, Any] = {}
    tmp = None
    if db_dir is not None:
        from patternstudio.api.sqlite_alert_log import SqliteAlertLog, connect
        from patternstudio.api.store import SqliteEngineSnapshot, SqliteRuleStore

        tmp = tempfile.TemporaryDirectory(dir=db_dir)
        path = str(Path(tmp.name) / "bench.db")
        store = SqliteRuleStore(path)
        alert_log = SqliteAlertLog(connect(path))
        snapshots = SqliteEngineSnapshot(connect(path))
        opened += [snapshots.close, alert_log.close, store.close]
        kwargs = {"alert_log": alert_log, "snapshots": snapshots}
    try:
        backend = EmbeddedBackend(**kwargs)
        for rule in eb.calibrated_rules(250, "a2"):
            backend.apply_rule(rule)
        buffer = backend.alerts()
        published: dict[int, int] = {}  # event n -> time of its last alert
        original = buffer.publish
        pc = time.perf_counter_ns

        def publish(alert: dict[str, Any], *args: Any, **kwargs: Any) -> int:
            published[event_n(alert)] = pc()
            return original(alert, *args, **kwargs)

        buffer.publish = publish  # type: ignore[method-assign]
        warm = LATENCY_EVENTS // 10
        events = eb.build_events(LATENCY_EVENTS + warm, 20, 42, "paper")
        for n, ev in enumerate(events):
            ev["n"] = n
            del ev["timestamp"]  # the clock of the server
        backend.start()
        started: list[int] = []
        period = 1_000_000_000 // LATENCY_RATE
        next_at = pc()
        for ev in events:
            wait = next_at - pc()
            if wait > 0:
                time.sleep(wait / 1e9)
            started.append(pc())
            backend.ingest("default", [ev])
            next_at += period
        backend.stop()  # 3.0 writes what waits for the alert log
        lat = sorted(
            (published[n] - started[n]) / 1000 for n in range(warm, len(events)) if n in published
        )
        if len(lat) != LATENCY_EVENTS:
            raise RuntimeError(f"{LATENCY_EVENTS - len(lat)} events gave no alert")
        return lat[min(len(lat) - 1, int(0.99 * len(lat)))]
    finally:
        for close in opened:
            close()
        if tmp is not None:
            tmp.cleanup()


def child_latency(side: str, scratch: Path) -> dict[str, float]:
    out = {"latency server p99_us": _latency(None)}
    if side == "candidate":
        out["latency server p99_us db"] = _latency(scratch)
    return out


def child_memory(kind: str) -> dict[str, float]:
    """Memory per key of one engine: ``window`` or ``sequence`` (module doc). The bytes that
    Python allocates for the state (``tracemalloc``, of a second engine filled alike) are exact;
    the growth of the RSS (of the first, before ``tracemalloc`` starts) takes one of two values
    for either version, as the allocator's arenas fall, and is shown only."""
    import tracemalloc

    from patternstudio.engine.engine import Engine
    from patternstudio.ir.models import Rule

    def where(t: str) -> dict[str, Any]:
        return {"kind": "cmp", "field": "type", "op": "==", "value": t}

    if kind == "window":
        pattern: dict[str, Any] = {
            "kind": "window",
            "window": {"type": "sliding", "size_ms": 60_000},
            "field": "value",
            "agg": "count",
            "op": ">",
            "value": 1_000_000,
        }
        per_key = 3
    else:
        pattern = {
            "kind": "sequence",
            "steps": [
                {"event": {"kind": "event", "where": where("a")}},
                {"event": {"kind": "event", "where": where("b")}},
            ],
            "within_ms": 600_000,
        }
        per_key = 1
    rule = Rule.model_validate({"id": kind, "name": kind, "pattern": pattern,
                                "partition_by": ["k"]})  # fmt: skip
    start_ms = 1_700_000_000_000

    def fill(engine: Engine) -> None:
        offset = 0
        for i in range(MEMORY_KEYS):
            for j in range(per_key):
                text = json.dumps({"k": f"device-{i:07d}", "type": "a", "value": 20.5 + j, "n": i})
                offset += 1
                engine.on_event(json.loads(text), start_ms + i + j, event_id=f"events:0:{offset}")
        if engine.state_size() < MEMORY_KEYS:
            raise RuntimeError(f"only {engine.state_size()} states")

    first = Engine()
    first.add_rule(rule)
    before = _rss()
    fill(first)
    growth = _rss() - before
    second = Engine()
    second.add_rule(rule)
    gc.collect()
    tracemalloc.start()
    traced = tracemalloc.get_traced_memory()[0]
    fill(second)
    gc.collect()
    traced = tracemalloc.get_traced_memory()[0] - traced
    tracemalloc.stop()
    return {
        f"memory {kind} bytes_per_key": traced / MEMORY_KEYS,
        f"memory {kind} rss_bytes_per_key": growth / MEMORY_KEYS,
    }


def child_main(args: argparse.Namespace) -> int:
    _import_side(args.side)
    scratch = Path(args.scratch)
    with contextlib.redirect_stdout(sys.stderr):  # the benches print their progress
        if args.child == "engine":
            result = child_engine(args.events)
        elif args.child == "worker":
            result = child_worker(args.events, args.side)
        elif args.child == "server":
            result = child_server(args.server_events, args.side, scratch)
        elif args.child == "latency":
            result = child_latency(args.side, scratch)
        elif args.child in ("memory_window", "memory_sequence"):
            result = child_memory(args.child.split("_", 1)[1])
        else:
            raise SystemExit(f"unknown child {args.child!r}")
    Path(args.result).write_text(json.dumps(result), encoding="utf-8")
    return 0


# ============================================================================ parent side
@dataclass(frozen=True)
class Side:
    name: str  # "oracle" (2.1.0) or "candidate"
    python: str

    def env(self) -> dict[str, str]:
        env = {k: v for k, v in os.environ.items() if not k.startswith("PYTHON")}
        env["PYTHONIOENCODING"] = "utf-8"
        if self.name == "candidate":
            env["PYTHONPATH"] = str(ROOT)
        return env


def _log(text: str) -> None:
    print(text, file=sys.stderr, flush=True)


def run_child(side: Side, group: str, args: argparse.Namespace, scratch: Path) -> dict[str, float]:
    result = scratch / f"result-{uuid.uuid4().hex}.json"
    cmd = [
        side.python, "-I", str(Path(__file__).resolve()), "--child", group, "--side", side.name,
        "--result", str(result), "--events", str(args.events),
        "--server-events", str(args.server_events), "--scratch", str(scratch),
        "--oracle-python", "unused",
    ]  # fmt: skip
    with (scratch / f"{group}-{side.name}.log").open("a", encoding="utf-8") as log:
        done = subprocess.run(cmd, cwd=scratch, env=side.env(), stdout=log, stderr=log, check=False)
    if done.returncode != 0:
        raise RuntimeError(f"{side.name} {group} failed ({done.returncode}), see {log.name}")
    values: dict[str, float] = json.loads(result.read_text(encoding="utf-8"))
    result.unlink()
    return values


def _tree_rss(pid: int) -> int:
    import psutil

    proc = psutil.Process(pid)
    total = 0
    for p in [proc, *proc.children(recursive=True)]:
        with contextlib.suppress(psutil.Error):
            total += int(p.memory_info().rss)
    return total


def _kill_tree(proc: subprocess.Popen[bytes]) -> None:
    import psutil

    with contextlib.suppress(psutil.Error):
        for p in psutil.Process(proc.pid).children(recursive=True):
            with contextlib.suppress(psutil.Error):
                p.kill()
    proc.kill()
    proc.wait(30)


def _free_port() -> int:
    import socket

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def measure_startup(side: Side, scratch: Path) -> dict[str, float]:
    import http.client

    port = _free_port()
    env = side.env() | {"PATTERNSTUDIO_API_TOKENS": API_TOKEN}
    cmd = [side.python, "-m", "patternstudio.api", "serve", "--embedded", "--port", str(port)]
    with (scratch / f"startup-{side.name}.log").open("a", encoding="utf-8") as log:
        t0 = time.perf_counter()
        proc = subprocess.Popen(cmd, cwd=scratch, env=env, stdout=log, stderr=log)
        try:
            while True:
                if proc.poll() is not None:
                    raise RuntimeError(f"{side.name} server exited, see {log.name}")
                if time.perf_counter() - t0 > STARTUP_TIMEOUT_S:
                    raise RuntimeError(f"{side.name} server did not answer, see {log.name}")
                try:
                    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
                    conn.request("GET", "/v2/health")
                    status = conn.getresponse().status
                    conn.close()
                except OSError:
                    status = 0
                if status == 200:
                    break
                time.sleep(0.005)
            startup = time.perf_counter() - t0
            time.sleep(1.0)
            rss = _tree_rss(proc.pid)
        finally:
            _kill_tree(proc)
    return {"startup server s": startup, "startup server rss_mb": rss / 2**20}


# ---------------------------------------------------------------------------- kafka
def _a2_rule_docs(n: int) -> list[dict[str, Any]]:
    """The rules of a2 as documents of IR 2, which 2.1.0 reads and 3.0 upgrades."""
    out = []
    for i in range(n):
        op, val = [(">", 58), ("<", 11), (">=", 59), ("<=", 10), ("==", 10 + (i // 5) % 50)][i % 5]
        rid = f"a2-{i:04d}"
        out.append(
            {
                "ir_version": 2,
                "id": rid,
                "name": rid,
                "pattern": {
                    "kind": "event",
                    "where": {"kind": "cmp", "field": "value", "op": op, "value": val},
                },
                "partition_by": ["sensor_id"],
            }
        )
    return out


class AlertReader:
    """Reads the alerts topic in a thread: the first time each event ``n`` was seen in an alert."""

    def __init__(self, bootstrap: str, topic: str) -> None:
        from confluent_kafka import Consumer

        self.first: dict[int, int] = {}
        self._consumer = Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": f"bench-reader-{uuid.uuid4().hex}",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                "isolation.level": "read_committed",
                "fetch.wait.max.ms": 5,
            }
        )
        self._consumer.subscribe([topic])
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        pc = time.perf_counter_ns
        while not self._stop.is_set():
            msg = self._consumer.poll(0.05)
            if msg is None or msg.error() or msg.value() is None:
                continue
            at = pc()
            try:
                n = event_n(json.loads(msg.value()))
            except (ValueError, KeyError, IndexError, TypeError):
                continue
            with self._lock:
                self.first.setdefault(n, at)

    def seen(self, n: int) -> int | None:
        with self._lock:
            return self.first.get(n)

    def close(self) -> None:
        self._stop.set()
        self._thread.join(10)
        self._consumer.close()


def measure_kafka(side: Side, bootstrap: str, scratch: Path, tag: str) -> dict[str, float]:
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    names = {k: f"t39-{tag}-{side.name}-{k}" for k in ("events", "rules", "alerts")}
    admin = AdminClient({"bootstrap.servers": bootstrap})
    # as the topics of the stack: rules compacted, events in broker time (2.1 design 4.2)
    configs = {
        "rules": {"cleanup.policy": "compact"},
        "events": {"message.timestamp.type": "LogAppendTime"},
    }
    futures = admin.create_topics(
        [NewTopic(t, 1, 1, config=configs.get(k, {})) for k, t in names.items()]
    )
    for future in futures.values():
        future.result(30)
    producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 0})
    for doc in _a2_rule_docs(250):
        producer.produce(names["rules"], key=doc["id"].encode(), value=json.dumps(doc).encode())
    producer.flush(30)
    state = tempfile.mkdtemp(dir=scratch)
    cmd = [
        side.python, "-m", "patternstudio.runtime", "worker", "--bootstrap", bootstrap,
        "--events", f"{names['events']}=default", "--state-dir", state,
        "--group", f"t39-{tag}-{side.name}", "--rules-topic", names["rules"],
        "--alerts-topic", names["alerts"],
    ]  # fmt: skip
    reader = AlertReader(bootstrap, names["alerts"])
    n = 0
    pc = time.perf_counter_ns

    def send(value: float) -> int:
        nonlocal n
        event = {"sensor_id": f"sensor-{n % 20}", "value": value, "type": "temp_reading", "n": n}
        producer.produce(names["events"], key=event["sensor_id"].encode(),
                         value=json.dumps(event).encode())  # fmt: skip
        producer.poll(0)
        n += 1
        return n - 1

    with (scratch / f"kafka-{side.name}.log").open("a", encoding="utf-8") as log:
        t0 = pc()
        proc = subprocess.Popen(cmd, cwd=scratch, env=side.env(), stdout=log, stderr=log)
        try:
            probes: list[int] = []
            while not any(reader.seen(p) is not None for p in probes):
                if proc.poll() is not None:
                    raise RuntimeError(f"{side.name} worker exited, see {log.name}")
                if (pc() - t0) / 1e9 > KAFKA_TIMEOUT_S:
                    raise RuntimeError(f"{side.name} worker gave no alert, see {log.name}")
                probes.append(send(59))
                time.sleep(0.05)
            startup = (min(t for p in probes if (t := reader.seen(p)) is not None) - t0) / 1e9
            sent: dict[int, int] = {}
            period = 1_000_000_000 // KAFKA_RATE
            next_at = pc()
            for i in range(KAFKA_EVENTS):
                wait = next_at - pc()
                if wait > 0:
                    time.sleep(wait / 1e9)
                at = pc()
                sent[send(10 + i % 50)] = at
                next_at += period
            producer.flush(30)
            deadline = time.monotonic() + 60
            while any(reader.seen(k) is None for k in sent) and time.monotonic() < deadline:
                time.sleep(0.1)
            rss = _tree_rss(proc.pid)
        finally:
            _kill_tree(proc)
            reader.close()
    lat = sorted((t - sent[k]) / 1000 for k in sent if (t := reader.seen(k)) is not None)
    if len(lat) != len(sent):
        raise RuntimeError(f"{side.name}: {len(sent) - len(lat)} events gave no alert")
    futures = admin.delete_topics(list(names.values()))
    for future in futures.values():
        with contextlib.suppress(Exception):
            future.result(30)
    return {
        "kafka worker startup_s": startup,
        "kafka p99_us": lat[min(len(lat) - 1, int(0.99 * len(lat)))],
        "kafka worker rss_mb": rss / 2**20,
    }


# ---------------------------------------------------------------------------- rows
@dataclass(frozen=True)
class Target:
    measure: str  # what design 13 calls it
    bound: float
    higher_is_better: bool

    def met(self, ratio: float) -> bool:
        return ratio >= self.bound if self.higher_is_better else ratio <= self.bound

    def text(self) -> str:
        return f"{'>=' if self.higher_is_better else '<='} {self.bound:.2f}"


THROUGHPUT = Target("engine and worker throughput", 0.95, True)
KEYS = Target("worker throughput with Idempotency-Key on every event", 0.90, True)
DB = Target("one server, ingestion with --db", 0.95, True)
P99 = Target("p99 event-to-alert", 1.10, False)
PER_KEY = Target("memory per key / per open sequence", 1.0, False)
STARTUP = Target("start-up time", 1.05, False)
MEMORY = Target("memory of one server / a worker", 1.10, False)


def target_of(candidate_key: str) -> tuple[str, Target | None]:
    """The 2.1.0 key that ``candidate_key`` is compared with, and its target (``None``: shown
    only)."""
    if candidate_key.endswith(" keys"):
        return candidate_key.removesuffix(" keys"), KEYS
    if candidate_key.startswith("latency") and candidate_key.endswith(" db"):
        return candidate_key.removesuffix(" db"), None
    if candidate_key.endswith(" db"):
        return candidate_key.removesuffix(" db"), DB
    if "p99" in candidate_key:
        return candidate_key, P99
    if candidate_key.startswith("memory"):  # the RSS only shown (``child_memory``)
        return candidate_key, None if "rss" in candidate_key else PER_KEY
    if candidate_key.endswith("rss_mb"):
        return candidate_key, MEMORY
    if "startup" in candidate_key:
        return candidate_key, STARTUP
    return candidate_key, THROUGHPUT


def verify_sides(sides: Sequence[Side], scratch: Path) -> dict[str, str]:
    code = (
        "import sys, platform, patternstudio; "
        "print(patternstudio.__file__, patternstudio.__version__, platform.python_version())"
    )
    out = {}
    for side in sides:
        done = subprocess.run(
            [side.python, "-c", code], cwd=scratch, env=side.env(), capture_output=True,
            encoding="utf-8", check=True,
        )  # fmt: skip
        path = Path(done.stdout.split()[0]).resolve()
        if (ROOT in path.parents) != (side.name == "candidate"):
            raise SystemExit(f"{side.name}: patternstudio comes from {path}")
        out[side.name] = done.stdout.strip()
    return out


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    p.add_argument("--oracle-python", required=True, help="Python with the 2.1.0 wheel")
    p.add_argument("--candidate-python", default=sys.executable)
    p.add_argument("--rounds", type=int, default=7)
    p.add_argument("--groups", default=",".join(g for g in GROUPS if g != "kafka"))
    p.add_argument("--kafka", metavar="BOOTSTRAP", help="a broker for the group kafka")
    p.add_argument("--events", type=int, default=10_000, help="events of engine and worker")
    p.add_argument("--server-events", type=int, default=5_000, help="events of one server")
    p.add_argument("--out", type=Path)
    p.add_argument("--scratch", help="directory for logs and files (default: a new temporary one)")
    p.add_argument("--child", help=argparse.SUPPRESS)
    p.add_argument("--side", choices=SIDES, help=argparse.SUPPRESS)
    p.add_argument("--result", help=argparse.SUPPRESS)
    return p.parse_args(argv)


def order_of_round[T](sides: Sequence[T], rnd: int) -> list[T]:
    """Both sides, the first one first in odd rounds and last in even ones (round 1 is odd)."""
    return list(sides) if rnd % 2 else list(sides)[::-1]


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    if args.child:
        return child_main(args)
    groups = [g.strip() for g in args.groups.split(",") if g.strip()]
    unknown = set(groups) - set(GROUPS)
    if unknown:
        raise SystemExit(f"unknown groups {sorted(unknown)}; choose from {list(GROUPS)}")
    if "kafka" in groups and not args.kafka:
        raise SystemExit("the group kafka needs --kafka BOOTSTRAP")
    scratch = Path(args.scratch or tempfile.mkdtemp(prefix="compare-2-1-")).resolve()
    scratch.mkdir(parents=True, exist_ok=True)
    sides = [Side("oracle", args.oracle_python), Side("candidate", args.candidate_python)]
    versions = verify_sides(sides, scratch)
    for name, text in versions.items():
        _log(f"{name}: {text}")
    samples: dict[str, dict[str, list[float]]] = {s.name: {} for s in sides}
    run_tag = uuid.uuid4().hex[:8]
    for rnd in range(1, args.rounds + 1):
        for group in groups:
            children = ["memory_window", "memory_sequence"] if group == "memory" else [group]
            for child in children:
                for side in order_of_round(sides, rnd):
                    t0 = time.perf_counter()
                    if child == "startup":
                        values = measure_startup(side, scratch)
                    elif child == "kafka":
                        values = measure_kafka(side, args.kafka, scratch, f"{run_tag}-{rnd}")
                    else:
                        values = run_child(side, child, args, scratch)
                    for key, value in values.items():
                        samples[side.name].setdefault(key, []).append(value)
                    _log(
                        f"round {rnd} {child:16s} {side.name:9s} {time.perf_counter() - t0:6.1f} s"
                    )
    rows = table(samples)
    print_table(rows)
    if args.out is not None:
        write_csv(args.out, rows, versions, args, groups)
    return 0 if all(r["pass"] in ("yes", "") for r in rows) else 1


def table(samples: dict[str, dict[str, list[float]]]) -> list[dict[str, Any]]:
    rows = []
    for key, cand in samples["candidate"].items():
        oracle_key, target = target_of(key)
        oracle = samples["oracle"].get(oracle_key)
        if oracle is None:
            continue
        o, c = statistics.median(oracle), statistics.median(cand)
        ratio = c / o
        paired = statistics.median(b / a for a, b in zip(oracle, cand, strict=False))
        rows.append(
            {
                "row": key,
                "against": oracle_key,
                "measure": target.measure if target else "shown only",
                "target": target.text() if target else "",
                "oracle_median": round(o, 3),
                "candidate_median": round(c, 3),
                "ratio": round(ratio, 3),
                "paired_ratio": round(paired, 3),
                "pass": ("yes" if target.met(ratio) else "NO") if target else "",
                "rounds": len(cand),
                "oracle_values": " ".join(f"{v:.3f}" for v in oracle),
                "candidate_values": " ".join(f"{v:.3f}" for v in cand),
            }
        )
    return rows


def print_table(rows: list[dict[str, Any]]) -> None:
    print("| Row | Against 2.1.0 | 2.1.0 | 3.0 | Ratio | Paired | Target | Met |")
    print("|---|---|---:|---:|---:|---:|---|---|")
    for r in rows:
        against = "" if r["against"] == r["row"] else r["against"]
        print(
            f"| {r['row']} | {against} | {r['oracle_median']} | {r['candidate_median']} | "
            f"{r['ratio']:.3f} | {r['paired_ratio']:.3f} | {r['target']} | {r['pass']} |"
        )


def write_csv(
    out: Path, rows: list[dict[str, Any]], versions: dict[str, str], args: argparse.Namespace,
    groups: list[str],
) -> None:  # fmt: skip
    sys.path.insert(0, str(ROOT))  # the parent runs on the candidate
    from tests.benchmarks.engine_bench import environment

    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0]) if rows else ["row"])
        writer.writeheader()
        writer.writerows(rows)
    env = {
        **environment(),
        "date": time.strftime("%Y-%m-%d"),
        "oracle": versions.get("oracle", ""),
        "candidate": versions.get("candidate", ""),
        "rounds": args.rounds,
        "groups": groups,
        "events": args.events,
        "server_events": args.server_events,
        "order": "odd rounds: 2.1.0 then the candidate; even rounds: the candidate then 2.1.0; "
        "a fresh process each",
        "first_by_round": [order_of_round(SIDES, r)[0] for r in range(1, args.rounds + 1)],
    }
    out.with_suffix(".env.json").write_text(json.dumps(env, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    raise SystemExit(main())

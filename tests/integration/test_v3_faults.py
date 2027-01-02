"""V11 of 3.0: faults, judged where the alerts arrive, with the rules of 3.0 for repeats (R24, R25).

Skipped unless ``PATTERNSTUDIO_KAFKA`` names the three brokers of ``docker-compose.three.yml`` with
``PATTERNSTUDIO_CLUSTER=1`` (the cut needs their listener ``PROXIED``)::

    docker compose -p ps3-t38-three -f tests/integration/docker-compose.three.yml up -d
    COMPOSE_PROJECT_NAME=ps3-t38-three python tests/integration/cluster.py
    COMPOSE_PROJECT_NAME=ps3-t38-three PATTERNSTUDIO_CLUSTER=1 PATTERNSTUDIO_TEST_PORT_FROM=21380 \\
      PATTERNSTUDIO_KAFKA=127.0.0.1:27092,127.0.0.1:27093,127.0.0.1:27094 \\
      python -m pytest -m integration tests/integration/test_v3_faults.py -s

**Each test** has topics of its own, three processes of the replicated API (``replicated.py``), two
workers with their state in a topic, a router, and rules of every kind that keeps state: a sequence,
a window and an absence over the events topic, and a sequence and an absence keyed by another field,
which the router copies into a routed topic (R28). A client of the SDK sends 20 events a second
through the three APIs, in batches with an ``Idempotency-Key``, retried as the SDK does (R25). Three
receivers get the alerts of signed webhooks and check each signature (R16), two streams of the SDK
read ``GET /v2/alerts/stream``, and at the end ``GET /v2/alerts`` of each API is read too: the
**consumers**. Before the traffic, each consumer must have got the alert of a probe of both kinds.

**The fault** is one of: the worker killed five times; the worker paused for 60 s; the network of
the worker cut right after it stored a snapshot (20 rounds); the answers of the APIs to the client
lost while it sends (12 cuts), so that the SDK sends the same batch again; the router killed five
times.

**The judge** (:class:`Judge`) rebuilds everything at each turn, in this order: what the consumers
got, the end of the events topic (its last stable offsets), the events up to it, the alerts, and
the clock; nothing of an older turn is kept. The rules of the events topic are replayed per
partition (``compare_alerts.Replay``), the routed rules as one engine over the events merged by
their append times (Task 31: judged against the sources only). Both drop a resent event by its
``patternstudio-event-id``, as the workers do, and the alerts topic is read through ``AlertDedup``,
as a consumer of it reads it (``compare_alerts.py --dedup``). An alert that binds an event after
that end waits for a later turn; an alert that the clock makes due and no record passed yet may be
there or not ("overdue"). The turns go on while something is missing, for up to ``JUDGE_S``. The
test passes with ``missing == false == []`` in the topic and at every consumer, no alert that
differs, and ``repeated_at_consumers == 0``: copies are allowed only in the raw topics
(``repeated_raw``). Nothing is tolerated beyond that.

**The cut between save and commit** (``test_network_cut_between_save_and_commit``). The worker that
is cut reaches the brokers only through proxies of this test at the addresses of the listener
``PROXIED``, which see each request that it sends: a save is one transaction, its parts (a
``Produce`` to the state topic) and then ``EndTxn``. The test reads the state topic without waiting
for commits; when a record of a snapshot of that worker shows, it stops both proxies at once: nothing
gets through, no connection is closed, as when a cable is pulled. A cut is **inside the window**
when the ``EndTxn`` of that save had not passed the proxy yet; at least ``MIN_INSIDE`` of the
``ROUNDS`` must be. ``docker network disconnect`` is too slow for that window: it takes 0.4 to 0.5 s
on Docker Desktop, the window some milliseconds (the test prints it). After ``CUT_S`` the cable is
plugged in again and what was held goes on.

Names begin with ``PATTERNSTUDIO_V11_PREFIX`` (``ps3-t38``); the routed topics are named after a key
field of the run. ``PATTERNSTUDIO_V11_LOGS=DIRECTORY`` keeps the logs of the processes.
"""

from __future__ import annotations

import json
import os
import random
import shutil
import socket
import subprocess
import sys
import threading
import time
import uuid
from collections import Counter
from collections.abc import Iterator
from contextlib import closing, suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from tests.skips import skip_for, skip_when

pytestmark = pytest.mark.integration

if not os.environ.get("PATTERNSTUDIO_KAFKA"):
    skip_for("docker", "PATTERNSTUDIO_KAFKA is not set")

import confluent_kafka as ck
from cluster import CLUSTER, REPLICAS, make_topics
from confluent_kafka.admin import AdminClient, NewTopic
from processes import suspend
from replicated import BOOTSTRAP, Api, free_port
from test_kafka_worker import STATE_TOPIC, _worker
from test_replicated_webhooks import OF_THE_THREE, Receiver, add_webhook

from patternstudio.api.config_records import routed_topic
from patternstudio.engine.engine import Engine
from patternstudio.ir.models import Rule
from patternstudio.runtime.contracts import Record
from patternstudio.runtime.decode import DecodeError, decode_record
from patternstudio.runtime.serialize import match_to_dict
from patternstudio.sdk import Client, IngestError
from scripts import compare_alerts as cmp

PREFIX = os.environ.get("PATTERNSTUDIO_V11_PREFIX", "ps3-t38")
LOGS = os.environ.get("PATTERNSTUDIO_V11_LOGS", "")
TOKEN = "integration-token-of-three-apis"  # replicated.py
PARTITIONS = 3
RATE = 20  # events a second, in all
BATCH = 5  # events of one request
KEYS = 12  # of the events topic (field k, the key of the API)
USERS = 10  # of the routed rules
KILLS = 5
UP_S = 15.0  # that a process runs before it is killed
DOWN_S = 3.0  # between a kill and the next process
PAUSE_S = 60.0
ROUNDS = 20
MIN_INSIDE = 5
CUT_S = 10.0  # beyond the session of the worker (6 s): the other one takes its partitions
ROUND_S = 90.0  # for the worker that was cut to save a snapshot again
API_CUTS = 12
API_CUT_S = 2.0
API_UP_S = 4.0
QUIET_S = 20.0  # traffic without a fault, before and after the faults
JUDGE_S = 300.0
LIMIT = 1000  # GET /v2/alerts gives at most so many alerts of a rule
needs_proxy = skip_when(
    not CLUSTER, "docker", "PATTERNSTUDIO_CLUSTER is not 1: no PROXIED listener"
)


# ------------------------------------------------------------------------------------------------ rules
def _is(kind: str) -> dict[str, Any]:
    return {"kind": "cmp", "field": "type", "op": "==", "value": kind}


def _event(kind: str) -> dict[str, Any]:
    """Every step binds its event under an alias of its own (``event_ids`` name them all)."""
    return {"kind": "event", "alias": kind.replace("-", "_"), "where": _is(kind)}


def _sequence(first: str, then: str, within_ms: int, mode: str = "") -> dict[str, Any]:
    second: dict[str, Any] = {"event": _event(then)}
    if mode:
        second = {"mode": mode, "event": {"kind": "event", "where": _is(then)}}
    return {"kind": "sequence", "within_ms": within_ms, "steps": [{"event": _event(first)}, second]}


def _rules(user: str) -> list[dict[str, Any]]:
    """Of the events topic (key ``k``), and routed ones (key ``user``)."""
    window = {
        "kind": "window",
        "where": _is("order"),
        "window": {"type": "sliding", "size_ms": 4_000},
        "field": "amount",
        "agg": "count",
        "op": "==",
        "value": 4,
    }
    patterns = {
        "probe": ("k", _event("probe")),
        "seq": ("k", _sequence("login", "pay", 3_000)),
        "window": ("k", window),
        "absence": ("k", _sequence("transfer", "logout", 2_000, "not")),
        "routed-probe": (user, _event("probe-routed")),
        "routed-seq": (user, _sequence("order", "pay", 1_000)),
        "routed-absence": (user, _sequence("login", "logout", 2_000, "not")),
    }
    return [
        {"ir_version": 3, "id": name, "name": name, "partition_by": [key], "pattern": pattern}
        for name, (key, pattern) in patterns.items()
    ]


TYPES = [("view", 50), ("order", 20), ("login", 10), ("pay", 10), ("transfer", 5), ("logout", 5)]


# ------------------------------------------------------------------------------------------------ Kafka
def _consumer(isolation: str = "read_committed", **more: Any) -> Any:
    return ck.Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"{PREFIX}-judge-{uuid.uuid4().hex}",  # never joined
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": isolation,
            "auto.offset.reset": "error",
            **more,
        }
    )


def _ends(topic: str) -> dict[int, int]:
    """The last stable offset of each partition (``read_committed``)."""
    consumer = _consumer()
    try:
        meta = consumer.list_topics(topic, timeout=30).topics[topic]
        return {
            p: consumer.get_watermark_offsets(ck.TopicPartition(topic, p), 30, cached=False)[1]
            for p in meta.partitions
        }
    finally:
        consumer.close()


def _dump(topic: str, upto: dict[int, int] | None = None) -> list[cmp.DumpRecord]:
    consumer = _consumer()
    try:
        records = list(cmp.dump_topic(consumer, topic, tp=ck.TopicPartition))
    finally:
        consumer.close()
    return records if upto is None else [r for r in records if r.offset < upto.get(r.partition, 0)]


def _kill(proc: subprocess.Popen[bytes]) -> None:
    """Without a chance to say goodbye, the real interpreter too (a venv starts it as a child)."""
    if proc.poll() is None and sys.platform == "win32":
        subprocess.run(
            ["taskkill", "/F", "/T", "/PID", str(proc.pid)], check=False, capture_output=True
        )
    if proc.poll() is None:
        proc.kill()
    proc.wait(30)


# ------------------------------------------------------------------------------------------------ judge
def _place(event_id: str, topic: str) -> tuple[int, int] | None:
    name, _, rest = event_id.rpartition(":")
    name, _, partition = name.rpartition(":")
    return (int(partition), int(rest)) if name == topic else None


def _routed_truth(
    rules: list[Rule], records: list[cmp.DumpRecord], now_ms: int
) -> tuple[dict[str, dict[str, Any]], set[str]]:
    """``(expected, overdue)`` of the routed rules: one engine over the events merged by their
    append time, then topic, partition and offset (Task 31), each with the id of its source record,
    without the events resent with an id (R25). Overdue: due by ``now_ms``, passed by no event."""
    engine = Engine()
    for rule in rules:
        engine.add_rule(rule)
    out: dict[str, dict[str, Any]] = {}

    def keep(matches: list[Any], into: dict[str, dict[str, Any]]) -> None:
        for match in matches:
            alert = match_to_dict(match)
            into[str(alert["match_id"])] = alert

    resent: dict[tuple[str, int], cmp.ResentEvents] = {}
    now = None
    for r in sorted(records, key=lambda r: (r.ts_ms, r.topic, r.partition, r.offset)):
        if not r.value:
            continue  # a time marker of a worker: the router keys no copy of it
        now = r.ts_ms if now is None else max(now, r.ts_ms)
        keep(engine.on_watermark(now - 1), out)
        stream = cmp._stream(r, "default")
        if stream is None:
            continue
        try:
            event, ts_ms = decode_record(
                Record(r.topic, r.partition, r.offset, None, r.value, r.ts_ms)
            )
        except DecodeError:
            continue
        ids = resent.setdefault((r.topic, r.partition), cmp.ResentEvents(cmp.EVENT_DEDUP_WINDOW_MS))
        if ids.seen(r):
            continue
        event_id = f"{r.topic}:{r.partition}:{r.offset}"
        keep(engine.on_event(event, ts_ms, stream, event_id=event_id, now_ms=now), out)
    late: dict[str, dict[str, Any]] = {}
    if now is not None:
        keep(engine.on_watermark(now_ms - 1), late)
    return out, set(late) - set(out)


@dataclass
class Consumers:
    """What each consumer got, by name: match ids in the order of arrival."""

    got: dict[str, list[str]] = field(default_factory=dict)
    problems: list[str] = field(default_factory=list)


class Judge:
    """The turns of the module doc, for one run."""

    def __init__(self, run: Run) -> None:
        self.run = run
        rules = [Rule.model_validate(doc) for doc in run.rules]
        self.direct = [cmp.RuleChange(r.id, r) for r in rules if r.partition_by == ["k"]]
        self.routed = [r for r in rules if r.partition_by != ["k"]]

    def turn(self) -> dict[str, Any]:
        run = self.run
        consumers = run.consumers()  # first: each alert that a consumer got is in the dump below
        events_end = _ends(run.events)
        records = _dump(run.events, events_end)
        alert_records = _dump(run.alerts)
        now_ms = time.time_ns() // 1_000_000
        replay = cmp.Replay(self.direct, event_dedup_window_ms=cmp.EVENT_DEDUP_WINDOW_MS)
        for record in sorted(records, key=lambda r: (r.partition, r.offset)):
            replay.feed(record)
        overdue = set(replay.finish(now_ms))
        routed, routed_overdue = _routed_truth(self.routed, records, now_ms)
        expected = {**replay.expected, **routed}
        allowed = overdue | routed_overdue
        repeats = cmp.AlertRepeats(cmp.ALERT_DEDUP_WINDOW_MS)
        kept = list(repeats.keep(sorted(alert_records, key=lambda r: (r.partition, r.offset))))
        alerts, junk = cmp.read_alert_topic(kept, cmp._whole)
        judged, later = [], set()
        for alert in alerts:
            places = [_place(str(i), run.events) for i in alert.get("event_ids") or []]
            if any(p is not None and p[1] >= events_end.get(p[0], 0) for p in places):
                later.add(str(alert["match_id"]))  # binds an event after the end: a later turn
            else:
                judged.append(alert)
        topic = cmp.compare(expected, judged, 60_000, also_allowed=allowed)
        sources: dict[str, dict[str, Any]] = {
            "alerts": {
                "missing": topic.missing,
                "false": topic.false + junk,
                "repeated": topic.repeated,
            }
        }
        for name, ids in consumers.got.items():
            mine = [i for i in ids if i not in later]
            sources[name] = {
                "missing": sorted(set(expected) - set(mine)),
                "false": sorted({i for i in mine if i not in expected and i not in allowed}),
                "repeated": len(mine) - len(set(mine)),
            }
        by_rule = Counter(str(a["rule_id"]) for a in expected.values())
        return {
            "events": len(records),
            "expected": len(expected),
            "expected_by_rule": dict(sorted(by_rule.items())),
            "alerts_in_topic": len(alert_records),
            "missing": sorted({m for s in sources.values() for m in s["missing"]}),
            "false": sorted({f for s in sources.values() for f in s["false"]}),
            "differs": topic.differs,
            "repeated_raw": repeats.dropped + replay.repeated_events,
            "repeated_alerts": repeats.dropped,
            "repeated_events": replay.repeated_events,
            "repeated_at_consumers": sum(s["repeated"] for s in sources.values()),
            "by_consumer": {
                name: {
                    "missing": len(s["missing"]),
                    "false": len(s["false"]),
                    "repeated": s["repeated"],
                }
                for name, s in sources.items()
            },
            "overdue_allowed": len(allowed),
            "problems": consumers.problems,
            "missing_alerts": [expected[m] for m in sorted(set(topic.missing))[:3]],
            "false_alerts": [a for a in judged if str(a["match_id"]) in set(topic.false[:3])],
        }

    def verdict(self) -> dict[str, Any]:
        """Turns until nothing is missing, something is false, or ``JUDGE_S`` passed."""
        began = time.monotonic()
        while True:
            said = self.turn()
            wrong = said["false"] or said["differs"] or said["problems"]
            if wrong or not said["missing"] or time.monotonic() - began > JUDGE_S:
                said["took_s"] = round(time.monotonic() - began, 1)
                shown = {k: v[:20] if k in ("missing", "false") else v for k, v in said.items()}
                print("verdict:", json.dumps(shown, indent=1, default=str))
                return said
            time.sleep(5)


def assert_sound(said: dict[str, Any]) -> None:
    short = {k: said[k][:5] for k in ("missing", "false", "differs", "problems")}
    assert said["missing"] == said["false"] == [], (short, said["by_consumer"])
    assert said["differs"] == [] and said["problems"] == [], short
    assert said["repeated_at_consumers"] == 0, said["by_consumer"]
    # every rule alerted, so none is judged by nothing
    assert set(said["expected_by_rule"]) == {r["id"] for r in _rules("x")}, said["expected_by_rule"]


# ------------------------------------------------------------------------------------------------ cuts
class _Frames:
    """Requests of the Kafka protocol in a stream of bytes: a size (int32), then the request."""

    def __init__(self) -> None:
        self.buffer = bytearray()

    def feed(self, data: bytes) -> list[bytes]:
        self.buffer += data
        out = []
        while len(self.buffer) >= 4:
            size = int.from_bytes(self.buffer[:4], "big", signed=True)
            if size < 0 or len(self.buffer) < 4 + size:
                break
            out.append(bytes(self.buffer[4 : 4 + size]))
            del self.buffer[: 4 + size]
        return out


@dataclass
class _Save:
    request: bytes  # the Produce of its parts
    at: float
    ended: float | None = None  # when its EndTxn passed


PRODUCE, END_TXN = 0, 26  # api keys of the Kafka protocol


class KafkaCut:
    """The way of one worker to the three brokers: a proxy at each address of the listener
    ``PROXIED`` (``OF_THE_THREE``). It notes each save of the worker (module doc) and can stop
    everything at once, under one lock with the passing of each request, so that it knows exactly
    whether the ``EndTxn`` of a save had passed."""

    def __init__(self, state_topic: str) -> None:
        self.state = state_topic.encode()
        pairs = [pair.split("=") for pair in OF_THE_THREE.split(",")]
        self.bootstrap = ",".join(listen for listen, _ in pairs)
        self.lock = threading.Lock()
        self.cut = False
        self.closed = False
        self.saves: list[_Save] = []
        self.servers = [socket.create_server(_address(listen)) for listen, _ in pairs]
        self.sockets: list[socket.socket] = []
        for server, (_, to) in zip(self.servers, pairs, strict=True):
            threading.Thread(target=self._accept, args=(server, to), daemon=True).start()

    def _accept(self, server: socket.socket, to: str) -> None:
        with suppress(OSError):
            while True:
                client, _ = server.accept()
                try:
                    broker = socket.create_connection(_address(to))
                except OSError:
                    client.close()
                    continue
                with self.lock:
                    self.sockets += [client, broker]
                threading.Thread(target=self._pass, args=(client, broker, _Frames()),
                                 daemon=True).start()  # fmt: skip
                threading.Thread(target=self._pass, args=(broker, client, None),
                                 daemon=True).start()  # fmt: skip

    def _pass(self, a: socket.socket, b: socket.socket, frames: _Frames | None) -> None:
        with suppress(OSError):
            while data := a.recv(65536):
                while True:
                    with self.lock:
                        if not self.cut:
                            for request in frames.feed(data) if frames is not None else ():
                                self._note(request)
                            break
                    if self.closed:
                        return
                    time.sleep(0.005)
                b.sendall(data)
        for side in (a, b):
            with suppress(OSError):
                side.shutdown(socket.SHUT_RDWR)
            side.close()

    def _note(self, request: bytes) -> None:
        key = int.from_bytes(request[:2], "big")
        now = time.perf_counter()  # to the microsecond: a window is some milliseconds
        if key == PRODUCE and self.state in request:
            self.saves = [*self.saves[-200:], _Save(request, now)]
        elif key == END_TXN:
            for save in self.saves:
                if save.ended is None:
                    save.ended = now

    def cut_at(self, snapshot: bytes) -> tuple[bool, float] | None:
        """If ``snapshot`` (the id in the header of its parts) is a save of this worker: stop
        everything, and tell whether its ``EndTxn`` had not passed (inside the window) and how long
        ago its parts passed. ``None`` for a snapshot of another worker."""
        with self.lock:
            save = next((s for s in reversed(self.saves) if snapshot in s.request), None)
            if save is None:
                return None
            self.cut = True
            return save.ended is None, time.perf_counter() - save.at

    def heal(self) -> None:
        with self.lock:
            self.cut = False

    def windows_ms(self) -> list[float]:
        """From the parts of each save to its ``EndTxn``, of the saves that were not cut."""
        with self.lock:
            return sorted((s.ended - s.at) * 1000 for s in self.saves if s.ended is not None)

    def close(self) -> None:
        self.closed = True
        self.heal()
        for server in self.servers:
            with suppress(OSError):
                server.shutdown(socket.SHUT_RDWR)
            server.close()
        with self.lock:
            sockets = list(self.sockets)
        for sock in sockets:
            with suppress(OSError):
                sock.close()


def _address(text: str) -> tuple[str, int]:
    host, _, port = text.rpartition(":")
    return host, int(port)


class AnswerCut:
    """Between the client and one API. While it is cut, what the client sends still reaches the
    API, and its answers are lost; at the end of the cut every connection that lived through it is
    closed, as one whose answers never came. So the API stores a batch, and the client, which never
    hears so, sends it again with the same key."""

    def __init__(self, to_port: int) -> None:
        self.port = free_port()
        self.to = ("127.0.0.1", to_port)
        self.lock = threading.Lock()
        self.cut = False
        self.open: list[tuple[socket.socket, socket.socket]] = []
        self.doomed: list[tuple[socket.socket, socket.socket]] = []
        self.server = socket.create_server(("127.0.0.1", self.port))
        self.url = f"http://127.0.0.1:{self.port}"
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        with suppress(OSError):
            while True:
                client, _ = self.server.accept()
                try:
                    api = socket.create_connection(self.to)
                except OSError:
                    client.close()
                    continue
                with self.lock:
                    self.open.append((client, api))
                    if self.cut:
                        self.doomed.append((client, api))
                threading.Thread(target=self._pass, args=(client, api, False), daemon=True).start()
                threading.Thread(target=self._pass, args=(api, client, True), daemon=True).start()

    def _pass(self, a: socket.socket, b: socket.socket, answers: bool) -> None:
        with suppress(OSError):
            while data := a.recv(65536):
                with self.lock:
                    lost = answers and self.cut
                if not lost:
                    b.sendall(data)
        for side in (a, b):
            with suppress(OSError):
                side.shutdown(socket.SHUT_RDWR)
            side.close()

    def start_cut(self) -> None:
        with self.lock:
            self.cut = True
            self.doomed = list(self.open)

    def end_cut(self) -> None:
        with self.lock:
            self.cut = False
            doomed, self.doomed = self.doomed, []
            self.open = [pair for pair in self.open if pair not in doomed]
        for pair in doomed:
            for side in pair:
                with suppress(OSError):
                    side.shutdown(socket.SHUT_RDWR)

    def close(self) -> None:
        with suppress(OSError):
            self.server.shutdown(socket.SHUT_RDWR)
        self.server.close()
        with self.lock:
            pairs = list(self.open)
        for pair in pairs:
            for side in pair:
                with suppress(OSError):
                    side.close()


# ------------------------------------------------------------------------------------------------ run
class _Stream(threading.Thread):
    """A stream of the SDK (``GET /v2/alerts/stream``), which drops repeats itself (R24)."""

    def __init__(self, urls: list[str]) -> None:
        super().__init__(daemon=True)
        self.client = Client(urls, TOKEN, timeout_s=30)
        self.got: list[str] = []
        self.problems: list[str] = []
        self.stop = threading.Event()
        self.start()

    def run(self) -> None:
        try:
            with closing(self.client.stream_alerts(max_reconnects=30)) as stream:
                for alert in stream:
                    if alert.get("event") == "gap":
                        self.problems.append(f"gap: {alert}")
                    else:
                        self.got.append(str(alert["match_id"]))
                    if self.stop.is_set():
                        return
        except Exception as exc:  # noqa: BLE001 - shown by the judge
            if not self.stop.is_set():
                self.problems.append(f"the stream ended: {exc!r}")


class Traffic(threading.Thread):
    """``RATE`` events a second through the SDK, in batches of ``BATCH`` with a key each, retried
    by the SDK (R25), until :meth:`done`."""

    def __init__(self, urls: list[str], user: str, seed: int) -> None:
        super().__init__(daemon=True)
        self.client = Client(urls, TOKEN, timeout_s=15, max_attempts=1_000, max_backoff_s=2)
        self.user = user
        self.random = random.Random(seed)
        self.sent = 0
        self.errors: list[str] = []
        self.stopping = threading.Event()
        self.start()

    def batch(self) -> list[dict[str, Any]]:
        kinds, weights = zip(*TYPES, strict=True)
        out = []
        for kind in self.random.choices(kinds, weights, k=BATCH):
            self.sent += 1
            out.append({
                "k": f"s{self.random.randrange(KEYS)}",
                self.user: f"u{self.random.randrange(USERS)}",
                "type": kind,
                "amount": self.random.randrange(100),
                "n": self.sent,
            })  # fmt: skip
        return out

    def run(self) -> None:
        start = time.monotonic()
        ticks = 0
        while not self.stopping.is_set():
            ticks += 1
            try:
                answer = self.client.ingest(self.batch(), deadline_s=120)
                if answer["rejected"] or answer["failed"]:
                    self.errors.append(f"not stored: {answer}")
            except IngestError as exc:
                self.errors.append(f"{exc!r}: accepted {exc.accepted}")
            late = start + ticks * BATCH / RATE - time.monotonic()
            if late > 0:
                self.stopping.wait(late)
            elif late < -BATCH / RATE:  # after a long request: on at RATE, not in a burst
                start, ticks = time.monotonic(), 0

    def done(self) -> None:
        self.stopping.set()
        self.join(180)
        assert not self.is_alive(), "the client still sends"
        self.client.close()
        assert self.errors == [], self.errors[:5]


class Run:
    """The topics, processes and consumers of one test (module doc)."""

    def __init__(self, tmp: Path, cut_worker: bool = False) -> None:
        self.tmp = tmp
        self.id = uuid.uuid4().hex[:8]
        name = f"{PREFIX}-{self.id}"
        self.names = {
            t: f"{name}-{t}" for t in ("events", "alerts", "config", "rules", "webhooks", "state")
        }
        self.events, self.alerts = self.names["events"], self.names["alerts"]
        self.user = f"user_{self.id}"
        self.routed = routed_topic([self.user])
        self.group = f"{name}-worker"
        self.rules = _rules(self.user)
        self.procs: list[subprocess.Popen[bytes]] = []
        self.apis: list[Api] = []
        self.receivers: list[Receiver] = []
        self.streams: list[_Stream] = []
        self.traffic: Traffic | None = None
        self.kafka_cut = KafkaCut(self.names["state"]) if cut_worker else None
        self.answer_cuts: list[AnswerCut] = []
        self.workers = 0
        self.routers = 0
        self.admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
        try:
            self._topics()
        except BaseException:
            if self.kafka_cut is not None:  # its proxies listen at the ports of the next test
                self.kafka_cut.close()
            raise

    def __getitem__(self, name: str) -> str:  # what ``replicated.Api`` asks of its topics
        return self.names[name]

    def _topics(self) -> None:
        insync = {"min.insync.replicas": "2"} if CLUSTER else {}
        append = {"message.timestamp.type": "LogAppendTime", **insync}
        compact = {"cleanup.policy": "compact", **insync}
        shapes = {
            "events": (PARTITIONS, append),
            "alerts": (PARTITIONS, insync),
            "config": (1, compact),
            "rules": (1, compact),
            "webhooks": (12, compact),
            "state": (PARTITIONS, {**STATE_TOPIC, **insync}),
        }
        make_topics(
            self.admin,
            [NewTopic(self.names[t], p, REPLICAS, config=c) for t, (p, c) in shapes.items()],
        )

    # -- processes
    def start(self) -> None:
        self.apis = [Api(f"api{i}", self, self.tmp) for i in range(3)]  # type: ignore[arg-type]
        for api in self.apis:
            api.start()
        for api in self.apis:
            api.wait_started()
        http = self.apis[0].http
        for rule in self.rules:
            deadline = time.monotonic() + 90
            while (answer := http.post("/v2/rules", json=rule)).status_code == 503:
                assert time.monotonic() < deadline, answer.text
                time.sleep(1)
            assert answer.status_code == 201, answer.text
        self.worker_a = self.worker(through_cut=self.kafka_cut is not None)
        self.worker_b = self.worker()
        self.router = self.start_router()
        for api in self.apis:
            receiver = Receiver()
            add_webhook(api, receiver)
            self.receivers.append(receiver)
        urls = [f"http://127.0.0.1:{api.port}" for api in self.apis]
        self.streams = [_Stream(urls), _Stream(urls[1:] + urls[:1])]
        self._probe(urls)

    def worker(self, *, through_cut: bool = False) -> subprocess.Popen[bytes]:
        """A worker; ``through_cut``: it reaches the brokers only through :class:`KafkaCut`."""
        topics = {
            "events": self.events,
            "events_option": "--shared-events",
            "rules": self.names["rules"],
            "alerts": self.alerts,
            "group": self.group,
        }
        extra = ["--routed-events", self.names["config"]]
        if through_cut:
            assert self.kafka_cut is not None
            extra += ["--bootstrap", self.kafka_cut.bootstrap]  # the last one counts
        proc = _worker(f"worker-{self.workers}", topics, self.names["state"], self.tmp, *extra)
        self.workers += 1
        self.procs.append(proc)
        return proc

    def start_router(self) -> subprocess.Popen[bytes]:
        """With the same ``--instance-id`` each time: the next one fences the one before at once."""
        cmd = [
            sys.executable, "-m", "patternstudio.runtime", "route",
            "--bootstrap", BOOTSTRAP,
            "--config-topic", self.names["config"],
            "--group", f"{self.group}-router",
            "--instance-id", "r1",
            "--transaction-timeout-ms", "10000",
            "--consumer-config", "session.timeout.ms=10000",
            "--log-level", "INFO",
        ]  # fmt: skip
        path = [str(cmp.REPO), *filter(None, [os.environ.get("PYTHONPATH")])]
        env = {**os.environ, "PYTHONPATH": os.pathsep.join(path)}
        flags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
        with (self.tmp / f"router-{self.routers}.log").open("wb") as out:
            proc = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT, env=env,
                                    cwd=cmp.REPO, creationflags=flags)  # fmt: skip
        self.routers += 1
        self.procs.append(proc)
        return proc

    def _probe(self, urls: list[str]) -> None:
        """An alert of each kind at every consumer: everything runs, and the consumers listen."""
        probes = [{"k": "s0", self.user: "u0", "type": t, "n": 0}
                  for t in ("probe", "probe-routed")]  # fmt: skip
        with Client(urls, TOKEN) as client:
            client.ingest(probes)
        deadline = time.monotonic() + 180
        while True:
            got = self.consumers(api_reads=False)
            alerts = self._topic_alerts()
            ids = {str(a["match_id"]) for a in alerts if a["rule_id"] in ("probe", "routed-probe")}
            if len(ids) == 2 and all(ids <= set(g) for g in got.got.values()):
                assert got.problems == [], got.problems
                return
            assert time.monotonic() < deadline, (got, alerts, self.logs())
            time.sleep(1)

    def _topic_alerts(self) -> list[dict[str, Any]]:
        return [json.loads(r.value) for r in _dump(self.alerts) if r.value]

    def consumers(self, api_reads: bool = True) -> Consumers:
        out = Consumers()
        for n, receiver in enumerate(self.receivers, 1):
            out.got[f"webhook-{n}"] = receiver.names()
            if receiver.refused:
                out.problems.append(f"webhook-{n} refused {receiver.refused[:3]}")
        for n, stream in enumerate(self.streams, 1):
            out.got[f"stream-{n}"] = list(stream.got)
            out.problems += stream.problems
        for n, api in enumerate(self.apis if api_reads else (), 1):
            got: list[str] = []
            for rule in self.rules:
                answer = api.http.get("/v2/alerts", params={"rule_id": rule["id"], "limit": LIMIT})
                found = answer.json()["alerts"] if answer.status_code == 200 else []
                if answer.status_code != 200 or len(found) >= LIMIT:
                    out.problems.append(f"api{n} {rule['id']}: {answer.status_code} {len(found)}")
                got += [str(a["match_id"]) for a in found]
            out.got[f"api-{n}"] = got
        return out

    def send(self, through_cuts: bool = False) -> Traffic:
        urls = [f"http://127.0.0.1:{api.port}" for api in self.apis]
        if through_cuts:
            self.answer_cuts = [AnswerCut(api.port) for api in self.apis]
            urls = [cut.url for cut in self.answer_cuts]
        self.traffic = Traffic(urls, self.user, seed=int(self.id, 16))
        return self.traffic

    def alive(self, *procs: subprocess.Popen[bytes]) -> None:
        for proc in procs:
            assert proc.poll() is None, f"a process ended: {proc.args}\n{self.logs()}"

    def logs(self) -> str:
        out = []
        for path in sorted(self.tmp.glob("*.log")):
            lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
            out.append(f"==== {path.name}\n" + "\n".join(lines[-15:]))
        return "\n".join(out)

    def close(self) -> None:
        """Each part on its own: one that fails leaves the others to be closed."""
        traffic = self.traffic
        if traffic is not None:
            traffic.stopping.set()
            traffic.join(30)
            with suppress(Exception):
                traffic.client.close()
        for stream in self.streams:
            stream.stop.set()
            with suppress(Exception):
                stream.client.close()
        for proc in self.procs:
            with suppress(Exception):
                _kill(proc)
        for api in self.apis:
            with suppress(Exception):
                api.kill()
            with suppress(Exception):
                api.http.close()
        for receiver in self.receivers:
            with suppress(Exception):
                receiver.server.shutdown()
                receiver.server.server_close()
        for cut in self.answer_cuts:
            with suppress(Exception):
                cut.close()
        if self.kafka_cut is not None:
            with suppress(Exception):
                self.kafka_cut.close()
        if LOGS:
            target = Path(LOGS) / self.id
            target.mkdir(parents=True, exist_ok=True)
            for path in self.tmp.glob("*.log"):
                shutil.copy(path, target / path.name)
        topics = [*self.names.values(), self.routed]
        there = set(self.admin.list_topics(timeout=30).topics)
        gone = [t for t in topics if t in there]
        for future in self.admin.delete_topics(gone).values() if gone else ():
            with suppress(Exception):
                future.result(timeout=60)


@pytest.fixture
def run(tmp_path: Path, request: pytest.FixtureRequest) -> Iterator[Run]:
    made = Run(tmp_path, cut_worker=request.node.name.startswith("test_network_cut"))
    try:
        made.start()
        yield made
    finally:
        made.close()


def _finish(run: Run) -> dict[str, Any]:
    """Quiet traffic, then the judge."""
    time.sleep(QUIET_S)
    assert run.traffic is not None
    run.traffic.done()
    print(f"{run.traffic.sent} events sent")
    run.alive(*[p for p in (run.worker_a, run.worker_b, run.router) if p in run.procs])
    said = Judge(run).verdict()
    assert_sound(said)
    return said


# ------------------------------------------------------------------------------------------------ tests
def test_worker_killed(run: Run) -> None:
    run.send()
    time.sleep(QUIET_S)
    for kill in range(KILLS):
        run.alive(run.worker_a, run.worker_b)
        _kill(run.worker_a)
        run.procs.remove(run.worker_a)
        time.sleep(DOWN_S)
        run.worker_a = run.worker()
        print(f"kill {kill + 1}: {run.traffic.sent if run.traffic else 0} events sent")
        time.sleep(UP_S)
    said = _finish(run)
    print(f"raw repeats {said['repeated_raw']} (alerts {said['repeated_alerts']})")


def test_worker_paused_60_s(run: Run) -> None:
    run.send()
    time.sleep(QUIET_S)
    suspend(run.worker_a)
    try:
        time.sleep(PAUSE_S)
    finally:
        suspend(run.worker_a, resume=True)
    _finish(run)


def _from_now(watcher: Any, topic: str) -> None:
    """Read ``topic`` from its end now on, without waiting for commits: what came while the test
    did not look is not the save of now."""
    meta = watcher.list_topics(topic, timeout=30).topics[topic]
    ends = {
        p: watcher.get_watermark_offsets(ck.TopicPartition(topic, p), 30, cached=False)[1]
        for p in meta.partitions
    }
    watcher.assign([ck.TopicPartition(topic, p, o) for p, o in ends.items()])


def _median(values: list[float]) -> float:
    return sorted(values)[len(values) // 2] if values else 0.0


@needs_proxy
def test_network_cut_between_save_and_commit(run: Run) -> None:
    cut = run.kafka_cut
    assert cut is not None
    watcher = _consumer("read_uncommitted", **{"fetch.wait.max.ms": 5})
    run.send()
    inside = 0
    ages: list[float] = []
    tried: set[bytes] = set()
    try:
        time.sleep(QUIET_S)
        for n in range(ROUNDS):
            deadline = time.monotonic() + ROUND_S
            _from_now(watcher, run.names["state"])
            found = None
            while found is None:
                assert time.monotonic() < deadline, f"round {n}: no snapshot\n{run.logs()}"
                message = watcher.poll(0.001)
                if message is None or message.error() is not None or not message.value():
                    continue
                snapshot = dict(message.headers() or []).get("snapshot")
                if snapshot and snapshot not in tried:
                    tried.add(snapshot)
                    found = cut.cut_at(snapshot)
            hit, age = found
            inside += hit
            ages.append(age * 1000)
            print(f"round {n + 1}: cut {age * 1000:.1f} ms after the parts, "
                  f"{'inside' if hit else 'after'} the window")  # fmt: skip
            time.sleep(CUT_S)
            cut.heal()
            run.alive(run.worker_a, run.worker_b)
    finally:
        cut.heal()
        watcher.close()
    windows = cut.windows_ms()
    print(
        f"cuts inside the window: {inside} of {ROUNDS}; from the parts to the cut: median "
        f"{_median(ages):.2f} ms; from the parts to EndTxn of {len(windows)} saves not cut: median "
        f"{_median(windows):.2f} ms, longest {max(windows, default=0):.2f} ms"
    )
    said = _finish(run)
    print(f"raw repeats {said['repeated_raw']} (alerts {said['repeated_alerts']})")
    assert inside >= MIN_INSIDE, f"only {inside} of {ROUNDS} cuts inside the window"


def test_api_cut_during_ingestion_with_sdk_retries(run: Run) -> None:
    run.send(through_cuts=True)
    time.sleep(QUIET_S)
    for _ in range(API_CUTS):
        for cut in run.answer_cuts:
            cut.start_cut()
        time.sleep(API_CUT_S)
        for cut in run.answer_cuts:
            cut.end_cut()
        time.sleep(API_UP_S)
    said = _finish(run)
    print(f"events resent and dropped: {said['repeated_events']}")
    assert said["repeated_events"] > 0, "no batch was stored twice: the cuts did not bite"


def test_router_killed(run: Run) -> None:
    run.send()
    time.sleep(QUIET_S)
    for kill in range(KILLS):
        run.alive(run.router)
        _kill(run.router)
        run.procs.remove(run.router)
        time.sleep(DOWN_S)
        run.router = run.start_router()
        print(f"router kill {kill + 1}")
        time.sleep(UP_S)
    _finish(run)

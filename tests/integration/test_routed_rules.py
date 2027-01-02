"""Routed rules end to end (R28): routers copy the events of a route into its routed topic, and a
worker started with ``--routed-events`` runs the routed rule there, and nowhere else.

Skipped unless ``PATTERNSTUDIO_KAFKA`` names a bootstrap server, like ``test_kafka_worker.py``. The
routers and the worker are real processes (``python -m patternstudio.runtime route`` and
``worker``); the test writes ``["meta"]`` and the route into a config topic of its own, as the API
does, and makes the routed topic, which the API makes otherwise. Each run names its key field
after itself, so its routed topic (``patternstudio.routed.<field>``) is its own too::

    docker compose -p ps3-t31-three -f tests/integration/docker-compose.three.yml up -d
    COMPOSE_PROJECT_NAME=ps3-t31-three python tests/integration/cluster.py
    COMPOSE_PROJECT_NAME=ps3-t31-three PATTERNSTUDIO_CLUSTER=1 \\
      PATTERNSTUDIO_KAFKA=127.0.0.1:27092,127.0.0.1:27093,127.0.0.1:27094 \\
      python -m pytest -m integration tests/integration/test_routed_rules.py

* **Routed rules through a failing router** (``test_routed_rules_through_a_failing_router``):
  orders (the events topic, keyed by sensor) and payments (a topic of their own, keyed by user), at
  200 events per second; a user pays 1 s after the order, every tenth user never. Three routed
  rules: the join of an order and its payment, the absence of a payment within 5 s, and, over the
  events topic alone, two orders of one account within 400 ms (a re-key of one source). The router
  is killed 5 times (the next one has the same ``--instance-id``, so it fences the transaction of
  the killed one at once), then stands still for 60 s. The routed topics must hold each event
  exactly once, and the alerts must be those of the engine over the SOURCE topics, merged in the
  order of their append times (topic, partition and offset after it), as if one partition held
  them all: none missing, none false, none twice, none different. The oracle reads nothing of the
  routed topics, so a copy run out of the order of the sources would show.
* **Absence on a quiet routed partition** (``test_absence_on_a_quiet_routed_partition_fires``): one
  order and nothing more; only the progress records of the router (its heartbeats) can make its
  absence due, and it must not fire before its time.
* **Latency** (``test_extra_latency_of_a_routed_rule``): from the delivery report of an event to the
  alert, for a rule on the events topic and for a routed one, at 200 events per second. Printed,
  not judged: the target (50 ms more at p99) is for the boards (Task 43). Every join must come
  whose payment was appended after its order. On a board the orders of the busiest partition (half
  of them go to one) can be appended up to 5 s after they were sent, so after their payment (600
  to 850 of 5400 on an Orange Pi 5 Plus); a routed rule runs in the order of the append times, as
  the oracle of the test before does, so those have no join.
"""

from __future__ import annotations

import json
import os
import signal
import statistics
import subprocess
import sys
import threading
import time
import uuid
from collections import Counter
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from tests.skips import skip_for

pytestmark = pytest.mark.integration

BOOTSTRAP = os.environ.get("PATTERNSTUDIO_KAFKA", "")
if not BOOTSTRAP:
    skip_for("docker", "PATTERNSTUDIO_KAFKA is not set")
import confluent_kafka as ck
from processes import suspend
from test_kafka_worker import STATE_TOPIC, _create_topics, _delete_topics, _worker

from patternstudio.api.config_records import Meta, Route, encode_key, encode_value, routed_topic
from patternstudio.engine.engine import Engine
from patternstudio.ir.models import Rule
from patternstudio.runtime.contracts import Record
from patternstudio.runtime.decode import decode_record
from patternstudio.runtime.event_dedup import EVENT_ID_HEADER
from patternstudio.runtime.serialize import match_to_dict
from patternstudio.runtime.streams import STREAM_HEADER
from scripts.compare_alerts import DumpRecord, Report, compare, dump_topic

REPO = Path(__file__).resolve().parents[2]
PREFIX = os.environ.get("PATTERNSTUDIO_ROUTED_PREFIX", "ps3-t31")
PARTITIONS = 3
RATE = 200  # events per second
KILLS = 5
DOWN_S = 2.0  # between a kill and the next router
UP_S = 8.0  # that each router runs before it is killed
PAUSE_S = 60.0
PAY_AFTER = RATE // 2  # orders: a payment comes 1 s after its order
NEVER_PAYS = 10  # every tenth user never pays
ACCOUNTS = 37  # orders of one account come every 0.37 s
WAIT_S = 300.0
APPEND_TIME = {"message.timestamp.type": "LogAppendTime"}
COMPACT = {"cleanup.policy": "compact"}
STOP: int = getattr(signal, "CTRL_BREAK_EVENT", signal.SIGTERM)


def _wait(cond: Callable[[], bool], what: str, timeout: float = WAIT_S) -> None:
    end = time.monotonic() + timeout
    while not cond():
        assert time.monotonic() < end, f"timed out waiting for {what}"
        time.sleep(0.2)


def _reader(isolation: str = "read_committed") -> Any:
    return ck.Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"{PREFIX}-reader-{uuid.uuid4().hex}",  # never joined
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": isolation,
        }
    )


class _Routed:
    """The topics of one run: an events topic shared by streams (orders are its default stream),
    payments, the config and rules topics, alerts, state, and the routed topic of the key field."""

    def __init__(self, tmp_path: Path) -> None:
        self.tmp = tmp_path
        self.id = uuid.uuid4().hex[:8]
        self.key = f"user_{self.id}"
        name = f"{PREFIX}-{self.id}"
        self.events, self.payments = f"{name}-events", f"{name}-payments"
        self.config, self.rules = f"{name}-config", f"{name}-rules"
        self.alerts, self.state = f"{name}-alerts", f"{name}-state"
        self.acct = f"acct_{self.id}"
        self.routed = routed_topic([self.key])
        self.routed_acct = routed_topic([self.acct])
        self.group, self.router_group = f"{name}-worker", f"{name}-router"
        self.made: list[str] = []
        self.procs: list[subprocess.Popen[bytes]] = []
        self.failed: list[Any] = []
        self.acked: dict[str, float] = {}  # event "n" -> monotonic time of its delivery report
        self.producer = ck.Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all", "linger.ms": 0})
        for topic, partitions, config in (
            (self.events, PARTITIONS, APPEND_TIME),
            (self.payments, PARTITIONS, APPEND_TIME),
            (self.routed, PARTITIONS, APPEND_TIME),  # as the API makes it
            (self.routed_acct, PARTITIONS, APPEND_TIME),
            (self.config, 1, COMPACT),
            (self.rules, 1, COMPACT),
            (self.alerts, PARTITIONS, {}),
            (self.state, PARTITIONS, STATE_TOPIC),
        ):
            _create_topics({topic: (partitions, config)})
            self.made.append(topic)

    def close(self) -> None:
        for proc in self.procs:
            if proc.poll() is None:
                proc.kill()
            proc.wait(30)
        _delete_topics(self.made)

    # -- what the API writes
    def meta(self) -> Meta:
        return Meta(2, ("sensor",), self.events, self.rules, "default", True, None, None, "k1")

    def routed_rule(self, rule: Rule, *more: Rule, accounts: tuple[Rule, ...] = ()) -> None:
        """``rule`` (and ``more``) in the rules topic, ``["meta"]`` and their route in the config
        topic, as the API writes them; ``accounts``: rules over the orders by account, with a route
        of their own from the events topic alone."""
        rules = (rule, *more)
        route = Route(
            tuple(sorted((self.events, self.payments))),
            (self.key,),
            self.routed,
            tuple(r.id for r in rules),
        )
        self._send(self.config, encode_key(("meta",)), encode_value(self.meta()))
        self._send(self.config, encode_key(("route", self.routed)), encode_value(route))
        if accounts:
            by_acct = Route(
                (self.events,), (self.acct,), self.routed_acct, tuple(r.id for r in accounts)
            )
            self._send(self.config, encode_key(("route", self.routed_acct)), encode_value(by_acct))
        for r in (*rules, *accounts):
            self.rule(r)

    def rule(self, rule: Rule) -> None:
        value = rule.model_dump_json(exclude_none=True).encode()
        self._send(self.rules, rule.id.encode(), value)
        self.flush()

    # -- rules
    def join(self, rule_id: str = "join") -> Rule:
        """An order, then a payment of the same user within 60 s."""
        return _rule(rule_id, _sequence(self.payments, 60_000), [self.key])

    def absence(self, rule_id: str = "unpaid", within_ms: int = 5000) -> Rule:
        """An order without a payment of the same user within ``within_ms``."""
        return _rule(rule_id, _sequence(self.payments, within_ms, "not"), [self.key])

    def twice(self, rule_id: str = "twice", within_ms: int = 400) -> Rule:
        """Two orders of one account within ``within_ms``: the events topic alone, keyed anew."""
        return _rule(rule_id, _sequence("default", within_ms), [self.acct])

    # -- processes
    def worker(self, n: int = 0, *extra: str) -> subprocess.Popen[bytes]:
        topics = {
            "events": self.events,
            "events_option": "--shared-events",
            "rules": self.rules,
            "alerts": self.alerts,
            "group": self.group,
        }
        proc = _worker(
            f"worker-{n}",
            topics,
            self.state,
            self.tmp,
            *("--events", f"{self.payments}={self.payments}"),
            *("--routed-events", self.config),
            *("--snapshot-every-events", "2000", "--snapshot-every-ms", "5000"),
            *extra,
        )
        self.procs.append(proc)
        return proc

    def router(self, n: int, instance: str = "r1") -> subprocess.Popen[bytes]:
        cmd = [
            sys.executable, "-m", "patternstudio.runtime", "route",
            "--bootstrap", BOOTSTRAP,
            "--config-topic", self.config,
            "--group", self.router_group,
            "--instance-id", instance,
            "--transaction-timeout-ms", "10000",
            "--consumer-config", "session.timeout.ms=10000",
            "--log-level", "INFO",
        ]  # fmt: skip
        path = [str(REPO), *filter(None, [os.environ.get("PYTHONPATH")])]
        env = {**os.environ, "PYTHONPATH": os.pathsep.join(path)}
        flags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
        with (self.tmp / f"router-{n}.log").open("wb") as out:
            proc = subprocess.Popen(
                cmd, stdout=out, stderr=subprocess.STDOUT, env=env, cwd=REPO, creationflags=flags
            )
        self.procs.append(proc)
        return proc

    def stop(self, proc: subprocess.Popen[bytes]) -> None:
        """A clean stop: the open transaction is committed or aborted, not left to its timeout."""
        if proc.poll() is None:
            proc.send_signal(STOP)
        proc.wait(60)

    # -- events
    def _send(self, topic: str, key: bytes, value: bytes | None, n: str = "") -> None:
        def stored(err: Any, _msg: Any) -> None:
            if err is not None:
                self.failed.append(err)
            elif n:
                self.acked[n] = time.monotonic()

        while True:
            try:
                self.producer.produce(topic, key=key, value=value, on_delivery=stored)
                break
            except BufferError:
                self.producer.poll(0.1)
        self.producer.poll(0)

    def order(self, n: int, user: str) -> None:
        event = {
            "sensor": f"s{n % 50}",
            self.key: user,
            self.acct: f"a{n % ACCOUNTS}",
            "n": f"o{n}",
        }
        self._send(self.events, event["sensor"].encode(), json.dumps(event).encode(), f"o{n}")

    def payment(self, n: int, user: str) -> None:
        event = {self.key: user, "n": f"p{n}"}
        self._send(self.payments, user.encode(), json.dumps(event).encode(), f"p{n}")

    def flush(self) -> None:
        assert self.producer.flush(60) == 0 and not self.failed, self.failed

    # -- what is stored
    def dump(self, topic: str, isolation: str = "read_committed") -> list[Any]:
        consumer = _reader(isolation)
        try:
            return list(dump_topic(consumer, topic, tp=ck.TopicPartition))
        finally:
            consumer.close()

    def found(self) -> list[dict[str, Any]]:
        return [json.loads(record.value) for record in self.dump(self.alerts)]

    def router_lag(self) -> int:
        """Records of the sources behind the committed offsets of the routers' group."""
        consumer = ck.Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": self.router_group})
        try:
            parts = [ck.TopicPartition(s, p) for s in (self.events, self.payments)
                     for p in range(PARTITIONS)]  # fmt: skip
            ends = {
                (t.topic, t.partition): consumer.get_watermark_offsets(t, 10, cached=False)[1]
                for t in parts
            }
            done = consumer.committed(parts, 10)
            return sum(ends[c.topic, c.partition] - max(c.offset, 0) for c in done)
        except ck.KafkaException:
            return -1
        finally:
            consumer.close()

    def sources(self) -> list[DumpRecord]:
        """The events of the source topics as they are stored: no time marker of the workers."""
        return [
            r
            for topic in (self.events, self.payments)
            for r in self.dump(topic, "read_uncommitted")
            if r.value
        ]

    def copies(self, routed: str, *sources: str) -> tuple[list[bytes], list[bytes]]:
        """The events of ``sources`` that ``routed`` misses, and those it holds twice, by the event
        id of each copy (``route:<topic>:<partition>:<offset>``)."""
        wanted = {
            f"route:{r.topic}:{r.partition}:{r.offset}".encode()
            for r in self.sources()
            if r.topic in sources
        }
        copies: Counter[bytes] = Counter()
        for record in self.dump(routed):
            ident = [v for k, v in record.headers if k == EVENT_ID_HEADER]
            if record.value and ident:  # not a progress record
                copies[ident[0]] += 1
        print(f"{routed}: {len(wanted)} events, {sum(copies.values())} copies")
        return sorted(wanted - set(copies)), sorted(i for i, n in copies.items() if n > 1)

    def stream(self, record: DumpRecord) -> str:
        """The stream of a source record, as the router names it in the copy."""
        if record.topic == self.payments:
            return self.payments
        named = [v for k, v in record.headers if k == STREAM_HEADER and v]
        return named[0].decode() if named else "default"

    def report(self, *rules: Rule) -> tuple[int, Report]:
        """The alerts that the worker sent against those of the ground truth (:func:`_truth`)."""
        expected = _truth(rules, self.sources(), self.stream)
        return len(expected), compare(expected, self.found(), int(WAIT_S * 1000))


def _truth(
    rules: tuple[Rule, ...], sources: list[DumpRecord], stream: Callable[[DumpRecord], str]
) -> dict[str, dict[str, Any]]:
    """``match_id -> alert`` of one engine over the events of the source topics, merged by their
    append time, then topic, partition and offset: the order in which Kafka took them, not the one
    in which a router copied them. Each event has the id of its source record, as the worker gives
    a copy, so the match ids are those of the worker. The time ends past every deadline: the test
    reads the alerts long after the last event."""
    engine = Engine()
    for rule in rules:
        engine.add_rule(rule)
    out: dict[str, dict[str, Any]] = {}

    def keep(matches: list[Any]) -> None:
        for match in matches:
            alert = match_to_dict(match)
            out[str(alert["match_id"])] = alert

    now = None
    for r in sorted(sources, key=lambda r: (r.ts_ms, r.topic, r.partition, r.offset)):
        assert r.append_time, f"{r.topic} has no append times"
        now = r.ts_ms if now is None else max(now, r.ts_ms)
        keep(engine.on_watermark(now - 1))
        event, ts_ms = decode_record(Record(r.topic, r.partition, r.offset, None, r.value, r.ts_ms))
        keep(
            engine.on_event(
                event, ts_ms, stream(r), event_id=f"{r.topic}:{r.partition}:{r.offset}", now_ms=now
            )
        )
    if now is not None:
        keep(engine.on_watermark(now + 600_000))
    return out


def _sequence(payments: str, within_ms: int, mode: str = "") -> dict[str, Any]:
    second: dict[str, Any] = {"event": {"kind": "event", "stream": payments}}
    if mode:
        second["mode"] = mode
    steps = [{"event": {"kind": "event", "stream": "default"}}, second]
    return {"kind": "sequence", "within_ms": within_ms, "steps": steps}


def _rule(rule_id: str, pattern: dict[str, Any], partition_by: list[str]) -> Rule:
    return Rule.model_validate(
        {"id": rule_id, "name": rule_id, "pattern": pattern, "partition_by": partition_by}
    )


@pytest.fixture
def run(tmp_path: Path) -> Iterator[_Routed]:
    routed = _Routed(tmp_path)
    try:
        yield routed
    finally:
        routed.close()


class _Load:
    """The order of a new user, and the payment of the user of ``PAY_AFTER`` orders before (every
    ``NEVER_PAYS``-th user never pays), at ``RATE`` events per second, in a thread, until
    :meth:`done`, which pays what is left."""

    def __init__(self, run: _Routed) -> None:
        self.run = run
        self.pairs = 0
        self._stop = threading.Event()
        self.thread = threading.Thread(target=self._write, daemon=True)
        self.thread.start()

    def _write(self) -> None:
        start = time.monotonic()
        n = 0
        while not self._stop.is_set():
            while (late := start + 2 * n / RATE - time.monotonic()) > 0:
                self.run.producer.poll(min(late, 0.002))
            self.run.order(n, f"u{n}")
            if n >= PAY_AFTER and (n - PAY_AFTER) % NEVER_PAYS:
                self.run.payment(n - PAY_AFTER, f"u{n - PAY_AFTER}")
            n += 1
            self.pairs = n
        for m in range(max(0, n - PAY_AFTER), n):
            if m % NEVER_PAYS:
                self.run.payment(m, f"u{m}")

    def done(self) -> None:
        self._stop.set()
        self.thread.join(60)
        assert not self.thread.is_alive()
        self.run.flush()


def test_routed_rules_through_a_failing_router(run: _Routed) -> None:
    rules = (run.join(), run.absence(within_ms=5000))
    twice = run.twice()
    run.routed_rule(*rules, accounts=(twice,))
    worker = run.worker()
    router = run.router(0)
    load = _Load(run)
    routers = 1
    try:
        for kill in range(KILLS):
            time.sleep(UP_S)
            assert router.poll() is None, f"router {routers - 1} ended"
            router.kill()
            router.wait(30)
            time.sleep(DOWN_S)
            router = run.router(routers)
            routers += 1
            print(f"kill {kill + 1}: {load.pairs} orders written")
        time.sleep(UP_S)
        suspend(router)
        time.sleep(PAUSE_S)
        suspend(router, resume=True)
        print(f"after the pause: {load.pairs} orders written")
        time.sleep(UP_S)
        load.done()
        _wait(lambda: run.router_lag() == 0, "the router to copy every event")
        assert router.poll() is None and worker.poll() is None
        assert run.copies(run.routed, run.events, run.payments) == ([], [])
        assert run.copies(run.routed_acct, run.events) == ([], [])
        r = Report()

        def all_there() -> bool:
            nonlocal r
            _, r = run.report(*rules, twice)
            return not r.missing

        _wait(all_there, "the alerts of the worker")
        time.sleep(10)  # nothing more comes: no absence fires late
        expected, r = run.report(*rules, twice)
        run.stop(router)
    finally:
        load._stop.set()
    by_rule = Counter(a["rule_id"] for a in run.found())
    print(
        f"{load.pairs} orders, {expected} expected alerts ({dict(by_rule)}): missing"
        f" {len(r.missing)}, false {len(r.false)}, repeated {r.repeated}, differs {len(r.differs)}"
    )
    assert set(by_rule) == {"join", "unpaid", "twice"}
    assert by_rule["unpaid"] == len(range(0, load.pairs, NEVER_PAYS))
    assert (r.missing, r.false, r.repeated) == ([], [], 0)
    assert r.differs == []
    assert worker.poll() is None


def test_absence_on_a_quiet_routed_partition_fires(run: _Routed) -> None:
    rule = run.absence(within_ms=5000)
    run.routed_rule(rule)
    run.worker()
    run.router(0)
    run.order(0, "quiet")
    run.flush()
    sent = time.monotonic()
    _wait(lambda: any(a["rule_id"] == rule.id for a in run.found()), "the absence", 60)
    took = time.monotonic() - sent
    print(f"the absence alerted {took:.1f} s after its order")
    [alert] = run.found()
    assert alert["partition_key"] == ["quiet"]
    assert took >= 5.0, "the absence fired before its time"


def _joins_due(run: _Routed, pairs: int) -> tuple[int, int]:
    """The joins of the load that must come, and the payments appended before their orders: in
    the order of the append times (then topic: the events topic comes first) those have none."""
    orders: dict[str, int] = {}
    payments: dict[str, int] = {}
    for record in run.sources():
        event = json.loads(record.value)
        (orders if record.topic == run.events else payments)[event["n"][1:]] = record.ts_ms
    paying = [str(m) for m in range(pairs) if m % NEVER_PAYS]
    first = sum(1 for m in paying if payments[m] < orders[m])
    return len(paying) - first, first


def _cut(values: list[float], q: int) -> float:
    return statistics.quantiles(values, n=100)[q - 1]


def test_extra_latency_of_a_routed_rule(run: _Routed) -> None:
    """From the delivery report of the event that completes a match to the moment a reader of
    the alerts gets the alert: ``direct`` is a rule of the events topic (every order), ``routed``
    the join (every payment after its order)."""
    direct = _rule("direct", {"kind": "event", "stream": "default"}, ["sensor"])
    joined = run.join()
    run.rule(direct)
    run.routed_rule(joined)
    run.worker()
    run.router(0)
    reader = _reader()
    reader.assign([ck.TopicPartition(run.alerts, p, 0) for p in range(PARTITIONS)])
    took: dict[str, list[float]] = {"direct": [], "join": []}
    count = RATE * 60 // 2
    try:
        run.order(-1, "warm")
        run.flush()  # appended before its payment, which a busy broker of the orders may not do
        run.payment(-1, "warm")
        run.flush()
        seen: set[str] = set()

        def read(until: Callable[[], bool], timeout: float) -> None:
            end = time.monotonic() + timeout
            while not until():
                assert time.monotonic() < end, (
                    f"{len(seen)} seen; {len(took['direct'])} of {count} direct"
                )
                msg = reader.poll(0.05)
                if msg is None or msg.error() is not None:
                    continue
                now = time.monotonic()
                alert = json.loads(msg.value())
                if alert["match_id"] in seen:
                    continue
                seen.add(alert["match_id"])
                bound = [e["n"] for found in alert["events"].values() for e in found]
                n = max(bound)  # the payment of a join ("p" > "o"), the order of a direct one
                if n in ("o-1", "p-1"):
                    continue
                while n not in run.acked:  # the delivery report can come after the alert
                    run.producer.poll(0.001)
                took[alert["rule_id"]].append((now - run.acked[n]) * 1000)

        read(lambda: len(seen) >= 2, 120)  # the warm-up: both rules run
        load = _Load(run)
        read(lambda: load.pairs >= count, 90)
        load.done()
        read(lambda: len(took["direct"]) >= count, 120)
        paid, first = _joins_due(run, load.pairs)
        read(lambda: len(took["join"]) >= paid, 120)  # every join: the order is the sources'
    finally:
        reader.close()
    assert len(took["join"]) == paid, f"{len(took['join'])} of {paid} joins"
    report = {name: (_cut(ms, 50), _cut(ms, 99), max(ms)) for name, ms in took.items()}
    extra = report["join"][1] - report["direct"][1]
    print(
        f"latency at {RATE} events/s, {count} of each: direct p50 {report['direct'][0]:.1f} ms,"
        f" p99 {report['direct'][1]:.1f} ms, max {report['direct'][2]:.1f} ms; routed p50"
        f" {report['join'][0]:.1f} ms, p99 {report['join'][1]:.1f} ms, max"
        f" {report['join'][2]:.1f} ms; extra p99 {extra:.1f} ms; {len(took['join'])} joins"
        f" ({first} payments appended before their orders, without a join)"
    )

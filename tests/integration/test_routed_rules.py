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

* **Join over two topics with another key** (``test_join_over_two_topics_with_other_keys``): orders
  (the events topic, keyed by sensor) and payments (a topic of their own, keyed by user) of one
  user, at 200 events per second; the router is killed 5 times (the next one has the same
  ``--instance-id``, so it fences the transaction of the killed one at once), then stands still for
  60 s. The routed topic must hold each event exactly once, and the alerts must be those of
  ``scripts/compare_alerts.py`` over the routed topic: none missing, none false, none twice.
* **Absence on a quiet routed partition** (``test_absence_on_a_quiet_routed_partition_fires``): one
  order and nothing more; only the worker's time markers in the routed partition can make its
  absence due.
* **Latency** (``test_extra_latency_of_a_routed_rule``): from the delivery report of an event to the
  alert, for a rule on the events topic and for a routed one, at 200 events per second. Printed,
  not judged: the target (50 ms more at p99) is for the boards (Task 43).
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

pytestmark = pytest.mark.integration

BOOTSTRAP = os.environ.get("PATTERNSTUDIO_KAFKA", "")
if not BOOTSTRAP:
    pytest.skip("PATTERNSTUDIO_KAFKA is not set", allow_module_level=True)
ck: Any = pytest.importorskip("confluent_kafka")

from processes import suspend
from test_kafka_worker import STATE_TOPIC, _create_topics, _delete_topics, _worker

from patternstudio.api.config_records import Meta, Route, encode_key, encode_value, routed_topic
from patternstudio.ir.models import Rule
from patternstudio.runtime.event_dedup import EVENT_ID_HEADER
from scripts.compare_alerts import Report, RuleChange, compare, dump_topic, replay

REPO = Path(__file__).resolve().parents[2]
PREFIX = os.environ.get("PATTERNSTUDIO_ROUTED_PREFIX", "ps3-t31")
PARTITIONS = 3
RATE = 200  # events per second
KILLS = 5
DOWN_S = 2.0  # between a kill and the next router
UP_S = 8.0  # that each router runs before it is killed
PAUSE_S = 60.0
PAY_AFTER = RATE // 2  # orders: a payment comes 1 s after its order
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
        self.routed = routed_topic([self.key])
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

    def routed_rule(self, rule: Rule, *more: Rule) -> None:
        """``rule`` (and ``more``) in the rules topic, ``["meta"]`` and their route in the config
        topic, as the API writes them."""
        rules = (rule, *more)
        route = Route(
            tuple(sorted((self.events, self.payments))),
            (self.key,),
            self.routed,
            tuple(r.id for r in rules),
        )
        self._send(self.config, encode_key(("meta",)), encode_value(self.meta()))
        self._send(self.config, encode_key(("route", self.routed)), encode_value(route))
        for r in rules:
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
        event = {"sensor": f"s{n % 50}", self.key: user, "n": f"o{n}"}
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

    def copies(self) -> tuple[list[bytes], list[bytes]]:
        """The events of the sources that the routed topic misses, and those it holds twice, by
        the event id of each copy (``route:<topic>:<partition>:<offset>``)."""
        sources = {
            f"route:{r.topic}:{r.partition}:{r.offset}".encode()
            for topic in (self.events, self.payments)
            for r in self.dump(topic, "read_uncommitted")
            if r.value  # not a time marker of the worker, which is not copied
        }
        copies: Counter[bytes] = Counter()
        for record in self.dump(self.routed):
            ident = [v for k, v in record.headers if k == EVENT_ID_HEADER]
            if record.value and ident:  # not a time marker
                copies[ident[0]] += 1
        print(f"{len(sources)} events, {sum(copies.values())} copies")
        return sorted(sources - set(copies)), sorted(i for i, n in copies.items() if n > 1)

    def report(self, *rules: Rule) -> tuple[int, Report]:
        """Alerts expected from the routed topic as it is stored, and what the worker sent."""
        expected = replay([RuleChange(r.id, r) for r in rules], self.dump(self.routed))
        return len(expected), compare(expected, self.found(), int(WAIT_S * 1000))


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
    """The order of a new user, and the payment of the user of ``PAY_AFTER`` orders before, at
    ``RATE`` events per second, in a thread, until :meth:`done`, which pays what is left. A router
    keeps the order of each source, not that of two sources: an order and its payment written at
    once may be copied the other way round, and then they are no match."""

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
            if n >= PAY_AFTER:
                self.run.payment(n - PAY_AFTER, f"u{n - PAY_AFTER}")
            n += 1
            self.pairs = n
        for m in range(max(0, n - PAY_AFTER), n):
            self.run.payment(m, f"u{m}")

    def done(self) -> None:
        self._stop.set()
        self.thread.join(60)
        assert not self.thread.is_alive()
        self.run.flush()


def test_join_over_two_topics_with_other_keys(run: _Routed) -> None:
    rule = run.join()
    run.routed_rule(rule)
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
            print(f"kill {kill + 1}: {load.pairs} pairs written")
        time.sleep(UP_S)
        suspend(router)
        time.sleep(PAUSE_S)
        suspend(router, resume=True)
        print(f"after the pause: {load.pairs} pairs written")
        time.sleep(UP_S)
        load.done()
        _wait(lambda: run.router_lag() == 0, "the router to copy every event")
        assert router.poll() is None and worker.poll() is None
        run.stop(router)
        missing, doubled = run.copies()
        assert (missing, doubled) == ([], [])
        expected, r = run.report(rule)
        assert expected >= load.pairs // 2, (expected, load.pairs)

        def all_there() -> bool:
            nonlocal r
            _, r = run.report(rule)
            return not r.missing

        _wait(all_there, "the alerts of the worker")
        time.sleep(5)  # nothing more comes
        _, r = run.report(rule)
    finally:
        load._stop.set()
    print(
        f"{load.pairs} pairs, {expected} expected alerts: missing {len(r.missing)}, false"
        f" {len(r.false)}, repeated {r.repeated}, differs {len(r.differs)}"
    )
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
    print(f"the absence alerted {time.monotonic() - sent:.1f} s after its order")
    [alert] = run.found()
    assert alert["partition_key"] == ["quiet"]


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
        run.flush()
        time.sleep(
            5
        )  # copied before its payment: a router starting up may copy a later payment first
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
        # a payment copied before its order makes no match: wait until no alert comes for 5 s
        quiet_from = [time.monotonic(), len(seen)]

        def quiet() -> bool:
            if len(seen) != quiet_from[1]:
                quiet_from[:] = [time.monotonic(), len(seen)]
            return time.monotonic() - quiet_from[0] > 5

        read(quiet, 120)
    finally:
        reader.close()
    assert len(took["join"]) >= count * 9 // 10, f"{len(took['join'])} of {count} joins"
    report = {name: (_cut(ms, 50), _cut(ms, 99), max(ms)) for name, ms in took.items()}
    extra = report["join"][1] - report["direct"][1]
    print(
        f"latency at {RATE} events/s, {count} of each: direct p50 {report['direct'][0]:.1f} ms,"
        f" p99 {report['direct'][1]:.1f} ms, max {report['direct'][2]:.1f} ms; routed p50"
        f" {report['join'][0]:.1f} ms, p99 {report['join'][1]:.1f} ms, max"
        f" {report['join'][2]:.1f} ms; extra p99 {extra:.1f} ms; {len(took['join'])} joins"
    )

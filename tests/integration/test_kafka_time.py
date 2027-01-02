"""End-to-end: time, restarts and refused input over a real broker.

Skipped unless ``PATTERNSTUDIO_KAFKA`` names a bootstrap server and ``confluent_kafka`` is
installed, like ``test_kafka_worker.py``::

    docker compose -f tests/integration/docker-compose.three.yml up -d
    PATTERNSTUDIO_KAFKA=127.0.0.1:27092,127.0.0.1:27093,127.0.0.1:27094 python -m pytest -m integration tests/integration

Every test has its own topics, group and state, and real worker processes that are killed (no clean
stop, no last checkpoint) once the group has committed what they read. The state is in a Kafka
topic, so the workers share nothing but the broker; the tests in which a partition moves also run
with a shared directory.
"""

from __future__ import annotations

import json
import os
import subprocess
import time
import urllib.request
import uuid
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
from ports import free_port
from test_kafka_worker import STATE_TOPIC, _create_topics, _delete_topics, _worker

from patternstudio.runtime.kafka_probe import KafkaProbe, ask_broker

DEADLINE_S = 60.0
T0 = 1_700_000_000_000
# a log cleaner that has work to do as soon as a segment is closed
COMPACT_NOW = {
    "cleanup.policy": "compact",
    "segment.ms": "100",
    "min.cleanable.dirty.ratio": "0.01",
    "delete.retention.ms": "100",
}


def _event(t: str, **extra: Any) -> dict[str, Any]:
    where = {"kind": "cmp", "field": "t", "op": "==", "value": t}
    return {"kind": "event", "where": where, **extra}


def _rule(rule_id: str, pattern: dict[str, Any]) -> dict[str, Any]:
    return {
        "ir_version": 3,
        "id": rule_id,
        "name": rule_id,
        "partition_by": ["o"],
        "pattern": pattern,
    }


def _pair(within_ms: int, mode: str = "strict", **second: Any) -> dict[str, Any]:
    """``A`` then ``B``, or ``A`` without ``B`` (``mode="not"``)."""
    steps = [{"event": _event("A")}, {"event": _event("B", **second)}]
    if mode == "not":
        steps[1]["mode"] = "not"
    return {"kind": "sequence", "within_ms": within_ms, "steps": steps}


def unsent(alert: dict[str, Any]) -> dict[str, Any]:
    """An alert without the time at which it was sent, which differs between copies."""
    return {name: value for name, value in alert.items() if name != "emitted_at_ms"}


def _wait(cond: Callable[[], bool], what: str, timeout: float = DEADLINE_S) -> None:
    end = time.monotonic() + timeout
    while not cond():
        assert time.monotonic() < end, f"timed out waiting for {what}"
        time.sleep(0.1)


class _Run:
    """The topics, the producer and the workers of one test."""

    def __init__(self, tmp_path: Path, in_topic: bool = True) -> None:
        self.tmp = tmp_path
        self.in_topic = in_topic
        self.id = uuid.uuid4().hex[:8]
        self.made: list[str] = []
        self.procs: list[subprocess.Popen[bytes]] = []
        self.ports: dict[int, int] = {}
        self.failed: list[Any] = []
        self.p = ck.Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all"})
        self.sent = 0
        self.topics = self.deployment("main")

    def topic(self, name: str, partitions: int = 1, **config: str) -> str:
        full = f"ps-time-{name}-{self.id}"
        try:
            _create_topics({full: (partitions, config)})
        except BaseException:  # in a constructor nobody else can remove those made before
            _delete_topics(self.made)
            self.made.clear()
            raise
        self.made.append(full)
        return full

    def deployment(self, name: str, **shared: str) -> dict[str, str]:
        """Topics, group and state of one group of workers; ``shared`` topics are reused."""
        return {
            "events": shared.get("events") or self.topic(f"events-{name}"),
            "rules": shared.get("rules") or self.topic(f"rules-{name}", **COMPACT_NOW),
            "alerts": self.topic(f"alerts-{name}"),
            "group": f"ps-time-{name}-{self.id}",
            "state": self.topic(f"state-{name}", 3, **STATE_TOPIC) if self.in_topic else "",
        }

    def close(self) -> None:
        for proc in self.procs:
            self.kill(proc)
        _delete_topics(self.made)

    # -- workers
    def start(self, topics: dict[str, str] | None = None, *extra: str) -> subprocess.Popen[bytes]:
        topics = topics or self.topics
        port = free_port()
        args = (
            *("--snapshot-every-events", "1"),
            *("--metrics-host", "127.0.0.1", "--metrics-port", str(port)),
            *("--metrics-interval-ms", "200"),
            *extra,
        )
        name = f"w{len(self.procs)}"
        proc = _worker(name, topics, topics["state"] or self.tmp / "state", self.tmp, *args)
        self.procs.append(proc)
        self.ports[proc.pid] = port
        self.logs = self.tmp / f"{name}.log"
        return proc

    def kill(self, proc: subprocess.Popen[bytes]) -> None:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=30)

    def metrics(self, proc: subprocess.Popen[bytes]) -> dict[str, float]:
        """The unlabelled metrics of a worker; ``{}`` while it starts."""
        assert proc.poll() is None, "the worker died"
        url = f"http://127.0.0.1:{self.ports[proc.pid]}/metrics"
        try:
            with urllib.request.urlopen(url, timeout=5) as r:
                lines = r.read().decode().splitlines()
        except OSError:
            return {}
        pairs = (line.rsplit(" ", 1) for line in lines if line and line[0] != "#")
        return {k.removeprefix("patternstudio_"): float(v) for k, v in pairs if "{" not in k}

    def wait_metric(self, proc: subprocess.Popen[bytes], name: str, value: float) -> None:
        def reached() -> bool:
            found = self.metrics(proc)
            return found.get(name, found.get(f"{name}_total", -1)) >= value

        _wait(reached, f"{name} >= {value}")

    def wait_saved(self, topics: dict[str, str] | None = None) -> None:
        """Until the group committed the whole events topic (a commit follows the snapshot)."""
        topics = topics or self.topics
        c = ck.Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": topics["group"]})
        try:
            part = ck.TopicPartition(topics["events"], 0)
            _, end = c.get_watermark_offsets(part, timeout=10)
            _wait(lambda: c.committed([part], timeout=10)[0].offset >= end, "the snapshot")
        finally:
            c.close()

    # -- records
    def send(self, topic: str, key: str, value: bytes | None, ts_ms: int | None = None) -> None:
        extra = {} if ts_ms is None else {"timestamp": ts_ms}
        self.p.produce(
            topic,
            key=key,
            value=value,
            on_delivery=lambda err, _: self.failed.append(err) if err else None,
            **extra,
        )

    def flush(self) -> None:
        assert self.p.flush(30) == 0 and not self.failed, self.failed

    def rule(self, rule: dict[str, Any], topics: dict[str, str] | None = None) -> None:
        self.send((topics or self.topics)["rules"], rule["id"], json.dumps(rule).encode())
        self.flush()

    def event(self, t: str, order: int, *, record_ts: int | None = None, **extra: Any) -> None:
        value = json.dumps({"t": t, "o": order, **extra}).encode()
        self.send(self.topics["events"], "k", value, record_ts)

    def read(self, topic: str) -> list[tuple[str, bytes | None]]:
        """Every message now in ``topic`` (one partition)."""
        c = ck.Consumer(
            {
                "bootstrap.servers": BOOTSTRAP,
                "group.id": uuid.uuid4().hex,
                "enable.partition.eof": True,
            }
        )
        try:
            c.assign([ck.TopicPartition(topic, 0, 0)])
            out: list[tuple[str, bytes | None]] = []
            end = time.monotonic() + 30
            while True:
                assert time.monotonic() < end, f"{topic} could not be read"
                msg = c.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == ck.KafkaError._PARTITION_EOF:
                        return out
                    continue
                out.append((msg.key().decode(), msg.value()))
        finally:
            c.close()

    def every_alert(self, topics: dict[str, str] | None = None) -> list[dict[str, Any]]:
        """Every alert of the alerts topic, repeated ones too, in the order they were written."""
        out = []
        for key, value in self.read((topics or self.topics)["alerts"]):
            assert value is not None
            alert = json.loads(value)
            assert alert["match_id"] == key and alert["emitted_at_ms"] > 0
            out.append(alert)
        return out

    def alerts(self, topics: dict[str, str] | None = None) -> dict[str, dict[str, Any]]:
        """``match_id -> alert``, as it was sent first; a repeated alert must say the same, but for
        when it was sent (``emitted_at_ms``)."""
        out: dict[str, dict[str, Any]] = {}
        for alert in self.every_alert(topics):
            first = out.setdefault(alert["match_id"], alert)
            assert unsent(first) == unsent(alert)
        return out

    def orders(self, rule_id: str) -> list[int]:
        """The orders (``partition_by``) a rule alerted for."""
        found = (a for a in self.alerts().values() if a["rule_id"] == rule_id)
        return sorted(a["partition_key"][0] for a in found)


@pytest.fixture
def run(tmp_path: Path, request: pytest.FixtureRequest) -> Iterator[_Run]:
    r = _Run(tmp_path, getattr(request, "param", "topic") == "topic")
    try:
        yield r
    finally:
        r.close()


both_stores = pytest.mark.parametrize("run", ["topic", "directory"], indirect=True)


@both_stores
def test_a_killed_worker_neither_invents_nor_loses_alerts(run: _Run) -> None:
    """``B`` arrives while no worker runs, behind other events, and is read one poll at a time
    after ``within_ms`` has long passed."""
    within = 8000
    run.rule(_rule("absent", _pair(within, "not")))
    run.rule(_rule("paired", _pair(within)))
    worker = run.start()
    for order in range(5):
        run.event("A", order)
    run.flush()
    run.wait_saved()
    run.kill(worker)
    assert run.alerts() == {}
    down = time.monotonic()
    for order in range(100, 120):
        run.event("X", order)
    for order in range(3):
        run.event("B", order)
    run.flush()
    _wait(lambda: time.monotonic() > down + within / 1000 + 2, "the end of within_ms")
    run.start(None, "--poll-max", "1")
    _wait(lambda: run.orders("absent") == [3, 4], "the two real absences")
    assert run.orders("paired") == [0, 1, 2]
    time.sleep(2)  # nothing unexpected arrives late
    assert run.orders("absent") == [3, 4]


def test_a_producer_whose_clock_is_behind_causes_no_false_absence(run: _Run) -> None:
    """CreateTime 9 s behind, more than ``within_ms``: only the order without ``B`` alerts."""
    run.rule(_rule("absent", _pair(5000, "not")))
    run.rule(_rule("paired", _pair(5000)))
    worker = run.start()
    run.wait_metric(worker, "partitions_owned", 1)

    def send(t: str, order: int) -> None:
        run.event(t, order, record_ts=int(time.time() * 1000) - 9000)
        run.flush()

    sent = {}
    for order in range(6):
        send("A", order)
        sent[order] = int(time.time() * 1000)
        run.wait_metric(worker, "records", 2 * order + 1)
        send("B" if order < 5 else "X", order)
    _wait(lambda: run.orders("absent") != [], "the real absence")
    time.sleep(2)
    assert run.orders("absent") == [5]
    assert run.orders("paired") == [0, 1, 2, 3, 4]
    [alert] = [a for a in run.alerts().values() if a["rule_id"] == "absent"]
    assert 4900 <= alert["ts_ms"] - sent[5] <= 5000 + 10_000


def test_event_time_alerts_do_not_depend_on_a_restart(run: _Run) -> None:
    """Two groups read one topic, one of them is killed half way: the same alerts, same times."""
    args = ("--event-time", "--max-out-of-orderness-ms", "2000")
    steady = run.topics
    killed = run.deployment("killed", events=steady["events"], rules=steady["rules"])
    run.rule(_rule("absent", _pair(10_000, "not")))
    run.rule(_rule("paired", _pair(10_000)))
    run.start(steady, *args)
    victim = run.start(killed, *args)

    def send(*events: tuple[str, int, int]) -> None:
        for t, order, at in events:
            run.event(t, order, timestamp=T0 + at)
        run.flush()

    # order 3: B is out of order but within the bound; orders 4 and 5 stay open over the kill
    send(("A", 1, 0), ("B", 1, 3000), ("A", 2, 4000), ("A", 3, 6000), ("X", 0, 9000))
    send(("B", 3, 7500), ("A", 4, 10_000), ("A", 5, 11_000))
    run.wait_saved(steady)
    run.wait_saved(killed)
    run.kill(victim)
    # order 4 is paid in time, order 5 is not; the B of order 2 is older than the watermark
    send(("B", 4, 15_000), ("X", 0, 17_500), ("B", 2, 13_000), ("X", 0, 40_000))
    restarted = run.start(killed, *args)
    run.wait_saved(steady)
    run.wait_saved(killed)
    run.wait_metric(restarted, "snapshots_restored", 1)

    def summary(topics: dict[str, str]) -> set[tuple[str, int, int]]:
        found = run.alerts(topics).values()
        return {(a["rule_id"], a["partition_key"][0], a["ts_ms"] - T0) for a in found}

    assert summary(steady) == {
        ("paired", 1, 3000),
        ("absent", 2, 14_000),
        ("paired", 3, 7500),
        ("paired", 4, 15_000),
        ("absent", 5, 21_000),
    }

    def sent(topics: dict[str, str]) -> dict[str, dict[str, Any]]:
        return {match_id: unsent(a) for match_id, a in run.alerts(topics).items()}

    assert sent(killed) == sent(steady)


def test_a_rule_over_two_topics_is_refused_when_it_arrives(run: _Run) -> None:
    other = run.topic("other")
    run.rule(_rule("split", _pair(5000, stream="other")))
    run.rule(_rule("good", _event("A")))
    worker = run.start(None, "--events", f"{other}=other")
    run.wait_metric(worker, "rule_rejected", 1)
    run.event("A", 1)
    run.send(other, "k", b'{"t": "B", "o": 1}')
    run.flush()
    _wait(lambda: run.orders("good") == [1], "the alert of the good rule")
    found = run.metrics(worker)
    assert found["rules_rejected"] == 1 and found["rules"] == 1
    assert run.orders("split") == []
    log = run.logs.read_text(encoding="utf-8", errors="replace")
    assert "rule update 'split' rejected: the rule needs the events of topics" in log


def test_rules_survive_the_compaction_of_their_topic(run: _Run) -> None:
    """A rule deleted while no worker runs stays deleted although compaction dropped even its
    tombstone; the last of many versions of another rule is the one that runs."""
    rules = run.topics["rules"]
    run.rule(_rule("a", _event("A")))
    run.rule(_rule("gone", _event("A")))
    worker = run.start()
    run.event("A", 1)
    run.flush()
    _wait(lambda: run.orders("a") == run.orders("gone") == [1], "the first alerts")
    run.wait_saved()
    run.kill(worker)

    run.send(rules, "gone", None)
    published = 3

    def compacted() -> bool:
        nonlocal published
        run.rule(_rule("a", _event(f"old{published}")))  # also closes the previous segment
        published += 1
        left = run.read(rules)
        time.sleep(0.4)
        return all(key != "gone" for key, _ in left) and len(left) < published

    _wait(compacted, "the log cleaner", timeout=120)
    run.rule(_rule("a", _event("Z")))
    worker = run.start()
    run.wait_metric(worker, "rules_reconciled", 1)
    run.event("A", 2)
    run.event("Z", 3)
    run.flush()
    _wait(lambda: run.orders("a") == [1, 3], "the alert of the last version")
    assert run.orders("gone") == [1]
    run.rule(_rule("a", _event("Y")))  # and updates still arrive
    run.wait_metric(worker, "rule_updates", run.metrics(worker)["rule_updates_total"] + 1)
    run.event("Z", 4)
    run.event("Y", 5)
    run.flush()
    _wait(lambda: run.orders("a") == [1, 3, 5], "the alert of the new version")


@pytest.mark.parametrize("running", [True, False])
def test_a_recreated_rules_topic_stops_the_worker(run: _Run, running: bool) -> None:
    """The versions of rules are offsets, which start again at 0: the worker would go on with the
    rule that is gone, and ignore changes of the other one."""
    rules = run.topics["rules"]
    for rule in ("gone", "stay", "stay"):
        run.rule(_rule(rule, _event("A")))
    worker = run.start()
    run.event("A", 1)
    run.flush()
    _wait(lambda: run.orders("gone") == run.orders("stay") == [1], "the first alerts")
    run.wait_saved()
    if not running:
        run.kill(worker)
    _delete_topics([rules])
    time.sleep(2)
    _create_topics({rules: (1, COMPACT_NOW)})
    run.rule(_rule("stay", _event("A")))
    if not running:
        worker = run.start()
    assert worker.wait(timeout=90) == 1
    log = run.logs.read_text(encoding="utf-8", errors="replace")
    assert "deleted and created again" in log and "clear the state" in log
    assert run.orders("gone") == [1]


def test_the_probe_reads_ends_and_topic_ids(run: _Run) -> None:
    rules = run.topics["rules"]
    look = KafkaProbe(BOOTSTRAP, ask_broker({}, rules, 5.0)).look
    run.rule(_rule("a", _event("A")))
    first = look([(rules, 0)])
    run.rule(_rule("a", _event("B")))
    second = look([(rules, 0)])
    assert first.conclusive and second.conclusive and not second.problems
    assert (first.ends[rules, 0], second.ends[rules, 0]) == (1, 2)
    assert first.topic_id is not None and first.topic_id == second.topic_id
    assert look([(run.topics["events"], 0)]).ends == {(run.topics["events"], 0): 0}


def test_an_event_from_the_far_future_is_set_aside(run: _Run) -> None:
    """It must not push the event-time watermark ahead of every other producer."""
    run.rule(_rule("paired", _pair(10_000)))
    worker = run.start(None, "--event-time")
    now = int(time.time() * 1000)
    run.event("A", 1, timestamp=now)
    run.event("B", 1, timestamp=now + 2 * 3_600_000)
    run.event("B", 1, timestamp=now + 1000)
    run.flush()
    _wait(lambda: run.orders("paired") == [1], "the alert")
    [alert] = run.alerts().values()
    assert alert["ts_ms"] == now + 1000
    run.wait_metric(worker, "records", 3)
    found = run.metrics(worker)
    assert found["future_timestamps_total"] == found["dead_lettered_total"] == 1
    assert found["engine_late_dropped"] == 0
    assert "ms ahead of the clock" in run.logs.read_text(encoding="utf-8", errors="replace")


@both_stores
def test_a_worker_evicted_while_it_stood_still_does_not_alert(
    run: _Run, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The worker of this process blocks for longer than ``max.poll.interval.ms`` and ``within_ms``.
    Another one takes the partition over, reads the cancelling events and reports the real absence."""
    from patternstudio.runtime import (
        FileSnapshotStore,
        SystemClock,
        Worker,
        WorkerConfig,
        tier_guard,
    )
    from patternstudio.runtime.kafka import KafkaRuleFeed, KafkaSink, KafkaSource
    from patternstudio.runtime.kafka_state import KafkaSnapshotStore

    # the client id of a worker of this version, as the command line gives it: without it the member of this
    # process shows "rdkafka", and the other worker would refuse the group as one of a release before 3.0
    monkeypatch.setattr(tier_guard, "_tier", tier_guard.WORKER)

    within = 10_000
    run.rule(_rule("absent", _pair(within, "not")))
    own_alerts = run.topic("alerts-frozen")
    limits = {
        "session.timeout.ms": 6000,
        "heartbeat.interval.ms": 1000,
        "max.poll.interval.ms": 6000,
    }
    source = KafkaSource(BOOTSTRAP, run.topics["group"], [run.topics["events"]], config=limits)
    sink = KafkaSink(BOOTSTRAP, own_alerts)
    store: Any = FileSnapshotStore(run.tmp / "state")
    if run.in_topic:
        store = KafkaSnapshotStore(BOOTSTRAP, run.topics["state"], run.topics["group"])
        store.attach(source)
    frozen = Worker(
        source,
        KafkaRuleFeed(BOOTSTRAP, run.topics["rules"]),
        sink,
        store,
        SystemClock(),
        WorkerConfig(topics={run.topics["events"]: "default"}, snapshot_every_events=1),
    )
    try:
        for order in range(5):
            run.event("A", order)
        run.flush()
        _wait(lambda: frozen.step() >= 0 and frozen.metrics["events"] == 5, "the first events")
        frozen.step()
        poll = source.poll

        def blocking(max_records: int = 500) -> Any:
            """Returns what it read, but only after another worker did the work."""
            records = poll(max_records)
            source.poll = poll  # type: ignore[method-assign]
            blocked = time.monotonic()
            other = run.start()
            run.wait_metric(other, "partitions_owned", 1)
            for order in range(4):
                run.event("B", order)
            run.flush()
            run.wait_metric(other, "events", 4)
            _wait(lambda: run.orders("absent") == [4], "the real absence")
            _wait(lambda: time.monotonic() - blocked > 2 * within / 1000, "the freeze")
            return records

        source.poll = blocking  # type: ignore[method-assign]
        end = time.monotonic() + 5
        while time.monotonic() < end:  # it learns of the loss and joins again
            frozen.step()
        assert frozen.metrics["stalls"] >= 1
        assert sink.flush() is None and run.alerts({**run.topics, "alerts": own_alerts}) == {}
    finally:
        source.close()
    assert run.orders("absent") == [4]


MARKER_INTERVAL_MS = 1000  # ``markers.MIN_INTERVAL_S``: at most one marker a second per partition


def test_close_on_a_quiet_partition_fires_within_marker_latency(run: _Run) -> None:
    """No record follows the events of a tumbling window that alerts at its close (R8): a time
    marker of the worker closes it, about as soon as its end has passed."""
    size = 5000
    events = run.topic("events-close", **{"message.timestamp.type": "LogAppendTime"})
    run.topics = run.deployment("close", events=events)
    pattern = {
        "kind": "window",
        "window": {"type": "tumbling", "size_ms": size},
        "field": "v",
        "agg": "count",
        "op": ">=",
        "value": 2,
    }
    run.rule(_rule("closing", pattern))
    worker = run.start()
    run.wait_metric(worker, "partitions_owned", 1)
    run.event("X", 0)  # the partition is in broker time before the window
    run.flush()
    run.wait_metric(worker, "records", 1)
    _wait(lambda: 500 <= time.time() * 1000 % size <= 1500, "the start of a window")
    for _ in range(3):
        run.event("A", 1, v=1)
    run.flush()
    sent = int(time.time() * 1000)
    _wait(lambda: run.orders("closing") == [1], "the close", timeout=30)
    [alert] = run.alerts().values()
    end_wall = alert["ts_ms"]  # the end of the window, by the clock of the broker
    alert_at = alert["emitted_at_ms"]
    assert end_wall % size == 0 and sent < end_wall <= sent + size, alert
    assert alert["details"] == {"agg": "count", "value": 3.0, "count": 3}
    assert alert_at - end_wall <= MARKER_INTERVAL_MS + 2000, alert
    assert run.metrics(worker)["time_markers_written_total"] >= 1
    time.sleep(2)  # the window alerts once
    assert len(run.every_alert()) == 1

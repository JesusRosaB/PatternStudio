"""Broker time under faults: the alerts are those of a replay of the stored events topic.

Each test lets real worker processes read an events topic with ``LogAppendTime`` while something
goes wrong, waits until the group has read the whole topic, and then compares every alert with a
run of the engine library over the topic as it is stored (``scripts/compare_alerts.py``): nothing
may be missing, and nothing false. Repeated alerts are allowed where a worker may send twice.

Skipped unless ``PATTERNSTUDIO_KAFKA`` names a bootstrap server, like ``test_kafka_time.py``; the
tests that cut a broker off need the three brokers of ``docker-compose.three.yml`` and
``PATTERNSTUDIO_CLUSTER=1``. A paused worker is a suspended process, not a paused container: the
workers of these tests run on this machine.
"""

from __future__ import annotations

import json
import os
import subprocess
import time
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

pytestmark = pytest.mark.integration

BOOTSTRAP = os.environ.get("PATTERNSTUDIO_KAFKA", "")
if not BOOTSTRAP:
    pytest.skip("PATTERNSTUDIO_KAFKA is not set", allow_module_level=True)
ck: Any = pytest.importorskip("confluent_kafka")
admin_mod: Any = pytest.importorskip("confluent_kafka.admin")

from processes import suspend
from test_kafka_time import _pair, _rule, _Run, _wait

from patternstudio.ir.models import Rule
from patternstudio.runtime import FileSnapshotStore
from scripts.compare_alerts import (
    DumpRecord,
    RuleChange,
    by_event_ids,
    compare,
    dump_topic,
    replay,
)

if TYPE_CHECKING:
    from cluster import Cluster

APPEND_TIME = {"message.timestamp.type": "LogAppendTime"}
LATE_MS = 60_000
# A rebalance waits that long for the members of the group, a stopped one too; 300 s by default
QUICK_REBALANCE = ("--consumer-config", "max.poll.interval.ms=7000")
CRASH_FLAG = "PS_TEST_CRASH_AFTER_SAVE"
CRASH_CODE = 3
# Loaded by every Python process that has its directory on PYTHONPATH (``site``): once the file
# that CRASH_FLAG names exists, the worker dies right after it saved a snapshot that reaches past the
# offset written in that file, before the commit. A save with nothing new (the timed one) is no such.
SITECUSTOMIZE = f"""
import os

from patternstudio.runtime import snapshot

_save = snapshot.FileSnapshotStore.save


def _save_then_die(self, topic, partition, data):
    _save(self, topic, partition, data)
    flag = os.environ["{CRASH_FLAG}"]
    if os.path.exists(flag) and data["next_offset"] > int(open(flag).read()):
        os._exit({CRASH_CODE})


snapshot.FileSnapshotStore.save = _save_then_die
"""


def _absent(within_ms: int) -> dict[str, Any]:
    return _rule("absent", _pair(within_ms, "not"))


def _paired(within_ms: int) -> dict[str, Any]:
    return _rule("paired", _pair(within_ms))


WINDOW_MS = 5000
EMITS = pytest.mark.parametrize("emit", ["on_close", "every_event"])
"""The tests of 2.1 design 4.7 with a window that alerts at its close (3.0) or at every event (2.1)."""


def _window(emit: str) -> dict[str, Any]:
    """Two events of an order in one window of 5 s, A and B mostly."""
    pattern = {
        "kind": "window",
        "window": {"type": "tumbling", "size_ms": WINDOW_MS},
        "field": "o",
        "agg": "count",
        "op": ">=",
        "value": 2,
        "emit": emit,
    }
    return _rule("window", pattern)


def _until_closed() -> None:
    """Until every window of the events sent so far has closed, and its marker has been read."""
    time.sleep(WINDOW_MS / 1000 + 4)


class _Timed(_Run):
    """The topics of :class:`_Run`, with an events topic whose records get append times."""

    def __init__(self, tmp_path: Path, in_topic: bool = True, append_time: bool = True) -> None:
        self.append_time = append_time
        super().__init__(tmp_path, in_topic)
        self.rules: list[dict[str, Any]] = []
        self.suspended: list[subprocess.Popen[bytes]] = []

    def deployment(self, name: str, **shared: str) -> dict[str, str]:
        config = APPEND_TIME if self.append_time else {}
        events = shared.pop("events", "") or self.topic(f"events-{name}", **config)
        return super().deployment(name, events=events, **shared)

    def close(self) -> None:
        for proc in self.suspended:
            if proc.poll() is None:
                suspend(proc, resume=True)
        super().close()

    def rule(self, rule: dict[str, Any], topics: dict[str, str] | None = None) -> None:
        self.rules.append(rule)
        super().rule(rule, topics)

    def pause(self, proc: subprocess.Popen[bytes]) -> None:
        suspend(proc)
        self.suspended.append(proc)

    def unpause(self, proc: subprocess.Popen[bytes]) -> None:
        suspend(proc, resume=True)
        self.suspended.remove(proc)

    def events(self, t: str, orders: Any) -> None:
        for order in orders:
            self.event(t, order)
        self.flush()

    def changes(self) -> list[RuleChange]:
        """The rules of this run, from the first record on: published before any event."""
        return [RuleChange(rule["id"], Rule.model_validate(rule)) for rule in self.rules]

    def dump(self) -> list[DumpRecord]:
        consumer = ck.Consumer(
            {
                "bootstrap.servers": BOOTSTRAP,
                "group.id": f"ps-time-dump-{uuid.uuid4().hex}",
                "enable.auto.commit": False,
                "enable.partition.eof": True,
            }
        )
        try:
            return list(dump_topic(consumer, self.topics["events"], tp=ck.TopicPartition))
        finally:
            consumer.close()

    def finish(self) -> tuple[list[RuleChange], list[DumpRecord], list[dict[str, Any]]]:
        """Once the group has read and committed the whole events topic: the rules, the events
        topic and every alert. Call it when no alert is pending, so that no marker follows."""
        self.wait_saved()
        alerts = self.every_alert()
        return self.changes(), self.dump(), alerts

    def wait_orders(self, rule_id: str, orders: list[int], timeout: float = 120) -> None:
        try:
            _wait(lambda: self.orders(rule_id) == orders, f"{rule_id} for {orders}", timeout)
        except AssertionError as exc:  # what came instead, of every rule
            found = {rule["id"]: self.orders(rule["id"]) for rule in self.rules}
            raise AssertionError(f"{exc}; the alerts are for {found}") from None


@pytest.fixture
def timed(tmp_path: Path) -> Iterator[_Timed]:
    run = _Timed(tmp_path)
    try:
        yield run
    finally:
        run.close()


def _markers(run: _Timed, worker: subprocess.Popen[bytes]) -> float:
    found = run.metrics(worker)
    return found.get("time_markers_written_total", found.get("time_markers_written", 0.0))


def _confirmed_at_ms(run: _Timed, t: str, order: int) -> int:
    """Send one event and wait for the broker; the time of this machine when it said so."""
    run.event(t, order)
    run.flush()
    return int(time.time() * 1000)


@EMITS
@pytest.mark.parametrize("pause_s", [10, 60])
def test_worker_paused_with_traffic(timed: _Timed, pause_s: int, emit: str) -> None:
    """Events keep coming while the only worker is stopped for longer than ``within_ms`` and than
    the session of its group; after it goes on, the alerts are those of the log."""
    within = 5000
    timed.rule(_absent(within))
    timed.rule(_paired(within))
    timed.rule(_window(emit))
    worker = timed.start()
    timed.wait_metric(worker, "partitions_owned", 1)
    timed.events("A", range(10))
    timed.events("B", range(0, 10, 2))
    timed.wait_orders("absent", [1, 3, 5, 7, 9])

    timed.pause(worker)
    paused = time.monotonic()
    for wave in range(3):  # orders over the whole pause, so that time moves in the log meanwhile
        orders = range(10 + 10 * wave, 20 + 10 * wave)
        timed.events("A", orders)
        timed.events("B", orders[::2])
        timed.events("X", [0])
        _wait(lambda w=wave: time.monotonic() - paused > pause_s * (w + 1) / 3, "the pause")
    # the orders of the first two waves were due long ago: a worker that runs would have sent them
    assert timed.orders("absent") == [1, 3, 5, 7, 9], "the worker was not paused"
    timed.unpause(worker)

    absent = [n for n in range(40) if n % 2]
    timed.wait_orders("absent", absent)
    assert timed.orders("paired") == [n for n in range(40) if n % 2 == 0]
    _until_closed()
    assert timed.orders("window"), "no window alerted"
    rules, dump, alerts = timed.finish()
    report = compare(replay(rules, dump), alerts, LATE_MS)
    assert not report.missing and not report.false, report
    assert not report.differs, report


@EMITS
def test_owner_killed_between_save_and_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, emit: str
) -> None:
    """With the state in a directory a snapshot and the commit of its offset are two steps. The
    worker dies between them; the next one starts from the snapshot, not from the commit."""
    hooks = tmp_path / "hooks"
    hooks.mkdir()
    (hooks / "sitecustomize.py").write_text(SITECUSTOMIZE, encoding="utf-8")
    flag = tmp_path / "crash-now"
    monkeypatch.setenv(CRASH_FLAG, str(flag))
    path = [str(hooks), *filter(None, [os.environ.get("PYTHONPATH")])]
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join(path))
    run = _Timed(tmp_path, in_topic=False)
    try:
        within = 8000
        run.rule(_absent(within))
        run.rule(_paired(within))
        run.rule(_window(emit))
        worker = run.start(None, *QUICK_REBALANCE)
        run.wait_metric(worker, "partitions_owned", 1)
        run.events("A", range(5))
        run.wait_saved()
        flag.write_text(str(_committed(run)), encoding="utf-8")
        run.events("B", [0])  # saved, then the worker dies
        assert worker.wait(timeout=60) == CRASH_CODE
        saved = FileSnapshotStore(tmp_path / "state").load(run.topics["events"], 0)
        assert saved is not None and saved["next_offset"] > _committed(run), "not in between"
        run.events("B", [1])
        run.events("A", [5, 6])
        flag.unlink()
        run.start(None, *QUICK_REBALANCE)  # the dead one is still a member
        run.events("B", [5])
        run.wait_orders("absent", [2, 3, 4, 6])
        assert run.orders("paired") == [0, 1, 5]
        _until_closed()
        rules, dump, alerts = run.finish()
        report = compare(replay(rules, dump), alerts, LATE_MS)
        assert not report.missing and not report.false, report
        assert not report.differs, report
    finally:
        run.close()


def _committed(run: _Timed) -> int:
    c = ck.Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": run.topics["group"]})
    try:
        [part] = c.committed([ck.TopicPartition(run.topics["events"], 0)], timeout=10)
        return int(part.offset)
    finally:
        c.close()


def test_quiet_partition_fires_within_3_s(timed: _Timed) -> None:
    """No record follows the order: a time marker makes the absence alert, at most 3 s late."""
    within = 5000
    timed.rule(_absent(within))
    worker = timed.start()
    timed.wait_metric(worker, "partitions_owned", 1)
    timed.events("X", [0])  # the partition is in broker time before the order
    stored = _confirmed_at_ms(timed, "A", 1)
    timed.wait_orders("absent", [1], timeout=30)
    [alert] = timed.alerts().values()
    assert alert["emitted_at_ms"] - (stored + within) <= 3000, alert
    assert _markers(timed, worker) >= 1
    rules, dump, alerts = timed.finish()
    assert any(not record.value for record in dump), "no marker in the topic"
    report = compare(replay(rules, dump), alerts, LATE_MS)
    assert not report.missing and not report.false, report
    assert not report.differs, report


def test_leader_cut_off_with_the_payment_on_the_new_leader(cluster: Cluster, timed: _Timed) -> None:
    """The leader of the events partition is cut off while orders are open. The payment of one of
    them goes to the new leader in time; the worker may go on reading the old one, which says that
    there is nothing new (L1). No absence for that order; the true ones come after the cut."""
    within = 30_000  # longer than the election of a new leader, which takes about 10 s
    timed.rule(_absent(within))
    timed.rule(_paired(within))
    worker = timed.start()
    timed.wait_metric(worker, "partitions_owned", 1)
    events = timed.topics["events"]
    timed.events("X", [0])
    stored = _confirmed_at_ms(timed, "A", 0)
    timed.events("A", range(1, 5))
    timed.wait_metric(worker, "records", 6)

    old = cluster.leader(events)
    cluster.cut(old)
    cut = time.monotonic()
    _wait(lambda: cluster.leader(events) not in (old, -1), "a new leader")
    new = cluster.leader(events)
    payment = json.dumps({"t": "B", "o": 0}).encode()
    producer = ck.Producer(
        {"bootstrap.servers": cluster.address(new), "acks": "all", "log_level": 0}
    )
    errors: list[Any] = []
    producer.produce(events, key="k", value=payment, on_delivery=lambda e, _: errors.append(e))
    assert producer.flush(30) == 0 and errors == [None], errors
    assert time.time() * 1000 < stored + within, "the payment came too late for this test"

    # past the limit of the orders, during the cut: no alert says that order 0 was not paid
    _wait(lambda: time.time() * 1000 > stored + within + 10_000, "the limit", within / 1000 + 30)
    assert 0 not in timed.orders("absent")
    cluster.heal(old)
    timed.wait_orders("absent", [1, 2, 3, 4], timeout=180)
    assert timed.orders("paired") == [0], _why_not_paired(timed)
    rules, dump, alerts = timed.finish()
    report = compare(replay(rules, dump), alerts, LATE_MS)
    assert not report.missing and not report.false, report
    assert not report.differs, report
    print(f"absences {time.monotonic() - cut:.0f} s after the cut")


def _why_not_paired(run: _Timed) -> str:
    """Once failed in CI (Kafka 4.1) with the absences there and no pairing: was it late or never
    sent, was the payment stored, and what did the worker say."""
    time.sleep(15)
    stored = [(r.offset, r.ts_ms, r.value.decode(errors="replace")) for r in run.dump()]
    alerts = [(a["rule_id"], a["partition_key"], a["emitted_at_ms"]) for a in run.every_alert()]
    log = run.logs.read_text(encoding="utf-8", errors="replace").splitlines()[-60:]
    return "\n".join(
        [
            f"paired 15 s later: {run.orders('paired')}",
            f"events topic (offset, append time, value): {stored}",
            f"alerts (rule, key, sent): {alerts}",
            "last lines of the worker:",
            *log,
        ]
    )


def _switch_to_append_time(run: _Timed) -> None:
    """The admin call returns before the leader uses the setting: send events of no rule until
    one comes back with an append time."""
    topic = run.topics["events"]
    entry = admin_mod.ConfigEntry(
        "message.timestamp.type",
        "LogAppendTime",
        incremental_operation=admin_mod.AlterConfigOpType.SET,
    )
    resource = admin_mod.ConfigResource(
        admin_mod.ResourceType.TOPIC, topic, incremental_configs=[entry]
    )
    admin = admin_mod.AdminClient({"bootstrap.servers": BOOTSTRAP, "log_level": 0})
    admin.incremental_alter_configs([resource])[resource].result(timeout=30)
    kinds: list[int] = []
    deadline = time.monotonic() + 30
    while kinds[-1:] != [ck.TIMESTAMP_LOG_APPEND_TIME]:
        assert time.monotonic() < deadline, "the leader did not take the new setting"
        run.p.produce(
            topic,
            key="k",
            value=json.dumps({"t": "X", "o": 0}).encode(),
            on_delivery=lambda _, msg: kinds.append(msg.timestamp()[0]),
        )
        run.flush()


def test_switch_of_the_setting_with_open_runs(tmp_path: Path) -> None:
    """The topic goes from ``CreateTime`` to ``LogAppendTime`` while orders are open. Before the
    switch the worker times events by its clock, which no replay knows, so alerts are compared
    by their rule and the records they bind (``--by-event-ids``)."""
    run = _Timed(tmp_path, append_time=False)
    try:
        within = 20_000
        run.rule(_absent(within))
        run.rule(_paired(within))
        worker = run.start()
        run.wait_metric(worker, "partitions_owned", 1)
        run.events("A", range(6))
        run.events("B", [0, 1])
        run.wait_orders("paired", [0, 1])
        _switch_to_append_time(run)
        run.events("B", [2, 3])  # in broker time, within the limit of their orders
        run.wait_orders("absent", [4, 5])
        assert run.orders("paired") == [0, 1, 2, 3]
        assert _markers(run, worker) >= 1
        rules, dump, alerts = run.finish()
        assert {record.append_time for record in dump} == {False, True}
        expected = replay(rules, dump, create_time=True)
        kept = {alert["match_id"]: alert for alert in map(by_event_ids, expected.values())}
        report = compare(kept, map(by_event_ids, alerts), LATE_MS)
        assert not report.missing and not report.false, report
    finally:
        run.close()


def test_two_owners_for_a_moment(timed: _Timed) -> None:
    """The owner stops for longer than its session; another worker takes the partition over and
    the first one goes on. Spec 4.7 allows repeated alerts with the same ``match_id`` and no other.
    Here none is repeated: after a stall the first worker confirms that it still owns the partition
    before it processes anything (``confirm_ownership``, spec 4.5), so this tests that guard, not a
    real overlap of two owners that both send."""
    # B 0 and 1 come once the second worker has the partition: its start, and the session of the
    # first one (6 s), after A 0 and 1. A worker takes 2 to 6 s to start, more on a slow runner
    within = 30_000
    timed.rule(_absent(within))
    timed.rule(_paired(within))
    first = timed.start(None, *QUICK_REBALANCE)
    timed.wait_metric(first, "partitions_owned", 1)
    timed.events("A", range(5))
    timed.wait_metric(first, "records", 5)
    # Not in the middle of a save: a transaction that the paused worker left open hides the
    # snapshots from the second one until the broker ends it, 25 s at most (kafka_state.py), and
    # the B events would then come after the limit of their A events
    timed.wait_saved()
    timed.pause(first)
    second = timed.start(None, *QUICK_REBALANCE)
    timed.wait_metric(second, "partitions_owned", 1)
    timed.events("B", [0, 1])
    timed.events("A", [5, 6])
    timed.wait_metric(second, "records", 4)
    assert timed.metrics(first) == {}, "the first worker was not paused: it answers"
    timed.unpause(first)
    timed.events("B", [5])
    timed.wait_orders("absent", [2, 3, 4, 6])
    assert timed.orders("paired") == [0, 1, 5]
    rules, dump, alerts = timed.finish()
    report = compare(replay(rules, dump), alerts, LATE_MS)
    assert not report.missing and not report.false, report
    assert not report.differs, report
    assert report.repeated == 0, report
    assert first.poll() is None, "the first worker died after it went on"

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
import signal
import subprocess
import sys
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
# that CRASH_FLAG names exists, the worker dies right after it saved a snapshot, before the commit.
SITECUSTOMIZE = f"""
import os

from patternstudio.runtime import snapshot

_save = snapshot.FileSnapshotStore.save


def _save_then_die(self, topic, partition, data):
    _save(self, topic, partition, data)
    if os.path.exists(os.environ["{CRASH_FLAG}"]):
        os._exit({CRASH_CODE})


snapshot.FileSnapshotStore.save = _save_then_die
"""


def _absent(within_ms: int) -> dict[str, Any]:
    return _rule("absent", _pair(within_ms, "not"))


def _paired(within_ms: int) -> dict[str, Any]:
    return _rule("paired", _pair(within_ms))


def _suspend(proc: subprocess.Popen[bytes], *, resume: bool = False) -> None:
    """Stops every thread of the worker, as ``docker pause`` does for a container."""
    if sys.platform == "win32":
        import ctypes

        kernel, ntdll = ctypes.windll.kernel32, ctypes.windll.ntdll
        kernel.OpenProcess.restype = ctypes.c_void_p
        for pid in [proc.pid, *_children(proc.pid)]:
            handle = ctypes.c_void_p(kernel.OpenProcess(0x0800, False, pid))  # SUSPEND_RESUME
            try:
                call = ntdll.NtResumeProcess if resume else ntdll.NtSuspendProcess
                assert call(handle) == 0
            finally:
                kernel.CloseHandle(handle)
    else:
        proc.send_signal(signal.SIGCONT if resume else signal.SIGSTOP)


def _children(pid: int) -> list[int]:
    """``python.exe`` of a virtual environment on Windows starts the real one, as a child."""
    query = f"(Get-CimInstance Win32_Process -Filter 'ParentProcessId={pid}').ProcessId"
    done = subprocess.run(
        ["powershell", "-NoProfile", "-Command", query], capture_output=True, text=True, check=True
    )
    return [int(line) for line in done.stdout.split()]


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
                _suspend(proc, resume=True)
        super().close()

    def rule(self, rule: dict[str, Any], topics: dict[str, str] | None = None) -> None:
        self.rules.append(rule)
        super().rule(rule, topics)

    def pause(self, proc: subprocess.Popen[bytes]) -> None:
        _suspend(proc)
        self.suspended.append(proc)

    def unpause(self, proc: subprocess.Popen[bytes]) -> None:
        _suspend(proc, resume=True)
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
        _wait(lambda: self.orders(rule_id) == orders, f"{rule_id} for {orders}", timeout)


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


@pytest.mark.parametrize("pause_s", [10, 60])
def test_worker_paused_with_traffic(timed: _Timed, pause_s: int) -> None:
    """Events keep coming while the only worker is stopped for longer than ``within_ms`` and than
    the session of its group; after it goes on, the alerts are those of the log."""
    within = 5000
    timed.rule(_absent(within))
    timed.rule(_paired(within))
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
    timed.unpause(worker)

    absent = [n for n in range(40) if n % 2]
    timed.wait_orders("absent", absent)
    assert timed.orders("paired") == [n for n in range(40) if n % 2 == 0]
    rules, dump, alerts = timed.finish()
    report = compare(replay(rules, dump), alerts, LATE_MS)
    assert not report.missing and not report.false, report
    assert not report.differs, report


def test_owner_killed_between_save_and_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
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
        worker = run.start()
        run.wait_metric(worker, "partitions_owned", 1)
        run.events("A", range(5))
        run.wait_saved()
        flag.touch()
        run.events("B", [0])  # saved, then the worker dies
        assert worker.wait(timeout=60) == CRASH_CODE
        saved = FileSnapshotStore(tmp_path / "state").load(run.topics["events"], 0)
        assert saved is not None and saved["next_offset"] > _committed(run), "not in between"
        run.events("B", [1])
        run.events("A", [5, 6])
        flag.unlink()
        run.start()
        run.events("B", [5])
        run.wait_orders("absent", [2, 3, 4, 6])
        assert run.orders("paired") == [0, 1, 5]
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
    assert timed.orders("paired") == [0]
    rules, dump, alerts = timed.finish()
    report = compare(replay(rules, dump), alerts, LATE_MS)
    assert not report.missing and not report.false, report
    assert not report.differs, report
    print(f"absences {time.monotonic() - cut:.0f} s after the cut")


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
    the first one goes on. It may send an alert again, with the same ``match_id``, but no other."""
    within = 8000
    timed.rule(_absent(within))
    timed.rule(_paired(within))
    first = timed.start(None, *QUICK_REBALANCE)
    timed.wait_metric(first, "partitions_owned", 1)
    timed.events("A", range(5))
    timed.wait_metric(first, "records", 5)
    timed.pause(first)
    second = timed.start(None, *QUICK_REBALANCE)
    timed.wait_metric(second, "partitions_owned", 1)
    timed.events("B", [0, 1])
    timed.events("A", [5, 6])
    timed.wait_metric(second, "records", 4)
    timed.unpause(first)
    timed.events("B", [5])
    timed.wait_orders("absent", [2, 3, 4, 6])
    assert timed.orders("paired") == [0, 1, 5]
    rules, dump, alerts = timed.finish()
    report = compare(replay(rules, dump), alerts, LATE_MS)
    assert not report.missing and not report.false, report
    assert not report.differs, report
    print(f"repeated alerts: {report.repeated}")

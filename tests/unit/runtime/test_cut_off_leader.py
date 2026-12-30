"""Task 44: the consumer of the events stays with a leader that is cut off from the other brokers.

Such a leader goes on answering its clients, says that it leads and that there is nothing new, while the others
elected a new leader that takes the events. The monitor sees it (another broker has records past the end that the
consumer knows, and the partition reads nothing), and the worker reads through a new consumer that starts at a
broker that knows, like the rule feed does. A quiet partition, a slow one or one that waits is left alone.
"""

from __future__ import annotations

import itertools
import logging
import threading
import time as time_module
from typing import Any

import pytest

from patternstudio.runtime import (
    ManualClock,
    MemoryDeadLetter,
    MemorySnapshotStore,
    Worker,
    WorkerConfig,
)
from patternstudio.runtime.health import (
    RECONNECT_EVERY_S,
    RECONNECT_MAX_S,
    RECONNECT_S,
    UNHEALTHY_S,
    Monitor,
)
from patternstudio.runtime.kafka import KafkaRuleFeed, KafkaSource
from patternstudio.runtime.kafka_probe import View
from tests.unit.runtime.fakes import FakeCluster, FakeConsumer, _ev, _rule_json

TP = ("t", 0)
OTHER = ("t", 1)
GOOD = "k2:9092"


class _Time:
    now = 100.0

    def __call__(self) -> float:
        return self.now


class _Reading:
    """The worker as the monitor sees it: positions, and the end that the consumer knows."""

    def __init__(self) -> None:
        self.at: dict[tuple[str, int], tuple[int, int | None]] = {TP: (5, 5), OTHER: (3, 9)}
        self.paused: set[tuple[str, int]] = set()
        self.moved: list[str] = []
        self.refuse = False

    def positions(self) -> dict[tuple[str, int], tuple[int, int | None]]:
        return dict(self.at)

    def troubles(self) -> dict[tuple[str, int], tuple[int, str]]:
        return {}

    def paused_partitions(self) -> set[tuple[str, int]]:
        return set(self.paused)

    def reconnect(self, address: str) -> bool:
        if self.refuse:
            return False
        self.moved.append(address)
        return True


def _monitor(
    ends: dict[tuple[str, int], int],
    stuck: list[str | None] | None = None,
    stable: dict[tuple[str, int], int] | None = None,
) -> tuple[Monitor, _Reading, _Time]:
    """``ends``: the high watermarks; ``stable``: the ends for a read_committed reader (the last
    stable offsets), the same as ``ends`` unless given."""
    time, reading = _Time(), _Reading()
    hangs = stuck if stuck is not None else [None]

    def view(of: dict[tuple[str, int], int]) -> View:
        where = {tp: GOOD for tp in of}
        return View(time.now, True, dict(of), where, proven=frozenset(of))

    def look(parts: Any) -> View:
        return view(ends)

    def committed(parts: Any) -> View:
        return view(
            {tp: end for tp, end in (ends if stable is None else stable).items() if tp in parts}
        )

    monitor = Monitor(None, look, lambda: hangs[0], monotonic=time, committed=committed)
    monitor.worker = reading
    return monitor, reading, time


def _rounds(monitor: Monitor, time: _Time, seconds: float) -> None:
    for _ in range(int(seconds // 5)):
        monitor.round()
        time.now += 5


# ------------------------------------------------------------------------------ the monitor
def test_the_bound_comes_from_the_timeouts_of_the_consumer() -> None:
    """librdkafka finds a new leader by itself within the metadata refresh (10 s) plus a fetch that hangs
    (socket.timeout.ms, 10 s): only then is the consumer replaced, and long before the worker is unhealthy."""
    source = KafkaSource(
        "b:9092", "g", ["t"], consumer_factory=lambda conf: FakeConsumer(conf, FakeCluster())
    )
    refresh_ms = int(source.config["topic.metadata.refresh.interval.ms"])
    socket_ms = int(source.config["socket.timeout.ms"])
    assert RECONNECT_S == (refresh_ms + socket_ms) / 1000
    assert RECONNECT_S + 5 < UNHEALTHY_S  # one look later it reads again, before anyone is told
    assert RECONNECT_EVERY_S > RECONNECT_S and RECONNECT_MAX_S >= 4 * RECONNECT_EVERY_S


def test_a_consumer_on_a_leader_that_is_cut_off_moves_to_a_broker_that_knows(
    caplog: pytest.LogCaptureFixture,
) -> None:
    ends = {TP: 40, OTHER: 9}
    monitor, reading, time = _monitor(ends)
    _rounds(monitor, time, 20)  # the first look notices it; 15 s later it is not yet time
    assert reading.moved == []
    _rounds(monitor, time, 10)
    assert reading.moved == [GOOD]
    errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1
    assert "t[0]" in errors[0] and "reaches 40" in errors[0] and GOOD in errors[0]
    assert "cut off" in errors[0]
    assert monitor.reconnects == 1
    reading.at[TP] = (40, 40)  # the new consumer read it
    _rounds(monitor, time, 600)
    assert reading.moved == [GOOD] and monitor.why() is None


def test_a_quiet_partition_is_left_alone() -> None:
    monitor, reading, time = _monitor({TP: 5, OTHER: 9})
    _rounds(monitor, time, 3600)
    assert reading.moved == [] and monitor.why() is None


def test_a_slow_partition_is_left_alone() -> None:
    ends = {TP: 1000, OTHER: 9}
    monitor, reading, time = _monitor(ends)
    for _ in range(200):  # it reads a little in every look, and the end grows faster
        position, _ = reading.at[TP]
        ends[TP] += 50
        reading.at[TP] = (position + 10, position + 10)  # what was fetched is behind as well
        _rounds(monitor, time, 5)
    assert reading.moved == []


def test_a_partition_whose_leader_does_not_answer_is_not_moved() -> None:
    """Nobody knows better: librdkafka waits for the new leader by itself."""
    monitor, reading, time = _monitor({OTHER: 9})
    _rounds(monitor, time, 120)
    assert reading.moved == []
    assert "t[0] its leader does not answer" in (monitor.why() or "")


def test_a_paused_partition_is_not_moved() -> None:
    monitor, reading, time = _monitor({TP: 40, OTHER: 9})
    reading.paused.add(TP)
    _rounds(monitor, time, 120)
    assert reading.moved == []


def test_a_worker_whose_thread_hangs_is_not_moved() -> None:
    """Then nothing is read anywhere, and the watchdog ends the process."""
    stuck: list[str | None] = ["no progress for 70 s"]
    monitor, reading, time = _monitor({TP: 40, OTHER: 9}, stuck)
    _rounds(monitor, time, 120)
    assert reading.moved == []


def test_reconnects_that_do_not_help_come_less_and_less_often() -> None:
    monitor, reading, time = _monitor({TP: 40, OTHER: 9})
    moved_at: list[float] = []
    for _ in range(1500 // 5):
        before = len(reading.moved)
        monitor.round()
        if len(reading.moved) > before:
            moved_at.append(time.now)
        time.now += 5
    gaps = [b - a for a, b in itertools.pairwise(moved_at)]
    assert gaps[0] >= RECONNECT_EVERY_S
    assert all(later >= earlier for earlier, later in itertools.pairwise(gaps))
    assert max(gaps) <= RECONNECT_MAX_S + 5 and gaps[-1] >= RECONNECT_MAX_S
    assert len(moved_at) <= 10  # in 25 minutes


def test_after_a_reconnect_that_helped_the_next_one_comes_soon_again() -> None:
    ends = {TP: 40, OTHER: 9}
    monitor, reading, time = _monitor(ends)
    _rounds(monitor, time, 30)
    assert len(reading.moved) == 1
    reading.at[TP] = (40, 40)  # it helped
    _rounds(monitor, time, RECONNECT_MAX_S + 10)
    ends[TP] = 80  # cut off again, much later
    _rounds(monitor, time, 30)
    assert len(reading.moved) == 2


def test_once_the_waits_reached_their_longest_a_reconnect_that_helped_brings_them_back() -> None:
    ends = {TP: 40, OTHER: 9}
    monitor, reading, time = _monitor(ends)
    moved_at: list[float] = []

    def rounds(seconds: float) -> None:
        for _ in range(int(seconds // 5)):
            before = len(reading.moved)
            monitor.round()
            if len(reading.moved) > before:
                moved_at.append(time.now)
            time.now += 5

    rounds(1200)
    assert moved_at[-1] - moved_at[-2] >= RECONNECT_MAX_S  # the longest wait
    reading.at[TP] = (40, 40)  # the last one helped
    rounds(RECONNECT_MAX_S + 10)
    ends[TP] = 80  # cut off again
    count = len(moved_at)
    rounds(RECONNECT_S + 2 * RECONNECT_EVERY_S)
    first, second = moved_at[count : count + 2]
    assert second - first <= RECONNECT_EVERY_S + 5  # not RECONNECT_MAX_S


def test_a_reconnect_that_the_worker_refuses_is_neither_counted_nor_makes_the_next_wait(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The source owns no partition (the group gave them to others): nothing to do, and the wait for
    a later reconnect does not grow."""
    ends = {TP: 40, OTHER: 9}
    monitor, reading, time = _monitor(ends)
    reading.refuse = True
    _rounds(monitor, time, 300)
    assert monitor.reconnects == 0 and reading.moved == []
    assert "connecting again" not in caplog.text  # only unhealthy, as without the reconnect
    reading.refuse = False
    _rounds(monitor, time, 5)
    _rounds(monitor, time, RECONNECT_EVERY_S + 5)
    assert len(reading.moved) == 2  # the first wait, not a longer one


def test_an_open_transaction_is_not_a_leader_that_is_cut_off() -> None:
    """The consumer reads read_committed: the end that it knows is the last stable offset, below the
    high watermark while a transaction is open. Only a stable offset past it is a cut."""
    ends = {TP: 40, OTHER: 9}
    stable = {TP: 5, OTHER: 9}  # an open transaction from 5 to 40
    monitor, reading, time = _monitor(ends, stable=stable)
    _rounds(monitor, time, 120)
    assert reading.moved == [] and monitor.reconnects == 0
    stable[TP] = 30  # committed past what the consumer has seen, and it reads nothing
    _rounds(monitor, time, 30)
    assert reading.moved == [GOOD]


def test_a_worker_without_reconnect_is_only_unhealthy() -> None:
    ends = {TP: 40, OTHER: 9}
    monitor, reading, time = _monitor(ends)
    monitor.worker = _Plain(reading)
    _rounds(monitor, time, 70)
    assert "reaches 40, but the consumer has seen only 5" in (monitor.why() or "")


class _Plain:
    def __init__(self, reading: _Reading) -> None:
        self.positions, self.troubles = reading.positions, reading.troubles


# ------------------------------------------------------------------------------ the source
class _Consumers:
    """Consumers made by the source; ``stuck`` ones get no records (their leader is cut off)."""

    def __init__(self, cluster: FakeCluster) -> None:
        self.cluster = cluster
        self.made: list[FakeConsumer] = []
        self.refuse = False

    def __call__(self, conf: dict[str, Any]) -> FakeConsumer:
        if self.refuse:
            raise RuntimeError("broker-7 hunter2")
        consumer = _Stuck(conf, self.cluster) if not self.made else FakeConsumer(conf, self.cluster)
        self.made.append(consumer)
        return consumer


class _Stuck(FakeConsumer):
    stuck = False

    def poll(self, timeout: float | None = None) -> Any:
        if self.stuck and not self.events:
            return None
        return super().poll(timeout)


def _closed(consumer: FakeConsumer) -> bool:
    deadline = time_module.monotonic() + 5
    while not consumer.closed:  # in a thread of its own
        if time_module.monotonic() > deadline:
            return False
        time_module.sleep(0.01)
    return True


def test_the_source_reads_through_a_new_consumer_that_starts_at_the_broker_that_knows() -> None:
    cluster = FakeCluster()
    consumers = _Consumers(cluster)
    source = KafkaSource("k1:9092,k2:9092,k3:9092", "g", ["t"], consumer_factory=consumers)
    calls: list[tuple[str, set[tuple[str, int]], set[tuple[str, int]]]] = []
    source.on_rebalance(
        lambda tps: calls.append(("revoked", tps, source.assign())),
        lambda tps: calls.append(("assigned", tps, source.assign())),
    )
    old = consumers.made[0]
    old.rebalance("assign", [TP, OTHER])
    source.poll()
    source.reconnect(GOOD)
    assert len(consumers.made) == 1  # only in the thread that polls
    source.poll()
    new = consumers.made[1]
    assert new.conf["bootstrap.servers"] == GOOD and new.subscribed == ["t"]
    assert new.conf["group.id"] == "g"
    # given up as in a rebalance: still owned during the callback, so that the worker may commit
    assert calls[-1] == ("revoked", {TP, OTHER}, {TP, OTHER})
    assert source.assign() == set() and source.group_metadata() is None
    assert _closed(old)
    assert source.metrics()["reconnects"] == 1
    new.rebalance("assign", [TP])
    source.poll()
    assert source.assign() == {TP} and calls[-1] == ("assigned", {TP}, {TP})
    assert source.config["bootstrap.servers"] == "k1:9092,k2:9092,k3:9092"  # not for good


def test_the_source_keeps_its_consumer_if_no_new_one_can_be_made(
    caplog: pytest.LogCaptureFixture,
) -> None:
    cluster = FakeCluster()
    consumers = _Consumers(cluster)
    source = KafkaSource("k1:9092", "g", ["t"], consumer_factory=consumers)
    revoked: list[set[tuple[str, int]]] = []
    source.on_rebalance(revoked.append, lambda tps: None)
    consumers.made[0].rebalance("assign", [TP])
    source.poll()
    consumers.refuse = True
    source.reconnect(GOOD)
    source.poll()
    assert revoked == [] and source.assign() == {TP} and not consumers.made[0].closed
    assert "hunter2" not in caplog.text and "no new consumer" in caplog.text
    assert source.metrics()["reconnects"] == 0


def test_a_source_that_owns_nothing_does_not_reconnect(caplog: pytest.LogCaptureFixture) -> None:
    """Nothing to read through a new consumer, and a new member costs the group a rebalance."""
    cluster = FakeCluster()
    consumers = _Consumers(cluster)
    source = KafkaSource("k1:9092", "g", ["t"], consumer_factory=consumers)
    caplog.set_level(logging.DEBUG, logger="patternstudio.runtime.kafka")
    assert source.reconnect(GOOD) is False  # the monitor neither counts it nor waits longer
    source.poll()
    assert len(consumers.made) == 1 and source.metrics()["reconnects"] == 0
    assert "owns no partition" in caplog.text
    old = consumers.made[0]
    old.rebalance("assign", [TP])
    source.poll()
    assert source.reconnect(GOOD) is True
    source._move_to = None
    old.rebalance("revoke", [TP])
    source.poll()
    source._move_to = GOOD  # asked while that poll gave the partition up
    source.poll()
    assert len(consumers.made) == 1 and source.metrics()["reconnects"] == 0
    old.rebalance("assign", [TP])
    source.poll()  # the request was dropped, not kept for later
    assert len(consumers.made) == 1


def test_a_request_to_reconnect_is_taken_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """The monitor asks from its own thread; the thread that polls takes the request under a lock, so
    that one made while it is taken is not lost nor taken twice."""
    cluster = FakeCluster()
    consumers = _Consumers(cluster)
    source = KafkaSource("k1:9092", "g", ["t"], consumer_factory=consumers)
    consumers.made[0].rebalance("assign", [TP])
    source.poll()
    with source._move_lock:  # the monitor holds the lock: the poll waits for its request
        done = threading.Event()
        threading.Thread(target=lambda: (source.poll(), done.set()), daemon=True).start()
        assert not done.wait(0.2)
        source._move_to = GOOD
    assert done.wait(5)
    assert len(consumers.made) == 2 and source._move_to is None


def test_a_closed_source_does_not_reconnect() -> None:
    cluster = FakeCluster()
    consumers = _Consumers(cluster)
    source = KafkaSource("k1:9092", "g", ["t"], consumer_factory=consumers)
    source.close()
    source.reconnect(GOOD)
    source._move()
    assert len(consumers.made) == 1


def test_the_old_consumer_is_closed_off_the_thread_that_polls() -> None:
    cluster = FakeCluster()
    consumers = _Consumers(cluster)
    source = KafkaSource("k1:9092", "g", ["t"], consumer_factory=consumers)
    consumers.made[0].rebalance("assign", [TP])
    source.poll()
    release = threading.Event()
    consumers.made[0].close = lambda: release.wait(30)  # type: ignore[method-assign]
    try:
        started = time_module.monotonic()
        source.reconnect(GOOD)
        source.poll()
        assert time_module.monotonic() - started < 1.0 and len(consumers.made) == 2
    finally:
        release.set()


# ------------------------------------------------------------------------------ the worker
def _feed() -> KafkaRuleFeed:
    rules = FakeCluster()
    rules.produce("rules", 0, b"a", _rule_json("a"))
    return KafkaRuleFeed("b:9092", "rules", consumer_factory=lambda conf: FakeConsumer(conf, rules))


class _Sink:
    def __init__(self) -> None:
        self.ids: list[tuple[str, ...]] = []

    def emit(self, match: Any) -> None:
        self.ids.append(match.event_ids)


def test_a_worker_on_a_leader_that_is_cut_off_loses_and_repeats_nothing() -> None:
    """The offsets are committed on the way out as in a rebalance; the new consumer goes on from there."""
    cluster = FakeCluster()
    for i in range(4):
        cluster.produce("t", 0, b"k", _ev(t="A", n=i))
    consumers = _Consumers(cluster)
    source = KafkaSource("k1:9092,k2:9092", "g", ["t"], consumer_factory=consumers)
    sink, store = _Sink(), MemorySnapshotStore()
    worker = Worker(
        source,
        _feed(),
        sink,
        store,
        ManualClock(0),
        WorkerConfig(topics={"t": "default"}, watermark=None, snapshot_every_events=1000),
        dead_letter=MemoryDeadLetter(),
    )
    old = consumers.made[0]
    old.rebalance("assign", [TP])
    for _ in range(5):
        worker.step()
    assert len(sink.ids) == 4 and cluster.committed.get("g", {}) == {}
    assert isinstance(old, _Stuck)
    old.stuck = True  # its leader is cut off: the next events reach only the new leader
    for i in range(4, 7):
        cluster.produce("t", 0, b"k", _ev(t="A", n=i))
    for _ in range(3):
        worker.step()
    assert len(sink.ids) == 4
    assert worker.positions() == {TP: (4, 7)}
    worker.reconnect(GOOD)
    worker.step()
    assert cluster.committed["g"] == {TP: 4} and store.load("t", 0) is not None
    assert worker.partition_runtimes == {}
    new = consumers.made[1]
    new.rebalance("assign", [TP])
    for _ in range(5):
        worker.step()
    assert sink.ids == [(f"t:0:{i}",) for i in range(7)]  # each once
    assert new.assign_calls == [[("t", 0, 4)]]
    assert worker.metrics["seek_gaps"] == 0
    assert cluster.committed["g"] == {TP: 4}  # the next checkpoint commits the rest

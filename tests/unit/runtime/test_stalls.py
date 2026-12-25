"""A worker that stood still (paused container, sleeping host, blocked flush) and then goes on.

Its partitions may have moved meanwhile, and it does not know yet. Until the broker confirms that it
still owns them it must not alert, save or process anything.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from patternstudio.engine.match import Match
from patternstudio.runtime import MemorySink, Worker, WorkerConfig
from patternstudio.runtime.contracts import CommitFailedError, Record, TransientSinkError
from patternstudio.runtime.kafka import KafkaSink, KafkaSource
from patternstudio.runtime.memory import MemoryRuleFeed

from .fakes import FakeCluster, FakeConsumer, FakeKafkaException, FakeProducer
from .test_processing_time import ABSENCE, PAIR, T0, _Deployment, _window

TP = ("t", 0)
STALL_MS = 60_000


class _Member:
    """A source like a real consumer: a poll returns what was fetched before, and the loss of a
    partition is only reported ``notice`` polls after it happened."""

    stall_ms = 5000

    def __init__(self, inner: Any, *, notice: int = 2) -> None:
        self.inner = inner
        self.lost = False
        self.notice = notice
        self.confirmations = 0
        self.fetched: int | None = None  # log end the client has fetched (``None``: everything)
        self.on_poll: Callable[[], None] | None = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    def confirm_ownership(self) -> bool:
        self.confirmations += 1
        return not self.lost

    def commit(self, offsets: dict[tuple[str, int], int]) -> None:
        if self.lost:
            raise CommitFailedError("unknown member")
        self.inner.commit(offsets)

    def poll(self, max_records: int = 500) -> list[Record]:
        if self.lost:
            if self.notice == 0 and self.inner.assign():
                owned = self.inner.assign()
                self.inner._drop()
                self.inner._revoked_cb(owned)
            self.notice -= 1
        records: list[Record] = self.inner.poll(max_records)
        if self.fetched is not None:
            kept = [r for r in records if r.offset < self.fetched]
            if len(kept) < len(records):
                self.inner.seek(*TP, max(self.fetched, records[0].offset))
            records = kept
        if self.on_poll is not None:
            hook, self.on_poll = self.on_poll, None
            hook()
        return records


def _member(d: _Deployment, sink: Any = None, **config: Any) -> tuple[Worker, _Member]:
    config.setdefault("snapshot_every_ms", 1000)
    source = _Member(d.broker.join("g", "w1"))
    cfg = WorkerConfig(topics={"t": "default"}, **config)
    d.worker = Worker(
        source,  # type: ignore[arg-type]
        MemoryRuleFeed(d.broker),
        sink or d.sink,
        d.store,
        d.clock,
        cfg,
    )
    return d.worker, source


def _tick(d: _Deployment, seconds: int) -> None:
    for _ in range(seconds):
        d.clock.advance(1000)
        d.worker.step()


def _steps(d: _Deployment, n: int = 5) -> None:
    for _ in range(n):
        d.worker.step()


# ------------------------------------------------------------ the partitions were lost meanwhile
def test_a_worker_that_lost_its_partition_does_not_alert() -> None:
    d = _Deployment(ABSENCE)
    worker, source = _member(d)
    d.produce(0, t="A")
    _tick(d, 3)
    saves = worker.metrics["checkpoints"]
    source.lost = True
    d.clock.advance(STALL_MS)  # frozen; the new owner handled the payment meanwhile
    _steps(d)
    _tick(d, 30)
    assert d.alerts == []
    assert worker.metrics["checkpoints"] == saves
    assert worker.partition_runtimes == {}
    assert worker.metrics["stalls"] == 1


@pytest.mark.parametrize(
    "pattern", [_window("count", ">=", 5), _window("rate", ">=", 5)], ids=["count", "rate"]
)
def test_a_worker_that_lost_its_partition_does_not_process_what_it_had_fetched(
    pattern: dict[str, Any],
) -> None:
    d = _Deployment(pattern)
    worker, source = _member(d)
    d.produce(0, v=1)
    _tick(d, 1)
    for _ in range(20):  # fetched before the freeze, not yet processed
        d.produce(0, v=1)
    source.lost = True
    d.clock.advance(STALL_MS)
    _steps(d)
    assert d.alerts == []
    assert worker.metrics["events"] == 1


@pytest.mark.parametrize("where", ["poll", "event", "flush"])
def test_the_freeze_can_come_at_any_point_of_a_step(where: str) -> None:
    """Inside the poll, between two events, and in the flush of a checkpoint."""

    def freeze() -> None:
        d.clock.advance(STALL_MS)
        source.lost = True

    class _Sink(MemorySink):
        flushes = 0

        def flush(self) -> None:
            self.flushes += 1
            if where == "flush" and self.flushes == 2:
                freeze()

        def emit(self, match: Match) -> None:
            super().emit(match)
            if where == "event" and len(self.matches) == 1:
                freeze()

    pattern = _window("count", ">=", 2) if where == "event" else ABSENCE
    d = _Deployment(pattern)
    d.sink = _Sink()
    _, source = _member(d, snapshot_every_events=1)
    d.produce(0, t="A", v=1)
    d.worker.step()
    saved = d.store.load(*TP)
    if where == "poll":
        source.on_poll = freeze
    for _ in range(5):
        d.produce(0, t="A", v=1)
    _steps(d)
    _tick(d, 30)
    assert len(d.sink.matches) == (1 if where == "event" else 0)
    assert d.store.load(*TP) == saved  # the snapshot may be the new owner's by now


# ------------------------------------------------------------ the partitions are still its own
def test_a_worker_that_kept_its_partition_reads_the_cancelling_event_first() -> None:
    d = _Deployment(ABSENCE)
    worker, source = _member(d)
    d.produce(0, t="A")
    _tick(d, 3)
    source.fetched = 1
    d.produce(0, t="B")  # stored while the worker was frozen
    d.clock.advance(STALL_MS)
    _tick(d, 5)  # the fetch takes a while
    source.fetched = None
    _tick(d, 30)
    assert d.alerts == []
    assert source.confirmations == 1
    assert worker.metrics["records_discarded"] == 0


def test_a_real_absence_alerts_after_the_rest_of_its_time() -> None:
    d = _Deployment(ABSENCE)
    _member(d)
    d.produce(0, t="A")
    _tick(d, 3)
    d.clock.advance(STALL_MS)
    _tick(d, 30)
    assert len(d.alerts) == 1
    rest = 10_000 - 2000  # A was read at 1 s, the worker stopped at 3 s and waits 10 s for a record
    assert d.alerts == [3000 + STALL_MS + 10_000 + rest + 1000]


def test_a_pair_is_completed_across_a_stall() -> None:
    d = _Deployment(PAIR)
    _member(d)
    d.produce(0, t="A")
    _tick(d, 3)
    d.clock.advance(STALL_MS)
    d.produce(0, t="B")
    _steps(d)
    assert len(d.alerts) == 1


def test_a_second_stall_before_a_save_adds_up() -> None:
    """The state is moved twice; a reset afterwards must not count either pause again."""
    d = _Deployment(ABSENCE)
    worker, _ = _member(d, snapshot_every_ms=3_600_000)
    d.produce(0, t="A")
    _tick(d, 1)
    for _ in range(2):
        d.clock.advance(STALL_MS)
        d.produce(0, t="x")
        _steps(d, 2)
    assert worker.partition_runtimes[TP].shift_ms == 2 * STALL_MS
    _tick(d, 8)
    assert d.alerts == []
    _tick(d, 3)
    assert len(d.alerts) == 1


def _fail(*_: Any) -> None:
    raise OSError("disk full")


def test_a_reset_during_a_second_stall_counts_the_first_one() -> None:
    """The snapshot is older than both pauses, so its run must be moved by both."""
    d = _Deployment(ABSENCE)
    worker, _ = _member(d, snapshot_every_ms=3_600_000)
    d.produce(0, t="A")
    _tick(d, 1)
    worker.stop()  # the last save that works
    save, d.store.save = d.store.save, _fail  # type: ignore[method-assign]
    d.clock.advance(STALL_MS)
    _tick(d, 12)  # nothing to read: the timers start again after 10 s
    assert worker.partition_runtimes[TP].shift_ms >= STALL_MS
    d.clock.advance(STALL_MS)
    d.worker.step()
    d.store.save = save  # type: ignore[method-assign]
    worker._reset(TP)
    d.produce(0, t="B")
    _tick(d, 30)
    assert d.alerts == []


def test_an_unconfirmed_step_puts_the_records_back() -> None:
    """The broker does not answer for a while, but nothing was lost."""
    d = _Deployment(_window("count", ">=", 3))
    worker, source = _member(d)
    d.produce(0, v=1)
    _tick(d, 1)
    d.clock.advance(STALL_MS - 1000)
    source.lost, source.notice = True, 100
    d.produce(0, v=1)
    d.produce(0, v=1)
    _steps(d, 3)
    assert worker.metrics["events"] == 1
    source.lost = False
    _steps(d, 3)
    assert worker.metrics["events"] == 3
    assert len(d.alerts) == 1
    assert worker.metrics["seek_gaps"] == 0


def test_slow_events_are_no_stall() -> None:
    """A step of many slow events is work, not a pause: the timers must go on."""
    d = _Deployment(ABSENCE)

    worker, source = _member(d)
    d.produce(0, t="A")
    _steps(d, 1)
    real = d.clock.now_ms
    d.clock.now_ms = lambda: (d.clock.advance(400), real())[1]  # type: ignore[method-assign]
    for _ in range(40):
        d.produce(0, t="x")
    _steps(d, 3)
    assert worker.metrics["stalls"] == 0
    assert source.confirmations == 0
    assert len(d.alerts) == 1


def test_a_source_that_never_loses_anything_is_not_asked() -> None:
    """``MemorySource`` returns everything at once: a jump of the clock is just time passing."""
    d = _Deployment(ABSENCE)
    d.start()
    d.produce(0, t="A")
    d.run()
    d.clock.advance(STALL_MS)
    d.run()
    assert len(d.alerts) == 1
    assert d.worker.metrics["stalls"] == 0


def test_the_watermark_is_not_ahead_of_the_poll() -> None:
    """Time that passes after the poll says nothing about events that arrived in it."""
    d = _Deployment(ABSENCE)
    worker, source = _member(d)
    d.produce(0, t="A")
    _tick(d, 7)
    d.clock.advance(1000)

    def slow() -> None:
        d.clock.advance(4500)  # below the limit of a stall
        d.produce(0, t="B")

    source.on_poll = slow
    _steps(d, 1)
    assert d.clock.now_ms() > T0 + 11_000  # the deadline has passed, but B was not polled yet
    assert d.alerts == []
    assert worker.metrics["stalls"] == 0


# ------------------------------------------------------------ the Kafka source
def _kafka(cluster: FakeCluster, **config: Any) -> tuple[KafkaSource, FakeConsumer]:
    made: list[FakeConsumer] = []

    def factory(conf: dict[str, Any]) -> FakeConsumer:
        made.append(FakeConsumer(conf, cluster))
        return made[-1]

    return KafkaSource("b:9092", "g", ["t"], config=config, consumer_factory=factory), made[0]


def test_kafka_confirms_by_committing_the_restore_point_again() -> None:
    cluster = FakeCluster()
    for _ in range(9):
        cluster.produce("t", 0, b"k", b"{}")
    src, consumer = _kafka(cluster)
    assert src.confirm_ownership()  # nothing owned, nothing to ask
    assert consumer.commits == []
    src.on_rebalance(lambda tps: None, lambda tps: [src.seek(*tp, 4) for tp in tps] and None)
    consumer.rebalance("assign", [TP])
    src.poll()
    assert src.confirm_ownership()
    src.commit({TP: 7})
    assert src.confirm_ownership()
    assert consumer.commits == [[("t", 0, 4)], [("t", 0, 7)], [("t", 0, 7)]]

    def refused(offsets: Any, asynchronous: bool = True) -> Any:
        raise FakeKafkaException("UNKNOWN_MEMBER_ID")

    consumer.commit = refused  # type: ignore[method-assign]
    assert not src.confirm_ownership()
    consumer.rebalance("lost", [TP])
    src.poll()
    assert src.confirm_ownership()


@pytest.mark.parametrize(
    ("config", "expected"),
    [
        ({}, 5000),
        ({"session.timeout.ms": 6000}, 3000),
        ({"session.timeout.ms": "10000"}, 5000),
        ({"session.timeout.ms": 6000, "max.poll.interval.ms": "7000"}, 3000),
    ],
)
def test_the_limit_of_a_stall_follows_the_session_timeout(
    config: dict[str, Any], expected: int
) -> None:
    assert _kafka(FakeCluster(), **config)[0].stall_ms == expected


def test_the_consumer_gives_up_on_a_hung_broker_early() -> None:
    """While a fetch waits for it, the timers go on: an absence would alert although the
    cancelling event is already stored on the new leader."""
    assert _kafka(FakeCluster())[1].conf["socket.timeout.ms"] == 10_000
    config = {"socket.timeout.ms": "30000"}
    assert _kafka(FakeCluster(), **config)[1].conf["socket.timeout.ms"] == "30000"


def test_the_consumer_asks_often_who_the_leader_is() -> None:
    """A leader that is cut off from the other brokers goes on answering that there is nothing new.
    The consumer learns of the new leader from the other brokers that it is connected to, but asks
    only every five minutes by default."""
    name = "topic.metadata.refresh.interval.ms"
    assert _kafka(FakeCluster())[1].conf[name] == 10_000
    assert _kafka(FakeCluster(), **{name: "30000"})[1].conf[name] == "30000"


# ------------------------------------------------------------ the alert producer
def test_the_alert_producer_gives_up_on_a_hung_broker_early() -> None:
    def sink(**config: Any) -> KafkaSink:
        return KafkaSink("b:9092", config=config, producer_factory=FakeProducer)

    assert sink().config["socket.timeout.ms"] == 10_000
    assert sink(**{"socket.timeout.ms": "30000"}).config["socket.timeout.ms"] == "30000"


def test_a_flush_that_times_out_does_not_use_up_the_time_of_a_run() -> None:
    """Every flush blocks for 10 s and fails; the partition is rebuilt from its snapshot."""

    class _Blocked(MemorySink):
        blocked = False

        def flush(self) -> None:
            if self.blocked:
                d.clock.advance(10_000)
                raise TransientSinkError("1 message left")

    d = _Deployment(ABSENCE)
    d.sink = sink = _Blocked()
    _member(d)
    d.produce(0, t="A")
    _tick(d, 2)
    sink.blocked = True
    d.produce(0, t="x")
    _tick(d, 3)
    d.produce(0, t="B")
    sink.blocked = False
    _tick(d, 30)
    assert d.alerts == []

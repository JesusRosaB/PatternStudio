"""Task 7 (Plan 3), worker side: pause while backing off, seek gap detection, fenced member
snapshot overwrite and thread-safe metrics publication."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from typing import Any

import pytest

from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule
from patternstudio.runtime import (
    CommitFailedError,
    ManualClock,
    MemoryBroker,
    MemoryRuleFeed,
    MemorySink,
    MemorySnapshotStore,
    MemorySource,
    Record,
    RuleUpdate,
    Worker,
    WorkerConfig,
)
from patternstudio.runtime.metrics import Metrics

TP = ("t", 0)


def _event_rule(rule_id: str = "a", t: str = "A") -> Rule:
    return Rule.model_validate(
        {
            "id": rule_id,
            "name": rule_id,
            "pattern": {
                "kind": "event",
                "where": {"kind": "cmp", "field": "t", "op": "==", "value": t},
            },
        }
    )


def _val(**event: Any) -> bytes:
    return json.dumps(event).encode()


def _worker(
    source: Any,
    broker: MemoryBroker,
    *,
    sink: Any = None,
    store: Any = None,
    clock: ManualClock | None = None,
    feed: Any = None,
    **cfg: Any,
) -> Worker:
    cfg.setdefault("watermark", None)
    return Worker(
        source,
        MemoryRuleFeed(broker) if feed is None else feed,
        MemorySink() if sink is None else sink,
        MemorySnapshotStore() if store is None else store,
        ManualClock() if clock is None else clock,
        WorkerConfig(topics={"t": "default"}, **cfg),
    )


def _drain(worker: Worker, limit: int = 100) -> None:
    for _ in range(limit):
        if worker.step() == 0:
            return


def _offsets(matches: list[Match]) -> set[int]:
    out: set[int] = set()
    for m in matches:
        for event_id in m.event_ids:
            assert isinstance(event_id, str)
            out.add(int(event_id.rsplit(":", 1)[1]))
    return out


class _OutageSink(MemorySink):
    def __init__(self) -> None:
        super().__init__()
        self.down = True

    def emit(self, match: Match) -> None:
        if self.down:
            raise ConnectionError("sink unreachable")
        super().emit(match)


# ------------------------------------------------------------------ pause / resume
def test_backing_off_partition_is_paused_then_resumed() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("a", _event_rule(), 1))
    broker.produce("t", None, _val(t="A"))
    source = broker.join("g", "w1")
    sink = _OutageSink()
    clock = ManualClock(0)
    worker = _worker(source, broker, sink=sink, clock=clock)
    worker.step()  # first failure: rebuilt at once
    worker.step()  # second failure: delayed rebuild
    assert worker.backing_off()
    assert source.paused() == {TP}
    assert worker.paused_partitions() == {TP}
    for i in range(5):
        broker.produce("t", None, _val(t="A", n=i))
    discarded = worker.metrics["records_discarded"]
    assert worker.step() == 0
    assert worker.metrics["records_discarded"] == discarded  # nothing fetched while paused
    sink.down = False
    clock.advance(10_000)
    _drain(worker)
    assert source.paused() == set()
    assert worker.paused_partitions() == set()
    assert _offsets(sink.matches) == set(range(6))


def test_released_partition_is_resumed_and_forgotten() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("a", _event_rule(), 1))
    broker.produce("t", None, _val(t="A"))
    source = broker.join("g", "w1")
    resumed: list[tuple[str, int]] = []
    real_resume = source.resume

    def _resume(topic: str, partition: int) -> None:
        resumed.append((topic, partition))
        real_resume(topic, partition)

    source.resume = _resume  # type: ignore[method-assign]
    worker = _worker(source, broker, sink=_OutageSink(), clock=ManualClock(0))
    worker.step()
    worker.step()
    assert worker.paused_partitions() == {TP}
    broker.leave("g", "w1")  # graceful: revoke callback
    assert worker.paused_partitions() == set()
    assert resumed == [TP]


def test_pause_failure_is_tolerated() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("a", _event_rule(), 1))
    broker.produce("t", None, _val(t="A"))
    source = broker.join("g", "w1")

    def _pause(topic: str, partition: int) -> None:
        raise RuntimeError("pause unsupported")

    source.pause = _pause  # type: ignore[method-assign]
    worker = _worker(source, broker, sink=_OutageSink(), clock=ManualClock(0))
    worker.step()
    worker.step()
    assert worker.backing_off()
    assert worker.paused_partitions() == set()


# ------------------------------------------------------------------ seek gap detection
class _IgnoreFirstSeek:
    """Delegates to a ``MemorySource`` but silently ignores the first seek of each partition
    (like a consumer that starts fetching at the committed offset before a deferred seek)."""

    def __init__(self, inner: MemorySource) -> None:
        self._inner = inner
        self.ignored: list[tuple[str, int, int]] = []
        self.seeks: list[tuple[str, int, int]] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def seek(self, topic: str, partition: int, offset: int) -> None:
        self.seeks.append((topic, partition, offset))
        if not any(t == topic and p == partition for t, p, _ in self.ignored):
            self.ignored.append((topic, partition, offset))
            return
        self._inner.seek(topic, partition, offset)


def test_ignored_first_seek_is_detected_and_sought_again() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("a", _event_rule(), 1))
    for i in range(8):
        broker.produce("t", None, _val(t="A", n=i))
    store = MemorySnapshotStore()
    first_sink = MemorySink()
    src1 = broker.join("g", "w1")
    w1 = _worker(src1, broker, sink=first_sink, store=store, snapshot_every_events=2, poll_max=2)
    w1.step()  # offsets 0, 1 -> snapshot + commit at 2
    assert store.load("t", 0) is not None
    src1.commit({TP: 5})  # committed offset ahead of the snapshot (another store, a lost save)
    broker.leave("g", "w1", graceful=False)
    src2 = _IgnoreFirstSeek(broker.join("g", "w2"))
    sink = MemorySink()
    w2 = _worker(src2, broker, sink=sink, store=store)
    _drain(w2)
    assert src2.ignored == [("t", 0, 2)]
    assert w2.metrics["seek_gaps"] == 1
    assert w2.metrics["seek_gaps_accepted"] == 0
    # without the check offsets 2..4 would have been skipped
    assert _offsets(first_sink.matches) | _offsets(sink.matches) == set(range(8))
    assert _offsets(sink.matches) == set(range(2, 8))


class _ListSource:
    """A minimal ``Source`` over fixed per-partition logs whose offsets may have holes
    (log compaction); owns every partition from the start."""

    def __init__(self, logs: Mapping[tuple[str, int], list[int]], committed: int | None) -> None:
        self.logs = {
            tp: [Record(tp[0], tp[1], o, None, _val(t="A", o=o), 0) for o in offsets]
            for tp, offsets in logs.items()
        }
        self.pos = dict.fromkeys(self.logs, 0)
        self._committed = committed
        self.seeks: list[tuple[str, int, int]] = []

    def assign(self) -> set[tuple[str, int]]:
        return set(self.logs)

    def poll(self, max_records: int = 500) -> list[Record]:
        out: list[Record] = []
        for tp, log in sorted(self.logs.items()):
            for rec in log:
                if rec.offset >= self.pos[tp] and len(out) < max_records:
                    out.append(rec)
                    self.pos[tp] = rec.offset + 1
        return out

    def seek(self, topic: str, partition: int, offset: int) -> None:
        self.seeks.append((topic, partition, offset))
        self.pos[(topic, partition)] = offset

    def commit(self, offsets: Mapping[tuple[str, int], int]) -> None:
        pass

    def committed(self, topic: str, partition: int) -> int | None:
        return self._committed

    def on_rebalance(
        self,
        revoked: Callable[[set[tuple[str, int]]], None],
        assigned: Callable[[set[tuple[str, int]]], None],
    ) -> None:
        pass


def test_real_hole_after_seek_is_accepted_after_one_reseek() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("a", _event_rule(), 1))
    source = _ListSource({TP: [0, 1, 4, 5]}, committed=2)  # 2 and 3 compacted away
    sink = MemorySink()
    worker = _worker(source, broker, sink=sink)
    _drain(worker)
    assert worker.metrics["seek_gaps"] == 1
    assert worker.metrics["seek_gaps_accepted"] == 1
    assert source.seeks == [("t", 0, 2), ("t", 0, 2)]
    assert _offsets(sink.matches) == {4, 5}
    assert worker.partition_runtimes[TP].next_offset == 6


def test_gaps_later_in_the_log_are_not_checked() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("a", _event_rule(), 1))
    source = _ListSource({TP: [0, 1, 2, 7, 8]}, committed=None)
    sink = MemorySink()
    worker = _worker(source, broker, sink=sink, poll_max=2)
    _drain(worker)
    assert worker.metrics["seek_gaps"] == 0
    assert worker.metrics["seek_gaps_accepted"] == 0
    assert source.seeks == [("t", 0, 0)]
    assert _offsets(sink.matches) == {0, 1, 2, 7, 8}


class _DeferredSeekSource(_ListSource):
    """Every seek is applied only ``delay`` polls later and, meanwhile, records keep coming
    from the old position; ``seek_pending`` reports it (no source-side filtering)."""

    def __init__(self, logs: Mapping[tuple[str, int], list[int]], start: int, delay: int) -> None:
        super().__init__(logs, committed=None)
        self.pos = dict.fromkeys(self.logs, start)
        self.delay = delay
        self.pending: dict[tuple[str, int], tuple[int, int]] = {}

    def seek(self, topic: str, partition: int, offset: int) -> None:
        self.seeks.append((topic, partition, offset))
        self.pending[(topic, partition)] = (offset, self.delay)

    def seek_pending(self, topic: str, partition: int) -> bool:
        return (topic, partition) in self.pending

    def poll(self, max_records: int = 500) -> list[Record]:
        for tp, (offset, left) in list(self.pending.items()):
            if left <= 0:
                self.pos[tp] = offset
                del self.pending[tp]
            else:
                self.pending[tp] = (offset, left - 1)
        return super().poll(max_records)


@pytest.mark.parametrize("delay", [1, 3])
def test_gap_never_accepted_while_the_source_reports_a_pending_seek(delay: int) -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("a", _event_rule(), 1))
    source = _DeferredSeekSource({TP: list(range(10))}, start=4, delay=delay)
    sink = MemorySink()
    worker = _worker(source, broker, sink=sink, poll_max=2)
    _drain(worker)
    assert worker.metrics["seek_gaps_accepted"] == 0
    assert worker.metrics["seek_pending_discards"] >= 1
    assert _offsets(sink.matches) == set(range(10))
    assert source.seeks == [("t", 0, 0)]  # no re-seek while the first one is pending


def test_records_below_next_offset_keep_the_check_armed() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("a", _event_rule(), 1))
    for i in range(6):
        broker.produce("t", None, _val(t="A", n=i))
    store = MemorySnapshotStore()
    src1 = broker.join("g", "w1")
    w1 = _worker(src1, broker, store=store, snapshot_every_events=3, poll_max=3)
    w1.step()  # snapshot + commit at 3
    src1.commit({TP: 1})  # committed behind the snapshot
    broker.leave("g", "w1", graceful=False)
    src2 = _IgnoreFirstSeek(broker.join("g", "w2"))  # starts at 1, below next_offset 3
    sink = MemorySink()
    w2 = _worker(src2, broker, sink=sink, store=store)
    _drain(w2)
    assert w2.metrics["seek_gaps"] == 0
    assert _offsets(sink.matches) == {3, 4, 5}


# ------------------------------------------------------------------ fenced member
class _ZombieSource:
    """Delegates to a ``MemorySource`` but never learns about revocations: ``assign()`` keeps
    reporting the partitions of its first assignment (a member fenced without a callback)."""

    def __init__(self, inner: MemorySource) -> None:
        self._inner = inner
        self._owned: set[tuple[str, int]] = set()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def assign(self) -> set[tuple[str, int]]:
        return set(self._owned)

    def on_rebalance(
        self,
        revoked: Callable[[set[tuple[str, int]]], None],
        assigned: Callable[[set[tuple[str, int]]], None],
    ) -> None:
        def _assigned(tps: set[tuple[str, int]]) -> None:
            self._owned |= tps
            assigned(tps)

        self._inner.on_rebalance(lambda tps: None, _assigned)


def test_fenced_member_overwriting_a_newer_snapshot_only_causes_replay() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("a", _event_rule(), 1))
    for i in range(4):
        broker.produce("t", None, _val(t="A", n=i))
    store = MemorySnapshotStore()  # shared by every member
    sinks = [MemorySink() for _ in range(3)]
    zombie = _worker(
        _ZombieSource(broker.join("g", "z")), broker, sink=sinks[0], store=store,
        snapshot_every_events=2,
    )  # fmt: skip
    _drain(zombie)
    assert store.load("t", 0)["next_offset"] == 4  # type: ignore[index]
    src_b = broker.join("g", "b")  # sorts first: takes the partition; z never notices
    for i in range(4, 8):
        broker.produce("t", None, _val(t="A", n=i))
    owner = _worker(src_b, broker, sink=sinks[1], store=store, snapshot_every_events=2)
    _drain(owner)
    assert store.load("t", 0)["next_offset"] == 8  # type: ignore[index]
    zombie.stop()  # saves its stale snapshot over the owner's, its commit is fenced
    assert store.load("t", 0)["next_offset"] == 4  # type: ignore[index]
    assert zombie.metrics["commit_failures"] == 1
    assert broker.committed("g", "t", 0) == 8
    broker.leave("g", "b", graceful=False)  # the owner crashes
    for i in range(8, 10):
        broker.produce("t", None, _val(t="A", n=i))
    successor = _worker(broker.join("g", "c"), broker, sink=sinks[2], store=store)
    _drain(successor)
    ids = [m.match_id for s in sinks for m in s.matches]
    assert set().union(*(_offsets(s.matches) for s in sinks)) == set(range(10))
    assert _offsets(sinks[2].matches) == set(range(4, 10))  # replayed from the stale snapshot
    assert len(set(ids)) == 10  # replays carry the same match ids: a DedupSink drops them


def test_commit_failed_error_is_the_fencing_signal() -> None:
    broker = MemoryBroker({"t": 1})
    src = broker.join("g", "z")
    src.poll()
    broker.join("g", "b")
    with pytest.raises(CommitFailedError):
        src.commit({TP: 1})


# ------------------------------------------------------------------ metrics publication
def test_metrics_published_on_the_worker_thread_at_most_every_interval() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("a", _event_rule(), 1))
    broker.produce("t", None, _val(t="A"))
    clock = ManualClock(0)
    worker = _worker(broker.join("g", "w1"), broker, clock=clock, metrics_interval_ms=1000)
    assert worker.metrics_text == ""
    worker.step()
    first = worker.metrics_text
    assert "patternstudio_records_total 1" in first
    broker.produce("t", None, _val(t="A"))
    worker.step()
    assert worker.metrics_text is first  # interval not elapsed: not re-rendered
    clock.advance(1000)
    worker.step()
    assert "patternstudio_records_total 2" in worker.metrics_text


def test_metrics_not_published_without_interval_unless_asked() -> None:
    broker = MemoryBroker({"t": 1})
    broker.produce("t", None, _val(t="A"))
    worker = _worker(broker.join("g", "w1"), broker)
    _drain(worker)
    assert worker.metrics_text == ""
    text = worker.publish_metrics()
    assert text == worker.metrics_text
    assert text == Metrics.from_worker(worker).render_prometheus()


def test_metrics_published_while_waiting_for_the_rule_feed() -> None:
    class _NeverCaughtUp:
        def poll(self) -> list[RuleUpdate]:
            return []

        def caught_up(self) -> bool:
            return False

    broker = MemoryBroker({"t": 1})
    worker = _worker(broker.join("g", "w1"), broker, feed=_NeverCaughtUp(), metrics_interval_ms=10)
    worker.step()
    assert "patternstudio_records_total 0" in worker.metrics_text


def test_failing_metrics_publication_never_breaks_a_step(monkeypatch: pytest.MonkeyPatch) -> None:
    def _boom(cls: Any, worker: Any, prefix: str = "x") -> Any:
        raise RuntimeError("render failed")

    monkeypatch.setattr(Metrics, "from_worker", classmethod(_boom))
    broker = MemoryBroker({"t": 1})
    broker.produce("t", None, _val(t="A"))
    clock = ManualClock(0)
    worker = _worker(broker.join("g", "w1"), broker, clock=clock, metrics_interval_ms=5)
    worker.step()
    worker.step()  # not retried before the interval
    assert worker.metrics["metrics_publish_failures"] == 1
    clock.advance(5)
    worker.step()
    assert worker.metrics["metrics_publish_failures"] == 2


def test_metrics_interval_is_validated() -> None:
    with pytest.raises(ValueError, match="metrics_interval_ms"):
        WorkerConfig(topics={"t": "s"}, metrics_interval_ms=0)


# ------------------------------------------------------------------ lag budget, resume order
class _SlowCachedEnd:
    """``cached_end_offset`` takes 1.5 s of (fake) wall time per call; ``end_offset`` must
    not be used for lag."""

    def __init__(self, inner: MemorySource, broker: MemoryBroker, now: list[float]) -> None:
        self._inner = inner
        self._broker = broker
        self._now = now
        self.calls = 0

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def cached_end_offset(self, topic: str, partition: int) -> int:
        self.calls += 1
        self._now[0] += 1.5
        return self._broker.end_offset(topic, partition)

    def end_offset(self, topic: str, partition: int) -> int:
        return self._broker.end_offset(topic, partition)


def test_partition_lag_prefers_cached_end_offset_and_respects_the_time_budget() -> None:
    broker = MemoryBroker({"t": 3})
    for i in range(3):
        broker.produce("t", None, _val(t="A", n=i))
    now = [0.0]
    source = _SlowCachedEnd(broker.join("g", "w1"), broker, now)
    worker = _worker(source, broker, metrics_lag_budget_ms=2000, metrics_interval_ms=10)
    worker._monotonic = lambda: now[0]
    _drain(worker)
    calls = source.calls
    lag = worker.partition_lag()
    assert len(lag) == 2  # 0 s, 1.5 s: asked; 3.0 s > 2 s budget: the third is left out
    assert source.calls == calls + 2
    assert worker.metrics["metrics_publish_timeouts"] >= 1
    text = worker.publish_metrics()
    assert "patternstudio_metrics_publish_timeouts_total" in text


def test_metrics_lag_budget_is_validated() -> None:
    with pytest.raises(ValueError, match="metrics_lag_budget_ms"):
        WorkerConfig(topics={"t": "s"}, metrics_lag_budget_ms=0)


def test_rebuilt_partition_is_resumed_before_the_seek() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("a", _event_rule(), 1))
    broker.produce("t", None, _val(t="A"))
    inner = broker.join("g", "w1")
    calls: list[str] = []

    class _Recording:
        def __getattr__(self, name: str) -> Any:
            return getattr(inner, name)

        def seek(self, topic: str, partition: int, offset: int) -> None:
            calls.append("seek")
            inner.seek(topic, partition, offset)

        def resume(self, topic: str, partition: int) -> None:
            calls.append("resume")
            inner.resume(topic, partition)

        def pause(self, topic: str, partition: int) -> None:
            calls.append("pause")
            inner.pause(topic, partition)

    sink = _OutageSink()
    clock = ManualClock(0)
    worker = _worker(_Recording(), broker, sink=sink, clock=clock)
    worker.step()
    worker.step()  # second failure: paused while backing off
    assert calls[-1] == "pause"
    calls.clear()
    sink.down = False
    clock.advance(10_000)
    worker.step()
    assert calls[:2] == ["resume", "seek"]


def test_component_metrics_exported_as_gauges() -> None:
    class _SinkWithMetrics(MemorySink):
        def metrics(self) -> dict[str, int]:
            return {"permanent_errors": 2, "fatal": 0}

    broker = MemoryBroker({"t": 1})
    worker = _worker(broker.join("g", "w1"), broker, sink=_SinkWithMetrics())
    snap = Metrics.from_worker(worker).snapshot()
    assert snap["sink_permanent_errors"] == 2
    assert snap["sink_fatal"] == 0


def test_source_metrics_exported_with_source_prefix() -> None:
    broker = MemoryBroker({"t": 1})
    inner = broker.join("g", "w1")

    class _SourceWithMetrics:
        def __getattr__(self, name: str) -> Any:
            return getattr(inner, name)

        def metrics(self) -> dict[str, int]:
            return {"consumer_errors": 3, "pending_seeks": 1}

    worker = _worker(_SourceWithMetrics(), broker)
    snap = Metrics.from_worker(worker).snapshot()
    assert snap["source_consumer_errors"] == 3
    assert snap["source_pending_seeks"] == 1
    assert "patternstudio_source_pending_seeks 1" in (
        Metrics.from_worker(worker).render_prometheus().splitlines()
    )

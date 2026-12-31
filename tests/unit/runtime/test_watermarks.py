"""Task 5 (Plan 3): processing- and event-time watermarks driving engine timers.

The worker advances each owned partition's watermark after every step through its
:class:`WatermarkPolicy`; deadlines (absence, ``within`` expiry) and state TTL ride on it.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, ClassVar

import pytest

from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule
from patternstudio.runtime import (
    DedupSink,
    EventTimeWatermark,
    ManualClock,
    MemoryBroker,
    MemoryRuleFeed,
    MemorySink,
    MemorySnapshotStore,
    PartitionRuntime,
    ProcessingTimeWatermark,
    RuleUpdate,
    Worker,
    WorkerConfig,
)
from patternstudio.runtime.watermark import WatermarkPolicy


# ------------------------------------------------------------------ helpers
def _is(t: str) -> dict[str, Any]:
    return {"kind": "cmp", "field": "t", "op": "==", "value": t}


def _step(t: str, mode: str = "match") -> dict[str, Any]:
    return {"event": {"kind": "event", "where": _is(t)}, "mode": mode}


def _absent_rule(semantics: str = "processing", within: int = 3000) -> Rule:
    """A not followed by B for the same ``k`` within ``within`` ms."""
    return Rule.model_validate(
        {
            "id": "absent",
            "name": "absent",
            "pattern": {
                "kind": "sequence",
                "steps": [_step("A"), _step("B", mode="not")],
                "within_ms": within,
            },
            "partition_by": ["k"],
            "time_semantics": semantics,
        }
    )


def _open_seq_rule() -> Rule:
    """A then B, no ``within``: an A leaves a slot with no deadline (only TTL frees it)."""
    return Rule.model_validate(
        {
            "id": "open",
            "name": "open",
            "pattern": {"kind": "sequence", "steps": [_step("A"), _step("B")]},
            "partition_by": ["k"],
        }
    )


def _val(**event: Any) -> bytes:
    return json.dumps(event).encode()


def _cfg(**kw: Any) -> WorkerConfig:
    return WorkerConfig(topics={"t": "default"}, **kw)


def _worker(
    broker: MemoryBroker,
    clock: ManualClock,
    sink: Any,
    *,
    member: str = "w1",
    store: Any = None,
    cfg: WorkerConfig | None = None,
) -> Worker:
    return Worker(
        broker.join("g", member),
        MemoryRuleFeed(broker),
        sink,
        MemorySnapshotStore() if store is None else store,
        clock,
        _cfg() if cfg is None else cfg,
    )


def _drain(w: Worker, max_steps: int = 1000) -> None:
    for _ in range(max_steps):
        if w.step() == 0 and w.step() == 0:
            return
    raise AssertionError("worker did not go idle")


def _broker(rule: Rule, partitions: int = 1) -> MemoryBroker:
    broker = MemoryBroker({"t": partitions})
    broker.publish_rule(RuleUpdate(rule.id, rule, 1))
    return broker


class _Crash(BaseException):
    pass


# ------------------------------------------------------------------ brief tests
def test_processing_time_absence_fires_on_tick_without_events() -> None:
    broker = _broker(_absent_rule())
    broker.produce("t", None, _val(t="A", k="x"), ts_ms=0)
    clock = ManualClock(0)
    sink = MemorySink()
    w = _worker(broker, clock, sink, cfg=_cfg(watermark=ProcessingTimeWatermark(tick_ms=1000)))
    _drain(w)
    assert sink.matches == []
    clock.advance(2000)
    assert w.step() == 0
    assert sink.matches == []  # deadline 3000 not reached
    clock.advance(500)
    w.step()  # less than one tick since the last watermark: no advance
    assert w.partition_runtimes[("t", 0)].watermark == 2000
    clock.advance(500)
    assert w.step() == 0  # no record polled: the tick alone fires the absence
    assert len(sink.matches) == 1
    m = sink.matches[0]
    assert (m.rule_id, m.ts_ms, m.event_ids) == ("absent", 3000, ("t:0:0",))
    assert m.details["absent"] is True
    assert w.metrics["matches"] == 1
    assert w.partition_runtimes[("t", 0)].watermark == 3000


def test_default_watermark_is_processing_time_and_none_disables() -> None:
    assert isinstance(_cfg().watermark, ProcessingTimeWatermark)
    assert _cfg().watermark is not _cfg().watermark  # no shared default instance
    broker = _broker(_absent_rule())
    broker.produce("t", None, _val(t="A", k="x"), ts_ms=0)
    clock = ManualClock(0)
    sink = MemorySink()
    w = _worker(broker, clock, sink, cfg=_cfg(watermark=None))
    _drain(w)
    clock.advance(100_000)
    _drain(w)
    assert sink.matches == []
    assert w.partition_runtimes[("t", 0)].watermark is None
    with pytest.raises(TypeError):
        _cfg(watermark=object())


def test_event_time_watermark_trails_max_ts_by_bound() -> None:
    policy = EventTimeWatermark(max_out_of_orderness_ms=500)
    assert isinstance(policy, WatermarkPolicy)
    assert policy.advance(0, None, 0) is None  # no event yet
    assert policy.advance(0, 1000, 0) == 499  # max ts - bound - 1
    assert policy.advance(0, 800, 10_000) is None  # out of order: max ts unchanged
    assert policy.advance(0, None, 99_999) is None  # no idle timeout: time alone is not enough
    assert policy.advance(0, 2000, 0) == 1499
    assert policy.advance(1, 700, 0) == 199  # partitions are independent
    assert policy.advance(0, -(2**63), 0) is None
    low = EventTimeWatermark(max_out_of_orderness_ms=10)
    assert low.advance(0, -(2**63), 0) == -(2**63)  # clamped to the int64 range

    # in the worker: the absence fires only once an event pushes the watermark to its deadline
    broker = _broker(_absent_rule("event"))
    sink = MemorySink()
    clock = ManualClock(0)
    cfg = _cfg(watermark=EventTimeWatermark(max_out_of_orderness_ms=500))
    w = _worker(broker, clock, sink, cfg=cfg)
    broker.produce("t", None, _val(t="A", k="x", timestamp=1000))
    broker.produce("t", None, _val(t="C", k="y", timestamp=4400))
    _drain(w)
    clock.advance(1_000_000)  # processing time is irrelevant for an event-time watermark
    _drain(w)
    assert sink.matches == []
    assert w.partition_runtimes[("t", 0)].watermark == 3899
    broker.produce("t", None, _val(t="C", k="y", timestamp=4500))
    _drain(w)
    assert w.partition_runtimes[("t", 0)].watermark == 3999  # an event at 4000 may still come
    assert sink.matches == []
    broker.produce("t", None, _val(t="C", k="y", timestamp=4501))
    _drain(w)
    assert [(m.rule_id, m.ts_ms, m.event_ids) for m in sink.matches] == [
        ("absent", 4000, ("t:0:0",))
    ]


def test_watermark_never_decreases_on_clock_jump_back() -> None:
    policy = ProcessingTimeWatermark(tick_ms=1000)
    assert policy.advance(0, None, 5000) == 5000
    assert policy.advance(0, None, 1000) is None  # jump back
    assert policy.advance(0, None, 2500) is None  # interval restarted at 1000, below 5000
    assert policy.advance(0, None, 6000) == 6000

    broker = _broker(_absent_rule())
    clock = ManualClock(4000)
    sink = MemorySink()
    w = _worker(broker, clock, sink, cfg=_cfg(watermark=ProcessingTimeWatermark(tick_ms=1)))
    broker.produce("t", None, _val(t="A", k="x"))  # arrives at 4000: deadline 7000
    _drain(w)
    clock.set(5000)
    _drain(w)
    rt = w.partition_runtimes[("t", 0)]
    assert rt.watermark == 5000
    clock.set(0)
    _drain(w)
    assert rt.watermark == 5000
    assert rt.engine.snapshot()["watermark"] == 5000
    clock.set(6999)
    _drain(w)
    assert rt.watermark == 6999 and sink.matches == []
    clock.set(7000)
    _drain(w)
    assert len(sink.matches) == 1


def test_idle_partition_with_timeout_advances_and_without_timeout_does_not() -> None:
    idle = EventTimeWatermark(max_out_of_orderness_ms=100, idle_timeout_ms=1000)
    assert idle.advance(0, 5000, 0) == 4899
    assert idle.advance(0, None, 999) is None  # not idle yet
    # idle: wm = max(wm, now - idle_timeout - bound - 1) = 10_000 - 1000 - 100 - 1
    assert idle.advance(0, None, 10_000) == 8899
    assert idle.advance(0, None, 10_000) is None
    assert idle.advance(0, 6000, 10_500) is None  # activity again; max ts 6000 - 101 < wm
    assert idle.advance(0, None, 11_000) is None  # 500 ms since the last record
    assert idle.advance(0, None, 12_000) == 10_899
    # a partition never seen counts as idle from its first call
    assert idle.advance(3, None, 50_000) is None
    assert idle.advance(3, None, 51_000) == 49_899
    # clock jumping back restarts the idle interval and never lowers the watermark
    assert idle.advance(3, None, 0) is None
    assert idle.advance(3, None, 900) is None
    never = EventTimeWatermark(max_out_of_orderness_ms=100)
    assert never.advance(0, 5000, 0) == 4899
    assert never.advance(0, None, 10**9) is None

    def run(policy: EventTimeWatermark) -> list[Match]:
        broker = _broker(_absent_rule("event"), partitions=2)
        clock = ManualClock(0)
        sink = MemorySink()
        w = _worker(broker, clock, sink, cfg=_cfg(watermark=policy))
        broker.produce("t", b"a", _val(t="A", k="x", timestamp=1000))
        _drain(w)
        clock.advance(60_000)
        _drain(w)
        return sink.matches

    fired = run(EventTimeWatermark(max_out_of_orderness_ms=100, idle_timeout_ms=5000))
    assert [(m.rule_id, m.ts_ms) for m in fired] == [("absent", 4000)]
    assert run(EventTimeWatermark(max_out_of_orderness_ms=100)) == []


def _close_rule(semantics: str = "processing") -> Rule:
    """A tumbling window of 10 s that alerts once, at its close, if it counted an event."""
    return Rule.model_validate(
        {
            "id": "close",
            "name": "close",
            "pattern": {
                "kind": "window",
                "window": {"type": "tumbling", "size_ms": 10_000},
                "field": "t",
                "agg": "count",
                "op": ">=",
                "value": 1,
                "emit": "on_close",
            },
            "partition_by": ["k"],
            "time_semantics": semantics,
        }
    )


def test_an_idle_event_time_partition_closes_its_window() -> None:
    """R8 of 3.0: in event time the idle timeout fires a close, as it fires an absence."""

    def run(policy: EventTimeWatermark) -> list[Match]:
        broker = _broker(_close_rule("event"), partitions=2)
        clock = ManualClock(0)
        sink = MemorySink()
        w = _worker(broker, clock, sink, cfg=_cfg(watermark=policy))
        broker.produce("t", b"a", _val(t=1, k="x", timestamp=1000))  # bucket [0 s, 10 s)
        _drain(w)
        clock.advance(60_000)  # no event follows
        _drain(w)
        return sink.matches

    fired = run(EventTimeWatermark(max_out_of_orderness_ms=100, idle_timeout_ms=5000))
    assert [(m.rule_id, m.ts_ms, m.details["count"]) for m in fired] == [("close", 10_000, 1)]
    assert run(EventTimeWatermark(max_out_of_orderness_ms=100)) == []  # without it: never


def test_a_step_back_delays_a_close_by_its_size() -> None:
    """Processing time: the clock goes back from 5 s to 0 s while the bucket of [0 s, 10 s) is
    open. The close fires when the clock shows 10 s again: 10 s after the step, where it would
    have come 5 s after it without the step. The watermark stays at 5 s meanwhile."""
    broker = _broker(_close_rule())
    clock = ManualClock(4000)
    sink = MemorySink()
    w = _worker(broker, clock, sink, cfg=_cfg(watermark=ProcessingTimeWatermark(tick_ms=1)))
    broker.produce("t", None, _val(t=1, k="x"))  # arrives at 4 s
    _drain(w)
    clock.set(5000)
    _drain(w)
    rt = w.partition_runtimes[("t", 0)]
    assert rt.watermark == 5000
    clock.set(0)  # the step back
    _drain(w)
    assert rt.watermark == 5000
    clock.set(9999)
    _drain(w)
    assert sink.matches == []
    clock.set(10_000)
    _drain(w)
    assert [(m.rule_id, m.ts_ms) for m in sink.matches] == [("close", 10_000)]


def test_watermark_matches_deduped_and_carry_ids_of_bound_events() -> None:
    broker = _broker(_absent_rule())
    broker.produce("t", b"k", _val(t="A", k="x"), ts_ms=0)
    broker.produce("t", b"k", _val(t="A", k="y"), ts_ms=10)
    store = MemorySnapshotStore()
    inner = MemorySink()
    raw: list[Match] = []

    class _Tee:
        def emit(self, m: Match) -> None:
            raw.append(m)
            dedup.emit(m)

        def flush(self) -> None:
            dedup.flush()

    dedup = DedupSink(inner)
    clock = ManualClock(0)
    cfg = _cfg(snapshot_every_events=1, snapshot_every_ms=10**9)
    w1 = _worker(broker, clock, _Tee(), store=store, cfg=cfg)
    _drain(w1)  # both A saved (snapshot_every_events=1), runs pending
    clock.advance(5000)
    w1.step()  # the watermark fires both absences; not yet checkpointed (dirty)
    assert sorted(m.event_ids for m in raw) == [("t:0:0",), ("t:0:1",)]
    assert w1._dirty == {("t", 0)}  # watermark matches are unsaved work
    broker.leave("g", "w1", graceful=False)  # crash: no checkpoint
    w2 = _worker(broker, clock, _Tee(), member="w2", store=store, cfg=cfg)
    _drain(w2)  # restored with both runs pending, and the 3 s they had left at the snapshot
    assert len(raw) == 2
    clock.advance(3000)
    w2.step()  # they fire again, same ids
    assert len(raw) == 4
    assert {m.match_id for m in raw[:2]} == {m.match_id for m in raw[2:]}
    assert dedup.suppressed == 2
    assert sorted(m.event_ids for m in inner.matches) == [("t:0:0",), ("t:0:1",)]


def test_ttl_eviction_runs_via_watermark_tick() -> None:
    broker = _broker(_open_seq_rule())
    broker.produce("t", None, _val(t="A", k="x"), ts_ms=0)
    clock = ManualClock(0)
    cfg = _cfg(state_ttl_ms=1000, watermark=ProcessingTimeWatermark(tick_ms=100))
    w = _worker(broker, clock, MemorySink(), cfg=cfg)
    _drain(w)
    rt = w.partition_runtimes[("t", 0)]
    assert rt.engine.state_size() == 1
    clock.advance(1000)
    w.step()  # cutoff 0: last_seen 0 is not older
    assert rt.engine.state_size() == 1
    clock.advance(1)
    w.step()
    clock.advance(100)
    w.step()
    assert rt.engine.state_size() == 0
    assert rt.engine.stats["evicted_partitions"] == 1


# ------------------------------------------------------------------ snapshot and recovery
def test_partition_snapshot_holds_watermark_and_old_snapshots_restore_none() -> None:
    rt = PartitionRuntime("t", 0, {"absent": _absent_rule()}, None)
    assert rt.watermark is None
    rt.engine.on_event({"t": "A", "k": "x"}, 0, "default", event_id="t:0:0")
    assert rt.advance_watermark(1000) == []
    assert rt.advance_watermark(1000) == []  # not strictly greater: ignored
    assert rt.advance_watermark(900) == []
    assert rt.watermark == 1000
    snap = json.loads(json.dumps(rt.snapshot()))
    assert snap["watermark"] == 1000
    again = PartitionRuntime.restore(snap, {}, None)
    assert again.watermark == 1000
    fired = again.advance_watermark(3000)
    assert [m.event_ids for m in fired] == [("t:0:0",)]
    del snap["watermark"]  # snapshot written before Task 5: seeded from the engine's
    old = PartitionRuntime.restore(snap, {}, None)
    assert old.watermark == 1000
    assert old.advance_watermark(1000) == []  # the engine's 1000 is not re-applied
    # never below the engine's watermark
    assert PartitionRuntime.restore(dict(snap, watermark=None), {}, None).watermark == 1000
    assert PartitionRuntime.restore(dict(snap, watermark=-5), {}, None).watermark == 1000
    assert PartitionRuntime.restore(dict(snap, watermark=2000), {}, None).watermark == 2000
    fresh = json.loads(json.dumps(PartitionRuntime("t", 0, {}, None).snapshot()))
    assert PartitionRuntime.restore(dict(fresh, watermark=-5), {}, None).watermark == -5
    del fresh["watermark"]
    assert PartitionRuntime.restore(fresh, {}, None).watermark is None


@pytest.mark.parametrize("bad", [True, 1.5, "1", [1], 2**63, -(2**63) - 1])
def test_restore_rejects_invalid_watermark(bad: Any) -> None:
    rt = PartitionRuntime("t", 0, {}, None)
    snap = json.loads(json.dumps(rt.snapshot()))
    snap["watermark"] = bad
    with pytest.raises(ValueError):
        PartitionRuntime.restore(snap, {}, None)


def test_advance_watermark_rejects_non_int() -> None:
    rt = PartitionRuntime("t", 0, {}, None)
    for bad in (True, 1.0, "1", 2**63):
        with pytest.raises(ValueError):
            rt.advance_watermark(bad)
    assert rt.watermark is None


def test_restored_partition_resumes_from_snapshot_watermark() -> None:
    broker = _broker(_absent_rule("event"))
    store = MemorySnapshotStore()
    policy = EventTimeWatermark(max_out_of_orderness_ms=0)
    broker.produce("t", None, _val(t="A", k="x", timestamp=1000))
    broker.produce("t", None, _val(t="C", k="z", timestamp=3000))
    clock = ManualClock(0)
    w1 = _worker(broker, clock, MemorySink(), store=store, cfg=_cfg(watermark=policy))
    _drain(w1)
    w1.stop()
    snap = store.load("t", 0)
    assert snap is not None and snap["watermark"] == 2999
    broker.leave("g", "w1", graceful=False)
    sink = MemorySink()
    w2 = _worker(broker, clock, sink, member="w2", store=store, cfg=_cfg(watermark=policy))
    _drain(w2)
    rt = w2.partition_runtimes[("t", 0)]
    assert rt.watermark == 2999
    broker.produce("t", None, _val(t="C", k="z", timestamp=2000))  # behind: no move back
    _drain(w2)
    assert rt.watermark == 2999 and sink.matches == []
    broker.produce("t", None, _val(t="C", k="z", timestamp=4000))
    _drain(w2)
    assert rt.watermark == 3999 and sink.matches == []  # an event at 4000 may still come
    broker.produce("t", None, _val(t="C", k="z", timestamp=4001))
    _drain(w2)
    assert rt.watermark == 4000
    assert [m.event_ids for m in sink.matches] == [("t:0:0",)]


def test_policy_state_is_per_partition_and_dropped_on_revoke() -> None:
    class _Spy:
        instances: ClassVar[list[_Spy]] = []

        def __init__(self) -> None:
            self.calls: list[tuple[int, int | None, int]] = []

        def __deepcopy__(self, memo: dict[int, Any]) -> _Spy:
            copy = _Spy()
            _Spy.instances.append(copy)
            return copy

        def advance(self, partition: int, event_ts: int | None, now_ms: int) -> int | None:
            self.calls.append((partition, event_ts, now_ms))
            return None

    broker = _broker(_absent_rule(), partitions=2)
    broker.produce("t", b"a", _val(t="A", k="x", timestamp=7), ts_ms=7)
    store = MemorySnapshotStore()
    cfg = _cfg(watermark=_Spy())
    _Spy.instances.clear()  # the config's own copyability check made one
    w1 = _worker(broker, ManualClock(0), MemorySink(), store=store, cfg=cfg)
    _drain(w1)
    first = list(_Spy.instances)
    assert len(first) == 2  # one private copy per owned partition
    assert {c[0] for c in first[0].calls} | {c[0] for c in first[1].calls} == {0, 1}
    assert any(c[1] == 7 for spy in first for c in spy.calls)
    w2 = _worker(broker, ManualClock(0), MemorySink(), member="w2", store=store, cfg=cfg)
    _drain(w1)
    _drain(w2)
    # the eager rebalance revoked both partitions, then gave one back: a fresh copy
    assert len(w1._wm_policies) == 1 and len(w2._wm_policies) == 1
    for w in (w1, w2):
        policy = next(iter(w._wm_policies.values()))
        assert all(policy is not old for old in first)


class _FlakyBuffered:
    """Buffers matches; the first flush drops the buffer and raises (lost deliveries)."""

    def __init__(self) -> None:
        self.buf: list[Match] = []
        self.durable: list[Match] = []
        self.fail = True

    def emit(self, m: Match) -> None:
        self.buf.append(m)

    def flush(self) -> None:
        if self.fail:
            self.fail = False
            self.buf = []
            raise RuntimeError("delivery failed")
        self.durable += self.buf
        self.buf = []


def test_watermark_matches_lost_by_failed_flush_are_replayed() -> None:
    broker = _broker(_absent_rule())
    broker.produce("t", None, _val(t="A", k="x"), ts_ms=0)
    store = MemorySnapshotStore()
    sink = _FlakyBuffered()
    sink.fail = False
    clock = ManualClock(0)
    cfg = _cfg(snapshot_every_ms=1000)
    w = _worker(broker, clock, sink, store=store, cfg=cfg)
    _drain(w)
    w.stop()  # good checkpoint: A's run pending in the snapshot
    sink.fail = True
    clock.advance(5000)
    # the absence fires (buffered), the partition is dirty, the time-based checkpoint is
    # due: the flush fails and drops the match, the partition is reset
    w.step()
    assert sink.durable == []
    assert w.metrics["checkpoint_failures"] == 1
    assert w.metrics["partition_resets"] == 1
    assert w.metrics["checkpoints"] == 1
    w.step()  # replay from the snapshot: the watermark fires the absence again
    assert len(sink.buf) == 1
    clock.advance(1000)
    _drain(w)
    w.stop()
    assert [m.event_ids for m in sink.durable] == [("t:0:0",)]
    assert broker.committed("g", "t", 0) == 1


def test_watermark_only_matches_trigger_time_based_checkpoint() -> None:
    broker = _broker(_absent_rule())
    broker.produce("t", None, _val(t="A", k="x"), ts_ms=0)
    store = MemorySnapshotStore()
    clock = ManualClock(0)
    w = _worker(broker, clock, MemorySink(), store=store, cfg=_cfg(snapshot_every_ms=1000))
    _drain(w)
    w.stop()
    saved = w.metrics["checkpoints"]
    clock.advance(500)
    w.step()  # a tick without match: no unsaved work
    assert w.metrics["checkpoints"] == saved
    clock.advance(2000)
    w.step()  # a deadline is pending: saved so that a crash does not lose the time
    saved += 1
    assert w.metrics["checkpoints"] == saved
    clock.advance(1000)
    w.step()  # fires at 3500: dirty, and the interval since the last save elapsed
    assert w.metrics["matches"] == 1
    assert w.metrics["checkpoints"] == saved + 1
    snap = store.load("t", 0)
    assert snap is not None and snap["watermark"] == 3500
    assert snap["engine"]["partitions"] == {}


def test_sink_failure_on_watermark_match_resets_partition() -> None:
    class _FailOnce(MemorySink):
        failed = False

        def emit(self, m: Match) -> None:
            if not self.failed:
                self.failed = True
                raise RuntimeError("sink down")
            super().emit(m)

    broker = _broker(_absent_rule())
    broker.produce("t", None, _val(t="A", k="x"), ts_ms=0)
    clock = ManualClock(0)
    sink = _FailOnce()
    w = _worker(broker, clock, sink)
    _drain(w)
    clock.advance(5000)
    _drain(w)
    assert w.metrics["partition_resets"] == 1
    # no checkpoint held the event: it was read again at 5000, so its window starts there
    assert sink.matches == []
    clock.advance(5000)
    _drain(w)
    assert [m.event_ids for m in sink.matches] == [("t:0:0",)]


def test_invalid_or_raising_policy_output_is_ignored() -> None:
    class _Bad:
        def __init__(self, out: Callable[[], Any]) -> None:
            self.out = out

        def advance(self, partition: int, event_ts: int | None, now_ms: int) -> Any:
            return self.out()

    def boom() -> Any:
        raise RuntimeError("policy bug")

    for out in (lambda: True, lambda: 1.5, lambda: 2**63, boom):
        broker = _broker(_absent_rule())
        broker.produce("t", None, _val(t="A", k="x"), ts_ms=0)
        w = _worker(broker, ManualClock(0), MemorySink(), cfg=_cfg(watermark=_Bad(out)))
        _drain(w)
        assert w.partition_runtimes[("t", 0)].watermark is None
        assert w.metrics["watermark_errors"] >= 1
        assert w.metrics["records"] == 1


# ------------------------------------------------------------------ review fixes
def _pair_rule() -> Rule:
    """A then B for the same ``k`` within 3 s (event time)."""
    return Rule.model_validate(
        {
            "id": "pair",
            "name": "pair",
            "pattern": {
                "kind": "sequence",
                "steps": [_step("A"), _step("B")],
                "within_ms": 3000,
            },
            "partition_by": ["k"],
            "time_semantics": "event",
        }
    )


def test_event_time_tie_at_deadline_is_batching_independent() -> None:
    """A watermark W promises no event with ts <= W: an event exactly at the greatest seen
    ts may still come, so a B at ``start + within`` both completes A->B and cancels the
    absence however the records are batched."""

    def run(poll_max: int) -> list[tuple[str, tuple[Any, ...]]]:
        broker = MemoryBroker({"t": 1})
        broker.publish_rule(RuleUpdate("pair", _pair_rule(), 1))
        broker.publish_rule(RuleUpdate("absent", _absent_rule("event"), 1))
        for ev in (
            {"t": "A", "k": "x", "timestamp": 0},
            {"t": "X", "k": "y", "timestamp": 3000},
            {"t": "B", "k": "x", "timestamp": 3000},
            {"t": "C", "k": "z", "timestamp": 100_000},  # pushes the watermark past all
        ):
            broker.produce("t", None, _val(**ev))
        sink = MemorySink()
        cfg = _cfg(watermark=EventTimeWatermark(max_out_of_orderness_ms=0), poll_max=poll_max)
        w = _worker(broker, ManualClock(0), sink, cfg=cfg)
        _drain(w)
        return sorted((m.rule_id, m.event_ids) for m in sink.matches)

    unbatched = run(1)
    assert unbatched == [("pair", ("t:0:0", "t:0:2"))]
    for poll_max in (2, 3, 100):
        assert run(poll_max) == unbatched, poll_max


def test_uncopyable_policy_rejected_by_config() -> None:
    import threading

    @dataclass
    class _Locked:
        lock: Any = field(default_factory=threading.Lock)

        def advance(self, partition: int, event_ts: int | None, now_ms: int) -> int | None:
            return None

    with pytest.raises(TypeError, match="deep-copied"):
        _cfg(watermark=_Locked())


def test_failing_policy_copy_fails_assignment_without_registering_runtime() -> None:
    class _Flaky:
        copies = 0
        fail = False

        def __deepcopy__(self, memo: dict[int, Any]) -> _Flaky:
            if _Flaky.fail:
                raise RuntimeError("cannot copy now")
            _Flaky.copies += 1
            return _Flaky()

        def advance(self, partition: int, event_ts: int | None, now_ms: int) -> int | None:
            return now_ms

    cfg = _cfg(watermark=_Flaky())
    _Flaky.fail = True
    broker = _broker(_absent_rule())
    broker.produce("t", None, _val(t="A", k="x"), ts_ms=0)
    w = _worker(broker, ManualClock(0), MemorySink(), cfg=cfg)
    w.step()
    assert w.partition_runtimes == {} and w._wm_policies == {}
    assert w.metrics["assign_failures"] >= 1
    _Flaky.fail = False
    _drain(w)
    assert set(w.partition_runtimes) == set(w._wm_policies) == {("t", 0)}
    assert w.metrics["records"] == 1


def test_watermark_error_logged_once_per_partition_and_failure(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class _Boom:
        def advance(self, partition: int, event_ts: int | None, now_ms: int) -> int | None:
            raise RuntimeError("policy bug")

    broker = _broker(_absent_rule(), partitions=2)
    w = _worker(broker, ManualClock(0), MemorySink(), cfg=_cfg(watermark=_Boom()))
    with caplog.at_level("ERROR", logger="patternstudio.runtime.worker"):
        for _ in range(20):
            w.step()
    logged = [r for r in caplog.records if "watermark policy" in r.getMessage()]
    assert len(logged) == 2  # one per partition, traceback attached
    assert all(r.exc_info is not None for r in logged)
    assert w.metrics["watermark_errors"] >= 2 * 19


def test_event_time_rule_under_processing_time_warns_once_per_rule(
    caplog: pytest.LogCaptureFixture,
) -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("absent", _absent_rule("event"), 1))
    broker.publish_rule(RuleUpdate("absent", _absent_rule("event", within=4000), 2))
    broker.publish_rule(RuleUpdate("open", _open_seq_rule(), 1))
    with caplog.at_level("WARNING", logger="patternstudio.runtime.worker"):
        w = _worker(broker, ManualClock(0), MemorySink())
        _drain(w)
    assert w.metrics["semantics_mismatch"] == 1
    assert sum("time_semantics='event'" in r.getMessage() for r in caplog.records) == 1
    broker2 = MemoryBroker({"t": 1})
    broker2.publish_rule(RuleUpdate("absent", _absent_rule("event"), 1))
    cfg = _cfg(watermark=EventTimeWatermark())
    w2 = _worker(broker2, ManualClock(0), MemorySink(), cfg=cfg)
    _drain(w2)
    assert w2.metrics["semantics_mismatch"] == 0


# ------------------------------------------------------------------ deterministic replay
def _absence_events() -> list[dict[str, Any]]:
    """A per key, some cancelled by a B inside the window, in timestamp order."""
    out: list[dict[str, Any]] = []
    ts = 1000
    for i in range(12):
        ts += 700
        out.append({"t": "A", "k": i, "timestamp": ts})
        if i % 3 == 0:
            out.append({"t": "B", "k": i, "timestamp": ts + 100})
    for i in range(12):  # pushes the event time of every partition
        out.append({"t": "C", "k": i, "timestamp": ts + 100_000})
    return out


def _run_lives(
    events: list[dict[str, Any]],
    make_policy: Callable[[], WatermarkPolicy],
    semantics: str,
    crash_after: list[int],
) -> tuple[set[str], list[Match]]:
    """Run until idle across ``len(crash_after) + 1`` lives; life ``i`` is killed (no
    checkpoint) after ``crash_after[i]`` steps. The clock moves 400 ms per step and jumps
    forward 50 s at each restart. Returns the delivered ids and every emitted match."""
    broker = _broker(_absent_rule(semantics), partitions=2)
    for ev in events:
        broker.produce("t", str(ev["k"]).encode(), _val(**ev), ts_ms=ev["timestamp"])
    store = MemorySnapshotStore()
    inner = MemorySink()
    dedup = DedupSink(inner)
    raw: list[Match] = []

    class _Tee:
        def emit(self, m: Match) -> None:
            raw.append(m)
            dedup.emit(m)

        def flush(self) -> None:
            dedup.flush()

    clock = ManualClock(0)
    cfg = _cfg(watermark=make_policy(), snapshot_every_events=3, poll_max=2)
    for life, steps in enumerate([*crash_after, None]):
        w = _worker(broker, clock, _Tee(), member=f"w{life}", store=store, cfg=cfg)
        n = 0
        while steps is None or n < steps:
            clock.advance(400)
            got = w.step()
            n += 1
            if steps is None and got == 0 and n > 400:
                break
        if steps is not None:
            broker.leave("g", f"w{life}", graceful=False)
            clock.advance(50_000)
    return {m.match_id for m in inner.matches}, raw


@pytest.mark.parametrize(
    ("make_policy", "semantics"),
    [
        (lambda: ProcessingTimeWatermark(tick_ms=400), "processing"),
        (lambda: EventTimeWatermark(max_out_of_orderness_ms=200), "event"),
    ],
    ids=["processing", "event"],
)
def test_crash_restore_replay_gives_same_absence_match_ids(
    make_policy: Callable[[], WatermarkPolicy], semantics: str
) -> None:
    events = _absence_events()
    if semantics == "processing":
        # processing time fires by the clock: no cancelling B (its arrival time relative to
        # the tick depends on batching), every A's absence fires exactly once
        events = [e for e in events if e["t"] != "B"]
    reference, _ = _run_lives(events, make_policy, semantics, [])
    n_absent = sum(e["t"] == "A" for e in events) - sum(e["t"] == "B" for e in events)
    assert len(reference) == n_absent
    for crash_after in ([3], [5, 2], [9], [1, 1, 1], [14]):
        got, raw = _run_lives(events, make_policy, semantics, crash_after)
        assert got == reference, crash_after
        by_id: dict[str, tuple[Any, ...]] = {}
        for m in raw:  # a replayed match is the same match: ids, ts and bound events
            # (in processing time a restart moves the deadline, see "Downtime" in the worker doc)
            sig = (m.rule_id, m.ts_ms if semantics == "event" else None, m.event_ids)
            assert by_id.setdefault(m.match_id, sig) == sig

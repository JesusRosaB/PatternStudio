"""Task 4 (Plan 3): checkpointing, offset commit, crash recovery and rebalance.

Delivery is at-least-once: a crash replays the records after the last saved snapshot, and the
matches of replayed records carry the same ``match_id`` (a ``DedupSink`` drops them). Engine
deadline firing order may differ after a restore, so match lists are compared as sets.
"""

from __future__ import annotations

import json
import random
import zlib
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, ClassVar

import pytest

from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule
from patternstudio.runtime import (
    CommitFailedError,
    DedupSink,
    FileSnapshotStore,
    ManualClock,
    MemoryBroker,
    MemoryRuleFeed,
    MemorySink,
    MemorySnapshotStore,
    MemorySource,
    Record,
    RuleUpdate,
    SourceError,
    TransientSinkError,
    Worker,
    WorkerConfig,
)


# ------------------------------------------------------------------ rules
def _is(t: str) -> dict[str, Any]:
    return {"kind": "cmp", "field": "t", "op": "==", "value": t}


def _step(t: str, mode: str = "match") -> dict[str, Any]:
    return {"event": {"kind": "event", "where": _is(t)}, "mode": mode}


def _event_rule(rule_id: str = "ev", t: str = "A") -> Rule:
    return Rule.model_validate(
        {"id": rule_id, "name": rule_id, "pattern": {"kind": "event", "where": _is(t)}}
    )


def _seq_rule(rule_id: str = "seq") -> Rule:
    """A, then B (no X in between) for the same ``k`` within 50 s."""
    return Rule.model_validate(
        {
            "id": rule_id,
            "name": rule_id,
            "pattern": {
                "kind": "sequence",
                "steps": [_step("A"), _step("X", mode="not"), _step("B")],
                "within_ms": 50_000,
            },
            "partition_by": ["k"],
        }
    )


def _count_rule(rule_id: str = "cnt") -> Rule:
    return Rule.model_validate(
        {
            "id": rule_id,
            "name": rule_id,
            "pattern": {
                "kind": "window",
                "window": {"type": "sliding", "size_ms": 10_000},
                "field": "v",
                "agg": "count",
                "op": ">=",
                "value": 3,
            },
            "partition_by": ["k"],
        }
    )


def _all_rule(rule_id: str = "all") -> Rule:
    return Rule.model_validate(
        {
            "id": rule_id,
            "name": rule_id,
            "pattern": {
                "kind": "all_of",
                "items": [
                    {"kind": "event", "where": _is("A"), "alias": "a"},
                    {"kind": "event", "where": _is("B"), "alias": "b"},
                ],
                "within_ms": 20_000,
            },
            "partition_by": ["k"],
        }
    )


def _absent_rule(rule_id: str = "absent") -> Rule:
    """A not followed by B for the same ``k`` within 3 s (fires on the watermark)."""
    return Rule.model_validate(
        {
            "id": rule_id,
            "name": rule_id,
            "pattern": {
                "kind": "sequence",
                "steps": [_step("A"), _step("B", mode="not")],
                "within_ms": 3000,
            },
            "partition_by": ["k"],
        }
    )


# ------------------------------------------------------------------ fakes and helpers
class _Crash(BaseException):
    """Simulated process death: not an ``Exception``, so the worker never swallows it."""


class _Tee:
    """Records every emitted match, then forwards it (to a ``DedupSink`` usually)."""

    def __init__(self, inner: Any, log: list[str] | None = None) -> None:
        self.inner = inner
        self.raw: list[Match] = []
        self.log = log

    def emit(self, match: Match) -> None:
        self.raw.append(match)
        self.inner.emit(match)

    def flush(self) -> None:
        if self.log is not None:
            self.log.append("flush")


class _Store:
    """Delegating snapshot store with hooks: recording, failing saves/loads, crashes."""

    def __init__(self, inner: Any = None, log: list[str] | None = None) -> None:
        self.inner = MemorySnapshotStore() if inner is None else inner
        self.log = log
        self.save_error: BaseException | None = None
        self.load_errors: list[BaseException] = []
        self.crash_on_save: int | None = None  # crash on the n-th save (1-based)
        self.saves = 0

    def save(self, topic: str, partition: int, data: Mapping[str, Any]) -> None:
        self.saves += 1
        if self.crash_on_save is not None and self.saves == self.crash_on_save:
            raise _Crash("crash during save")
        if self.save_error is not None:
            raise self.save_error
        self.inner.save(topic, partition, data)
        if self.log is not None:
            self.log.append("save")

    def load(self, topic: str, partition: int) -> dict[str, Any] | None:
        if self.load_errors:
            raise self.load_errors.pop(0)
        loaded: dict[str, Any] | None = self.inner.load(topic, partition)
        return loaded

    def delete(self, topic: str, partition: int) -> None:
        self.inner.delete(topic, partition)

    @property
    def corrupt_count(self) -> int:
        return int(getattr(self.inner, "corrupt_count", 0))


class _Source:
    """Delegating source with hooks on ``commit`` (recording, failing, crashing)."""

    def __init__(self, inner: MemorySource, log: list[str] | None = None) -> None:
        self.inner = inner
        self.log = log
        self.commits: list[dict[tuple[str, int], int]] = []
        self.commit_error: BaseException | None = None
        self.crash_on_commit: int | None = None
        self.polls = 0

    def assign(self) -> set[tuple[str, int]]:
        return self.inner.assign()

    def poll(self, max_records: int = 500) -> list[Record]:
        self.polls += 1
        return self.inner.poll(max_records)

    def seek(self, topic: str, partition: int, offset: int) -> None:
        self.inner.seek(topic, partition, offset)

    def commit(self, offsets: Mapping[tuple[str, int], int]) -> None:
        if self.crash_on_commit is not None and len(self.commits) + 1 == self.crash_on_commit:
            raise _Crash("crash during commit")
        if self.commit_error is not None:
            raise self.commit_error
        self.inner.commit(offsets)
        self.commits.append(dict(offsets))
        if self.log is not None:
            self.log.append("commit")

    def committed(self, topic: str, partition: int) -> int | None:
        return self.inner.committed(topic, partition)

    def on_rebalance(
        self,
        revoked: Callable[[set[tuple[str, int]]], None],
        assigned: Callable[[set[tuple[str, int]]], None],
    ) -> None:
        self.inner.on_rebalance(revoked, assigned)


def _val(**event: Any) -> bytes:
    return json.dumps(event).encode()


def _cfg(**kw: Any) -> WorkerConfig:
    return WorkerConfig(topics={"t": "default"}, **kw)


def _worker(
    broker: MemoryBroker,
    member: str,
    *,
    store: Any,
    sink: Any,
    cfg: WorkerConfig | None = None,
    clock: ManualClock | None = None,
    feed: Any = None,
) -> Worker:
    return Worker(
        broker.join("g", member),
        MemoryRuleFeed(broker) if feed is None else feed,
        sink,
        store,
        ManualClock() if clock is None else clock,
        _cfg() if cfg is None else cfg,
    )


def _drain(*workers: Worker, max_steps: int = 10_000) -> None:
    for _ in range(max_steps):
        # an empty step may only have delivered an assignment or recovered a partition:
        # idle means two empty rounds in a row
        if sum(w.step() for w in workers) == 0 and sum(w.step() for w in workers) == 0:
            return
    raise AssertionError("workers did not go idle")


def _ids(matches: list[Match]) -> set[str]:
    return {m.match_id for m in matches}


def _key_for_partition(partition: int, partitions: int = 2) -> bytes:
    for i in range(1000):
        key = f"key{i}".encode()
        if zlib.crc32(key) % partitions == partition:
            return key
    raise AssertionError("no key found")


def _reference(
    rules: list[Rule], events: list[tuple[bytes, dict[str, Any]]], partitions: int
) -> set[str]:
    """Match ids of an uninterrupted single-worker run."""
    broker = MemoryBroker({"t": partitions})
    for i, rule in enumerate(rules):
        broker.publish_rule(RuleUpdate(rule.id, rule, i + 1))
    for key, ev in events:
        broker.produce("t", key, _val(**ev), ts_ms=ev["timestamp"])
    sink = MemorySink()
    w = _worker(broker, "ref", store=MemorySnapshotStore(), sink=sink)
    _drain(w)
    return _ids(sink.matches)


def _seq_events(n_keys: int = 4) -> list[tuple[bytes, dict[str, Any]]]:
    out: list[tuple[bytes, dict[str, Any]]] = []
    ts = 1000
    for round_ in range(3):
        for k in range(n_keys):
            for t in ("A", "B"):
                ts += 10
                out.append((f"k{k}".encode(), {"t": t, "k": k, "v": round_, "timestamp": ts}))
    return out


def _setup(
    rules: list[Rule], events: list[tuple[bytes, dict[str, Any]]], partitions: int
) -> MemoryBroker:
    broker = MemoryBroker({"t": partitions})
    for i, rule in enumerate(rules):
        broker.publish_rule(RuleUpdate(rule.id, rule, i + 1))
    for key, ev in events:
        broker.produce("t", key, _val(**ev), ts_ms=ev["timestamp"])
    return broker


def _assert_same_ids_for_duplicates(raw: list[Match]) -> None:
    by_id: dict[str, tuple[Any, ...]] = {}
    for m in raw:
        sig = (m.rule_id, m.event_ids, m.ts_ms)
        assert by_id.setdefault(m.match_id, sig) == sig


# ------------------------------------------------------------------ crash recovery
def test_crash_before_snapshot_replays_and_dedups_same_match_ids() -> None:
    rules = [_seq_rule(), _event_rule()]
    events = _seq_events()
    expected = _reference(rules, events, 2)
    broker = _setup(rules, events, 2)
    store = MemorySnapshotStore()
    inner = MemorySink()
    tee = _Tee(DedupSink(inner))
    cfg = _cfg(snapshot_every_events=10_000, poll_max=3)
    w1 = _worker(broker, "w1", store=store, sink=tee, cfg=cfg)
    for _ in range(4):
        w1.step()
    assert tee.raw, "the first life emitted matches before dying"
    # kill: no stop, no checkpoint; the broker notices the dead member
    broker.leave("g", "w1", graceful=False)
    del w1
    assert broker.committed("g", "t", 0) is None and broker.committed("g", "t", 1) is None
    w2 = _worker(broker, "w2", store=store, sink=tee, cfg=cfg)
    _drain(w2)
    assert _ids(inner.matches) == expected
    assert len(inner.matches) == len(expected)
    assert tee.inner.suppressed > 0  # replayed matches came again with the same ids
    _assert_same_ids_for_duplicates(tee.raw)


def test_crash_after_snapshot_before_commit_is_safe() -> None:
    rules = [_seq_rule(), _event_rule()]
    events = _seq_events()
    expected = _reference(rules, events, 1)
    broker = _setup(rules, events, 1)
    store = MemorySnapshotStore()
    inner = MemorySink()
    tee = _Tee(DedupSink(inner))
    cfg = _cfg(snapshot_every_events=5, poll_max=4)
    src = _Source(broker.join("g", "w1"))
    src.crash_on_commit = 2  # the second checkpoint saves, then dies before committing
    w1 = Worker(src, MemoryRuleFeed(broker), tee, store, ManualClock(), cfg)
    with pytest.raises(_Crash):
        _drain(w1)
    snap = store.load("t", 0)
    assert snap is not None and snap["next_offset"] == 10
    assert broker.committed("g", "t", 0) == 5  # snapshot is ahead of the commit
    broker.leave("g", "w1", graceful=False)
    w2 = _worker(broker, "w2", store=store, sink=tee, cfg=cfg)
    _drain(w2)
    assert w2.metrics["snapshots_restored"] == 1
    assert w2.metrics["records"] == len(events) - 10  # resumed from the snapshot, not commit
    assert _ids(inner.matches) == expected
    _assert_same_ids_for_duplicates(tee.raw)


def _random_events(rng: random.Random) -> list[tuple[bytes, dict[str, Any]]]:
    out: list[tuple[bytes, dict[str, Any]]] = []
    ts = 1000
    for _ in range(rng.randint(5, 45)):
        ts += rng.randint(0, 3000)
        k = rng.randint(0, 4)
        t = rng.choice("AABBXC")
        out.append((f"k{k}".encode(), {"t": t, "k": k, "v": 1, "timestamp": ts}))
    return out


def _one_crash_example(seed: int) -> None:
    rng = random.Random(seed)
    all_rules = [_event_rule(), _seq_rule(), _count_rule(), _all_rule()]
    rules = rng.sample(all_rules, rng.randint(1, len(all_rules)))
    events = _random_events(rng)
    partitions = rng.randint(1, 3)
    expected = _reference(rules, events, partitions)
    broker = _setup(rules, events, partitions)
    cfg = _cfg(snapshot_every_events=rng.randint(1, 8), poll_max=rng.randint(1, 7))
    store = _Store()
    inner = MemorySink()
    tee = _Tee(DedupSink(inner))
    lives = rng.randint(2, 3)
    for life in range(lives):
        member = f"w{life}"
        src = _Source(broker.join("g", member))
        last = life == lives - 1
        mode = "none" if last else rng.choice(["steps", "commit", "save"])
        if mode == "commit":
            src.crash_on_commit = rng.randint(1, 4)
        if mode == "save":
            store.saves = 0
            store.crash_on_save = rng.randint(1, 4)
        else:
            store.crash_on_save = None
        w = Worker(src, MemoryRuleFeed(broker), tee, store, ManualClock(), cfg)
        try:
            if mode == "steps":
                for _ in range(rng.randint(0, 12)):
                    w.step()
                raise _Crash("killed between steps")
            _drain(w)
        except _Crash:
            broker.leave("g", member, graceful=False)  # killed: no stop, no checkpoint
            continue
        if not last:  # survived its crash budget: kill it anyway
            broker.leave("g", member, graceful=False)
    assert _ids(inner.matches) == expected, f"seed {seed}"
    assert len(inner.matches) == len(expected)
    _assert_same_ids_for_duplicates(tee.raw)


def test_crash_after_commit_never_loses_matches() -> None:
    """Property (seeded): random streams, rule mixes and crash points lose no match."""
    for seed in range(200):
        _one_crash_example(seed)


# ------------------------------------------------------------------ rebalance
def test_rebalance_revoke_checkpoints_then_new_owner_restores_open_run() -> None:
    broker = MemoryBroker({"t": 2})
    broker.publish_rule(RuleUpdate("seq", _seq_rule(), 1))
    store = MemorySnapshotStore()
    inner = MemorySink()
    sink = DedupSink(inner)
    k0, k1 = _key_for_partition(0), _key_for_partition(1)
    broker.produce("t", k0, _val(t="A", k="x", timestamp=1000))
    broker.produce("t", k1, _val(t="A", k="y", timestamp=1000))
    w1 = _worker(broker, "w1", store=store, sink=sink)
    _drain(w1)
    assert set(w1.partition_runtimes) == {("t", 0), ("t", 1)}
    w2 = _worker(broker, "w2", store=store, sink=sink)  # eager rebalance: w1 revoked now
    assert w1.partition_runtimes == {}
    assert broker.committed("g", "t", 0) == 1 and broker.committed("g", "t", 1) == 1
    for p in (0, 1):
        snap = store.load("t", p)
        assert snap is not None and snap["next_offset"] == 1
    broker.produce("t", k0, _val(t="B", k="x", timestamp=2000))
    broker.produce("t", k1, _val(t="B", k="y", timestamp=2000))
    _drain(w1, w2)
    assert set(w1.partition_runtimes) == {("t", 0)}
    assert set(w2.partition_runtimes) == {("t", 1)}
    assert w2.metrics["snapshots_restored"] == 1
    assert sorted(m.event_ids for m in inner.matches) == [("t:0:0", "t:0:1"), ("t:1:0", "t:1:1")]
    assert w1.metrics["partitions_revoked"] == 2


def _tick(worker: Worker, wm: int) -> list[Match]:
    """Advance every owned partition's watermark (Task 5 will do this in ``step``)."""
    out: list[Match] = []
    for rt in worker.partition_runtimes.values():
        for m in rt.engine.on_watermark(wm):
            worker.sink.emit(m)
            out.append(m)
    return out


def test_pending_absence_deadline_fires_exactly_once_after_rebalance() -> None:
    broker = MemoryBroker({"t": 2})
    broker.publish_rule(RuleUpdate("absent", _absent_rule(), 1))
    store = MemorySnapshotStore()
    inner = MemorySink()
    k1 = _key_for_partition(1)
    broker.produce("t", k1, _val(t="A", k="y", timestamp=1000))
    w1 = _worker(broker, "w1", store=store, sink=inner)
    _drain(w1)
    assert _tick(w1, 2000) == []  # deadline (4000) still pending
    w2 = _worker(broker, "w2", store=store, sink=inner)  # partition 1 moves to w2
    _drain(w1, w2)
    assert set(w2.partition_runtimes) == {("t", 1)}
    fired = _tick(w1, 5000) + _tick(w2, 5000)
    assert len(fired) == 1 and fired[0].rule_id == "absent"
    assert fired[0].event_ids == ("t:1:0",)
    assert _tick(w1, 9000) + _tick(w2, 9000) == []
    assert len(inner.matches) == 1


def test_clean_stop_checkpoints_all_partitions() -> None:
    broker = MemoryBroker({"t": 3})
    broker.publish_rule(RuleUpdate("seq", _seq_rule(), 1))
    for i in range(10):
        broker.produce("t", f"k{i}".encode(), _val(t="A", k=i, timestamp=1000 + i))
    store = MemorySnapshotStore()
    w = _worker(broker, "w1", store=store, sink=MemorySink(), cfg=_cfg(snapshot_every_events=99))
    _drain(w)
    assert all(broker.committed("g", "t", p) is None for p in range(3))
    w.stop()
    for p in range(3):
        end = broker.end_offset("t", p)
        snap = store.load("t", p)
        assert snap is not None and snap["next_offset"] == end
        assert broker.committed("g", "t", p) == end
    assert w.metrics["checkpoints"] == 3


def test_checkpoint_order_is_flush_save_commit() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("ev", _event_rule(), 1))
    for i in range(3):
        broker.produce("t", None, _val(t="A", timestamp=i))
    log: list[str] = []
    src = _Source(broker.join("g", "w1"), log)
    store = _Store(log=log)
    sink = _Tee(MemorySink(), log)
    cfg = _cfg(snapshot_every_events=1, poll_max=10)
    w = Worker(src, MemoryRuleFeed(broker), sink, store, ManualClock(), cfg)
    _drain(w)
    assert log == ["flush", "save", "commit"] * 3
    # each commit is the runtime's next offset at checkpoint time, not the source position
    assert src.commits == [{("t", 0): 1}, {("t", 0): 2}, {("t", 0): 3}]


def test_failed_store_save_does_not_commit_offset() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("ev", _event_rule(), 1))
    for i in range(4):
        broker.produce("t", None, _val(t="A", timestamp=i))
    store = _Store()
    store.save_error = OSError("disk full")
    sink = MemorySink()
    w = _worker(broker, "w1", store=store, sink=sink, cfg=_cfg(snapshot_every_events=2))
    _drain(w)
    assert len(sink.matches) == 4  # the worker kept running
    assert w.metrics["checkpoint_failures"] == 2
    assert broker.committed("g", "t", 0) is None
    w.stop()
    assert w.metrics["checkpoint_failures"] == 3
    assert broker.committed("g", "t", 0) is None
    store.save_error = None
    w.stop()
    assert broker.committed("g", "t", 0) == 4


def test_failed_sink_flush_does_not_save_or_commit() -> None:
    class _FlakyFlush(MemorySink):
        def flush(self) -> None:
            raise RuntimeError("sink unavailable")

    broker = MemoryBroker({"t": 1})
    broker.produce("t", None, _val(t="A", timestamp=1))
    store = MemorySnapshotStore()
    w = _worker(broker, "w1", store=store, sink=_FlakyFlush())
    _drain(w)
    w.stop()
    assert w.metrics["checkpoint_failures"] == 1
    assert store.load("t", 0) is None
    assert broker.committed("g", "t", 0) is None


def test_time_based_checkpoint_uses_clock() -> None:
    broker = MemoryBroker({"t": 1})
    clock = ManualClock(0)
    store = MemorySnapshotStore()
    cfg = _cfg(snapshot_every_events=1000, snapshot_every_ms=500)
    w = _worker(broker, "w1", store=store, sink=MemorySink(), cfg=cfg, clock=clock)
    broker.produce("t", None, _val(t="A", timestamp=1))
    _drain(w)
    assert broker.committed("g", "t", 0) is None
    clock.advance(499)
    w.step()
    assert broker.committed("g", "t", 0) is None
    clock.advance(1)
    w.step()
    assert broker.committed("g", "t", 0) == 1
    clock.advance(10_000)  # nothing new since the last checkpoint: no new save
    w.step()
    assert w.metrics["checkpoints"] == 1


def test_commit_after_revoke_failure_is_tolerated() -> None:
    broker = MemoryBroker({"t": 1})
    broker.produce("t", None, _val(t="A", timestamp=1))
    src = _Source(broker.join("g", "w1"))
    store = MemorySnapshotStore()
    w = Worker(src, MemoryRuleFeed(broker), MemorySink(), store, ManualClock(), _cfg())
    _drain(w)
    src.commit_error = CommitFailedError("fenced")
    w.stop()
    assert w.metrics["commit_failures"] == 1
    snap = store.load("t", 0)
    assert snap is not None and snap["next_offset"] == 1  # snapshot saved, commit lost
    broker.produce("t", None, _val(t="A", timestamp=2))
    _drain(w)  # still running
    assert w.metrics["records"] == 2


# ------------------------------------------------------------------ partition failures
def test_sink_failure_resets_partition_and_replays_from_last_snapshot() -> None:
    class _FailOnce:
        def __init__(self) -> None:
            self.matches: list[Match] = []
            self.failed = False

        def emit(self, match: Match) -> None:
            if match.event_ids == ("t:0:2",) and not self.failed:
                self.failed = True
                raise RuntimeError("sink down")
            self.matches.append(match)

    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("ev", _event_rule(), 1))
    for i in range(4):
        broker.produce("t", None, _val(t="A", timestamp=i))
    sink = _FailOnce()
    store = MemorySnapshotStore()
    w = _worker(broker, "w1", store=store, sink=sink, cfg=_cfg(snapshot_every_events=2))
    _drain(w)
    assert w.metrics["partition_resets"] == 1
    assert w.metrics["records_discarded"] == 1  # offset 3 of the failed batch, redelivered
    assert w.metrics["snapshots_restored"] == 1
    assert [m.event_ids for m in sink.matches] == [(f"t:0:{i}",) for i in range(4)]
    assert w.partition_runtimes[("t", 0)].next_offset == 4
    assert broker.committed("g", "t", 0) == 4


def test_sink_failure_without_snapshot_restarts_from_committed_offset() -> None:
    class _FailFirst:
        def __init__(self) -> None:
            self.matches: list[Match] = []
            self.calls = 0

        def emit(self, match: Match) -> None:
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("sink down")
            self.matches.append(match)

    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("ev", _event_rule(), 1))
    for i in range(2):
        broker.produce("t", None, _val(t="A", timestamp=i))
    sink = _FailFirst()
    w = _worker(broker, "w1", store=MemorySnapshotStore(), sink=sink)
    _drain(w)
    assert w.metrics["partition_resets"] == 1
    assert [m.event_ids for m in sink.matches] == [("t:0:0",), ("t:0:1",)]


def test_oserror_on_snapshot_load_fails_assignment_then_retries() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("ev", _event_rule(), 1))
    for i in range(3):
        broker.produce("t", None, _val(t="A", timestamp=i))
    store = _Store()
    store.load_errors = [PermissionError("locked"), OSError("io")]
    sink = MemorySink()
    clock = ManualClock()
    w = _worker(broker, "w1", store=store, sink=sink, clock=clock)
    w.step()
    assert w.partition_runtimes == {}  # never started empty
    assert w.metrics["assign_failures"] == 1
    assert sink.matches == []
    _drain(w)  # immediate retry fails too: the next one waits backoff_base_ms (Task 6)
    assert w.metrics["assign_failures"] == 2
    assert w.partition_runtimes == {}
    clock.advance(100)
    _drain(w)
    assert [m.event_ids for m in sink.matches] == [(f"t:0:{i}",) for i in range(3)]


def _first_life(broker: MemoryBroker, store: Any) -> None:
    w = _worker(broker, "w1", store=store, sink=MemorySink())
    _drain(w)
    w.stop()
    broker.leave("g", "w1", graceful=False)


def test_corrupt_snapshot_file_falls_back_to_committed_offset_and_is_counted(
    tmp_path: Path,
) -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("seq", _seq_rule(), 1))
    broker.produce("t", None, _val(t="A", k="x", timestamp=1))
    store = FileSnapshotStore(tmp_path)
    _first_life(broker, store)
    (tmp_path / store.file_name("t", 0)).write_bytes(b"{truncated")
    inner = MemorySink()
    w = _worker(broker, "w2", store=store, sink=inner)
    broker.produce("t", None, _val(t="B", k="x", timestamp=2))
    _drain(w)
    assert w.metrics["snapshot_corrupt"] == 1
    assert w.metrics["records"] == 1  # resumed at the committed offset 1
    assert inner.matches == []  # documented loss: the open run (A) died with the snapshot


@pytest.mark.parametrize(
    "mutate",
    [
        lambda s: s.update(topic="other"),
        lambda s: s.update(partition=7),
        lambda s: s.update(next_offset=-1),
        lambda s: s.update(engine="nope"),
    ],
)
def test_mismatched_or_invalid_snapshot_is_treated_as_corrupt(
    mutate: Callable[[dict[str, Any]], None],
) -> None:
    broker = MemoryBroker({"t": 1})
    broker.produce("t", None, _val(t="A", timestamp=1))
    store = MemorySnapshotStore()
    _first_life(broker, store)
    snap = store.load("t", 0)
    assert snap is not None
    mutate(snap)
    store.save("t", 0, snap)
    w = _worker(broker, "w2", store=store, sink=MemorySink())
    _drain(w)
    assert w.metrics["snapshot_corrupt"] == 1
    assert w.partition_runtimes[("t", 0)].next_offset == 1


def test_snapshot_past_log_end_is_treated_as_corrupt_when_source_knows_the_end() -> None:
    class _EndSource(_Source):
        def end_offset(self, topic: str, partition: int) -> int:
            return 0  # the log was recreated: the snapshot points past its end

    broker = MemoryBroker({"t": 1})
    broker.produce("t", None, _val(t="A", timestamp=1))
    store = MemorySnapshotStore()
    _first_life(broker, store)
    src = _EndSource(broker.join("g", "w2"))
    w = Worker(src, MemoryRuleFeed(broker), MemorySink(), store, ManualClock(), _cfg())
    w.step()
    assert w.metrics["snapshot_corrupt"] == 1
    assert w.metrics["snapshots_restored"] == 0


def test_unconfigured_topic_is_not_checkpointed_or_committed() -> None:
    broker = MemoryBroker({"t": 1, "other": 1})
    broker.produce("other", None, _val(t="A", timestamp=1))
    broker.produce("t", None, _val(t="A", timestamp=1))
    store = MemorySnapshotStore()
    w = _worker(broker, "w1", store=store, sink=MemorySink(), cfg=_cfg(snapshot_every_events=1))
    _drain(w)
    w.stop()
    assert broker.committed("g", "other", 0) is None
    assert store.load("other", 0) is None
    assert broker.committed("g", "t", 0) == 1
    assert w.metrics["checkpoint_skipped"] >= 1
    assert w.metrics["unknown_topic"] == 1


def test_assignment_of_an_owned_partition_keeps_its_runtime() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("seq", _seq_rule(), 1))
    for i in range(3):
        broker.produce("t", None, _val(t="A", k=i, timestamp=i))
    src = broker.join("g", "w1")
    w = Worker(
        src, MemoryRuleFeed(broker), MemorySink(), MemorySnapshotStore(), ManualClock(), _cfg()
    )
    _drain(w)
    rt = w.partition_runtimes[("t", 0)]
    assert src._assigned_cb is not None
    src._assigned_cb({("t", 0)})  # a source re-announcing an owned partition
    assert w.partition_runtimes[("t", 0)] is rt
    assert w.metrics["assign_existing"] == 1
    assert src.position("t", 0) == rt.next_offset == 3


# ------------------------------------------------------------------ rule feed catch-up
class _Feed:
    """A rule feed that returns scripted batches and has no ``caught_up``."""

    def __init__(self, batches: list[list[RuleUpdate]]) -> None:
        self.batches = batches
        self.polls = 0

    def poll(self) -> list[RuleUpdate]:
        self.polls += 1
        return self.batches.pop(0) if self.batches else []


class _SlowFeed(_Feed):
    def __init__(self, batches: list[list[RuleUpdate]], behind: int) -> None:
        super().__init__(batches)
        self.behind = behind

    def caught_up(self) -> bool:
        self.behind -= 1
        return self.behind < 0


def test_events_wait_until_rule_feed_caught_up() -> None:
    broker = MemoryBroker({"t": 1})
    broker.produce("t", None, _val(t="A", timestamp=1))
    feed = _SlowFeed([[RuleUpdate("ev", _event_rule(), 1)]], behind=2)
    src = _Source(broker.join("g", "w1"))
    sink = MemorySink()
    w = Worker(src, feed, sink, MemorySnapshotStore(), ManualClock(), _cfg())
    assert w.step() == 0
    assert w.step() == 0
    assert src.polls == 0  # no event read before the rules are complete
    _drain(w)
    assert len(sink.matches) == 1


def test_feed_without_caught_up_is_ready_after_an_empty_poll() -> None:
    broker = MemoryBroker({"t": 1})
    broker.produce("t", None, _val(t="A", timestamp=1))
    feed = _Feed(
        [[RuleUpdate("ev", _event_rule(), 1)], [RuleUpdate("x", _event_rule("x", "Z"), 1)]]
    )
    sink = MemorySink()
    w = _worker(broker, "w1", store=MemorySnapshotStore(), sink=sink, feed=feed)
    assert w.step() == 1  # polled until empty within the first step
    assert feed.polls == 3
    assert {m.rule_id for m in sink.matches} == {"ev"}


@pytest.mark.parametrize("assigned_before_feed", [False, True])
def test_zombie_rule_from_snapshot_removed_once_feed_caught_up(
    assigned_before_feed: bool,
) -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("r", _event_rule("r", "A"), 1))
    broker.publish_rule(RuleUpdate("z", _event_rule("z", "A"), 1))
    store = MemorySnapshotStore()
    _first_life(broker, store)
    snap = store.load("t", 0)
    assert snap is not None and set(snap["rules_version"]) == {"r", "z"}

    # z was deleted, then compaction dropped its tombstone: the feed never mentions z again
    rules_log = MemoryBroker()
    rules_log.publish_rule(RuleUpdate("r", _event_rule("r", "A"), 1))
    src = broker.join("g", "w2")
    if assigned_before_feed:
        src.poll(1)  # the assignment is known when the worker starts, before any feed poll
    sink = MemorySink()
    w = Worker(src, MemoryRuleFeed(rules_log), sink, store, ManualClock(), _cfg())
    if assigned_before_feed:
        rt = w.partition_runtimes[("t", 0)]
        assert {r["id"] for r in rt.engine.snapshot()["rules"]} == {"r", "z"}
    broker.produce("t", None, _val(t="A", timestamp=5))
    _drain(w)
    rt = w.partition_runtimes[("t", 0)]
    assert {r["id"] for r in rt.engine.snapshot()["rules"]} == {"r"}
    assert rt.rules_version == {"r": 1}
    assert {m.rule_id for m in sink.matches} == {"r"}
    assert w.metrics["rules_reconciled"] == 1


class _BehindFeed(MemoryRuleFeed):
    """Caught up at its start, but it has read less than the worker that wrote the snapshot."""

    position = 5
    last: ClassVar[dict[str, int]] = {}

    def require(self, version: int) -> bool:
        return version < self.position

    def last_version(self, rule_id: str) -> int | None:
        return self.last.get(rule_id)


def test_a_partition_waits_until_the_feed_knows_the_rules_of_its_former_owner() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("seq", _seq_rule(), 7))
    broker.produce("t", None, _val(t="A", k="x", timestamp=1))
    store = MemorySnapshotStore()
    _first_life(broker, store)
    rules = MemoryBroker()
    feed, sink = _BehindFeed(rules), MemorySink()
    w = _worker(broker, "w2", store=store, sink=sink, feed=feed)
    broker.produce("t", None, _val(t="B", k="x", timestamp=2))
    _drain(w)
    assert w.pending_partitions() == {("t", 0)} and sink.matches == []
    assert "former owner knew rule change 7" in w.troubles()["t", 0][1]
    rules.publish_rule(RuleUpdate("seq", _seq_rule(), 7))  # now the feed gets there
    feed.position = 8
    _drain(w)
    assert [m.rule_id for m in sink.matches] == ["seq"]  # with its open sequence
    assert w.metrics["rules_reconciled"] == 0


def test_a_rule_that_the_feed_passed_without_seeing_is_removed() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("gone", _event_rule("gone", "A"), 7))
    store = MemorySnapshotStore()
    _first_life(broker, store)
    feed = _BehindFeed(MemoryBroker())
    w = _worker(broker, "w2", store=store, sink=MemorySink(), feed=feed)
    _drain(w)
    assert w.pending_partitions() == {("t", 0)}
    feed.position = 9  # both the rule and its deletion were compacted away meanwhile
    _drain(w)
    assert w.partition_runtimes[("t", 0)].rules_version == {}
    assert w.metrics["rules_reconciled"] == 1


def test_a_state_from_another_rules_topic_stops_the_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The topic was created again and is already longer than the old one: a change of the rule
    has a lower version than the saved one and would be ignored."""
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("r", _event_rule("r", "A"), 7))
    store = MemorySnapshotStore()
    _first_life(broker, store)
    feed = _BehindFeed(MemoryBroker())
    feed.position = 9
    monkeypatch.setattr(_BehindFeed, "last", {"r": 2})
    w = _worker(broker, "w2", store=store, sink=MemorySink(), feed=feed)
    with pytest.raises(SourceError, match="version 7 of rule 'r'.*created again"):
        _drain(w)


class _RefusingStore(MemorySnapshotStore):
    refuses = True

    def save(self, topic: str, partition: int, data: Any) -> None:
        if self.refuses:
            raise OSError("no permission")
        super().save(topic, partition, data)


def test_failed_saves_are_a_trouble_until_one_succeeds() -> None:
    broker, clock, store = MemoryBroker({"t": 1}), ManualClock(), _RefusingStore()
    broker.publish_rule(RuleUpdate("r", _event_rule("r", "A"), 1))
    w = _worker(broker, "w1", store=store, sink=MemorySink(), clock=clock)
    _drain(w)
    assert w.troubles() == {}
    broker.produce("t", None, _val(t="A", timestamp=1))
    for _ in range(14):
        clock.advance(5000)
        w.step()
    ms, why = w.troubles()["t", 0]
    assert ms >= 60_000 and "cannot be saved: no permission" in why
    store.refuses = False
    clock.advance(5000)
    w.step()
    assert w.troubles() == {}


def test_failed_saves_are_a_trouble_with_a_long_interval_too() -> None:
    broker, clock, store = MemoryBroker({"t": 1}), ManualClock(), _RefusingStore()
    broker.publish_rule(RuleUpdate("r", _event_rule("r", "A"), 1))
    w = _worker(
        broker,
        "w1",
        store=store,
        sink=MemorySink(),
        clock=clock,
        cfg=_cfg(snapshot_every_ms=120_000),
    )
    broker.produce("t", None, _val(t="A", timestamp=1))
    _drain(w)
    for _ in range(23):
        clock.advance(10_000)
        w.step()
        assert all(ms == 0 for ms, _ in w.troubles().values())  # one failure is no trouble yet
    for _ in range(12):
        clock.advance(10_000)
        w.step()
        assert w.troubles()["t", 0][0] == 120_000
    store.refuses = False
    clock.advance(10_000)
    w.step()
    assert w.troubles() == {}


def test_a_partition_that_went_to_another_worker_is_no_trouble_here() -> None:
    broker, store = MemoryBroker({"t": 1}), _RefusingStore()
    broker.publish_rule(RuleUpdate("r", _event_rule("r", "A"), 1))
    w = _worker(broker, "w1", store=store, sink=MemorySink(), cfg=_cfg(snapshot_every_events=1))
    broker.produce("t", None, _val(t="A", timestamp=1))
    _drain(w)
    assert ("t", 0) in w.troubles()
    w._on_revoked({("t", 0)})  # its last save fails too
    assert w.troubles() == {}


def test_the_trouble_says_why_alerts_cannot_be_written() -> None:
    class _Refused(MemorySink):
        def emit(self, match: Any) -> None:
            raise TransientSinkError("no permission")

    broker, clock = MemoryBroker({"t": 1}), ManualClock()
    broker.publish_rule(RuleUpdate("r", _event_rule("r", "A"), 1))
    w = _worker(broker, "w1", store=MemorySnapshotStore(), sink=_Refused(), clock=clock)
    broker.produce("t", None, _val(t="A", timestamp=1))
    _drain(w)
    assert w.troubles()["t", 0][1].endswith("TransientSinkError: no permission")


def test_a_failure_now_and_then_is_no_trouble() -> None:
    broker, clock = MemoryBroker({"t": 1}), ManualClock()
    w = _worker(broker, "w1", store=MemorySnapshotStore(), sink=MemorySink(), clock=clock)
    for _ in range(20):
        w._trouble(("t", 0), "once")
        assert w.troubles()["t", 0][0] == 0
        clock.advance(46_000)
        assert w.troubles() == {}


class _NonAuthoritativeFeed(MemoryRuleFeed):
    """Caught up but not authoritative (e.g. its rules topic is missing)."""

    def authoritative(self) -> bool:
        return False


def test_non_authoritative_feed_keeps_rules_restored_from_the_snapshot() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("seq", _seq_rule(), 1))
    broker.produce("t", None, _val(t="A", k="x", timestamp=1))
    store = MemorySnapshotStore()
    _first_life(broker, store)
    sink = MemorySink()
    w = _worker(broker, "w2", store=store, sink=sink, feed=_NonAuthoritativeFeed(MemoryBroker()))
    broker.produce("t", None, _val(t="B", k="x", timestamp=2))
    _drain(w)
    rt = w.partition_runtimes[("t", 0)]
    assert rt.rules_version == {"seq": 1}
    assert w.metrics["rules_reconcile_skipped"] == 1
    assert w.metrics["rules_reconciled"] == 0
    assert [m.rule_id for m in sink.matches] == ["seq"]  # the restored open run completed


def test_republished_identical_rule_keeps_open_runs_in_the_worker() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("seq", _seq_rule(), 1))
    sink = MemorySink()
    w = _worker(broker, "w1", store=MemorySnapshotStore(), sink=sink)
    broker.produce("t", b"k", _val(t="A", k="x", timestamp=1000))
    _drain(w)
    broker.publish_rule(RuleUpdate("seq", _seq_rule(), 2))  # API restart re-publishes it
    broker.produce("t", b"k", _val(t="B", k="x", timestamp=2000))
    _drain(w)
    assert len(sink.matches) == 1
    assert w.partition_runtimes[("t", 0)].rules_version == {"seq": 2}


def test_memory_rule_feed_caught_up() -> None:
    broker = MemoryBroker()
    feed = MemoryRuleFeed(broker)
    assert feed.caught_up()
    broker.publish_rule(RuleUpdate("r", _event_rule("r"), 1))
    assert not feed.caught_up()
    feed.poll()
    assert feed.caught_up()


def test_dedup_sink_forwards_flush() -> None:
    log: list[str] = []
    DedupSink(_Tee(MemorySink(), log)).flush()
    DedupSink(MemorySink()).flush()  # inner without flush: no-op
    assert log == ["flush"]


# ------------------------------------------------------------------ flush failures
class _KafkaLikeSink:
    """Buffers matches; ``flush`` delivers them, or drops the buffer and raises (like a
    producer whose queued deliveries failed). ``emit_fail_at``: the n-th emit raises."""

    def __init__(self, flush_failures: int = 1, emit_fail_at: int | None = None) -> None:
        self.buf: list[Match] = []
        self.durable: list[Match] = []
        self.flush_failures = flush_failures
        self.emit_fail_at = emit_fail_at
        self.emits = 0

    def emit(self, match: Match) -> None:
        self.emits += 1
        if self.emits == self.emit_fail_at:
            raise RuntimeError("transient emit failure")
        self.buf.append(match)

    def flush(self) -> None:
        if self.flush_failures > 0:
            self.flush_failures -= 1
            self.buf = []
            raise RuntimeError("delivery failed")
        self.durable += self.buf
        self.buf = []


class _GuardedSource(_Source):
    """Asserts at every commit that each record below the committed offset has its match
    durably delivered (every record matches the event rule in these tests)."""

    def __init__(self, inner: MemorySource, sink: _KafkaLikeSink) -> None:
        super().__init__(inner)
        self.sink = sink

    def commit(self, offsets: Mapping[tuple[str, int], int]) -> None:
        durable = {eid for m in self.sink.durable for eid in m.event_ids}
        for (topic, partition), off in offsets.items():
            missing = [o for o in range(off) if f"{topic}:{partition}:{o}" not in durable]
            assert not missing, f"commit {off} passes undelivered offsets {missing}"
        super().commit(offsets)


def _flush_case(sink: Any, ks: _KafkaLikeSink, partitions: int = 1) -> tuple[Worker, Any]:
    broker = MemoryBroker({"t": partitions})
    broker.publish_rule(RuleUpdate("ev", _event_rule(), 1))
    for i in range(4 * partitions):
        broker.produce("t", f"k{i}".encode(), _val(t="A", timestamp=1000 + i))
    src = _GuardedSource(broker.join("g", "w"), ks)
    cfg = _cfg(snapshot_every_events=2)
    clock = ManualClock()
    w = Worker(src, MemoryRuleFeed(broker), sink, MemorySnapshotStore(), clock, cfg)
    _drain(w)
    while w.backing_off():  # consecutive flush/emit failures back off (Task 6)
        clock.advance(30_000)
        _drain(w)
    w.stop()
    return w, broker


def _durable_ids(ks: _KafkaLikeSink) -> list[tuple[str, ...]]:
    return sorted({m.event_ids for m in ks.durable})


def test_flush_failure_replays_dropped_matches_before_any_commit() -> None:
    ks = _KafkaLikeSink(flush_failures=1)
    w, broker = _flush_case(ks, ks)
    assert _durable_ids(ks) == [(f"t:0:{i}",) for i in range(4)]
    assert w.metrics["checkpoint_failures"] == 1
    assert w.metrics["partition_resets"] == 1
    assert broker.committed("g", "t", 0) == 4


def test_flush_failure_with_dedup_sink_and_emit_failure_loses_nothing() -> None:
    ks = _KafkaLikeSink(flush_failures=1, emit_fail_at=3)
    dedup = DedupSink(ks)
    _w, broker = _flush_case(dedup, ks)
    assert _durable_ids(ks) == [(f"t:0:{i}",) for i in range(4)]
    assert len(ks.durable) == 4  # the dedup sink suppressed only durable duplicates
    assert broker.committed("g", "t", 0) == 4


def test_flush_failure_resets_every_dirty_partition() -> None:
    ks = _KafkaLikeSink(flush_failures=1)
    w, broker = _flush_case(DedupSink(ks), ks, partitions=3)
    expected = sorted({(f"t:{p}:{o}",) for p in range(3) for o in range(broker.end_offset("t", p))})
    assert _durable_ids(ks) == expected
    assert w.metrics["partition_resets"] >= 1
    for p in range(3):
        assert broker.committed("g", "t", p) == broker.end_offset("t", p)


def test_flush_failing_once_without_dropping_then_succeeding() -> None:
    class _Flaky(MemorySink):
        def __init__(self) -> None:
            super().__init__()
            self.fail = True

        def flush(self) -> None:
            if self.fail:
                self.fail = False
                raise RuntimeError("timeout")  # deliveries may or may not have happened

    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("ev", _event_rule(), 1))
    for i in range(4):
        broker.produce("t", None, _val(t="A", timestamp=i))
    sink = _Flaky()
    w = _worker(
        broker, "w", store=MemorySnapshotStore(), sink=sink, cfg=_cfg(snapshot_every_events=2)
    )
    _drain(w)
    assert {m.event_ids for m in sink.matches} == {(f"t:0:{i}",) for i in range(4)}
    assert len(sink.matches) == 6  # offsets 0 and 1 replayed: at-least-once duplicates
    _assert_same_ids_for_duplicates(sink.matches)
    assert broker.committed("g", "t", 0) == 4


def test_dedup_sink_forgets_unflushed_ids_but_keeps_flushed_ones() -> None:
    class _Inner(MemorySink):
        def __init__(self) -> None:
            super().__init__()
            self.fail = False
            self.hook_calls = 0

        def flush(self) -> None:
            if self.fail:
                raise RuntimeError("down")

        def on_flush_failed(self) -> None:
            self.hook_calls += 1

    inner = _Inner()
    sink = DedupSink(inner)
    m = [Match("r", "r", "info", 1, (), {}, {}, {"e": [1]}, (f"t:0:{i}",)) for i in range(3)]
    sink.emit(m[0])
    sink.flush()  # m0 durable
    sink.emit(m[1])
    inner.fail = True
    with pytest.raises(RuntimeError):
        sink.flush()  # m1 may be lost: forgotten
    sink.emit(m[0])  # still remembered: suppressed
    sink.emit(m[1])  # forwarded again
    assert [x.event_ids for x in inner.matches] == [("t:0:0",), ("t:0:1",), ("t:0:1",)]
    sink.emit(m[2])
    sink.on_flush_failed()  # the worker's hook: forgets m1 (again unflushed) and m2
    assert inner.hook_calls == 1
    inner.fail = False
    sink.emit(m[2])
    sink.flush()
    sink.on_flush_failed()  # nothing unflushed: nothing forgotten
    sink.emit(m[2])
    sink.emit(m[0])
    assert sink.suppressed == 3
    assert [x.event_ids for x in inner.matches][-2:] == [("t:0:2",), ("t:0:2",)]

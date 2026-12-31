import subprocess
import sys
from typing import Any

import pytest

from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule
from patternstudio.runtime import (
    Clock,
    CommitFailedError,
    ManualClock,
    MemoryBroker,
    MemoryRuleFeed,
    MemorySink,
    MemorySource,
    Record,
    RuleFeed,
    RuleUpdate,
    Sink,
    Source,
    SystemClock,
    partition_for_key,
)
from patternstudio.runtime.contracts import TIME_HEADER

from ..envs import clean_env

TP = tuple[str, int]


def _rule(rule_id: str, threshold: int = 80) -> Rule:
    data: dict[str, Any] = {
        "id": rule_id,
        "name": rule_id,
        "pattern": {
            "kind": "event",
            "where": {"kind": "cmp", "field": "temp", "op": ">", "value": threshold},
        },
    }
    return Rule.model_validate(data)


class _Recorder:
    """Records rebalance callbacks of several members into one shared log."""

    def __init__(self, log: list[tuple[str, str, set[TP]]], name: str) -> None:
        self.log = log
        self.name = name

    def revoked(self, tps: set[TP]) -> None:
        self.log.append((self.name, "revoked", set(tps)))

    def assigned(self, tps: set[TP]) -> None:
        self.log.append((self.name, "assigned", set(tps)))


def _join(
    broker: MemoryBroker, group: str, member: str, log: list[tuple[str, str, set[TP]]]
) -> MemorySource:
    src = broker.join(group, member)
    rec = _Recorder(log, member)
    src.on_rebalance(rec.revoked, rec.assigned)
    return src


def test_memory_types_satisfy_protocols() -> None:
    broker = MemoryBroker({"events": 2})
    src: Source = broker.join("g", "a")
    feed: RuleFeed = MemoryRuleFeed(broker)
    sink: Sink = MemorySink()
    clock: Clock = ManualClock()
    assert isinstance(src, Source)
    assert isinstance(feed, RuleFeed)
    assert isinstance(sink, Sink)
    assert isinstance(clock, Clock)
    assert isinstance(SystemClock(), Clock)


def test_same_key_same_partition_across_processes() -> None:
    keys = [b"sensor-1", b"sensor-2", b"\x00\xff", b"", "sénsor".encode()]
    local = [partition_for_key(k, 7) for k in keys]
    code = (
        "from patternstudio.runtime import partition_for_key;"
        f"print([partition_for_key(k, 7) for k in {keys!r}])"
    )
    for seed in ("0", "1", "12345"):
        env = clean_env(PYTHONHASHSEED=seed)
        out = subprocess.run(
            [sys.executable, "-c", code],
            env=env,
            capture_output=True,
            text=True,
            check=True,
            timeout=60,
        )
        assert out.stdout.strip() == repr(local)

    broker = MemoryBroker({"events": 7})
    recs = [broker.produce("events", k, b"v", ts_ms=1) for k in keys]
    assert [r.partition for r in recs] == local
    # same key always lands on the same partition
    again = [broker.produce("events", k, b"w", ts_ms=2) for k in keys]
    assert [r.partition for r in again] == local


def test_poll_returns_records_in_offset_order_per_partition() -> None:
    broker = MemoryBroker({"events": 3})
    produced: list[Record] = []
    for i in range(30):
        produced.append(broker.produce("events", f"k{i % 5}".encode(), f"{i}".encode(), ts_ms=i))
    src = broker.join("g", "a")
    seen: list[Record] = []
    while True:
        batch = src.poll(max_records=4)
        assert len(batch) <= 4
        if not batch:
            break
        seen.extend(batch)
    assert sorted(seen, key=lambda r: (r.partition, r.offset)) == sorted(
        produced, key=lambda r: (r.partition, r.offset)
    )
    for p in range(3):
        offsets = [r.offset for r in seen if r.partition == p]
        assert offsets == list(range(len(offsets)))
        values = [r.value for r in seen if r.partition == p]
        assert values == [r.value for r in produced if r.partition == p]
    assert src.poll() == []


def test_commit_and_committed_roundtrip() -> None:
    broker = MemoryBroker({"events": 2})
    src = broker.join("g", "a")
    assert src.assign() == set()  # like Kafka, the assignment is delivered inside poll()
    src.poll()
    assert src.assign() == {("events", 0), ("events", 1)}
    assert src.committed("events", 0) is None
    src.commit({("events", 0): 5, ("events", 1): 0})
    assert src.committed("events", 0) == 5
    assert src.committed("events", 1) == 0
    src.commit({("events", 0): 7})
    assert src.committed("events", 0) == 7
    # committed offsets belong to the group: another group sees nothing
    other = broker.join("other", "x")
    assert other.committed("events", 0) is None
    with pytest.raises(ValueError):
        src.commit({("events", 0): -1})
    # committing a partition the member does not own is rejected (Kafka fencing)
    with pytest.raises(CommitFailedError):
        src.commit({("events", 9): 1})


def test_seek_overrides_position() -> None:
    broker = MemoryBroker({"events": 1})
    for i in range(5):
        broker.produce("events", b"k", f"{i}".encode(), ts_ms=i)
    src = broker.join("g", "a")
    assert [r.offset for r in src.poll()] == [0, 1, 2, 3, 4]
    src.seek("events", 0, 2)
    assert [r.offset for r in src.poll()] == [2, 3, 4]
    with pytest.raises(ValueError):
        src.seek("events", 3, 0)


def test_rebalance_on_join_and_leave_fires_callbacks_and_revokes_before_assign() -> None:
    broker = MemoryBroker({"events": 4})
    log: list[tuple[str, str, set[TP]]] = []
    a = _join(broker, "g", "a", log)
    a.poll()
    all_tps = {("events", p) for p in range(4)}
    assert log == [("a", "assigned", all_tps)]
    assert a.assign() == all_tps

    log.clear()
    b = _join(broker, "g", "b", log)
    # the old owner is revoked synchronously at the join barrier
    assert log == [("a", "revoked", all_tps)]
    assert a.assign() == set()
    a.poll()
    b.poll()
    # deterministic round robin by sorted member id over sorted partitions
    assert log[1:] == [
        ("a", "assigned", {("events", 0), ("events", 2)}),
        ("b", "assigned", {("events", 1), ("events", 3)}),
    ]
    assert a.assign() == {("events", 0), ("events", 2)}
    assert b.assign() == {("events", 1), ("events", 3)}

    log.clear()
    broker.leave("g", "a")
    assert log == [
        ("a", "revoked", {("events", 0), ("events", 2)}),
        ("b", "revoked", {("events", 1), ("events", 3)}),
    ]
    b.poll()
    assert log[-1] == ("b", "assigned", all_tps)
    revoke_idx = max(i for i, e in enumerate(log) if e[1] == "revoked")
    assign_idx = min(i for i, e in enumerate(log) if e[1] == "assigned")
    assert revoke_idx < assign_idx
    with pytest.raises(ValueError):
        broker.leave("g", "a")


def test_uncommitted_offsets_replayed_to_new_owner() -> None:
    broker = MemoryBroker({"events": 1})
    for i in range(6):
        broker.produce("events", b"k", f"{i}".encode(), ts_ms=i)
    a = broker.join("g", "a")
    first = a.poll(max_records=4)
    assert [r.offset for r in first] == [0, 1, 2, 3]
    a.commit({("events", 0): 2})  # processed 0..1 durably; 2..3 not committed
    broker.leave("g", "a", graceful=False)  # crash: no revoke callback, no commit
    b = broker.join("g", "b")
    replay = b.poll()
    assert [r.offset for r in replay] == [2, 3, 4, 5]
    # the zombie's late commit is fenced
    with pytest.raises(CommitFailedError):
        a.commit({("events", 0): 4})
    assert b.committed("events", 0) == 2


def test_new_member_without_commits_starts_from_beginning_and_seek_in_assign_callback() -> None:
    broker = MemoryBroker({"events": 1})
    for i in range(3):
        broker.produce("events", None, f"{i}".encode(), ts_ms=i)
    src = broker.join("g", "a")
    src.on_rebalance(lambda tps: None, lambda tps: src.seek("events", 0, 1))
    assert [r.offset for r in src.poll()] == [1, 2]


def test_rule_feed_replays_compacted_last_write_wins_and_tombstone() -> None:
    broker = MemoryBroker()
    broker.publish_rule(RuleUpdate("r1", _rule("r1", 80), 1))
    broker.publish_rule(RuleUpdate("r2", _rule("r2", 50), 1))
    live = MemoryRuleFeed(broker)
    assert [(u.rule_id, u.version) for u in live.poll()] == [("r1", 1), ("r2", 1)]
    broker.publish_rule(RuleUpdate("r1", _rule("r1", 90), 2))
    broker.publish_rule(RuleUpdate("r2", None, 2))
    broker.publish_rule(RuleUpdate("r3", _rule("r3"), 1))
    assert [(u.rule_id, u.version) for u in live.poll()] == [("r1", 2), ("r2", 2), ("r3", 1)]
    assert live.poll() == []

    def converge(updates: list[RuleUpdate]) -> dict[str, Rule]:
        state: dict[str, Rule] = {}
        for u in updates:
            if u.rule is None:
                state.pop(u.rule_id, None)
            else:
                state[u.rule_id] = u.rule
        return state

    fresh = MemoryRuleFeed(broker)
    replay = fresh.poll()
    # compacted: only the last write per rule_id, in log order
    assert [(u.rule_id, u.version) for u in replay] == [("r1", 2), ("r2", 2), ("r3", 1)]
    assert replay[1].rule is None
    state = converge(replay)
    assert set(state) == {"r1", "r3"}
    assert state["r1"] == _rule("r1", 90)
    assert fresh.poll() == []

    with pytest.raises(ValueError):
        RuleUpdate("x", _rule("y"), 1)


def test_memory_sink_collects_matches() -> None:
    sink = MemorySink()
    m = Match(
        rule_id="r",
        rule_name="r",
        severity="info",
        ts_ms=1,
        partition_key=(),
        events={},
        details={},
    )
    sink.emit(m)
    assert sink.matches == [m]


def test_manual_clock_never_goes_backwards_when_advanced() -> None:
    clock = ManualClock(1_000)
    assert clock.now_ms() == 1_000
    clock.advance(250)
    assert clock.now_ms() == 1_250
    clock.advance(0)
    assert clock.now_ms() == 1_250
    with pytest.raises(ValueError):
        clock.advance(-1)
    assert clock.now_ms() == 1_250
    clock.set(500)  # explicit jumps (incl. backwards) are allowed for clock-jump tests
    assert clock.now_ms() == 500
    sys_clock = SystemClock()
    t1 = sys_clock.now_ms()
    assert isinstance(t1, int) and t1 > 1_600_000_000_000


def test_a_record_needs_only_the_six_fields_of_before() -> None:
    rec = Record("events", 0, 0, None, b"", 5)
    assert (rec.append_time, rec.headers, rec.is_time_marker) == (False, (), False)


def test_produce_with_partition_append_time_and_headers() -> None:
    broker = MemoryBroker({"events": 3})
    headers = ((TIME_HEADER, b"1"),)
    rec = broker.produce(
        "events", None, b"", ts_ms=7, partition=2, append_time=True, headers=headers
    )
    assert rec == Record("events", 2, 0, None, b"", 7, True, headers)
    assert rec.is_time_marker
    assert broker.records("events", 2) == [rec]
    # an explicit partition wins over the key and does not move the round robin
    assert broker.produce("events", b"k", b"v", partition=1).partition == 1
    assert broker.produce("events", None, b"v").partition == 0
    for partition in (-1, 3):
        with pytest.raises(ValueError, match="no partition"):
            broker.produce("events", None, b"v", partition=partition)

"""Task 3 (Plan 3): worker core, event decoding, routing and the dedup sink."""

import json
from typing import Any

import pytest

from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule
from patternstudio.runtime import (
    DecodeError,
    DedupSink,
    ManualClock,
    MemoryBroker,
    MemoryRuleFeed,
    MemorySink,
    MemorySnapshotStore,
    ProcessingTimeWatermark,
    Record,
    RuleUpdate,
    Worker,
    WorkerConfig,
    decode_record,
)


# ------------------------------------------------------------------ helpers
def _event_rule(rule_id: str, t: str, stream: str = "default", version_tag: str = "") -> Rule:
    return Rule.model_validate(
        {
            "id": rule_id,
            "name": rule_id + version_tag,
            "pattern": {
                "kind": "event",
                "stream": stream,
                "where": {"kind": "cmp", "field": "t", "op": "==", "value": t},
            },
        }
    )


def _seq_rule(rule_id: str = "seq") -> Rule:
    def step(t: str) -> dict[str, Any]:
        cmp = {"kind": "cmp", "field": "t", "op": "==", "value": t}
        return {"event": {"kind": "event", "where": cmp}}

    return Rule.model_validate(
        {
            "id": rule_id,
            "name": rule_id,
            "pattern": {"kind": "sequence", "steps": [step("A"), step("B")], "within_ms": 10_000},
            "partition_by": ["k"],
        }
    )


def _val(**event: Any) -> bytes:
    return json.dumps(event).encode()


def _rec(value: bytes, ts_ms: int = 7, topic: str = "t", partition: int = 0) -> Record:
    return Record(topic, partition, 0, None, value, ts_ms)


def _worker(
    broker: MemoryBroker,
    topics: dict[str, str] | None = None,
    sink: Any = None,
    member: str = "w1",
) -> tuple[Worker, Any]:
    sink = MemorySink() if sink is None else sink
    cfg = WorkerConfig(topics=topics or {"t": "default"})
    source = broker.join("g", member)
    worker = Worker(source, MemoryRuleFeed(broker), sink, MemorySnapshotStore(), ManualClock(), cfg)
    return worker, sink


def _engine_rules(rt: Any) -> set[str]:
    return {r["id"] for r in rt.engine.snapshot()["rules"]}


def _drain(worker: Worker) -> int:
    total = 0
    while (n := worker.step()) > 0:
        total += n
    return total


# ------------------------------------------------------------------ rule hot deploy
def test_rule_deployed_mid_stream_applies_to_next_event_on_all_partitions() -> None:
    broker = MemoryBroker({"t": 3})
    worker, sink = _worker(broker)
    for p in range(3):  # one A per partition before the rule exists
        broker.produce("t", str(p).encode(), _val(t="A"))
    _drain(worker)
    assert sink.matches == []
    assert worker.metrics["events"] == 3

    broker.publish_rule(RuleUpdate("r", _event_rule("r", "A"), 1))
    parts = set()
    for key in (b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h"):
        parts.add(broker.produce("t", key, _val(t="A")).partition)
    assert parts == {0, 1, 2}
    _drain(worker)
    assert len(sink.matches) == 8
    assert worker.metrics["rule_updates"] == 1
    assert worker.metrics["matches"] == 8

    # delete: takes effect for the next event on every partition
    broker.publish_rule(RuleUpdate("r", None, 2))
    for key in (b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h"):
        broker.produce("t", key, _val(t="A"))
    _drain(worker)
    assert len(sink.matches) == 8
    assert worker.rules == {}
    assert worker.rules_version == {"r": 2}


def test_rule_update_applies_before_the_events_of_the_same_step() -> None:
    broker = MemoryBroker({"t": 2})
    worker, sink = _worker(broker)
    worker.step()  # assignment delivered
    broker.produce("t", b"x", _val(t="A"))
    broker.publish_rule(RuleUpdate("r", _event_rule("r", "A"), 1))
    assert worker.step() == 1
    assert len(sink.matches) == 1


def test_partition_assigned_later_starts_from_full_current_rule_set() -> None:
    broker = MemoryBroker({"t": 4})
    broker.publish_rule(RuleUpdate("r", _event_rule("r", "A"), 3))
    broker.publish_rule(RuleUpdate("gone", None, 5))
    w1, _ = _worker(broker, member="w1")
    w1.step()
    w2, _ = _worker(broker, member="w2")  # rebalance: w1 revoked, then reassigned
    w1.step()
    w2.step()
    owned = set(w1.partition_runtimes) | set(w2.partition_runtimes)
    assert owned == {("t", p) for p in range(4)}
    assert not set(w1.partition_runtimes) & set(w2.partition_runtimes)
    for rt in [*w1.partition_runtimes.values(), *w2.partition_runtimes.values()]:
        assert rt.rules_version == {"r": 3, "gone": 5}
        assert _engine_rules(rt) == {"r"}


def test_stale_or_same_version_tombstone_does_not_change_worker_rules() -> None:
    broker = MemoryBroker({"t": 1})
    worker, _ = _worker(broker)
    rule = _event_rule("r", "A")
    broker.publish_rule(RuleUpdate("r", rule, 4))
    worker.step()
    broker.publish_rule(RuleUpdate("r", None, 3))  # older
    worker.step()
    broker.publish_rule(RuleUpdate("r", None, 4))  # same version tombstone: ignored
    worker.step()
    assert worker.rules == {"r": rule}
    assert worker.rules_version == {"r": 4}
    rt = next(iter(worker.partition_runtimes.values()))
    assert _engine_rules(rt) == {"r"}


def test_rule_feed_replay_from_scratch_converges_to_same_rules() -> None:
    broker = MemoryBroker({"t": 2})
    live, _ = _worker(broker, member="live")
    history = [
        RuleUpdate("a", _event_rule("a", "A"), 1),
        RuleUpdate("b", _event_rule("b", "B"), 1),
        RuleUpdate("a", _event_rule("a", "A", version_tag="-v2"), 2),
        RuleUpdate("c", _event_rule("c", "C"), 1),
        RuleUpdate("b", None, 2),
    ]
    for u in history:
        broker.publish_rule(u)
        live.step()  # applied one by one

    fresh_broker = MemoryBroker({"t": 2})
    # a restart: a fresh worker replays the compacted log from the beginning
    replay_feed = MemoryRuleFeed(broker)
    cfg = WorkerConfig(topics={"t": "default"})
    restarted = Worker(
        fresh_broker.join("g", "r"),
        replay_feed,
        MemorySink(),
        MemorySnapshotStore(),
        ManualClock(),
        cfg,
    )
    restarted.step()
    restarted.step()
    assert restarted.rules == live.rules
    assert restarted.rules_version == live.rules_version == {"a": 2, "b": 2, "c": 1}
    assert set(restarted.rules) == {"a", "c"}
    assert restarted.rules["a"].name == "a-v2"
    for rt in restarted.partition_runtimes.values():
        assert _engine_rules(rt) == {"a", "c"}
        assert rt.rules_version == live.rules_version


def test_invalid_rule_update_version_is_rejected_and_counted() -> None:
    broker = MemoryBroker({"t": 1})
    worker, _ = _worker(broker)
    broker.publish_rule(RuleUpdate("r", _event_rule("r", "A"), -1))
    worker.step()
    assert worker.rules == {}
    assert worker.metrics["rule_rejected"] == 1
    assert worker.metrics["rule_updates"] == 0


# ------------------------------------------------------------------ routing and ids
def test_event_id_is_topic_partition_offset_and_matches_carry_it() -> None:
    broker = MemoryBroker({"t": 2})
    broker.publish_rule(RuleUpdate("seq", _seq_rule(), 1))
    worker, sink = _worker(broker)
    a = broker.produce("t", b"key1", _val(t="A", k=1), ts_ms=10)
    b = broker.produce("t", b"key1", _val(t="B", k=1), ts_ms=20)
    assert a.partition == b.partition and b.offset == a.offset + 1
    _drain(worker)
    assert len(sink.matches) == 1
    m: Match = sink.matches[0]
    assert m.event_ids == (f"t:{a.partition}:{a.offset}", f"t:{b.partition}:{b.offset}")
    rt = worker.partition_runtimes[("t", a.partition)]
    assert rt.next_offset == b.offset + 1


def test_worker_processes_two_topics_to_two_streams() -> None:
    broker = MemoryBroker({"orders": 2, "payments": 1, "other": 1})
    broker.publish_rule(RuleUpdate("o", _event_rule("o", "X", stream="ord"), 1))
    broker.publish_rule(RuleUpdate("p", _event_rule("p", "X", stream="pay"), 1))
    worker, sink = _worker(broker, topics={"orders": "ord", "payments": "pay"})
    broker.produce("orders", b"1", _val(t="X"))
    broker.produce("payments", b"1", _val(t="X"))
    broker.produce("payments", b"2", _val(t="X"))
    broker.produce("other", b"1", _val(t="X"))  # not configured: skipped, offset advances
    assert _drain(worker) == 4
    assert sorted(m.rule_id for m in sink.matches) == ["o", "p", "p"]
    assert worker.metrics["unknown_topic"] == 1
    assert worker.metrics["events"] == 3
    assert worker.partition_runtimes[("other", 0)].next_offset == 1


def test_poison_record_is_counted_and_consumed() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("r", _event_rule("r", "A"), 1))
    worker, sink = _worker(broker)
    broker.produce("t", None, b"not json")
    broker.produce("t", None, b"[1, 2]")
    broker.produce("t", None, _val(t="A"))
    assert _drain(worker) == 3
    assert worker.metrics["dead_lettered"] == 2
    assert len(sink.matches) == 1
    assert worker.partition_runtimes[("t", 0)].next_offset == 3


def test_run_stops_and_sleeps_when_idle() -> None:
    broker = MemoryBroker({"t": 1})
    worker, _ = _worker(broker)
    broker.produce("t", None, _val(t="A"))
    sleeps: list[float] = []
    calls = iter([False, False, False, True])
    worker.run(lambda: next(calls), idle_sleep=sleeps.append)
    assert worker.metrics["events"] == 1
    assert len(sleeps) == 2


def test_worker_config_validation() -> None:
    with pytest.raises(ValueError):
        WorkerConfig(topics={"t": "s"}, poll_max=0)
    with pytest.raises(ValueError):
        WorkerConfig(topics={"t": "s"}, snapshot_every_events=-1)
    with pytest.raises(ValueError):
        WorkerConfig(topics={"t": "s"}, snapshot_every_ms=True)
    with pytest.raises(ValueError):
        WorkerConfig(topics={"t": "s"}, state_ttl_ms=0)
    with pytest.raises(ValueError):
        WorkerConfig(topics={"t": "s"}, max_run_events_cap=0)
    with pytest.raises(ValueError):
        WorkerConfig(topics={"t": ""})
    cfg = WorkerConfig(topics={"t": "s"}, state_ttl_ms=10)
    assert isinstance(cfg.watermark, ProcessingTimeWatermark)  # Task 5 default
    assert WorkerConfig(topics={"t": "s"}, watermark=None).watermark is None
    assert hash(cfg) == hash(cfg)
    assert {cfg: 1}[cfg] == 1


# ------------------------------------------------------------------ dedup sink
def _match(rule_id: str, ids: tuple[str, ...]) -> Match:
    return Match(
        rule_id=rule_id,
        rule_name=rule_id,
        severity="info",
        ts_ms=1,
        partition_key=(),
        events={},
        details={},
        event_ts={"e": [1] * len(ids)},
        event_ids=ids,
    )


def test_dedup_sink_suppresses_same_match_id_and_counts() -> None:
    inner = MemorySink()
    sink = DedupSink(inner)
    m1 = _match("r", ("t:0:1",))
    m1_again = _match("r", ("t:0:1",))
    m2 = _match("r", ("t:0:2",))
    assert m1.match_id == m1_again.match_id != m2.match_id
    for m in (m1, m1_again, m2, m1):
        sink.emit(m)
    assert inner.matches == [m1, m2]
    assert sink.suppressed == 2


def test_dedup_sink_is_bounded() -> None:
    inner = MemorySink()
    sink = DedupSink(inner, capacity=3)
    ms = [_match("r", (f"t:0:{i}",)) for i in range(5)]
    for m in ms[:3]:
        sink.emit(m)
    sink.emit(ms[0])  # refreshes ms[0]: now most recent
    assert sink.suppressed == 1
    sink.emit(ms[3])  # evicts ms[1] (least recently seen)
    assert len(sink) == 3
    sink.emit(ms[1])  # forgotten: emitted again
    assert sink.suppressed == 1
    sink.emit(ms[0])  # still remembered
    assert sink.suppressed == 2
    assert [m.event_ids for m in inner.matches] == [
        ("t:0:0",),
        ("t:0:1",),
        ("t:0:2",),
        ("t:0:3",),
        ("t:0:1",),
    ]
    with pytest.raises(ValueError):
        DedupSink(inner, capacity=0)


# ------------------------------------------------------------------ decoding
def test_decode_uses_event_timestamp_field_else_record_ts() -> None:
    assert decode_record(_rec(_val(t="A", timestamp=1234))) == ({"t": "A", "timestamp": 1234}, 1234)
    _, ts = decode_record(_rec(_val(timestamp=1500.9)))
    assert ts == 1500 and type(ts) is int
    assert decode_record(_rec(_val(t="A"), ts_ms=99)) == ({"t": "A"}, 99)


@pytest.mark.parametrize(
    "value",
    [
        b"not json",
        b"[1, 2]",
        b'"str"',
        b"null",
        b"\xff\xfe{}",
        '{"a": "é"}'.encode("latin-1"),
        '{"a": 1}'.encode("utf-16"),
        b'{"a": NaN}',
        b'{"a": Infinity}',
        b'{"a": -Infinity}',
        b'{"a": 1e400}',
        b'{"a": -1e400}',
        b'{"timestamp": true}',
        b'{"timestamp": "123"}',
        b'{"timestamp": null}',
        b'{"timestamp": 1e300}',
        b"[" * 100_000,
        b'{"a": ' + b"9" * 10_000 + b"}",
    ],
)
def test_decode_rejects_poison(value: bytes) -> None:
    with pytest.raises(DecodeError) as exc:
        decode_record(_rec(value))
    assert exc.value.reason


def test_decode_accepts_utf8_and_nested_values() -> None:
    value = json.dumps({"name": "café", "nested": {"x": [1, 2.5]}}).encode()
    assert decode_record(_rec(value, ts_ms=5)) == ({"name": "café", "nested": {"x": [1, 2.5]}}, 5)


def _nested(depth: int) -> bytes:
    """An object whose dict/list nesting is ``depth`` levels (top-level object = 1)."""
    inner: Any = 1
    for i in range(depth - 1):
        inner = [inner] if i % 2 else {"a": inner}
    return json.dumps({"x": inner, "timestamp": 3}).encode()


def test_decode_nesting_depth_limit() -> None:
    event, ts = decode_record(_rec(_nested(64)))
    assert event["timestamp"] == 3
    assert ts == 3
    for depth in (65, 600):
        with pytest.raises(DecodeError) as exc:
            decode_record(_rec(_nested(depth)))
        assert exc.value.reason == "value is nested too deeply"
    with pytest.raises(DecodeError, match="nested too deeply"):
        decode_record(_rec(b"[" * 100_000))  # json.loads RecursionError


@pytest.mark.parametrize("value", [None, "{}", 42])
def test_decode_rejects_non_bytes_value(value: Any) -> None:
    rec = Record("t", 0, 0, None, value, 1)
    with pytest.raises(DecodeError, match="must be bytes"):
        decode_record(rec)
    assert decode_record(Record("t", 0, 0, None, bytearray(b"{}"), 1)) == ({}, 1)

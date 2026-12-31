"""Worker-level regressions of the v2 engine review."""

from __future__ import annotations

import json
import random
from typing import Any

import pytest

from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule
from patternstudio.runtime import (
    DedupSink,
    EventTimeWatermark,
    ManualClock,
    MemoryBroker,
    MemoryDeadLetter,
    MemoryRuleFeed,
    MemorySink,
    MemorySnapshotStore,
    RuleUpdate,
    Worker,
    WorkerConfig,
)


def _val(**event: Any) -> bytes:
    return json.dumps(event).encode()


def _is(t: str) -> dict[str, Any]:
    return {"kind": "cmp", "field": "t", "op": "==", "value": t}


def test_dedup_sink_keeps_both_any_of_branches_of_one_event() -> None:
    def over(field: str, alias: str) -> dict[str, Any]:
        where = {"kind": "cmp", "field": field, "op": ">", "value": 90}
        return {"kind": "event", "alias": alias, "where": where}

    pattern = {"kind": "any_of", "items": [over("cpu", "cpu"), over("memory", "mem")]}
    rule = Rule.model_validate({"id": "r", "name": "r", "pattern": pattern})
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("r", rule, 1))
    sink = MemorySink()
    worker = Worker(
        broker.join("g", "w"),
        MemoryRuleFeed(broker),
        DedupSink(sink),
        MemorySnapshotStore(),
        ManualClock(),
        WorkerConfig(topics={"t": "default"}),
    )
    broker.produce("t", None, _val(cpu=99, memory=99))
    worker.step()
    assert [set(m.events) for m in sink.matches] == [{"cpu"}, {"mem"}]


# ------------------------------------------------------------- rules over several topics
def _ev(stream: str, **extra: Any) -> dict[str, Any]:
    return {"kind": "event", "stream": stream, **extra}


def _pay(mode: str) -> dict[str, Any]:
    steps = [{"event": _ev("order")}, {"event": _ev("payment"), "mode": mode}]
    return {"kind": "sequence", "within_ms": 5000, "steps": steps}


def _window(stream: str) -> dict[str, Any]:
    size = {"type": "tumbling", "size_ms": 1000}
    return {
        "kind": "window",
        "stream": stream,
        "window": size,
        "field": "v",
        "agg": "count",
        "op": ">",
        "value": 1,
    }


def _topics_worker(
    topics: dict[str, str], pattern: dict[str, Any], **extra: Any
) -> tuple[Worker, MemoryBroker, MemorySink, ManualClock]:
    broker = MemoryBroker(dict.fromkeys(topics, 1))
    rule = Rule.model_validate({"id": "r", "name": "r", "pattern": pattern, **extra})
    broker.publish_rule(RuleUpdate("r", rule, 1))
    sink, clock = MemorySink(), ManualClock(0)
    config = WorkerConfig(topics=topics)
    source = broker.join("g", "w")
    worker = Worker(source, MemoryRuleFeed(broker), sink, MemorySnapshotStore(), clock, config)
    worker.step()
    return worker, broker, sink, clock


TWO = {"orders": "order", "payments": "payment"}


def test_absence_over_two_topics_is_rejected_instead_of_alerting_falsely() -> None:
    worker, broker, sink, clock = _topics_worker(TWO, _pay("not"))
    broker.produce("orders", b"k", _val(id=1), ts_ms=0)
    broker.produce("payments", b"k", _val(id=1), ts_ms=1)
    worker.step()
    clock.advance(10_000)
    worker.step()
    assert sink.matches == []
    assert worker.rules == {}
    assert worker.metrics["rule_rejected"] == 1
    reason = worker.rejected_rules()["r"]
    assert "'orders'" in reason and "'payments'" in reason and "one topic" in reason


@pytest.mark.parametrize(
    ("topics", "pattern", "extra"),
    [
        (TWO, _pay("match"), {}),
        (TWO, {"kind": "all_of", "items": [_ev("order"), _ev("payment")]}, {}),
        (TWO, {"kind": "any_of", "items": [_ev("order"), _pay("match")]}, {}),
        (TWO, {"kind": "any_of", "items": [_ev("order"), _ev("payment")]}, {"cooldown_ms": 1}),
        # one stream, two topics: each topic would count alone
        ({"a": "s", "b": "s"}, _window("s"), {}),
        ({"a": "s", "b": "s"}, _ev("s"), {"cooldown_ms": 1}),
        # payment events never reach this worker: every order would look unpaid
        ({"orders": "order"}, _pay("not"), {}),
    ],
)
def test_rules_that_need_state_across_topics_are_rejected(
    topics: dict[str, str], pattern: dict[str, Any], extra: dict[str, Any]
) -> None:
    worker, *_ = _topics_worker(topics, pattern, **extra)
    assert set(worker.rejected_rules()) == {"r"}


@pytest.mark.parametrize(
    ("topics", "pattern"),
    [
        (TWO, _window("order")),
        (TWO, _ev("payment")),
        ({"a": "s", "b": "s"}, _ev("s")),
        (TWO, {"kind": "any_of", "items": [_ev("order"), _window("payment")]}),
        # nothing here feeds the rule: it belongs to other workers of the same rules topic
        ({"other": "default"}, _pay("not")),
    ],
)
def test_rules_that_one_topic_can_answer_are_accepted(
    topics: dict[str, str], pattern: dict[str, Any]
) -> None:
    worker, *_ = _topics_worker(topics, pattern)
    assert worker.rejected_rules() == {}
    assert set(worker.rules) == {"r"}


def test_rule_over_several_topics_restored_from_a_snapshot_is_removed() -> None:
    """The topics of the worker changed since the snapshot was written."""
    broker = MemoryBroker({"orders": 1})
    pattern = {"kind": "all_of", "items": [_ev("order"), _ev("order", alias="b")]}
    rule = Rule.model_validate({"id": "r", "name": "r", "pattern": pattern})
    broker.publish_rule(RuleUpdate("r", rule, 1))
    store = MemorySnapshotStore()
    for topics, kept in (({"orders": "order"}, True), ({"orders": "order", "b": "order"}, False)):
        source = broker.join("g", "w")
        config = WorkerConfig(topics=topics)
        worker = Worker(source, MemoryRuleFeed(broker), MemorySink(), store, ManualClock(), config)
        broker.produce("orders", None, _val(v=1))
        worker.step()
        [rt] = worker.partition_runtimes.values()
        assert bool(rt.engine.snapshot()["rules"]) is kept
        worker.stop()
        source.close()


# ------------------------------------------------------------------ wrong device clocks
HOUR = 3_600_000
AHEAD = 1000 * HOUR


def _rule(pattern: dict[str, Any], **extra: Any) -> Rule:
    return Rule.model_validate({"id": "r", "name": "r", "pattern": pattern, **extra})


def _value_window(
    kind: str, agg: str, op: str, value: float, emit: str = "every_event"
) -> dict[str, Any]:
    """The 2.1 meaning by default: an alert at each event that meets the condition."""
    pattern = _window("default")
    pattern.update(window={"type": kind, "size_ms": 60_000}, agg=agg, op=op, value=value)
    return pattern | {"emit": emit}


def _one_topic_worker(
    rule: Rule, clock: ManualClock, **config: Any
) -> tuple[Worker, MemoryBroker, MemorySink, MemoryDeadLetter]:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("r", rule, 1))
    sink, dead = MemorySink(), MemoryDeadLetter()
    worker = Worker(
        broker.join("g", "w"),
        MemoryRuleFeed(broker),
        sink,
        MemorySnapshotStore(),
        clock,
        WorkerConfig(topics={"t": "default"}, **config),
        dead,
    )
    return worker, broker, sink, dead


def test_far_future_event_does_not_advance_the_event_time_watermark() -> None:
    clock = ManualClock(10_000)
    rule = _rule({"kind": "event", "alias": "a"}, time_semantics="event")
    policy = EventTimeWatermark(max_out_of_orderness_ms=1000)
    worker, broker, sink, dead = _one_topic_worker(rule, clock, watermark=policy)
    for ts in (1000, 2**62, 2000, 2001):
        broker.produce("t", None, _val(timestamp=ts))
        worker.step()
    assert [m.ts_ms for m in sink.matches] == [1000, 2000, 2001]
    [rt] = worker.partition_runtimes.values()
    assert rt.watermark == 1000
    assert rt.engine.stats["late_dropped"] == 0
    assert worker.metrics["future_timestamps"] == worker.metrics["dead_lettered"] == 1
    [(record, reason)] = dead.records
    assert record.offset == 1
    assert "ahead of the clock" in reason


def test_future_skew_limit_is_configurable_inclusive_and_covers_record_timestamps() -> None:
    clock = ManualClock(10_000)
    rule = _rule({"kind": "event"})
    worker, broker, sink, _ = _one_topic_worker(rule, clock, max_future_skew_ms=500)
    broker.produce("t", None, _val(timestamp=10_500))
    broker.produce("t", None, _val(timestamp=10_501))
    broker.produce("t", None, _val(), ts_ms=10_501)
    worker.step()
    assert [m.ts_ms for m in sink.matches] == [10_500]
    assert worker.metrics["future_timestamps"] == 2

    worker, broker, sink, _ = _one_topic_worker(rule, clock, max_future_skew_ms=None)
    broker.produce("t", None, _val(timestamp=2**62))
    worker.step()
    assert len(sink.matches) == 1

    default = WorkerConfig(topics={"t": "s"})
    assert default.max_future_skew_ms == HOUR
    for bad in (-1, True, 1.5):
        with pytest.raises(ValueError, match="max_future_skew_ms"):
            WorkerConfig(topics={"t": "s"}, max_future_skew_ms=bad)  # type: ignore[arg-type]


@pytest.mark.parametrize("ahead", [AHEAD, HOUR // 2])
def test_processing_time_window_ignores_event_timestamps(ahead: int) -> None:
    """One sample of a device with a wrong clock; ``ahead`` over and under the skew limit."""
    clock = ManualClock(AHEAD)
    rule = _rule(_value_window("sliding", "max", ">", 80))
    worker, broker, sink, _ = _one_topic_worker(rule, clock)
    broker.produce("t", None, _val(v=99, timestamp=clock.now_ms() + ahead))
    worker.step()
    first = len(sink.matches)
    for _ in range(8):
        clock.advance(2 * 60_000)
        broker.produce("t", None, _val(v=10, timestamp=clock.now_ms()))
        worker.step()
    assert len(sink.matches) == first == (0 if ahead > HOUR else 1)

    clock = ManualClock(AHEAD)
    rule = _rule(_value_window("tumbling", "count", ">=", 3))
    worker, broker, sink, _ = _one_topic_worker(rule, clock)
    broker.produce("t", None, _val(v=1, timestamp=clock.now_ms() + ahead))
    worker.step()
    clock.advance(10 * 60_000)
    for _ in range(5):
        broker.produce("t", None, _val(v=1, timestamp=clock.now_ms()))
        worker.step()
    assert len(sink.matches) == 3


def test_processing_time_sequence_follows_the_clock_not_the_device() -> None:
    """The events of the device lag five minutes; its deadlines must not fire at once."""
    clock = ManualClock(AHEAD)
    steps = [
        {"event": {"kind": "event", "where": _is("A")}},
        {"event": {"kind": "event", "where": _is("B")}, "mode": "not"},
    ]
    rule = _rule({"kind": "sequence", "within_ms": 5000, "steps": steps})
    worker, broker, sink, _ = _one_topic_worker(rule, clock)
    broker.produce("t", None, _val(t="A", timestamp=clock.now_ms() - 300_000))
    worker.step()
    clock.advance(2000)
    broker.produce("t", None, _val(t="B", timestamp=clock.now_ms() - 300_000))
    worker.step()
    clock.advance(10_000)
    worker.step()
    assert sink.matches == []

    broker.produce("t", None, _val(t="A", timestamp=0))
    worker.step()
    start = clock.now_ms()
    clock.advance(5000)
    worker.step()
    assert [m.ts_ms for m in sink.matches] == [start + 5000]


@pytest.mark.parametrize("emit", ["every_event", "on_close"])
def test_under_an_event_time_watermark_every_rule_uses_event_timestamps(emit: str) -> None:
    clock = ManualClock(AHEAD)
    rule = _rule(_value_window("tumbling", "count", ">=", 2, emit))
    policy = EventTimeWatermark()
    worker, broker, sink, _ = _one_topic_worker(rule, clock, watermark=policy)
    for ts in (0, 100, 60_000, 60_100):
        broker.produce("t", None, _val(v=1, timestamp=ts))
    worker.step()
    # on_close: the first minute closes once the watermark has passed it; the second is open
    assert [m.ts_ms for m in sink.matches] == ([100, 60_100] if emit == "every_event" else [60_000])


# ------------------------------------------------- event-time matches and poll batches
def _disorder_rules() -> list[Rule]:
    def step(t: str, **extra: Any) -> dict[str, Any]:
        return {"event": {"kind": "event", "where": _is(t)}, **extra}

    seq = {"kind": "sequence", "within_ms": 2000}
    patterns = {
        "event": {"kind": "event", "where": _is("A")},
        "absence": {**seq, "steps": [step("A"), step("B", mode="not")]},
        "pair": {**seq, "steps": [step("A"), step("B")]},
        "window": _value_window("sliding", "count", ">=", 4),
        "both": {
            "kind": "all_of",
            "within_ms": 1000,
            "items": [
                {"kind": "event", "alias": "a", "where": _is("A")},
                {"kind": "event", "alias": "b", "where": _is("B")},
            ],
        },
    }
    patterns["window"]["window"]["size_ms"] = 1500
    return [
        Rule.model_validate(
            {
                "id": f"{name}-{lateness}",
                "name": name,
                "pattern": pattern,
                "partition_by": ["k"],
                "time_semantics": "event",
                "allowed_lateness_ms": lateness,
            }
        )
        for name, pattern in patterns.items()
        for lateness in (0, 700)
    ]


def _ids(
    events: list[dict[str, Any]], poll_max: int, crashes: tuple[int, ...] = (), **config: Any
) -> set[str]:
    """Ids of all matches; the process is killed after each number of steps in ``crashes``."""
    broker = MemoryBroker({"t": 1})
    for rule in _disorder_rules():
        broker.publish_rule(RuleUpdate(rule.id, rule, 1))
    for event in events:
        broker.produce("t", None, _val(**event))
    sink, store, clock = MemorySink(), MemorySnapshotStore(), ManualClock(10**6)
    cfg = WorkerConfig(
        topics={"t": "default"},
        watermark=EventTimeWatermark(max_out_of_orderness_ms=500),
        poll_max=poll_max,
        snapshot_every_events=7,
        **config,
    )
    for life, steps in enumerate((*crashes, None)):
        source = broker.join("g", f"w{life}")
        worker = Worker(source, MemoryRuleFeed(broker), sink, store, clock, cfg)
        n = 0
        while (steps is None or n < steps) and (worker.step() or n < 3):
            n += 1
        if steps is not None:
            broker.leave("g", f"w{life}", graceful=False)
    return {m.match_id for m in sink.matches}


@pytest.mark.parametrize("disorder", [0, 400, 3000])
@pytest.mark.parametrize("ttl", [None, 1500])
def test_event_time_matches_do_not_depend_on_batches_or_crashes(
    disorder: int, ttl: int | None
) -> None:
    rng = random.Random(disorder)
    total = 0
    for _ in range(12):
        events, now = [], 10_000
        for _ in range(60):
            now += rng.choice([0, 100, 300, 900])
            ts = now - (rng.randint(0, disorder) if disorder else 0)
            events.append(
                {"t": rng.choice("AABX"), "k": rng.randint(0, 1), "v": 1, "timestamp": ts}
            )
        reference = _ids(events, 1, state_ttl_ms=ttl)
        total += len(reference)
        for poll_max in (2, 7, 500):
            assert _ids(events, poll_max, state_ttl_ms=ttl) == reference, poll_max
        assert _ids(events, 5, crashes=(4, 3), state_ttl_ms=ttl) == reference
    assert total > 100


def test_late_event_is_late_within_its_own_batch() -> None:
    rule = _rule({"kind": "event"}, time_semantics="event")
    for poll_max in (1, 500):
        policy = EventTimeWatermark(max_out_of_orderness_ms=500)
        worker, broker, sink, _ = _one_topic_worker(
            rule, ManualClock(10_000), watermark=policy, poll_max=poll_max
        )
        for ts in (10_000, 1000):
            broker.produce("t", None, _val(timestamp=ts))
        worker.step()
        worker.step()
        assert [m.ts_ms for m in sink.matches] == [10_000]


def test_checkpoint_after_a_record_includes_the_watermark_it_caused() -> None:
    rule = _rule({"kind": "event"}, time_semantics="event")
    worker, broker, _, _ = _one_topic_worker(
        rule, ManualClock(10_000), watermark=EventTimeWatermark(), snapshot_every_events=1
    )
    broker.produce("t", None, _val(timestamp=5000))
    worker.step()
    snap = worker.store.load("t", 0)
    assert snap is not None
    assert (snap["next_offset"], snap["watermark"]) == (1, 4999)


def test_sink_failure_on_a_watermark_match_inside_a_batch_loses_nothing() -> None:
    class FailOnce(MemorySink):
        failed = False

        def emit(self, m: Match) -> None:
            if not self.failed and m.details.get("absent"):
                self.failed = True
                raise RuntimeError("sink down")
            super().emit(m)

    steps = [
        {"event": {"kind": "event", "where": _is("A")}},
        {"event": {"kind": "event", "where": _is("B")}, "mode": "not"},
    ]
    pattern = {"kind": "sequence", "within_ms": 1000, "steps": steps}
    rule = _rule(pattern, time_semantics="event")
    policy = EventTimeWatermark()
    worker, broker, _, _ = _one_topic_worker(rule, ManualClock(10_000), watermark=policy)
    worker.sink = sink = FailOnce()
    for t, ts in (("A", 0), ("X", 5000), ("A", 6000), ("X", 9000)):
        broker.produce("t", None, _val(t=t, timestamp=ts))
    for _ in range(4):
        worker.step()
    assert worker.metrics["partition_resets"] == 1
    assert [m.ts_ms for m in sink.matches] == [1000, 7000]
    [rt] = worker.partition_runtimes.values()
    assert rt.next_offset == 4

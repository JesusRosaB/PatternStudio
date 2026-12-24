"""Worker-level regressions of the v2 engine review."""

from __future__ import annotations

import json
from typing import Any

import pytest

from patternstudio.ir.models import Rule
from patternstudio.runtime import (
    DedupSink,
    ManualClock,
    MemoryBroker,
    MemoryRuleFeed,
    MemorySink,
    MemorySnapshotStore,
    RuleUpdate,
    Worker,
    WorkerConfig,
)


def _val(**event: Any) -> bytes:
    return json.dumps(event).encode()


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

"""Which rules a worker can answer, with and without shared topics."""

from __future__ import annotations

from typing import Any

import pytest

from patternstudio.ir.models import Rule
from patternstudio.runtime.streams import SharedTopic
from patternstudio.runtime.topics import split_reason, split_streams, unnamable_streams


def ev(stream: str) -> dict[str, Any]:
    return {"kind": "event", "stream": stream}


def seq(*streams: str) -> dict[str, Any]:
    steps = [{"event": {**ev(s), "alias": f"a{i}"}} for i, s in enumerate(streams)]
    return {"kind": "sequence", "steps": steps}


def window(stream: str) -> dict[str, Any]:
    return {
        "kind": "window",
        "stream": stream,
        "window": {"type": "tumbling", "size_ms": 1000},
        "field": "v",
        "agg": "count",
        "op": ">",
        "value": 1,
    }


def any_of(*items: dict[str, Any]) -> dict[str, Any]:
    return {"kind": "any_of", "items": list(items)}


def rule(pattern: dict[str, Any], **extra: Any) -> Rule:
    return Rule.model_validate({"id": "r", "name": "r", "pattern": pattern, **extra})


THREE = seq("order", "payment", "shipment")
EVENTS = {"events": SharedTopic()}
TWO = {"a": SharedTopic(), "b": SharedTopic()}


def test_all_streams_of_one_shared_topic_are_joined() -> None:
    assert split_reason(rule(THREE), {}, EVENTS) is None
    assert split_reason(rule(THREE, cooldown_ms=1), {}, EVENTS) is None
    assert split_reason(rule(THREE), {"temps": "temp"}, EVENTS) is None
    assert split_streams(rule(THREE), shared=True) == []
    assert split_streams(rule(THREE)) == ["order", "payment", "shipment"]


@pytest.mark.parametrize("name", ["pay ments", "x" * 65, "café"])
def test_a_stream_that_no_record_can_name_is_refused(name: str) -> None:
    """Its events never come, so an absence of them would always alert."""
    for pattern in (seq("order", name), ev(name), any_of(ev("order"), ev(name))):
        reason = split_reason(rule(pattern), {}, EVENTS)
        assert reason is not None and repr(name) in reason
        assert unnamable_streams(rule(pattern)) == [name]
    assert split_reason(rule(ev(name)), {"t": name}, EVENTS) is None  # a topic of its own
    assert unnamable_streams(rule(ev(name)), {name}) == []
    assert split_reason(rule(ev(name)), {"t": "temps"}) is None  # as in 2.0
    assert unnamable_streams(rule(THREE)) == []


def test_a_shared_topic_and_an_events_topic_cannot_be_joined() -> None:
    reason = split_reason(rule(THREE), {"orders": "order"}, EVENTS)
    assert reason is not None
    assert "'orders'" in reason and "'events'" in reason


def test_two_shared_topics_cannot_be_joined() -> None:
    for pattern in (THREE, window("order")):
        reason = split_reason(rule(pattern), {}, TWO)
        assert reason is not None
        assert "'a'" in reason and "'b'" in reason
        assert "only one shared topic" in reason
    assert split_reason(rule(ev("order"), cooldown_ms=1), {}, TWO) is not None
    assert split_reason(rule(ev("order")), {}, TWO) is None


def test_a_stream_of_an_events_topic_comes_from_that_topic() -> None:
    # --events keeps its 2.0 meaning next to a shared topic
    for pattern in (window("order"), seq("order", "order")):
        assert split_reason(rule(pattern), {"orders": "order"}, EVENTS) is None


@pytest.mark.parametrize(
    ("topics", "default", "stream"),
    [({"temps": "temp"}, "temp", "temp"), ({"sensors": "default"}, "default", "default")],
)
def test_the_default_stream_of_a_shared_topic_also_comes_from_it(
    topics: dict[str, str], default: str, stream: str
) -> None:
    shared = {"events": SharedTopic(default)}
    patterns = (seq(stream, stream), window(stream))
    for checked in (*map(rule, patterns), rule(ev(stream), cooldown_ms=1)):
        reason = split_reason(checked, topics, shared)
        assert reason is not None
        assert "'events'" in reason and repr(next(iter(topics))) in reason
        assert "only one shared topic" not in reason
    assert split_reason(rule(ev(stream)), topics, shared) is None


def test_a_default_stream_that_the_rule_does_not_read_splits_nothing() -> None:
    shared = {"events": SharedTopic("temp")}
    assert split_reason(rule(window("order")), {"orders": "order"}, shared) is None
    assert split_reason(rule(window("temp")), {}, shared) is None
    assert split_reason(rule(seq("temp", "order")), {}, shared) is None


def test_any_of_branches_may_be_in_different_topics() -> None:
    pattern = any_of(window("order"), seq("payment", "shipment"))
    assert split_reason(rule(pattern), {"orders": "order"}, EVENTS) is None


def test_the_cooldown_joins_the_branches_of_any_of() -> None:
    pattern = any_of(ev("order"), ev("payment"))
    topics = {"orders": "order"}
    assert split_reason(rule(pattern), topics, EVENTS) is None
    assert split_reason(rule(pattern, cooldown_ms=1), topics, EVENTS) is not None


@pytest.mark.parametrize(
    ("topics", "pattern", "cooldown_ms", "refused"),
    [
        ({"o": "order", "p": "payment"}, seq("order", "payment"), 0, True),
        ({"o": "order"}, seq("order", "payment"), 0, True),
        ({"t": "temp"}, seq("order", "payment"), 0, False),
        ({"a": "order", "b": "order"}, window("order"), 0, True),
        ({"o": "order"}, window("order"), 0, False),
        ({"o": "order", "p": "payment"}, any_of(ev("order"), ev("payment")), 0, False),
        ({"o": "order", "p": "payment"}, any_of(ev("order"), ev("payment")), 1, True),
        ({"o": "order"}, any_of(ev("order"), ev("payment")), 1, False),
    ],
)
def test_without_a_shared_topic_nothing_changes(
    topics: dict[str, str], pattern: dict[str, Any], cooldown_ms: int, refused: bool
) -> None:
    checked = rule(pattern, cooldown_ms=cooldown_ms)
    assert (split_reason(checked, topics) is not None) == refused

"""Which rules a worker can answer, with and without shared topics."""

from __future__ import annotations

from typing import Any

import pytest

from patternstudio.ir.models import Rule
from patternstudio.runtime.topics import split_reason, split_streams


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


def test_all_streams_of_one_shared_topic_are_joined() -> None:
    assert split_reason(rule(THREE), {}, ("events",)) is None
    assert split_reason(rule(THREE, cooldown_ms=1), {}, ("events",)) is None
    assert split_reason(rule(THREE), {"temps": "temp"}, ("events",)) is None
    assert split_streams(rule(THREE), shared=True) == []
    assert split_streams(rule(THREE)) == ["order", "payment", "shipment"]


def test_a_shared_topic_and_an_events_topic_cannot_be_joined() -> None:
    reason = split_reason(rule(THREE), {"orders": "order"}, ("events",))
    assert reason is not None
    assert "'orders'" in reason and "'events'" in reason


def test_two_shared_topics_cannot_be_joined() -> None:
    for pattern in (THREE, window("order")):
        reason = split_reason(rule(pattern), {}, ("a", "b"))
        assert reason is not None
        assert "'a'" in reason and "'b'" in reason
    assert split_reason(rule(ev("order"), cooldown_ms=1), {}, ("a", "b")) is not None
    assert split_reason(rule(ev("order")), {}, ("a", "b")) is None


def test_a_stream_of_an_events_topic_comes_from_that_topic() -> None:
    # --events keeps its 2.0 meaning next to a shared topic
    for pattern in (window("order"), seq("order", "order")):
        assert split_reason(rule(pattern), {"orders": "order"}, ("events",)) is None


def test_any_of_branches_may_be_in_different_topics() -> None:
    pattern = any_of(window("order"), seq("payment", "shipment"))
    assert split_reason(rule(pattern), {"orders": "order"}, ("events",)) is None


def test_the_cooldown_joins_the_branches_of_any_of() -> None:
    pattern = any_of(ev("order"), ev("payment"))
    topics = {"orders": "order"}
    assert split_reason(rule(pattern), topics, ("events",)) is None
    assert split_reason(rule(pattern, cooldown_ms=1), topics, ("events",)) is not None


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

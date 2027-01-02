from __future__ import annotations

from typing import Any

from patternstudio.engine.engine import Engine
from patternstudio.ir.models import Rule


def _is(t: str) -> dict[str, Any]:
    return {"kind": "cmp", "field": "t", "op": "==", "value": t}


def _rule(**extra: Any) -> Rule:
    data: dict[str, Any] = {
        "id": "abs",
        "name": "abs",
        "partition_by": ["k"],
        "pattern": {
            "kind": "sequence",
            "within_ms": 1000,
            "steps": [
                {"event": {"kind": "event", "where": _is("a")}},
                {"event": {"kind": "event", "where": _is("b")}, "mode": "not"},
            ],
        },
    }
    data.update(extra)
    return Rule.model_validate(data)


def test_no_pending_deadlines_on_fresh_engine() -> None:
    e = Engine()
    e.add_rule(_rule())
    assert e.has_pending_deadlines() is False


def test_pending_until_watermark_fires() -> None:
    e = Engine()
    e.add_rule(_rule())
    e.on_event({"t": "a", "k": "x"}, 100)
    assert e.has_pending_deadlines() is True
    assert len(e.on_watermark(5000)) == 1
    assert e.has_pending_deadlines() is False


def test_stale_heap_entries_are_ignored() -> None:
    e = Engine()
    e.add_rule(_rule())
    e.on_event({"t": "a", "k": "x"}, 100)
    e.on_event({"t": "b", "k": "x"}, 200)  # cancels the absence; heap entry is now stale
    assert e.has_pending_deadlines() is False


def test_stateless_rule_has_no_deadlines() -> None:
    e = Engine()
    e.add_rule(
        Rule.model_validate(
            {"id": "s", "name": "s", "pattern": {"kind": "event", "where": _is("a")}}
        )
    )
    e.on_event({"t": "a"}, 1)
    assert e.has_pending_deadlines() is False


def test_a_stale_heap_entry_does_not_order_the_alerts() -> None:
    """Deadlines due at one watermark fire in the order in which they were armed, whether or not
    someone asked for the next deadline before (which drops stale entries). Else one server, whose
    tick asks, and a worker, which does not, gave the same alerts in another order (the flaky
    ``test_one_server_equals_a_worker_with_event_time``)."""

    def fired(ask: bool) -> list[Any]:
        e = Engine()
        e.add_rule(_rule())
        e.on_event({"t": "a", "k": "y"}, 0)  # y: deadline 1000
        e.on_event({"t": "a", "k": "x"}, 100)  # x: deadline 1100
        e.on_event({"t": "b", "k": "y"}, 100)  # the run of y ends: its entry is stale
        e.on_event({"t": "a", "k": "y"}, 100)  # y: deadline 1100, armed after x
        if ask:
            assert e.next_deadline() == 1100
        return [m.partition_key for m in e.on_watermark(5000)]

    assert fired(ask=False) == fired(ask=True) == [("x",), ("y",)]

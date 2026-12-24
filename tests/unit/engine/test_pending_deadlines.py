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

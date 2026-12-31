import json
from pathlib import Path

import pytest

from patternstudio.ir.compat_v1 import UnsupportedV1Rule, compile_v1
from patternstudio.ir.models import (
    And,
    Cmp,
    EventNode,
    Not,
    Or,
    SequenceNode,
    WindowNode,
)


def _rule(window_type: str, logic: dict) -> dict:
    return {
        "id": "P-1",
        "name": "n",
        "description": "d",
        "severity": "critical",
        "window_type": window_type,
        "logic": logic,
    }


def _check_common(r) -> None:
    assert r.partition_by == ["sensor_id"]
    assert r.skip == "skip_past_last"
    assert r.time_semantics == "processing"
    assert r.id == "P-1" and r.severity == "critical"
    assert r.enabled is True and r.tags == []


def test_simple():
    r = compile_v1(_rule("simple", {"field": "temperature", "operator": ">", "value": 80}))
    _check_common(r)
    assert isinstance(r.pattern, EventNode)
    assert r.pattern.where == Cmp(field="temperature", op=">", value=80)


def test_sliding_p95():
    logic = {
        "field": "latency_ms", "window_seconds": 120,
        "aggregator": "p95", "operator": ">", "value": 500,
    }  # fmt: skip
    r = compile_v1(_rule("sliding", logic), key_field="host")
    assert r.partition_by == ["host"]
    p = r.pattern
    assert isinstance(p, WindowNode)
    assert (p.window.type, p.window.size_ms) == ("sliding", 120000)
    assert (p.field, p.agg, p.op, p.value) == ("latency_ms", "p95", ">", 500)


def test_tumbling():
    logic = {"field": "t", "window_seconds": 10, "aggregator": "avg", "operator": ">", "value": 1}
    p = compile_v1(_rule("tumbling", logic)).pattern
    assert isinstance(p, WindowNode) and p.window.type == "tumbling"
    assert p.window.size_ms == 10000


def test_session_count():
    logic = {
        "field": "error_code", "session_gap_seconds": 30,
        "aggregator": "count", "operator": ">", "value": 5,
    }  # fmt: skip
    p = compile_v1(_rule("session", logic)).pattern
    assert isinstance(p, WindowNode)
    assert (p.window.type, p.window.gap_ms) == ("session", 30000)
    assert p.agg == "count" and p.value == 5


def test_sequence():
    steps = [
        {"field": "action", "operator": "==", "value": v}
        for v in ("page_view", "add_to_cart", "checkout")
    ]
    r = compile_v1(_rule("sequence", {"within_seconds": 300, "steps": steps}))
    p = r.pattern
    assert isinstance(p, SequenceNode)
    assert p.within_ms == 300000
    assert [s.contiguity for s in p.steps] == ["relaxed"] * 3
    assert p.steps[2].event.where == Cmp(field="action", op="==", value="checkout")


def test_combined_logic_maps_to_and_or_not():
    logic = {
        "type": "AND",
        "conditions": [
            {"field": "a", "operator": ">", "value": 1},
            {
                "type": "OR",
                "conditions": [
                    {"field": "b", "operator": "<", "value": 2},
                    {"type": "NOT", "conditions": [{"field": "c", "operator": "==", "value": 3}]},
                ],
            },
        ],
    }
    p = compile_v1(_rule("simple", logic)).pattern
    assert isinstance(p, EventNode)
    w = p.where
    assert isinstance(w, And)
    assert isinstance(w.items[1], Or)
    assert isinstance(w.items[1].items[1], Not)
    assert w.items[1].items[1].item == Cmp(field="c", op="==", value=3)


def test_join_unsupported():
    logic = {"target_event_type": "payment", "join_key_field": "order_id", "within_ms": 1}
    with pytest.raises(UnsupportedV1Rule, match="join: not supported in v2"):
        compile_v1(_rule("join", logic))


@pytest.mark.parametrize(
    "wt,logic",
    [
        ("simple", {"type": "AND", "conditions": []}),
        ("simple", {"operator": ">", "value": 1}),
        ("simple", {"field": "a", "operator": "~~", "value": 1}),
        ("simple", {"field": "a", "operator": "exists", "value": None}),  # v2-only operator
        ("simple", {"type": "NOT", "conditions": [{"field": "a", "operator": "exists"}]}),
        (
            "sliding",
            {"field": "a", "window_seconds": 5, "aggregator": "last", "operator": ">", "value": 1},
        ),
        (
            "session",
            {
                "field": "a",
                "session_gap_seconds": 5,
                "aggregator": "avg",
                "operator": "exists",
                "value": 1,
            },
        ),
        ("bogus", {}),
    ],
)
def test_invalid_v1_shapes_raise(wt, logic):
    with pytest.raises(UnsupportedV1Rule):
        compile_v1(_rule(wt, logic))


def test_all_rules_in_persistence_db_compile():
    path = Path(__file__).resolve().parents[3] / "persistence" / "patterns_db.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    rules = list(data.values()) if isinstance(data, dict) else data
    assert rules
    for rule in rules:
        if rule["window_type"] == "join":
            continue
        assert compile_v1(rule).id == rule["id"]


@pytest.mark.parametrize("value", [[5, 1], "1,5", [1, None], ["2024-01-01", "2024-12-31"]])
def test_between_that_never_holds_is_unsupported(value):
    leaf = {"field": "x", "operator": "between", "value": value}
    with pytest.raises(UnsupportedV1Rule, match="between"):
        compile_v1(_rule("simple", leaf))

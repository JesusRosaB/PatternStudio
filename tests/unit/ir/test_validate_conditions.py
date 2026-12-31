"""Conditions that can never, or always, hold are refused when the rule is validated."""

from __future__ import annotations

from typing import Any

import pytest

from patternstudio.ir.models import Rule


def _cmp(op: str, value: Any = None, field: str = "x") -> dict[str, Any]:
    return {"kind": "cmp", "field": field, "op": op, "value": value}


def _parse(pattern: dict[str, Any]) -> Rule:
    return Rule.model_validate({"id": "r", "name": "r", "pattern": pattern})


def _event(where: dict[str, Any]) -> dict[str, Any]:
    return {"kind": "event", "where": where}


def _window(op: str, value: Any) -> dict[str, Any]:
    window = {"type": "tumbling", "size_ms": 1000}
    return {
        "kind": "window",
        "window": window,
        "field": "x",
        "agg": "avg",
        "op": op,
        "value": value,
    }


BAD: list[tuple[str, Any, str]] = [
    ("between", 5, "two numbers"),
    ("between", [1], "two numbers"),
    ("between", [1, "x"], "two numbers"),
    ("between", [5, 1], "low bound"),
    ("between", None, "two numbers"),
]


@pytest.mark.parametrize("op,value,message", BAD)
def test_unusable_comparison_values_are_refused(op: str, value: Any, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        _parse(_event(_cmp(op, value)))
    with pytest.raises(ValueError, match=message):
        _parse(_event({"kind": "not", "item": _cmp(op, value)}))
    with pytest.raises(ValueError, match=message):
        _parse(_window(op, value))


@pytest.mark.parametrize(
    "op,value",
    [
        ("between", [1, 5]),
        ("between", ["1", "5"]),
        ("between", [2, 2]),
        (">", "80"),
        ("==", "hot"),
        ("==", False),
        ("in", ["a"]),
        ("exists", None),
    ],
)
def test_usable_comparison_values_are_accepted(op: str, value: Any) -> None:
    _parse(_event(_cmp(op, value)))


@pytest.mark.parametrize("kind", ["and", "or"])
def test_an_empty_group_is_refused(kind: str) -> None:
    with pytest.raises(ValueError, match="at least one condition"):
        _parse(_event({"kind": kind, "items": []}))


def _sequence(second: dict[str, Any]) -> dict[str, Any]:
    first = {"event": {"kind": "event", "alias": "a"}}
    return {"kind": "sequence", "within_ms": 1000, "steps": [first, second]}


def test_a_ref_must_name_a_field() -> None:
    _parse(_sequence({"event": _event(_cmp(">", {"ref": "a.x"}))}))
    _parse(_sequence({"event": _event(_cmp("between", {"ref": "a.x"}))}))  # a list at run time
    for ref in ("a", "a."):
        with pytest.raises(ValueError, match="alias.field"):
            _parse(_sequence({"event": _event(_cmp(">", {"ref": ref}))}))


def test_a_window_cannot_be_compared_with_a_ref() -> None:
    with pytest.raises(ValueError, match="window 'value'"):
        _parse(_window(">", {"ref": "a.x"}))


def test_an_absent_step_takes_no_quantifier() -> None:
    for same_as_none in ({}, {"min": 1, "max": 1}):
        _parse(_sequence({"event": {"kind": "event"}, "mode": "not", "quantifier": same_as_none}))
    step = {"event": {"kind": "event"}, "mode": "not", "quantifier": {"min": 3, "max": None}}
    with pytest.raises(ValueError, match="'not' step may not have a quantifier"):
        _parse(_sequence(step))


def test_a_filled_output_is_refused_because_nothing_uses_it() -> None:
    body = {"id": "r", "name": "r", "pattern": {"kind": "event"}}
    for empty in (None, {}):
        assert not Rule.model_validate({**body, "output": empty}).output
    with pytest.raises(ValueError, match="'output' is reserved and not supported yet"):
        Rule.model_validate({**body, "output": {"text": "too hot"}})

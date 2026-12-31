from typing import Any

import pytest

from patternstudio.engine.predicates import compare, compile_predicate, evaluate
from patternstudio.ir.models import And, Cmp, Not, Or, Ref


@pytest.mark.parametrize(
    ("value", "op", "target", "expected"),
    [
        (81, ">", 80, True),
        (80, ">", 80, False),
        ("81", ">", 80, False),  # text is not a number (R9)
        (True, ">", 0, False),  # nor is a boolean
        (5, "<", 6, True),
        (6, "<=", 6, True),
        (6, ">=", 7, False),
        (0.1 + 0.2, "==", 0.3, True),
        (1, "!=", 1.0, False),
        (1, "!=", 2, True),
        ("1234567890123456789", "==", "1234567890123456790", False),
        ("1234567890123456789", "!=", "1234567890123456790", True),
        (1234567890123456789, "==", 1234567890123456790, False),
        (1234567890123456789, "==", 1234567890123456789, True),
        (10**400, "==", 10**400, True),
        (10**400, "!=", 1, True),
        ("1e5", "==", "100000", False),
        ("1_00000", "!=", "100000", True),
        ("100.0", "==", "100", False),
        ("nan", "==", "nan", True),
        ("inf", "!=", "inf", False),
        (True, "==", 1, False),  # different types are never equal (R9)
        (True, "!=", 1, True),
        ("100.0", "==", 100, False),
        (100, "==", "100", False),
        (100, "!=", "100", True),
        (None, "==", None, True),
        (True, "==", "true", False),
        (1234567890123456789, "in", [1234567890123456790], False),
        ("1e5", "in", ["100000"], False),
        ("abc", "==", "abc", True),
        ("abc", "!=", "abc", False),
        ("abc", ">", 1, False),
        (3, "between", [1, 5], True),
        (6, "between", [1, 5], False),
        (3, "between", ["1", "5"], False),
        (3, "between", ["1", "x"], False),
        (3, "between", [1], False),
        (3, "between", 3, False),
        ("b", "in", ["a", "b"], True),
        (1, "in", ["1", "2"], False),
        (1, "in", [1.0, 2], True),
        ("c", "in", ["a", "b"], False),
        ("ell", "in", "hello", True),
        ("abc123", "regex", r"\d+", True),
        ("abc", "regex", r"^\d+$", False),
        ("abc", "regex", "(", False),
        ("hello", "contains", "ell", True),
        ("hello", "starts_with", "he", True),
        ("hello", "ends_with", "lo", True),
        ("hello", "ends_with", "he", False),
        (1, "exists", None, True),
        (None, "exists", None, False),
        (1, "bogus", 1, False),
    ],
)
def test_compare(value: Any, op: str, target: Any, expected: bool) -> None:
    assert compare(value, op, target) is expected
    if op not in ("exists", "bogus") and target != "(" and value is not None:
        event = {"t": value}
        assert compile_predicate(Cmp(field="t", op=op, value=target))(event, None) is expected


@pytest.mark.parametrize("event", [{}, {"t": None}, {"t": "abc"}])
def test_missing_none_or_nonnumeric_is_false(event: dict[str, Any]) -> None:
    assert evaluate(Cmp(field="t", op=">", value=5), event) is False


@pytest.mark.parametrize("make", [int, str])
def test_a_join_compares_long_ids_exactly(make: Any) -> None:
    same_id = Cmp(field="id", op="==", value=Ref(ref="a.id"))
    first = {"a": [{"id": make(1234567890123456789)}]}
    for run in (evaluate, lambda p, e, b: compile_predicate(p)(e, b)):
        assert run(same_id, {"id": make(1234567890123456789)}, first) is True
        assert run(same_id, {"id": make(1234567890123456790)}, first) is False


def test_exists_requires_presence() -> None:
    p = Cmp(field="t", op="exists")
    assert evaluate(p, {"t": 1}) is True
    assert evaluate(p, {"t": None}) is False
    assert evaluate(p, {}) is False


def test_none_predicate_true() -> None:
    assert evaluate(None, {}) is True


def test_ref_to_previous_alias() -> None:
    p = Cmp(field="temp", op=">", value=Ref(ref="a.temp"))
    bindings = {"a": [{"temp": 10}, {"temp": 20}]}
    assert evaluate(p, {"temp": 25}, bindings) is True
    assert evaluate(p, {"temp": 15}, bindings) is False  # uses last bound event (20)
    assert evaluate(p, {"temp": 25}, {}) is False
    assert evaluate(p, {"temp": 25}, {"a": []}) is False
    assert evaluate(p, {"temp": 25}, {"a": [{"x": 1}]}) is False


def test_dotted_field_resolves_against_bindings() -> None:
    p = Cmp(field="a.temp", op=">", value=5)
    assert evaluate(p, {}, {"a": [{"temp": 9}]}) is True
    assert evaluate(p, {}, {"a": [{"temp": 1}]}) is False


def test_dotted_field_literal_when_alias_unbound() -> None:
    p = Cmp(field="a.temp", op=">", value=5)
    assert evaluate(p, {"a.temp": 9}, {"b": [{"temp": 1}]}) is True
    assert evaluate(p, {"a.temp": 9}) is True


def test_and_or_not() -> None:
    t = Cmp(field="x", op=">", value=1)
    f = Cmp(field="x", op="<", value=1)
    ev = {"x": 5}
    assert evaluate(And(items=[t, t]), ev) is True
    assert evaluate(And(items=[t, f]), ev) is False
    assert evaluate(Or(items=[f, t]), ev) is True
    assert evaluate(Or(items=[f, f]), ev) is False
    assert evaluate(Not(item=f), ev) is True
    assert evaluate(Not(item=t), ev) is False

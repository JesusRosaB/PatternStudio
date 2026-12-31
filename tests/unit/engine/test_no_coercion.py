"""R9: comparisons never convert types (3.0).

Numeric operators match only JSON numbers (a boolean is not one), equality never crosses types,
text operators read only texts and ``in`` with a list finds a member of the same type.
"""

from __future__ import annotations

from typing import Any, get_args

import pytest
from hypothesis import assume, given, settings
from hypothesis import strategies as st

from patternstudio.engine.predicates import _compile_test, compare
from patternstudio.ir.models import Op
from patternstudio.ir.validate import RuleValidationError

OPS = [op for op in get_args(Op) if op != "exists"]

KINDS: dict[str, Any] = {
    "int": 75,
    "float": 75.0,
    "true": True,
    "false": False,
    "text_num": "75",
    "text": "abc",
    "null": None,
    "list": [75],
    "obj": {"a": 75},
}

TARGETS = {">": 50, ">=": 50, "<": 50, "<=": 50, "between": [50, 100]}
HOLDS = {">": True, ">=": True, "<": False, "<=": False, "between": True}


def matches(op: str, value: Any) -> bool:
    """``value op target`` for the target of ``op``, interpreted and compiled alike."""
    got = compare(value, op, TARGETS[op])
    assert _compile_test(op, TARGETS[op])(value) is got
    return got


def holds(op: str) -> bool:
    """Whether ``75 op target`` holds."""
    return HOLDS[op]


def evaluate(op: str, value: Any, target: Any) -> bool:
    return compare(value, op, target)


def compiled(op: str, target: Any) -> Any:
    return _compile_test(op, target)


@pytest.mark.parametrize("op", [">", ">=", "<", "<=", "between"])
@pytest.mark.parametrize("kind", KINDS)
def test_numeric_ops_match_only_json_numbers(op: str, kind: str) -> None:
    assert matches(op, KINDS[kind]) is (kind in ("int", "float") and holds(op))


@pytest.mark.parametrize(
    ("a", "b", "eq"),
    [(True, 1, False), ("75", 75, False), (1, 1.0, True), (False, 0, False), (None, None, True)],
)
def test_equality_never_crosses_types(a: Any, b: Any, eq: bool) -> None:
    assert (evaluate("==", a, b), evaluate("!=", a, b)) == (eq, not eq)
    assert (compiled("==", b)(a), compiled("!=", b)(a)) == (eq, not eq)


def _type(x: Any) -> str:
    if x is None:
        return "null"
    if isinstance(x, bool):
        return "boolean"
    if isinstance(x, (int, float)):
        return "number"
    if isinstance(x, str):
        return "string"
    return "array" if isinstance(x, list) else "object"


# one value of each JSON type, and a target for each operator in each type
SAMPLES: list[Any] = [None, True, 75, 75.0, "75", "abc", [75], {"a": 75}]
TARGETS_OF: dict[str, list[Any]] = {
    op: [None, True, 50, 75, "7", "75", "b", [50, 100], ["75", 75], {"a": 75}] for op in OPS
}


@pytest.mark.parametrize("op", OPS)
@pytest.mark.parametrize("value", SAMPLES, ids=repr)
def test_every_operator_and_json_type_pair(op: str, value: Any) -> None:
    """An operator holds only for the types it compares; ``!=`` holds for any other pair."""
    for target in TARGETS_OF[op]:
        got = evaluate(op, value, target)
        assert compiled(op, target)(value) is got, target
        vt, tt = _type(value), _type(target)
        if op in (">", ">=", "<", "<="):
            ok = vt == tt == "number"
        elif op == "between":
            ok = vt == "number" and tt == "array" and all(_type(b) == "number" for b in target)
        elif op in ("==", "!="):
            ok = vt == tt
        elif op == "in" and tt == "array":
            ok = any(_type(m) == vt for m in target)
        else:  # text operators, ``in`` with a text
            ok = vt == tt == "string"
        if op == "!=":
            assert got is (not ok or value != target), target
        elif not ok:
            assert got is False, target


@pytest.mark.parametrize(
    ("value", "op", "target", "expected"),
    [
        ("75", "in", [75], False),
        (75, "in", ["75"], False),
        (75, "in", [75.0], True),
        (True, "in", [1], False),
        (1, "in", [True], False),
        ("b", "in", ["a", "b"], True),
        ("ell", "in", "hello", True),
        (75, "in", "1750", False),
        (175, "contains", "7", False),
        ("175", "contains", "7", True),
        ("175", "contains", 7, False),
        (75, "starts_with", "7", False),
        (75, "ends_with", "5", False),
        (75, "regex", "^7", False),
        ("75", "regex", "^7", True),
        ("5.0", "regex", 5.0, False),
        ([1, True], "==", [1, 1], False),
        ([1, 2.0], "==", [1.0, 2], True),
        ({"a": "1"}, "==", {"a": 1}, False),
        ({"a": 1}, "==", {"a": 1.0}, True),
        ({"a": 1}, "==", {"b": 1}, False),
    ],
)
def test_text_membership_and_containers(value: Any, op: str, target: Any, expected: bool) -> None:
    assert evaluate(op, value, target) is expected
    assert compiled(op, target)(value) is expected


json_values = st.recursive(
    st.none()
    | st.booleans()
    | st.integers(-(10**6), 10**6)
    | st.sampled_from([10**400, 2**53 + 1])
    | st.floats(allow_nan=False, allow_infinity=False)
    | st.sampled_from(["", "75", "7", "abc", "a|b", "^a", "true", "null"])
    | st.text(max_size=4),
    lambda inner: (
        st.lists(inner, max_size=3) | st.dictionaries(st.text(max_size=2), inner, max_size=2)
    ),
    max_leaves=6,
)


@settings(max_examples=1500, deadline=None)
@given(op=st.sampled_from(OPS), value=json_values, target=json_values)
def test_compiled_equals_interpreted(op: str, value: Any, target: Any) -> None:
    try:
        test = compiled(op, target)
    except RuleValidationError:  # an invalid regex is refused when compiled
        assume(False)
    assert test(value) == evaluate(op, value, target)

"""Differential tests: ``compile_predicate(p)(e, b)`` must equal ``evaluate(p, e, b)``."""

from __future__ import annotations

import math
from typing import Any, get_args

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from patternstudio.engine.predicates import compile_predicate, evaluate
from patternstudio.ir.models import And, Cmp, Not, Op, Or, Predicate, Ref

OPS: list[str] = list(get_args(Op))
FIELDS = ["t", "x", "a.t", "b.t", "a.missing", "nodot."]
REFS = ["a.t", "b.t", "a.missing", "nodot", "c.t"]
HUGE = 10**400  # float() overflows
GIANT = 10**5000  # str() raises ValueError (int max str digits)


def _giant() -> int:
    return GIANT


scalars = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(min_value=-(10**6), max_value=10**6),
    st.sampled_from([HUGE, -HUGE, 0, 1, -1]),
    st.builds(_giant),  # not sampled_from: Hypothesis would repr() it eagerly
    st.floats(allow_nan=True, allow_infinity=True),
    st.sampled_from(["", "abc", "1", "1.0", " 2.5 ", "nan", "inf", "-inf", "1e400", "a.b", "1,2"]),
    st.text(max_size=5),
)
values = st.one_of(
    scalars,
    st.lists(scalars, max_size=3),
    st.dictionaries(st.sampled_from(["k", "t"]), scalars, max_size=2),
)
targets = st.one_of(
    values,
    st.sampled_from(["(", "[a-", r"\d+", "^a", "b$", ".*", "a|b"]),
    st.lists(st.one_of(st.integers(-5, 5), st.floats(), st.sampled_from(["1", "a"])), max_size=3),
    st.builds(Ref, ref=st.sampled_from(REFS)),
)

cmps = st.builds(
    Cmp,
    field=st.sampled_from(FIELDS),
    op=st.sampled_from(OPS),
    value=targets,
)


def _extend(children: st.SearchStrategy[Predicate]) -> st.SearchStrategy[Predicate]:
    return st.one_of(
        st.builds(And, items=st.lists(children, max_size=3)),
        st.builds(Or, items=st.lists(children, max_size=3)),
        st.builds(Not, item=children),
    )


predicates: st.SearchStrategy[Predicate] = st.recursive(cmps, _extend, max_leaves=8)

events = st.dictionaries(st.sampled_from(["t", "x", "a.t", "b.t", "nodot."]), values, max_size=4)
bound_events = st.lists(st.dictionaries(st.sampled_from(["t", "missing"]), values, max_size=2))
bindings = st.one_of(
    st.none(),
    st.dictionaries(st.sampled_from(["a", "b", "c", "nodot"]), bound_events, max_size=3),
)


@settings(max_examples=1500, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(pred=st.one_of(st.none(), predicates), event=events, binds=bindings)
def test_compiled_equals_evaluate_hypothesis(
    pred: Predicate | None, event: dict[str, Any], binds: dict[str, list[dict[str, Any]]] | None
) -> None:
    expected = evaluate(pred, event, binds)
    got = compile_predicate(pred)(event, binds)
    assert got is expected


EDGE_EVENTS: list[dict[str, Any]] = [
    {},
    {"t": None},
    {"t": "abc"},
    {"t": float("nan")},
    {"t": math.inf},
    {"t": True},
    {"t": HUGE},
    {"t": GIANT},
    {"t": "5"},
    {"t": [1, 2]},
    {"t": {"k": 1}},
]
EDGE_PREDS: list[Cmp] = [
    Cmp(field="t", op=op, value=v)
    for op in OPS
    for v in [5, "5", "abc", None, True, float("nan"), HUGE, GIANT, [1, 10], ["5", "abc"], "("]
]


@pytest.mark.parametrize("event", EDGE_EVENTS)
def test_compiled_equals_evaluate_edge_cases(event: dict[str, Any]) -> None:
    for pred in EDGE_PREDS:
        for binds in (None, {}, {"a": []}, {"a": [{"t": 7}]}):
            assert compile_predicate(pred)(event, binds) is evaluate(pred, event, binds), pred


def test_invalid_regex_is_false() -> None:
    pred = Cmp(field="t", op="regex", value="(")
    assert compile_predicate(pred)({"t": "("}, None) is False


def test_ref_with_and_without_bindings() -> None:
    pred = Cmp(field="t", op=">", value=Ref(ref="a.t"))
    compiled = compile_predicate(pred)
    assert compiled({"t": 25}, {"a": [{"t": 10}, {"t": 20}]}) is True
    assert compiled({"t": 15}, {"a": [{"t": 10}, {"t": 20}]}) is False
    assert compiled({"t": 25}, None) is False
    assert compiled({"t": 25}, {"a": []}) is False


def test_none_predicate_compiles_to_true() -> None:
    assert compile_predicate(None)({}, None) is True

"""Differential tests: ``compile_predicate(p)(e, b)`` must equal ``evaluate(p, e, b)``."""

from __future__ import annotations

import math
from typing import Any, get_args

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from pydantic import ValidationError

from patternstudio.engine import Engine
from patternstudio.engine.predicates import compile_predicate, evaluate
from patternstudio.ir.models import And, Cmp, Not, Op, Or, Predicate, Ref, Rule
from patternstudio.ir.validate import RuleValidationError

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


def _compiles(pred: Cmp) -> bool:
    """False for an invalid regex, which ``compile_predicate`` refuses (tested below)."""
    try:
        compile_predicate(pred)
    except RuleValidationError:
        return False
    return True


cmps = st.builds(
    Cmp,
    field=st.sampled_from(FIELDS),
    op=st.sampled_from(OPS),
    value=targets,
).filter(_compiles)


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
    if (op, v) != ("regex", "(")
]


@pytest.mark.parametrize("event", EDGE_EVENTS)
def test_compiled_equals_evaluate_edge_cases(event: dict[str, Any]) -> None:
    for pred in EDGE_PREDS:
        for binds in (None, {}, {"a": []}, {"a": [{"t": 7}]}):
            assert compile_predicate(pred)(event, binds) is evaluate(pred, event, binds), pred


NUMBERS: list[Any] = [0, 1, -1, 5, 5.0, 5 + 1e-10, 5 + 1e-8, 0.1 + 0.2, 0.3, HUGE, -HUGE,
                      float(10**300), math.inf, -math.inf, float("nan"), True, False, "5"]  # fmt: skip


@pytest.mark.parametrize("op", ["==", "!="])
@pytest.mark.parametrize("target", [t for t in NUMBERS if not isinstance(t, bool | str)])
def test_the_equality_of_numbers_is_that_of_json(op: str, target: Any) -> None:
    """The quick path for ``int`` and ``float`` (design 13 of 3.0: throughput) keeps the rule:
    exact between two integers, else within 1e-9 as ``float``; a boolean is no number; an integer
    beyond ``float`` equals no float."""
    test = compile_predicate(Cmp(field="t", op=op, value=target))
    for value in NUMBERS:
        number = isinstance(value, int | float) and not isinstance(value, bool)
        if not number:
            same = False
        elif isinstance(value, int) and isinstance(target, int):
            same = value == target
        else:
            try:
                same = abs(float(value) - float(target)) < 1e-9
            except OverflowError:
                same = False
        assert test({"t": value}, None) is (same if op == "==" else not same), (value, target)


@pytest.mark.parametrize("pattern", ["(", "a{1001}", "(" * 5000, 5.0])
def test_an_invalid_regex_does_not_compile(pattern: Any) -> None:
    """As a false condition it would hold for every event under ``not``."""
    pred = Cmp(field="t", op="regex", value=pattern)
    if pattern == 5.0:  # not a text: never matches, not even "5.0" (R9)
        assert compile_predicate(pred)({"t": "5.0"}, None) is False
        return
    for p in (pred, Not(item=pred)):
        with pytest.raises(RuleValidationError, match="invalid regex"):
            compile_predicate(p)


@pytest.mark.parametrize("where", ["event", "step", "until", "window", "nested"])
def test_the_engine_refuses_a_rule_with_an_invalid_regex(
    where: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Validation refuses it first (``regex_unsupported``); the engine does too without it."""
    bad = {"kind": "not", "item": {"kind": "cmp", "field": "t", "op": "regex", "value": "("}}
    event: dict[str, Any] = {"kind": "event"}
    window = {
        "kind": "window",
        "window": {"type": "tumbling", "size_ms": 1000},
        "field": "v",
        "agg": "avg",
        "op": ">",
        "value": 1,
    }
    pattern = {
        "event": event | {"where": bad},
        "step": {"kind": "sequence", "steps": [{"event": event | {"where": bad}}]},
        "until": {
            "kind": "sequence",
            "steps": [{"event": event, "quantifier": {"min": 1, "max": None, "until": bad}}],
        },
        "window": window | {"where": bad},
        "nested": {"kind": "any_of", "items": [event, event | {"where": bad}]},
    }[where]
    document = {"id": "r", "name": "r", "pattern": pattern}
    with pytest.raises(ValidationError, match="invalid regex"):
        Rule.model_validate(document)
    monkeypatch.setattr("patternstudio.ir.validate.REGEX_CHECK", lambda pattern: None)
    rule = Rule.model_validate(document)
    monkeypatch.undo()
    engine = Engine()
    with pytest.raises(RuleValidationError, match="invalid regex") as info:
        engine.add_rule(rule)
    assert info.value.code == "regex_unsupported"
    assert engine.on_event({"t": "x"}, 1) == []


def test_ref_with_and_without_bindings() -> None:
    pred = Cmp(field="t", op=">", value=Ref(ref="a.t"))
    compiled = compile_predicate(pred)
    assert compiled({"t": 25}, {"a": [{"t": 10}, {"t": 20}]}) is True
    assert compiled({"t": 15}, {"a": [{"t": 10}, {"t": 20}]}) is False
    assert compiled({"t": 25}, None) is False
    assert compiled({"t": 25}, {"a": []}) is False


def test_none_predicate_compiles_to_true() -> None:
    assert compile_predicate(None)({}, None) is True

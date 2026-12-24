from __future__ import annotations

from typing import Any

import pytest

from patternstudio.api.safety import check_regex_safety
from patternstudio.ir.models import Rule


def _cmp(pattern: Any) -> dict[str, Any]:
    return {"kind": "cmp", "field": "msg", "op": "regex", "value": pattern}


def _rule(pattern_node: dict[str, Any]) -> Rule:
    return Rule.model_validate({"id": "r1", "name": "r1", "pattern": pattern_node})


def _event(pred: dict[str, Any]) -> Rule:
    return _rule({"kind": "event", "where": pred})


BAD = [r"(a+)+$", r"(a|aa)+", r"(.*)*", r"(a*)*b", r"^(([a-z])+.)+[A-Z]([a-z])+$"]
GOOD = [r"^[a-z]+$", r"foo|bar", r"\d{3}-\d{4}", r"^abc.*def$"]


@pytest.mark.parametrize("pattern", BAD)
def test_rejects_catastrophic_patterns(pattern: str) -> None:
    problems = check_regex_safety(_event(_cmp(pattern)))
    assert len(problems) == 1
    assert problems[0].startswith("pattern.where: ")
    assert pattern not in problems[0]  # the pattern itself is never echoed


@pytest.mark.parametrize("pattern", GOOD)
def test_allows_plain_patterns(pattern: str) -> None:
    assert check_regex_safety(_event(_cmp(pattern))) == []


@pytest.mark.parametrize(
    "pattern",
    [r"(?:a+)*", r"(a{2,})+", r"(a+){2,}", r"(\w+\s?)+$", r"((a))+x(b*)*"],
)
def test_more_nested_quantifier_shapes_rejected(pattern: str) -> None:
    assert check_regex_safety(_event(_cmp(pattern)))


def test_invalid_regex_and_length_rejected() -> None:
    assert check_regex_safety(_event(_cmp("(unclosed")))
    assert check_regex_safety(_event(_cmp("a" * 201)))
    assert check_regex_safety(_event(_cmp("a" * 200))) == []


def test_backreference_with_quantifier_rejected() -> None:
    assert check_regex_safety(_event(_cmp(r"(a)\1+")))
    assert check_regex_safety(_event(_cmp(r"(?P<x>a)(?P=x)*")))
    assert check_regex_safety(_event(_cmp(r"(a)\1"))) == []


def test_escapes_and_classes_do_not_confuse_the_scan() -> None:
    assert check_regex_safety(_event(_cmp(r"\(a+\)+"))) == []
    assert check_regex_safety(_event(_cmp(r"[(a+)+]x"))) == []
    assert check_regex_safety(_event(_cmp(r"[]a+)]+"))) == []


def test_non_regex_ops_ignored_but_regex_needs_literal_string() -> None:
    pred = {"kind": "cmp", "field": "f", "op": "contains", "value": "(a+)+"}
    assert check_regex_safety(_event(pred)) == []
    for value in (5, None, ["x](a+)+$["], {"x": 1}):
        assert check_regex_safety(_event(_cmp(value))), value


def test_regex_ref_value_rejected_in_sequence_and_window() -> None:
    seq = {
        "kind": "sequence",
        "steps": [
            {"event": {"kind": "event", "alias": "a"}},
            {"event": {"kind": "event", "where": _cmp({"ref": "a.f"})}},
        ],
    }
    assert check_regex_safety(_rule(seq))
    win = {
        "kind": "window",
        "window": {"type": "tumbling", "size_ms": 1000},
        "field": "v",
        "agg": "avg",
        "op": "regex",
        "value": 5,
    }
    assert check_regex_safety(_rule(win))


BYPASSES = [
    r"(a+){20}$",
    r"(a|aa){30}$",
    r"(?x)(a+) +$",
    r"(a+)(?#c)+$",
    r"(aa?)+$",
    r"(a?a?)+$",
    "a*" * 12 + "b",
    r"(?i)(a+)+$",
    r"(a+)++$",
    r"(?=(a+)+$)",
    r"(\w+\s?)*$",
    r"(?!(a+)+$)",
    r"(a*)*",
    r"(?:a|b|ab){5}x",
    r"(a|aa)" * 33 + "$",
    r"(?:(?:(?:(?:){9999}){9999}){9999}){9999}",
    r"(?:(?:(?:a{0}){9999}){9999}){9999}",
    r"(?=a){5}",
    r"(?:){9999}",
    r"(?:a{0}){3}",
    r"(?:a{40}){40}",
    r"(a|aa)(b|bb)(c|cc)(d|dd)",
    r"(x)(?(1)a|b)(?(1)c|d)(?(1)e|f)(?(1)g|h)",
]


@pytest.mark.parametrize("pattern", BYPASSES)
def test_review_bypass_table_rejected(pattern: str) -> None:
    assert check_regex_safety(_event(_cmp(pattern))), pattern


def test_variable_repeat_budget_is_three() -> None:
    assert check_regex_safety(_event(_cmp("a*b*c*d"))) == []
    assert check_regex_safety(_event(_cmp("a*b*c*d*")))


def test_nested_in_and_or_not() -> None:
    bad = _cmp(r"(a+)+$")
    ok = {"kind": "cmp", "field": "x", "op": ">", "value": 1}
    for wrapper in (
        {"kind": "and", "items": [ok, bad]},
        {"kind": "or", "items": [bad, ok]},
        {"kind": "not", "item": bad},
        {"kind": "and", "items": [ok, {"kind": "not", "item": {"kind": "or", "items": [bad]}}]},
    ):
        assert check_regex_safety(_event(wrapper)), wrapper


def test_sequence_steps_until_window_where_and_composites() -> None:
    bad = _cmp(r"(a|aa)+")
    ev = {"kind": "event", "where": bad}
    seq = {"kind": "sequence", "steps": [{"event": ev}], "within_ms": 10}
    assert check_regex_safety(_rule(seq))
    until = {
        "kind": "sequence",
        "steps": [
            {"event": {"kind": "event"}, "quantifier": {"min": 1, "max": None, "until": bad}}
        ],
    }
    assert check_regex_safety(_rule(until))
    win = {
        "kind": "window",
        "where": bad,
        "window": {"type": "tumbling", "size_ms": 1000},
        "field": "v",
        "agg": "avg",
        "op": ">",
        "value": 1,
    }
    assert check_regex_safety(_rule(win))
    assert check_regex_safety(_rule({"kind": "any_of", "items": [ev]}))
    assert check_regex_safety(_rule({"kind": "all_of", "items": [seq]}))


def test_each_bad_predicate_reported() -> None:
    rule = _event({"kind": "and", "items": [_cmp(r"(a+)+"), _cmp(r"(b*)*")]})
    assert len(check_regex_safety(rule)) == 2

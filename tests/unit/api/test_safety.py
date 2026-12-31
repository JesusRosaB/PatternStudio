from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from patternstudio.api.safety import MAX_REGEX_PER_RULE, check_regex_safety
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
    for value in (5, None, ["x](a+)+$["], {"x": 1}):  # refused before: R10 (invalid_literal)
        with pytest.raises(ValidationError, match="needs a text"):
            _event(_cmp(value))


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
    with pytest.raises(ValidationError, match="a window compares a number"):
        _rule(win)  # R10: refused before any regex check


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


def _window(op: str, value: Any) -> dict[str, Any]:
    return {
        "kind": "window",
        "where": _cmp("a"),
        "window": {"type": "tumbling", "size_ms": 1000},
        "field": "v",
        "agg": "last",
        "op": op,
        "value": value,
    }


TOO_MANY = f"pattern: more than {MAX_REGEX_PER_RULE} regex conditions in one rule"


def test_regex_conditions_per_rule_are_capped() -> None:
    assert MAX_REGEX_PER_RULE == 20
    at_cap = _event({"kind": "or", "items": [_cmp("a")] * 20})
    assert check_regex_safety(at_cap) == []
    # one problem however many conditions there are, bad patterns included
    over = _event({"kind": "or", "items": [_cmp("a")] * 20 + [_cmp("(a+)+")] * 40})
    assert check_regex_safety(over) == [TOO_MANY]


def test_regex_cap_counts_every_place_of_the_rule() -> None:
    nested = {"kind": "not", "item": {"kind": "and", "items": [_cmp("a")] * 18}}
    until = {
        "kind": "sequence",
        "within_ms": 1000,
        "steps": [
            {
                "event": {"kind": "event", "where": nested},
                "quantifier": {"min": 1, "max": 3, "until": _cmp("a")},
            },
            {"event": {"kind": "event"}},
        ],
    }
    window = _window(">", 1)  # one, its ``where``: the aggregate is a number (R10)
    assert check_regex_safety(_rule({"kind": "any_of", "items": [until, window]})) == []
    one_more = {"kind": "event", "where": _cmp("a")}
    items = [until, window, one_more]
    assert check_regex_safety(_rule({"kind": "any_of", "items": items})) == [TOO_MANY]


@pytest.mark.parametrize(
    "pattern",
    [
        r"(?:(?=ab)a)*c",
        r"(?:(?!b)a)+c",
        r"(?:(?<=a)a){2}",
        r"(?:(?<!b)a){0,5}",
        r"(?:((?=a)a)b)*",  # deeper inside the repeated group
        r"(?:(?:(?=a)a){3})*",
    ],
)
def test_lookaround_inside_a_repeat_is_refused(pattern: str) -> None:
    problems = check_regex_safety(_event(_cmp(pattern)))
    assert len(problems) == 1 and problems[0].endswith("lookaround inside a repeat")


@pytest.mark.parametrize("pattern", [r"^(?!test)\w+$", r"(?=a*b)a", r"a(?<=a)b", r"(?:(?=a)a)?b"])
def test_lookaround_outside_repeats_stays_allowed(pattern: str) -> None:
    assert check_regex_safety(_event(_cmp(pattern))) == []


SLOW = "regex too slow: worst case estimated at "


@pytest.mark.parametrize(
    "pattern",
    [
        "a*a*a*$b",
        "a*a*a*b",
        "a*a*a*(?:aa){30}$b",  # took 22.8 s, and used to be accepted
        "(?i)a*a*" + "(?=(?:a){80})" * 12 + "$b",
        "a*a*(a)*$b",
        ".*a.*b.*c",
        "(?m)a*^a*a*(?:aa){30}b",  # with this flag ``^`` does not limit the search
    ],
)
def test_a_pattern_over_the_time_limit_is_refused(pattern: str) -> None:
    problems = check_regex_safety(_event(_cmp(pattern)))
    assert len(problems) == 1
    assert problems[0].startswith(f"pattern.where: {SLOW}")
    assert problems[0].endswith(" s per event, limit 1 s")


@pytest.mark.parametrize(
    "pattern",
    [
        r"\d+\.\d+\.\d+",
        r"[\w.+-]+@[\w-]+\.[\w.]+",
        r"\w+\s\w+\s\w+",
        ".*error.*timeout",
        "(?i)error.*timeout.*db",
        "^.*a.*b.*c$",
        r"^(GET|POST|PUT) /api/\w+$",
        "a*+a*+a*+$b",
    ],
)
def test_ordinary_patterns_fit_many_times_in_one_rule(pattern: str) -> None:
    assert check_regex_safety(_event({"kind": "or", "items": [_cmp(pattern)] * 7})) == []


def test_the_time_limit_is_for_all_conditions_of_a_rule() -> None:
    items = [_cmp("a*a*(?:aa){10}$b")] * 20
    assert check_regex_safety(_event({"kind": "or", "items": items[:1]})) == []
    problems = check_regex_safety(_event({"kind": "or", "items": items}))
    assert len(problems) == 1
    assert problems[0].startswith("pattern: regex conditions too slow together: worst case")
    assert problems[0].endswith(" s per event, limit 1 s for one rule")
    # a pattern that is refused for itself is reported once, and not counted again
    mixed = _event({"kind": "or", "items": [_cmp("a*a*$b"), _cmp("(a+)+"), _cmp("a*a*a*$b")]})
    problems = check_regex_safety(mixed)
    assert [p.split(": ")[0] for p in problems] == [
        "pattern.where.items[1]",
        "pattern.where.items[2]",
    ]


def test_the_time_limit_follows_the_length_of_the_texts() -> None:
    rule = _event(_cmp("a*a*$b"))
    assert check_regex_safety(rule) == check_regex_safety(rule, 256) == []
    assert check_regex_safety(rule, 1024)[0].startswith(f"pattern.where: {SLOW}")
    assert check_regex_safety(_event(_cmp("a*a*a*$b")), 64) == []


def test_a_regex_on_an_earlier_step_counts_once_per_open_run() -> None:
    def seq(field: str, alias: str | None = "a", pattern: str = "a*a*$b") -> Rule:
        cmp = {"kind": "cmp", "field": field, "op": "regex", "value": pattern}
        steps = [
            {"event": {"kind": "event", "alias": alias}},
            {"event": {"kind": "event", "where": cmp}},
        ]
        return _rule({"kind": "sequence", "steps": steps})

    assert check_regex_safety(seq("msg")) == []
    assert check_regex_safety(seq("other.msg")) == []  # a field with a dot, not an alias
    for rule in (seq("a.msg"), seq("step_0.msg", None)):
        problems = check_regex_safety(rule)
        assert len(problems) == 1
        assert problems[0].startswith(f"pattern.steps[1].event.where: {SLOW}")
    assert check_regex_safety(seq("a.msg", pattern=r"^\w+@\w+\.\w+$")) == []

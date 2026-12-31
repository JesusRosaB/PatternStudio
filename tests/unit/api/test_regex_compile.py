"""Patterns that make ``re.compile`` itself fail in odd ways, or take long."""

from __future__ import annotations

import json
import re
import time
from typing import Any

import pytest

from patternstudio.api.safety import check_regex_safety
from patternstudio.ir.models import Rule

from ..timing import within
from .fakes import Fake
from .fakes import mk_ai as mk

# 59 ranges of about 65 000 characters each: 0.2 s to compile, and seconds on a busy machine
WIDE_RANGES = "".join(f"{chr(k)}-{chr(0xFFEF - k)}" for k in range(0x100, 0x100 + 59))
HUGE_LOOKBEHIND = "(?<=a{4294967294})"


def _rule(*patterns: str) -> dict[str, Any]:
    items = [{"kind": "cmp", "field": "msg", "op": "regex", "value": p} for p in patterns]
    where = {"kind": "or", "items": items}
    return {"ir_version": 3, "id": "r", "name": "r", "pattern": {"kind": "event", "where": where}}


def _check(*patterns: str) -> list[str]:
    return check_regex_safety(Rule.model_validate(_rule(*patterns)))


@pytest.mark.parametrize(
    "pattern", [HUGE_LOOKBEHIND, "(?<=[a-c]{4294967294})", "(?<!a{3000000000})"]
)
def test_a_pattern_that_breaks_the_compiler_is_refused(pattern: str) -> None:
    (problem,) = _check(pattern)
    # some Python versions compile them, and then the repeat count is too high
    assert "invalid regex" in problem or "nested repeat counts exceed" in problem


@pytest.mark.parametrize("error", [RuntimeError, OverflowError, MemoryError, RecursionError])
def test_no_error_of_the_compiler_escapes(
    monkeypatch: pytest.MonkeyPatch, error: type[Exception]
) -> None:
    def fail(pattern: str) -> None:
        raise error

    rule = Rule.model_validate(_rule("abc"))
    monkeypatch.setattr(re, "compile", fail)
    assert check_regex_safety(rule) == ["pattern.where.items[0]: invalid regex"]


def test_every_route_refuses_a_pattern_that_breaks_the_compiler() -> None:
    bad = _rule(HUGE_LOOKBEHIND)
    client, _ = mk(nl=Fake(json.dumps(bad)), ai_max_attempts=1)
    assert client.post("/v2/rules", json=_rule("abc")).status_code == 201
    for method, path, body in (
        ("POST", "/v2/rules", bad),
        ("PUT", "/v2/rules/r", bad),
        ("POST", "/v2/explain", {"rule": bad}),
        ("POST", "/v2/dry-run", {"rule": bad, "events": [{"msg": "a"}]}),
    ):
        r = client.request(method, path, json=body)
        assert (r.status_code, r.json()["error"]["code"]) == (422, "unsafe_regex"), path
    r = client.post("/v2/rules/validate", json=bad)
    assert (r.status_code, r.json()["valid"]) == (200, False)
    r = client.post("/v2/ai-generate", json={"text": "alert on a"})
    assert (r.status_code, r.json()["valid"]) == (200, False)


TOO_LARGE = "character classes too large"

# every repeat count and number of groups, because the parser's opcodes are small integers too
SIMPLE = {
    "digits": lambda n: rf"^\d{{{n}}}$",
    "open range": lambda n: f"a{{{n},}}",
    "range": lambda n: f"[ab]{{{n},{n + 27}}}",
    "lazy": lambda n: f"a{{{n},{n + 1}}}?",
    "possessive": lambda n: f"a{{{n}}}+",
    "repeated group": lambda n: f"(a){{{n}}}",
    "lookbehind": lambda n: f"(?<=a{{{n}}})b",
}


@pytest.mark.parametrize("shape", SIMPLE)
def test_simple_repeats_are_accepted_with_any_count(shape: str) -> None:
    patterns = [SIMPLE[shape](n) for n in range(301)]
    problems = {p: found for p in patterns if (found := _check(p))}
    if shape in ("repeated group", "lookbehind"):  # an empty body is refused on purpose
        problems.pop(patterns[0], None)
    assert problems == {}


@pytest.mark.parametrize(
    "group", ["(a)", "(?:a)", "()", "[ab]", "(?i:a)", "(?=a)", r"(?P<g@>a)", "(?>a)"]
)
def test_simple_patterns_are_accepted_with_any_number_of_groups(group: str) -> None:
    for n in range(1, 100):
        pattern = "".join(group.replace("@", str(k)) for k in range(n))
        if len(pattern) <= 200:
            re.compile(pattern)
            assert _check(pattern) == [], pattern


@pytest.mark.parametrize("n", [13, 14, 20, 60])
def test_references_to_any_group_are_analysed(n: int) -> None:
    for tail in (rf"\{n}", f"(?({n})a|b)"):
        assert _check("(a)" * n + tail) == [], (n, tail)


@pytest.mark.parametrize(
    "pattern",
    [
        f"[{WIDE_RANGES}]",
        f"(?i)[{WIDE_RANGES}]",
        f"a(?:b|(?=[^{WIDE_RANGES}]))?c",  # wherever the class is
        "(?i)" + "[\x01-\uffff]" * 39,
    ],
)
def test_huge_classes_are_refused_before_compiling(
    monkeypatch: pytest.MonkeyPatch, pattern: str
) -> None:
    rule = Rule.model_validate(_rule(pattern))
    compiled: list[str] = []
    monkeypatch.setattr(re, "compile", compiled.append)
    problems = check_regex_safety(rule)
    monkeypatch.undo()
    assert compiled == []
    assert len(problems) == 1
    assert problems[0].startswith(f"pattern.where.items[0]: {TOO_LARGE}")


def test_the_class_limit_is_for_all_conditions_of_a_rule() -> None:
    patterns = [f"[\x01-\uffff]{k}" for k in range(20)]
    assert _check(*patterns[:7]) == []
    problems = _check(*patterns)
    assert problems and all(TOO_LARGE in p for p in problems)


def test_a_pattern_that_does_not_compile_uses_up_the_class_limit_too() -> None:
    """The compiler does the work of the classes before it fails."""
    patterns = [f"(?i)[\x01-\uffff]{{{k + 1}}}{HUGE_LOOKBEHIND}" for k in range(20)]
    problems = _check(*patterns)
    assert len(problems) == 20
    assert [TOO_LARGE in p for p in problems] == [False] * 7 + [True] * 13


@pytest.mark.parametrize(
    "pattern",
    ["(?i)[\u4e00-\u9fff]+", "[^\x00-\x7f]", "[а-яё]+", "[\U0001f300-\U0001faff]", r"[\w.-]+"],
)
def test_ordinary_classes_fit_in_every_condition(pattern: str) -> None:
    assert _check(*[pattern] * 20) == []


def test_the_check_of_a_rule_at_the_limits_is_fast() -> None:
    patterns = ["(?i)" + "[\x01-\uffff]" * 7] + [f"{'[ab]' * 49}{chr(97 + k)}" for k in range(19)]
    rule = Rule.model_validate(_rule(*patterns))
    re.purge()
    started = time.perf_counter()
    assert check_regex_safety(rule) == []
    assert within(time.perf_counter() - started, 0.25)

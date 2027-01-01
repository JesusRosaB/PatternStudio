"""Regular expressions run on RE2 (design R29): linear time, exact refusals."""

from __future__ import annotations

import json
import sqlite3
import statistics
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from patternstudio.api.store import InvalidRule, SqliteRuleStore
from patternstudio.engine import predicates
from patternstudio.engine.predicates import (
    RegexUnsupported,
    compile_pattern,
    compile_predicate,
)
from patternstudio.ir import Rule, RuleValidationError, UpgradeError, upgrade
from patternstudio.ir.models import Cmp, Ref
from patternstudio.ir.regex import MAX_MEMORY
from patternstudio.ir.validate import MAX_REGEX_CHARS_PER_RULE, MAX_REGEX_PER_RULE
from tests.rules import threshold

CORPUS_FILE = Path(__file__).parent / "data" / "regex_corpus.json"
LIMIT_MS = 10


def _corpus() -> list[tuple[str, str]]:
    corpus = json.loads(CORPUS_FILE.read_text(encoding="utf-8"))
    texts = corpus["texts"]
    return [
        (case["pattern"], texts[t])
        for cases in corpus["sets"].values()
        for case in cases
        for t in case["texts"]
    ]


CORPUS = _corpus()


def _refusal(pattern: str) -> RuleValidationError:
    with pytest.raises(ValidationError) as info:
        Rule.model_validate(threshold("m", "regex", pattern))
    causes = [e.get("ctx", {}).get("error") for e in info.value.errors()]
    assert len(causes) == 1 and isinstance(causes[0], RuleValidationError), info.value
    return causes[0]


@pytest.mark.parametrize(
    "pattern, construct, position",
    [
        (r"(a)\1", "backreference", 3),
        (r"(?P<x>a)(?P=x)", "backreference", 8),
        (r"a(?=b)", "lookahead", 1),
        (r"a(?!b)", "lookahead", 1),
        (r"(?<=a)b", "lookbehind", 0),
        (r"(?<!a)b", "lookbehind", 0),
        (r"a*+", "possessive", 1),
        (r"[ab]{2,3}+", "possessive", 4),
        (r"\+++", "possessive", 2),
        (r"(?>a)", "atomic", 0),
        (r"[(?=]\1", "backreference", 5),  # what a class holds is no construct
        (r"\pL{1000}", "too_large", 0),
    ],
)
def test_unsupported_constructs(pattern: str, construct: str, position: int) -> None:
    with pytest.raises(RegexUnsupported) as info:
        compile_pattern(pattern)
    err = info.value
    code = _refusal(pattern).code
    assert (code, err.construct, err.position) == ("regex_unsupported", construct, position)


def test_the_refusal_names_the_construct_and_its_place() -> None:
    refusal = _refusal("a(?=b)")
    assert str(refusal) == (
        "regex in an event pattern outside a sequence is not supported: a lookahead at position 1"
    )
    assert refusal.path == "pattern.where.value"


@pytest.mark.parametrize("pattern", ["(", "a{2,1}", r"\Z", "(?x) a", "a\ud800"])
def test_a_pattern_re2_cannot_read_is_refused_with_its_reason(pattern: str) -> None:
    with pytest.raises(ValueError, match="invalid regex: ") as info:
        compile_pattern(pattern)
    assert not isinstance(info.value, RegexUnsupported)
    assert _refusal(pattern).code == "regex_unsupported"


@pytest.mark.parametrize("pattern", ["a+b", r"(?P<n>\d+)-(?<m>x)", r"(?i)é", r"\pL+", r"a{2,1000}"])
def test_every_pattern_re2_supports_is_accepted(pattern: str) -> None:
    Rule.model_validate(threshold("m", "regex", pattern))


def test_an_escaped_plus_before_a_repeat_is_no_possessive_repeat() -> None:
    assert compile_pattern(r"^\++$").search("+++")  # ``\+`` repeated, as in ``re``
    with pytest.raises(RegexUnsupported):
        compile_pattern(r"\+++")


def _median_ms(found: Callable[[dict[str, Any], Any], bool], text: str) -> float:
    event = {"m": text}
    times = []
    for i in range(7):
        # a new event each time: the engine remembers the answer for the last text it searched
        other = {"m": text + str(i)}
        found(other, None)
        started = time.perf_counter()
        found(event, None)
        times.append((time.perf_counter() - started) * 1000)
    return statistics.median(times)


def test_corpus_under_10_ms_per_event() -> None:
    taken = []
    for pattern, text in CORPUS:
        try:
            found = compile_predicate(Cmp(field="m", op="regex", value=pattern))
        except RuleValidationError:  # refused by RE2: it never runs
            continue
        taken.append((_median_ms(found, text), pattern))
    assert len(taken) >= 30
    assert max(taken)[0] < LIMIT_MS, max(taken)


def test_the_largest_pattern_on_the_longest_text_of_an_event() -> None:
    """Time grows with the size of the pattern times the length of the text (docs/api.md)."""
    found = compile_predicate(Cmp(field="m", op="regex", value=".{1000}" * 7 + "z"))
    assert _median_ms(found, "a" * 256) < LIMIT_MS


def test_a_long_text_is_linear_too() -> None:
    found = compile_predicate(Cmp(field="m", op="regex", value="(a+)+$b|(x|xx)*y|a*a*a*a*$b"))
    assert _median_ms(found, "a" * 65_536) < LIMIT_MS
    assert _median_ms(found, "x" * 65_536) < LIMIT_MS


def test_stored_2_rule_with_lookahead_is_broken(tmp_path: Path) -> None:
    document = threshold("m", "regex", "error(?!s)", id="r-look") | {"ir_version": 2}
    with pytest.raises(UpgradeError) as info:
        upgrade(document)
    assert info.value.reason == "regex_unsupported"
    assert "a lookahead at position 5" in info.value.detail

    path = tmp_path / "rules.db"
    store = SqliteRuleStore(str(path))
    store.create(Rule.model_validate(threshold("m", "regex", "error", id="r-ok")))
    store.close()
    with sqlite3.connect(path) as conn:  # as 2.1 stored it
        conn.execute(
            "INSERT INTO rules VALUES (?, ?, ?, 1, '[]', 1, 5, 6, 'deployed', NULL, 2)",
            ("r-look", "r-look", json.dumps(document)),
        )
    conn.close()
    store = SqliteRuleStore(str(path))
    try:
        broken = [(r.rule_id, r.code) for r in store.list() if isinstance(r, InvalidRule)]
    finally:
        store.close()
    assert broken == [("r-look", "regex_unsupported")]


def test_ascii_classes() -> None:
    assert not compile_pattern(r"^\d$").search("٣")  # documented difference
    assert not compile_pattern(r"^\w$").search("é")
    assert compile_pattern(r"^\pN$").search("٣")  # what to write instead
    assert compile_pattern(r"(?i)^é$").search("É")


def test_the_engine_searches_with_re2() -> None:
    found = compile_predicate(Cmp(field="m", op="regex", value=r"^\d+$"))
    assert [found({"m": v}, None) for v in ["123", "٣", "12a", 12, "\ud800"]] == [
        True,
        False,
        False,
        False,
        False,
    ]


def test_too_large_is_one_mib() -> None:
    assert MAX_MEMORY == 1 << 20
    with pytest.raises(RegexUnsupported, match="more than 1024 KiB"):
        compile_pattern(".{1000}" * 8 + "z")
    compile_pattern(".{1000}" * 7 + "z")


def _rule_of(patterns: list[str]) -> dict[str, Any]:
    items = [{"kind": "cmp", "field": "m", "op": "regex", "value": p} for p in patterns]
    return threshold("m", "==", 1) | {
        "pattern": {"kind": "event", "where": {"kind": "or", "items": items}}
    }


def _budget_refusal(patterns: list[str]) -> RuleValidationError:
    with pytest.raises(ValidationError) as info:
        Rule.model_validate(_rule_of(patterns))
    [error] = info.value.errors()
    cause = error["ctx"]["error"]
    assert isinstance(cause, RuleValidationError)
    return cause


def test_a_rule_has_at_most_64_regex_conditions() -> None:
    assert MAX_REGEX_PER_RULE == 64
    Rule.model_validate(_rule_of(["a"] * 64))
    refusal = _budget_refusal(["a"] * 65)
    assert (refusal.code, refusal.path) == ("regex_unsupported", "pattern")
    assert str(refusal) == "a rule may have at most 64 regex conditions, this one has 65"


def test_the_regexes_of_a_rule_have_at_most_16000_characters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert MAX_REGEX_CHARS_PER_RULE == 16_000
    Rule.model_validate(_rule_of(["a" * 250] * 64))  # 16 000
    compiled: list[str] = []
    monkeypatch.setattr("patternstudio.ir.validate.REGEX_CHECK", compiled.append)
    refusal = _budget_refusal(["a" * 250] * 63 + ["a" * 251])
    assert compiled == []  # refused before any pattern is compiled
    assert refusal.code == "regex_unsupported"
    assert str(refusal) == (
        "the regexes of a rule may have at most 16000 characters together, these have 16001"
    )


def test_a_window_regex_counts_in_the_budget() -> None:
    doc = _rule_of(["a"] * 64)
    doc["pattern"] = {
        "kind": "all_of",
        "items": [
            doc["pattern"],
            {
                "kind": "window",
                "window": {"type": "tumbling", "size_ms": 1000},
                "field": "v",
                "agg": "count",
                "op": ">",
                "value": 1,
                "where": {"kind": "cmp", "field": "m", "op": "regex", "value": "b"},
            },
        ],
    }
    with pytest.raises(ValidationError, match="at most 64 regex conditions"):
        Rule.model_validate(doc)


@pytest.mark.parametrize(
    "pattern", ["a{,3}", "^a{,3}$", "^(ab){,2}$", "^a{,}$", "^x{,1}?y$", r"^\d{,2}$"]
)
def test_an_open_low_repeat_keeps_its_meaning_of_re(pattern: str) -> None:
    import re

    texts = ["", "a", "aaa", "aaaa", "abab", "ababab", "y", "xy", "xxy", "12", "123", "a{,3}"]
    python = re.compile(pattern)
    assert [bool(compile_pattern(pattern).search(t)) for t in texts] == [
        bool(python.search(t)) for t in texts
    ]


@pytest.mark.parametrize("pattern", [r"^a\{,3}$", r"^[{,3}]+$"])
def test_an_escaped_or_classed_open_repeat_is_text(pattern: str) -> None:
    import re

    texts = ["a{,3}", "{,3}", ",", "a", ""]
    assert [bool(compile_pattern(pattern).search(t)) for t in texts] == [
        bool(re.search(pattern, t)) for t in texts
    ]


def test_a_refused_ref_pattern_is_compiled_once_and_never_matches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tried: list[str] = []
    real = predicates.searcher

    def counting(pattern: str) -> Any:
        tried.append(pattern)
        return real(pattern)

    monkeypatch.setattr(predicates, "searcher", counting)
    predicates._searcher.cache_clear()
    found = compile_predicate(Cmp(field="m", op="regex", value=Ref(ref="a.p")))
    bindings = {"a": [{"p": r"\pL{1000}"}]}
    assert [found({"m": "x" * k}, bindings) for k in range(1, 20)] == [False] * 19
    assert not found({"m": "x"}, {"a": [{"p": "(a)\\1"}]})
    assert found({"m": "xy"}, {"a": [{"p": "y$"}]})
    assert tried == [r"\pL{1000}", "(a)\\1", "y$"]
    predicates._searcher.cache_clear()


def test_a_literal_refused_pattern_still_raises_in_the_engine() -> None:
    predicates._searcher("(a)\\1")  # remembered as refused
    with pytest.raises(RuleValidationError, match="a backreference at position 3"):
        predicates.check_regex("(a)\\1")

"""``patternstudio.ir.upgrade``: the one function that reads format 2 (R7, D2, R10, R13, P6)."""

from __future__ import annotations

import copy
from collections.abc import Iterator
from typing import Any

import pytest
from hypothesis import find, given, settings
from hypothesis import strategies as st

from patternstudio.ir import UNKNOWN_RULE_FORMAT, Rule, UpgradeError, upgrade
from patternstudio.ir import validate as validate_module
from patternstudio.ir.models import SequenceNode, WindowNode
from tests.rules import cmp, sequence, threshold, window
from tests.strategies import events_for, rules_2_1


def two(doc: dict[str, Any]) -> dict[str, Any]:
    """``doc`` (written by ``tests.rules``) as 2.1 wrote it."""
    return {**doc, "ir_version": 2}


def window2(kind: str) -> dict[str, Any]:
    return two(window(kind, "v", "avg", ">", 1, size_ms=1000, gap_ms=1000))


def try_upgrade(doc: Any) -> Rule | UpgradeError:
    try:
        return upgrade(doc)
    except UpgradeError as exc:
        return exc


def reason(doc: Any) -> str:
    with pytest.raises(UpgradeError) as info:
        upgrade(doc)
    return info.value.reason


@pytest.mark.parametrize("kind", ["tumbling", "session", "sliding"])
def test_upgrade_keeps_every_event(kind: str) -> None:
    pattern = upgrade(window2(kind)).pattern
    assert isinstance(pattern, WindowNode) and pattern.emit == "every_event"


def test_upgrade_keeps_every_event_in_groups() -> None:
    inner = window2("tumbling")["pattern"]
    doc = two(threshold("v", ">", 1)) | {"pattern": {"kind": "all_of", "items": [inner]}}
    assert upgrade(doc).model_dump()["pattern"]["items"][0]["emit"] == "every_event"


def test_upgrade_writes_3() -> None:
    rule = upgrade(two(threshold("v", ">", 1)))
    assert rule.ir_version == 3 and rule == Rule.model_validate(threshold("v", ">", 1))


@pytest.mark.parametrize("output", [None, {}])
def test_upgrade_drops_empty_output(output: Any) -> None:
    assert "output" not in upgrade({**two(threshold("v", ">", 1)), "output": output}).model_dump()


@pytest.mark.parametrize("output", [{"text": "hot"}, 0, False, "", []], ids=repr)
def test_upgrade_refuses_an_output_that_is_not_empty(output: Any) -> None:
    """2.1 typed ``output`` as an object or ``null`` and accepted only an empty one."""
    assert reason({**two(threshold("v", ">", 1)), "output": output}) == "invalid_rule"


@pytest.mark.parametrize("value", ["75", True, None])
def test_upgrade_names_the_reason(value: Any) -> None:
    with pytest.raises(UpgradeError) as info:
        upgrade(two(threshold("v", ">", value)))
    assert info.value.reason == "invalid_literal"
    assert "pattern.where.value" in info.value.detail
    assert isinstance(info.value, ValueError)


def test_upgrade_names_an_invalid_rule() -> None:
    assert reason(two(threshold("v", ">", 1)) | {"severity": "loud"}) == "invalid_rule"
    assert reason(two(sequence())) == "invalid_rule"


def test_upgrade_refuses_fields_that_format_2_did_not_have() -> None:
    doc = window2("tumbling")
    doc["pattern"]["emit"] = "on_close"
    assert reason(doc) == "invalid_rule"
    step = {"event": {"kind": "event"}, "quantifier": {"max": None, "max_run_events": 50}}
    assert reason(two(sequence(cmp("a", "==", 1), step, within_ms=1000))) == "invalid_rule"
    group = {"kind": "any_of", "items": [{"kind": "sequence", "steps": [step]}]}
    assert reason(two(threshold("v", ">", 1)) | {"pattern": group}) == "invalid_rule"


@pytest.mark.parametrize(
    "doc",
    [
        {"id": "r1", "name": "r1", "pattern": {"kind": "event"}},
        {"ir_version": 1, "id": "r1"},
        {"ir_version": 4, "id": "r1"},
        {"ir_version": True, "id": "r1"},
        {"ir_version": "2", "id": "r1"},
        {**threshold("v", ">", 1), "ir_version": 2.0},
        {**threshold("v", ">", 1), "ir_version": 3.0},
        {"window_type": "tumbling", "logic": {}},
    ],
    ids=["missing", "1", "4", "true", "text", "2.0", "3.0", "v1"],
)
def test_upgrade_refuses_other_formats(doc: dict[str, Any]) -> None:
    with pytest.raises(UpgradeError) as info:
        upgrade(doc)
    assert (info.value.reason, info.value.detail) == ("unknown_rule_format", UNKNOWN_RULE_FORMAT)


@pytest.mark.parametrize("doc", [None, [], "rule", 2])
def test_upgrade_refuses_what_is_not_a_document(doc: Any) -> None:
    assert reason(doc) == "invalid_rule"


def test_upgrade_leaves_the_run_bound_to_the_default() -> None:
    step = {"event": {"kind": "event", "where": cmp("v", ">", 1)}, "quantifier": {"max": None}}
    pattern = upgrade(two(sequence(cmp("a", "==", 1), step, within_ms=1000))).pattern
    assert isinstance(pattern, SequenceNode)
    upgraded_step = pattern.steps[1].quantifier
    assert upgraded_step is not None and upgraded_step.max_run_events == 1000


def test_upgrade_of_3_is_validation() -> None:
    doc = window("tumbling", "v", "avg", ">", 1, size_ms=1000)
    assert upgrade(doc) == Rule.model_validate(doc)
    assert upgrade(doc).pattern.emit == "on_close"  # type: ignore[union-attr]
    assert reason({**threshold("v", ">", 1), "output": None}) == "invalid_rule"


@pytest.fixture
def regex_hook() -> Iterator[list[str]]:
    seen: list[str] = []

    def check(pattern: str) -> None:
        seen.append(pattern)
        if "(?=" in pattern:
            raise ValueError("lookahead at 0")

    old = validate_module.REGEX_CHECK
    validate_module.REGEX_CHECK = check
    try:
        yield seen
    finally:
        validate_module.REGEX_CHECK = old


def test_the_regex_hook_names_the_reason(regex_hook: list[str]) -> None:
    upgrade(two(threshold("name", "regex", "^a+$")))
    with pytest.raises(UpgradeError) as info:
        upgrade(two(threshold("name", "regex", "(?=a)b")))
    assert info.value.reason == "regex_unsupported" and "lookahead at 0" in info.value.detail
    assert regex_hook == ["^a+$", "(?=a)b"]


@settings(max_examples=300, deadline=None)
@given(rules_2_1())
def test_upgrade_is_total_pure_and_idempotent(doc: dict[str, Any]) -> None:
    before = copy.deepcopy(doc)
    r = try_upgrade(doc)
    assert doc == before
    assert isinstance(r, UpgradeError) or upgrade(r.model_dump()) == r
    if isinstance(r, Rule):
        assert upgrade(r.model_dump(mode="json")) == r and r.ir_version == 3


def _covers(dump: Any, source: Any) -> bool:
    """Whether ``dump`` has every key that ``source`` sets, with the same value."""
    if isinstance(source, dict):
        return isinstance(dump, dict) and all(
            k in dump and _covers(dump[k], v) for k, v in source.items()
        )
    if isinstance(source, list):
        return (
            isinstance(dump, list) and len(dump) == len(source) and all(map(_covers, dump, source))
        )
    return type(dump) is type(source) and dump == source


@settings(max_examples=300, deadline=None)
@given(rules_2_1())
def test_upgrade_loses_nothing(doc: dict[str, Any]) -> None:
    """Every key that a 2 document sets keeps its value; the upgrade only adds ``emit``,
    ``max_run_events`` and defaults, and drops ``output``."""
    r = try_upgrade(doc)
    if isinstance(r, Rule):
        source = {k: v for k, v in doc.items() if k not in ("output", "ir_version")}
        assert _covers(r.model_dump(mode="json"), source)


@pytest.mark.parametrize(
    "kind",
    [Rule, UpgradeError, SequenceNode, WindowNode],
    ids=["valid", "refused", "sequence", "window"],
)
def test_the_generator_draws_each_outcome(kind: type) -> None:
    def drawn(doc: dict[str, Any]) -> bool:
        r = try_upgrade(doc)
        return isinstance(r if kind in (Rule, UpgradeError) else getattr(r, "pattern", None), kind)

    find(rules_2_1(), drawn, settings=settings(database=None, max_examples=500))


@settings(max_examples=50, deadline=None)
@given(rules_2_1().flatmap(lambda doc: st.tuples(st.just(doc), events_for(doc))))
def test_events_for_follow_the_rule(case: tuple[dict[str, Any], list[dict[str, Any]]]) -> None:
    _, events = case
    times = [e["ts_ms"] for e in events]
    assert times == sorted(times)
    assert all(isinstance(e["event"], dict) and isinstance(e["stream"], str) for e in events)


@pytest.mark.parametrize(
    "doc",
    [
        threshold("v", "contains", 7),
        threshold("v", "regex", 5.0),
        threshold("v", "in", 3),
        window("tumbling", "v", "avg", "contains", "a", size_ms=1000),
        window("tumbling", "v", "avg", "==", "3", size_ms=1000),
    ],
    ids=["contains", "regex", "in", "window-op", "window-eq"],
)
def test_upgrade_refuses_a_2_rule_that_matched_only_by_conversion(doc: dict[str, Any]) -> None:
    """2.1 matched these through text conversion; 3.0 does not convert (R9), so the rule is refused
    (R10) instead of silently never matching."""
    assert reason(two(doc)) == "invalid_literal"

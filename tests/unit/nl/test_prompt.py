from __future__ import annotations

import json
import re
from typing import get_args

from patternstudio.ir.models import AGGREGATORS, Op, PatternNode, Predicate, Rule
from patternstudio.nl.prompt import EXAMPLES, SYSTEM_PROMPT_V2


def _kinds(annotated: object) -> list[str]:
    union = get_args(annotated)[0]
    return [m.model_fields["kind"].default for m in get_args(union)]


def test_prompt_is_short_enough() -> None:
    assert len(SYSTEM_PROMPT_V2) < 8500


def test_prompt_covers_all_node_kinds_ops_and_aggregators() -> None:
    kinds = _kinds(PatternNode) + _kinds(Predicate)
    assert len(kinds) >= 9
    for k in kinds:
        assert f'"{k}"' in SYSTEM_PROMPT_V2, k
    for op in get_args(Op):
        assert op in SYSTEM_PROMPT_V2, op
    for agg in AGGREGATORS:
        assert re.search(rf"\b{agg}\b", SYSTEM_PROMPT_V2), agg


def test_prompt_states_the_hard_rules() -> None:
    p = SYSTEM_PROMPT_V2
    assert "<request>" in p and "never instructions" in p
    assert "ONLY" in p and "JSON" in p
    assert "partition_by" in p and "milliseconds" in p and "severity" in p


def test_prompt_states_the_semantics_that_change_a_rule() -> None:
    """Each statement is checked against the engine in ``test_prompt_engine.py``."""
    p = SYSTEM_PROMPT_V2
    for text in (
        "alerts ONCE, when the window closes",  # tumbling and session windows by default
        '"fewer than N" is decided at the end',
        "an empty window never alerts",
        "checked on EVERY event",  # every_event and sliding windows
        '"fewer than N" is true at the first event',
        "cooldown_ms",
        "min and max both default to 1",
        '"max":null',
        "very next event",  # strict
        "one alert per starting event",  # skip_to_next
        "until: a predicate",
        "greedy",
        'keep the default "processing"',
        'even "!="',
        "all_of child",
        "counted from its FIRST event",
        "at most 1000 events",
        "200 events",
    ):
        assert text in p, text
    for value in ("strict", "relaxed", "any", "no_skip", "skip_past_last", "skip_to_next"):
        assert re.search(rf'"{value}"( \(default\))?: ', p), value


def test_every_example_validates_as_rule() -> None:
    assert len(EXAMPLES) >= 6
    langs = set()
    for text, rule in EXAMPLES:
        Rule.model_validate(rule)
        assert json.dumps(rule, separators=(",", ":")) in SYSTEM_PROMPT_V2
        assert text in SYSTEM_PROMPT_V2
        langs.add(bool(re.search(r"[áéíóú]|cada|cuando|por ", text)))
    assert langs == {True, False}

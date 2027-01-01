"""An event is searched once per regex condition, however many open runs look at it."""

from __future__ import annotations

from typing import Any

import pytest

from patternstudio.engine import predicates
from patternstudio.engine.engine import Engine
from patternstudio.engine.predicates import REGEX_MEMO, REGEX_MEMO_CHARS, compile_predicate
from patternstudio.ir.models import Cmp, Rule


class _Counting:
    def __init__(self, found: Any) -> None:
        self.found = found
        self.texts: list[str] = []

    def __call__(self, text: str) -> bool:
        self.texts.append(text)
        return bool(self.found(text))


@pytest.fixture
def searched(monkeypatch: pytest.MonkeyPatch) -> dict[str, _Counting]:
    made: dict[str, _Counting] = {}
    real = predicates._searcher.__wrapped__

    def searcher(pattern: str) -> Any:
        found, refused = real(pattern)
        return made.setdefault(pattern, _Counting(found)), refused

    monkeypatch.setattr(predicates, "_searcher", searcher)
    return made


def _regex(pattern: str, field: str = "m") -> dict[str, Any]:
    return {"kind": "cmp", "field": field, "op": "regex", "value": pattern}


def test_one_search_per_event_with_many_open_runs(searched: dict[str, _Counting]) -> None:
    start = {"kind": "cmp", "field": "t", "op": "==", "value": "start"}
    steps = [
        {"event": {"kind": "event", "alias": "a", "where": start}},
        {"event": {"kind": "event", "where": _regex("guard")}, "mode": "not"},
        {
            "event": {"kind": "event", "alias": "b", "where": _regex("loop")},
            "quantifier": {"min": 1, "max": None, "until": _regex("until")},
        },
        {"event": {"kind": "event", "where": _regex("last")}},
    ]
    rule = {
        "id": "r",
        "name": "r",
        "skip": "no_skip",
        "pattern": {"kind": "sequence", "steps": steps},
    }
    engine = Engine(strict=True)
    engine.add_rule(Rule.model_validate(rule))
    for i in range(50):
        engine.on_event({"t": "start"}, i, "default", f"s{i}")
    engine.on_event({"m": "loop"}, 60, "default", "l")
    for counting in searched.values():
        counting.texts.clear()
    engine.on_event({"m": "nothing"}, 70, "default", "x")
    assert searched["loop"].texts == ["nothing"]
    assert all(len(c.texts) <= 1 for c in searched.values())


def test_the_remembered_result_belongs_to_the_text() -> None:
    test = compile_predicate(Cmp(field="m", op="regex", value="^1$"))
    events: list[Any] = ["1", 1, "2", "1", 1.0, True, None, "1"]
    # a number is not searched as text (R9)
    assert [test({"m": v}, None) for v in events] == [
        True, False, False, True, False, False, False, True,
    ]  # fmt: skip


def test_a_short_text_is_searched_once_across_events(searched: dict[str, _Counting]) -> None:
    """Design 13 of 3.0 (a regex rule in the throughput): a field of few values, such as a
    sensor name, is searched once per value; a long text at each event that brings it; and the
    memo of one condition stays bounded."""
    test = compile_predicate(Cmp(field="m", op="regex", value="^sensor-1$"))
    names = [f"sensor-{i % 20}" for i in range(200)]
    assert [test({"m": n}, None) for n in names] == [n == "sensor-1" for n in names]
    assert sorted(searched["^sensor-1$"].texts) == sorted(set(names))
    long_a, long_b = "a" * (REGEX_MEMO_CHARS + 1), "b" * (REGEX_MEMO_CHARS + 1)
    searched["^sensor-1$"].texts.clear()
    for text in (long_a, long_a, long_b, long_a):
        assert test({"m": text}, None) is False
    assert searched["^sensor-1$"].texts == [long_a, long_b, long_a]
    searched["^sensor-1$"].texts.clear()
    many = [f"s{i}" for i in range(3 * REGEX_MEMO)]
    for text in many + many:
        test({"m": text}, None)
    assert len(searched["^sensor-1$"].texts) == 2 * len(many)  # more values than the memo holds
    assert [test({"m": n}, None) for n in ("sensor-1", "sensor-2")] == [True, False]

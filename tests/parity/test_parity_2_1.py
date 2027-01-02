"""V9 of 3.0: format 3 gives the matches of the 2.1.0 engine, except the listed changes.

Generated 2.1 rules (``tests.strategies.rules_2_1``) and events (``events_for``) run in the 2.1.0
engine (:mod:`tests.parity.oracle_2_1`, a Python of its own) and in this engine after
:func:`patternstudio.ir.upgrade`. Their ``match_id`` lists must be equal. When they are not, the
difference must be one of :data:`ALLOWED`, and that is shown, not assumed: :func:`explain_diff`
takes away the inputs that a change of 3.0 reads differently (a boolean where a number is
compared, a text that 2.1 read as a number, ...) and runs both engines again. A difference that
goes when the inputs of named changes go is put down to them; any other is ``"unexplained"``, and
the test fails. A new difference is a bug (fix it, with a unit test) or a new name here and a
CHANGELOG entry; never a skip.

Run with ``pytest -m parity tests/parity`` and ``PATTERNSTUDIO_ORACLE_PYTHON`` (the job parity of
CI); without the oracle every test here fails.
"""

from __future__ import annotations

import itertools
import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from hypothesis import assume, event, given, settings
from hypothesis import strategies as st

from patternstudio.engine.engine import Engine
from patternstudio.ir import Rule, UpgradeError, upgrade
from tests.parity import oracle_2_1
from tests.parity.oracle_2_1 import OracleMissing, oracle, steps_of
from tests.strategies import events_for, rules_2_1

Json = dict[str, Any]
ROOT = Path(__file__).resolve().parents[2]

ALLOWED_REFS: dict[str, str] = {
    "R9_text_number": "R9",  # a text is never read as a number, a number never searched as text
    "R9_bool_number": "R9",  # a boolean is not a number: true != 1, true > 0 does not hold
    "R9_in_list": "R9",  # in compares members with ==, not their text: 5 in [5.0]
    "R10_invalid_literal": "R10",  # a 2.1 rule with a literal 3.0 refuses is a broken version
    "R11_rate_span": "R11",  # rate spans the numeric entries only
    "P6_run_bound": "P6",  # an upgraded unbounded step holds up to 1000 events, not 200
}
"""Each allowed difference and the item of the design (or of the plan, P6) that makes it; the
CHANGELOG of 3.0 names each item (``test_every_allowed_difference_is_in_the_changelog``)."""
ALLOWED = frozenset(ALLOWED_REFS)

TWO_1_RUN_BOUND = 200  # 2.1: MAX_RUN_EVENTS of the engine for every repeating step

_TEXT = frozenset({"contains", "starts_with", "ends_with", "regex", "in"})


@dataclass(frozen=True)
class Case:
    rule: Json
    events: list[Json]
    ticks: list[bool]

    @property
    def steps(self) -> list[Json]:
        return steps_of(self.events, self.ticks)


def _upgrades(rule: Json) -> bool:
    try:
        upgrade(rule)
    except UpgradeError:
        return False
    return True


def _windows(node: Any) -> Iterator[Json]:
    if isinstance(node, dict):
        if node.get("kind") == "window":
            yield node
        for item in node.get("items") or []:
            yield from _windows(item)


@st.composite
def rule_and_events(draw: st.DrawFn) -> Case:
    """A rule of ``rules_2_1`` and events for it.

    About half of those rules hold a literal that 3.0 refuses (R10), and such a case compares no
    engines; so four cases in five draw a rule that upgrades, and one in three a rule with a
    window, the kind of pattern with most state. A window of ``rules_2_1`` compares
    its aggregate with any number from -100 to 100, so that it mostly holds always or never, and
    where a window starts or ends would hardly change a match; so three windows in four here compare
    with a small bound instead, which a few events of one window reach and those of the next do
    not, over a short window, tumbling for one in two; their cases end with a dense run of events of the window's stream,
    mostly of one key, with a number in the field of the window."""
    rules = rules_2_1()
    if draw(st.integers(0, 4)):
        rules = rules.filter(_upgrades)
    if draw(st.integers(0, 2)) == 0:  # one in three: a rule with a window
        rules = rules.filter(lambda r: any(_windows(r["pattern"])))
    rule = draw(rules)
    tuned: dict[str, str] = {}  # field -> stream of the windows given a small bound
    for node in _windows(rule.get("pattern")):
        if draw(st.integers(0, 3)):
            node.pop("where", None)
            node["agg"] = draw(st.sampled_from(["count", "sum", "count", "distinct_count"]))
            node["op"] = draw(st.sampled_from([">=", ">", "==", "<"]))
            node["value"] = draw(st.integers(1, 3))
            kind = draw(st.sampled_from(["tumbling", "tumbling", "sliding", "session"]))
            key = "gap_ms" if kind == "session" else "size_ms"
            node["window"] = {"type": kind, key: draw(st.sampled_from([1000, 1000, 5000]))}
            tuned[node["field"]] = node["stream"]
    events = draw(events_for(rule))
    if tuned:
        # then a dense run of events of the windows' streams, mostly of one key, with numbers
        last = events[-1]["ts_ms"] if events else 0
        sensors = st.sampled_from(["s1", "s1", "s1", "s2"])
        for _ in range(draw(st.integers(4, 12))):
            last += draw(st.sampled_from([0, 1, 250, 999, 1000]))
            field_name = draw(st.sampled_from(sorted(tuned)))
            body = {"sensor_id": draw(sensors), field_name: draw(st.integers(0, 5))}
            events.append({"stream": tuned[field_name], "ts_ms": last, "event": body})
    ticks = draw(st.lists(st.booleans(), min_size=len(events), max_size=len(events)))
    return Case(rule, events, ticks)


# --- 3.0 -------------------------------------------------------------------------------------


def _feed(engine: Engine, steps: list[Json], start: int = 0) -> list[tuple[str, int]]:
    found: list[tuple[str, int]] = []
    number = sum(1 for s in steps[:start] if "event" in s)
    for index in range(start, len(steps)):
        step = steps[index]
        if "watermark" in step:
            matches = engine.on_watermark(step["watermark"])
        else:
            matches = engine.on_event(step["event"], step["ts_ms"], step["stream"], f"t:0:{number}")
            number += 1
        found += [(m.match_id, index) for m in matches]
    return found


def engine3(rule: Rule | Json, steps: list[Json]) -> list[str]:
    """``match_id``s of this engine for ``rule`` (format 3, or 2 to be upgraded) over ``steps``."""
    engine = Engine()
    engine.add_rule(rule if isinstance(rule, Rule) else upgrade(rule))
    return [m for m, _ in _feed(engine, steps)]


def continued_in_3(snapshot: Json, steps: list[Json], cut: int) -> list[str]:
    """``match_id``s of this engine restored from a 2.1.0 ``snapshot`` taken after ``cut`` steps."""
    engine = Engine()
    engine.restore(snapshot)
    return [m for m, _ in _feed(engine, steps, min(cut, len(steps)))]


# --- what a change of 3.0 reads differently --------------------------------------------------


def _uses(node: Any) -> Iterator[tuple[str, str, Any]]:
    """``(field, op, literal)`` for each comparison of the rule; ``op`` ``window:<agg>`` for the
    field that a window aggregates."""
    if isinstance(node, list):
        for item in node:
            yield from _uses(item)
        return
    if not isinstance(node, dict):
        return
    if node.get("kind") == "cmp":
        yield node["field"], node["op"], node.get("value")
    if node.get("kind") == "window":
        yield node["field"], f"window:{node['agg']}", node.get("value")
    for key, value in node.items():
        if key != "value" and isinstance(value, (dict, list)):
            yield from _uses(value)


def _is_number(x: Any) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool)


def _read_as_number_by_2_1(x: Any) -> bool:
    try:
        float(str(x))
    except ValueError:
        return False
    return True


def _names_of_value(value: Any, uses: list[tuple[str, Any]]) -> set[str]:
    """The changes of 3.0 that may read ``value`` of a field differently, given the comparisons
    ``(op, literal)`` of the rule on that field."""
    names: set[str] = set()
    compared = [(op, lit) for op, lit in uses if not op.startswith("window:")]
    windows = [op.removeprefix("window:") for op, _ in uses if op.startswith("window:")]
    literals = [lit for _, lit in compared]
    members = [m for lit in literals if isinstance(lit, list) for m in lit]
    if isinstance(value, bool):
        if compared:
            names.add("R9_bool_number")  # 2.1: float(True) == 1, str(True) == "True"
    elif isinstance(value, str):
        if _read_as_number_by_2_1(value) and (compared or windows):
            names.add("R9_text_number")  # 2.1 read "75" as 75, in comparisons and windows
    elif _is_number(value):
        if any(isinstance(x, bool) for x in [*literals, *members]):
            names.add("R9_bool_number")  # 2.1: 1 == true
        textual = [lit for op, lit in compared if op in _TEXT or isinstance(lit, str)]
        if textual or any(isinstance(m, str) for m in members):
            names.add("R9_text_number")  # 2.1 searched the digits of a number, "75" == 75
        if any(op == "in" and isinstance(lit, list) for op, lit in compared):
            names.add("R9_in_list")  # 2.1 compared str(5) with str(5.0)
    if windows and not (
        _is_number(value) or (isinstance(value, str) and _read_as_number_by_2_1(value))
    ):
        # 2.1 kept [ts, None] for such a value (and a boolean: float("True") fails)
        names |= {"R11_rate_span" if agg == "rate" else "R11_window_entry" for agg in windows}
    return names


def ambiguous(case: Case) -> dict[str, set[tuple[int, str]]]:
    """For each change of 3.0, the ``(event index, field)`` values that it may read otherwise."""
    by_field: dict[str, list[tuple[str, Any]]] = {}
    for field_name, op, literal in _uses(case.rule.get("pattern")):
        by_field.setdefault(field_name, []).append((op, literal))
    found: dict[str, set[tuple[int, str]]] = {}
    for index, item in enumerate(case.events):
        for field_name, value in item["event"].items():
            for name in _names_of_value(value, by_field.get(field_name, [])):
                found.setdefault(name, set()).add((index, field_name))
    return found


def _unbounded_steps(rule: Json) -> bool:
    pattern = rule.get("pattern") or {}
    return any(
        (s.get("quantifier") or {}).get("max", 1) is None for s in pattern.get("steps") or []
    )


def _with_2_1_run_bound(rule: Json) -> Rule:
    """The upgraded rule with the run bound of 2.1 on each unbounded step (the input of P6).

    2.1 dropped a run that held 200 events in all its steps; 3.0 bounds the events of each
    repeating step, up to and including its ``max_run_events`` (R26, CHANGELOG "Run bound of
    upgraded rules"). So the bound of 2.1 on one step is 200 less the events that the other
    steps hold: each its ``max``, or its ``min`` without one, or 1."""
    doc = upgrade(rule).model_dump(mode="json")
    steps = doc["pattern"].get("steps") or []

    def held(step: Json) -> int:
        q = step.get("quantifier") or {}
        return 1 if not q else int(q["max"] if q.get("max") is not None else q.get("min", 1))

    for n, step in enumerate(steps):
        q = step.get("quantifier") or {}
        if q and q.get("max", 1) is None:
            others = sum(held(s) for i, s in enumerate(steps) if i != n)
            q["max_run_events"] = max(int(q.get("min", 1)), TWO_1_RUN_BOUND - others)
    return Rule.model_validate(doc)


Agree = Callable[[Json | Rule, list[Json]], bool]
"""Whether 2.1.0 and 3.0 agree on a (cleaned) case: rule of 3.0 to use, steps."""


def explain(case: Case, agree: Agree) -> set[str]:
    """The smallest set of allowed names whose inputs, taken away, make both engines agree;
    ``{"unexplained", ...}`` if there is none."""
    found = ambiguous(case)
    # allowed names first: a value that two changes read otherwise (a boolean that is compared and
    # also aggregated) is put down to the allowed one
    present = sorted(found, key=lambda n: (n not in ALLOWED, n))
    p6 = _unbounded_steps(case.rule) and len(case.events) > TWO_1_RUN_BOUND
    if p6:
        present.append("P6_run_bound")
    for size in range(1, len(present) + 1):
        for names in itertools.combinations(present, size):
            dropped = set().union(*(found.get(n, set()) for n in names))
            events = [
                {**item, "event": {k: v for k, v in item["event"].items() if (i, k) not in dropped}}
                for i, item in enumerate(case.events)
            ]
            rule = _with_2_1_run_bound(case.rule) if "P6_run_bound" in names else case.rule
            if agree(rule, steps_of(events, case.ticks)):
                return set(names)
    return {"unexplained", *present}


def explain_diff(case: Case, expected: list[str], got: list[str] | UpgradeError) -> set[str]:
    """Why 3.0 gave ``got`` where 2.1.0 gave ``expected``: ``set()`` if they are equal."""
    if isinstance(got, UpgradeError):
        return {
            "R10_invalid_literal" if got.reason == "invalid_literal" else f"refused:{got.reason}"
        }
    if got == expected:
        return set()

    def agree(rule: Json | Rule, steps: list[Json]) -> bool:
        return oracle(case.rule, [], steps=steps).match_ids == engine3(rule, steps)

    return explain(case, agree)


def _try(fn: Callable[[], list[str]]) -> list[str] | UpgradeError:
    try:
        return fn()
    except UpgradeError as exc:
        return exc


def _note(names: set[str]) -> None:
    for name in sorted(names) or ["none"]:
        event(f"difference: {name}")


# --- the oracle --------------------------------------------------------------------------------


def test_the_oracle_is_the_2_1_0_engine() -> None:
    version, location = oracle_2_1.oracle_info()
    assert version == "2.1.0"
    assert not Path(location).resolve().is_relative_to(ROOT)


def test_without_the_oracle_the_tests_fail(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(oracle_2_1, "_child", None)
    monkeypatch.delenv(oracle_2_1.ENV, raising=False)
    with pytest.raises(OracleMissing, match="PATTERNSTUDIO_ORACLE_PYTHON is not set"):
        oracle({"ir_version": 2, "id": "r", "name": "r", "pattern": {"kind": "event"}}, [])


# --- each allowed difference, on a case made for it -------------------------------------------


def _rule(pattern: Json) -> Json:
    return {"ir_version": 2, "id": "r1", "name": "known", "pattern": pattern}


def _cmp(field_name: str, op: str, value: Any) -> Json:
    return {
        "kind": "event",
        "where": {"kind": "cmp", "field": field_name, "op": op, "value": value},
    }


def _events(*values: Any, field_name: str = "value", gap: int = 250) -> list[Json]:
    return [
        {"stream": "default", "ts_ms": gap * (i + 1), "event": {field_name: v}}
        for i, v in enumerate(values)
    ]


def _rate_above(per_s: float) -> Json:
    window = {"type": "sliding", "size_ms": 60_000}
    node = {
        "kind": "window",
        "window": window,
        "field": "value",
        "agg": "rate",
        "op": ">",
        "value": per_s,
    }
    return _rule(node)


KNOWN = {
    "R9_bool_number": (_rule(_cmp("value", ">", 0)), _events(True, 5)),
    "R9_text_number": (_rule(_cmp("value", ">", 50)), _events("75", 80)),
    "R9_text_number in a text operator": (_rule(_cmp("value", "contains", "7")), _events(75, "17")),
    "R9_in_list": (_rule(_cmp("value", "in", [5.0])), _events(5, 5.0)),
    # 2 values over 0.2 s in 2.1 (from the "x"), over 0.1 s in 3.0
    "R11_rate_span": (_rate_above(15), _events("x", 1, 2, gap=100)),
}


@pytest.mark.parametrize("name", sorted(KNOWN))
def test_each_allowed_difference_shows_and_is_named(name: str) -> None:
    rule, events = KNOWN[name]
    case = Case(rule, events, [False] * len(events))
    expected = oracle(case.rule, case.events).match_ids
    got = engine3(case.rule, case.steps)
    assert got != expected  # the change of 3.0 shows on this case
    assert explain_diff(case, expected, got) == {name.split(" ")[0]}


def test_a_literal_that_3_0_refuses_is_named() -> None:
    case = Case(_rule(_cmp("value", ">", "50")), _events(75), [False])
    expected = oracle(case.rule, case.events)
    assert expected.valid and expected.match_ids  # 2.1 read "50" as 50
    got = _try(lambda: engine3(case.rule, case.steps))
    assert explain_diff(case, expected.match_ids, got) == {"R10_invalid_literal"}


def test_the_run_bound_of_2_1_is_the_input_of_p6() -> None:
    """A run of 250 events: with the bound of 2.1 on the upgraded rule both engines agree, and
    with the bound of 3.0 any difference is P6. 2.1 bounded the run, b included (199 events of
    ``a`` and ``b``); 3.0 bounds the step, so ``max_run_events: 200`` holds 200 of ``a``."""
    a = {
        "event": {"kind": "event", "alias": "a", "where": _cmp("value", ">", 0)["where"]},
        "quantifier": {"min": 1, "max": None},
    }
    b = {"event": {"kind": "event", "alias": "b", "where": _cmp("value", "<", 0)["where"]}}
    case_rule = _rule({"kind": "sequence", "steps": [a, b]})
    events = _events(*([1] * 250), -1, gap=1)
    case = Case(case_rule, events, [False] * len(events))
    expected = oracle(case.rule, case.events).match_ids
    assert engine3(_with_2_1_run_bound(case.rule), case.steps) == expected
    assert explain_diff(case, expected, engine3(case.rule, case.steps)) <= {"P6_run_bound"}
    # the bound counts the events of the step, not of the run: 200 on the step is not 2.1
    per_step = upgrade(case.rule).model_dump(mode="json")
    per_step["pattern"]["steps"][0]["quantifier"]["max_run_events"] = TWO_1_RUN_BOUND
    got = engine3(Rule.model_validate(per_step), case.steps)
    assert len(got) == len(expected) == 1 and got != expected
    assert explain_diff(case, expected, got) == {"P6_run_bound"}


def test_a_difference_without_a_named_input_is_unexplained() -> None:
    """The check is not blind: 3.0 made to drop every match shows as ``unexplained``."""
    case = Case(_rule(_cmp("value", ">", 0)), _events(5, 6), [False, False])
    expected = oracle(case.rule, case.events).match_ids
    assert expected
    assert "unexplained" in explain_diff(case, expected, [])


# --- the properties ----------------------------------------------------------------------------


@settings(max_examples=300, deadline=None)
@given(case=rule_and_events())
def test_same_match_ids_after_upgrade(case: Case) -> None:
    o = oracle(case.rule, case.events, steps=case.steps)
    assume(o.valid)
    names = explain_diff(case, o.match_ids, _try(lambda: engine3(case.rule, case.steps)))
    _note(names)
    event(f"2.1.0 matched: {'yes' if o.match_ids else 'no'}")
    assert names <= ALLOWED


@settings(max_examples=100, deadline=None)
@given(case=rule_and_events(), cut=st.integers(1, 50))
def test_2_1_snapshot_continues_identically(case: Case, cut: int) -> None:
    steps = case.steps
    o = oracle(case.rule, case.events, snapshot_at=cut, steps=steps)
    assume(o.valid)
    assert o.snapshot is not None
    got = _try(lambda: continued_in_3(o.snapshot or {}, steps, cut))
    expected = o.match_ids_after(cut)
    if isinstance(got, UpgradeError) or got != expected:

        def agree(rule: Json | Rule, cleaned: list[Json]) -> bool:
            if isinstance(rule, Rule):  # P6: no snapshot of 2.1 holds a rule of format 3
                return False
            again = oracle(case.rule, [], snapshot_at=cut, steps=cleaned)
            assert again.snapshot is not None
            return continued_in_3(again.snapshot, cleaned, cut) == again.match_ids_after(cut)

        names = (
            explain_diff(case, expected, got)
            if isinstance(got, UpgradeError)
            else explain(case, agree)
        )
    else:
        names = set()
    _note(names)
    event(f"2.1.0 matched after the cut: {'yes' if expected else 'no'}")
    assert names <= ALLOWED


def test_every_allowed_difference_is_in_the_changelog() -> None:
    text = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
    section = re.search(r"^## 3\.0\.0.*?(?=^## )", text, re.MULTILINE | re.DOTALL)
    assert section is not None, "no section for 3.0.0"
    breaking = section.group(0)
    assert all(re.search(rf"\b{ref}\b", breaking) for ref in set(ALLOWED_REFS.values()))

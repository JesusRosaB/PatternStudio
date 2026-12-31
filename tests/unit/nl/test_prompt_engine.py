"""Every prompt example must actually fire on matching events and stay silent otherwise."""

from __future__ import annotations

from typing import Any

import pytest

from patternstudio.engine.engine import Engine
from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule
from patternstudio.nl.prompt import EXAMPLES

Ev = tuple[dict[str, Any], int]


def _burst(n: int, **extra: Any) -> list[Ev]:
    return [({"sensor_id": "s", **extra}, i * 1000) for i in range(n)]


def _login(t: str, ts: int) -> Ev:
    return {"type": t, "user": "u"}, ts


# id -> (firing events, non-firing events, final watermark or None)
CASES: dict[str, tuple[list[Ev], list[Ev], int | None]] = {
    "hot": (
        [({"temperature": 90, "sensor_id": "s"}, 0)],
        [({"temperature": 70, "sensor_id": "s"}, 0)],
        None,
    ),
    "avg-temp": (
        [({"temperature": 80, "device_id": "d"}, 0)],
        [({"temperature": 70, "device_id": "d"}, 0)],
        60_000,  # the minute closes (emit on_close)
    ),
    "brute-force": (
        [
            _login("login_failed", 0),
            _login("login_failed", 1000),
            _login("login_failed", 2000),
            _login("login_ok", 3000),
        ],
        [_login("login_failed", 0), _login("login_failed", 1000), _login("login_ok", 2000)],
        None,
    ),
    "unpaid": (
        [({"type": "order", "customer_id": "c"}, 0)],
        [
            ({"type": "order", "customer_id": "c"}, 0),
            ({"type": "payment", "customer_id": "c"}, 1000),
        ],
        10_000_000,
    ),
    "big-pay": (
        [
            ({"type": "order", "amount": 10, "order_id": "o"}, 0),
            ({"type": "payment", "amount": 20, "order_id": "o"}, 1000),
        ],
        [
            ({"type": "order", "amount": 10, "order_id": "o"}, 0),
            ({"type": "payment", "amount": 5, "order_id": "o"}, 1000),
        ],
        None,
    ),
    "session-burst": (
        _burst(101, reading=1),
        _burst(100, reading=1) + _burst(200, other=1),  # events without "reading" are not counted
        3_600_000,  # the session closes (emit on_close)
    ),
    "errors": (
        [({"status": "error", "host": "prod-1"}, 0)],
        [({"status": "error", "host": "test-1"}, 0), ({"status": "ok", "code": 200}, 1)],
        None,
    ),
    "door-motion": (
        [({"type": "door_open", "room": "r"}, 0), ({"type": "motion", "room": "r"}, 5000)],
        [({"type": "door_open", "room": "r"}, 0)],
        None,
    ),
    "three-high": (
        [({"temperature": 101, "sensor_id": "s"}, i * 1000) for i in range(3)],
        [
            ({"temperature": t, "sensor_id": "s"}, i * 1000)
            for i, t in enumerate([101, 102, 50, 103, 104])
        ],
        None,
    ),
    "silent-device": (
        [({"type": "heartbeat", "device_id": "d"}, 0)],
        [({"type": "heartbeat", "device_id": "d"}, i * 10_000) for i in range(3)],
        40_000,
    ),
    "resources": (
        [({"cpu": 95, "host": "h"}, 0)],
        [({"cpu": 10, "memory": 10, "host": "h"}, 0)],
        None,
    ),
}


def _run(rule: dict[str, Any], events: list[Ev], watermark: int | None) -> list[Match]:
    engine = Engine()
    engine.add_rule(Rule.model_validate(rule))
    out: list[Match] = []
    for event, ts in events:
        out += engine.on_event(event, ts)
    if watermark is not None:
        out += engine.on_watermark(watermark)
    return out


def test_every_example_has_a_case() -> None:
    assert {r["id"] for _, r in EXAMPLES} == set(CASES)


@pytest.mark.parametrize("text,rule", EXAMPLES, ids=[r["id"] for _, r in EXAMPLES])
def test_example_fires_and_stays_silent(text: str, rule: dict[str, Any]) -> None:
    fire, quiet, wm = CASES[rule["id"]]
    matches = _run(rule, fire, wm)
    assert matches, f"{rule['id']} never fires on its matching events"
    assert _run(rule, quiet, wm) == [], f"{rule['id']} fires on non-matching events"
    if rule["id"] == "door-motion":
        assert {"door", "motion"} <= set(matches[0].events)


# --- the semantics the prompt states, checked in the engine ---


def _seq(*steps: dict[str, Any], **extra: Any) -> dict[str, Any]:
    pattern = {"kind": "sequence", "within_ms": 60_000, "steps": list(steps)}
    return {"id": "r", "name": "r", "pattern": pattern, **extra}


def _on(t: str, **extra: Any) -> dict[str, Any]:
    where = {"kind": "cmp", "field": "type", "op": "==", "value": t}
    return {"event": {"kind": "event", "where": where}, **extra}


def _count(rule: dict[str, Any], types: str) -> int:
    return len(_run(rule, [({"type": t}, i * 1000) for i, t in enumerate(types)], None))


def _count_window(emit: str | None = None, kind: str = "tumbling") -> dict[str, Any]:
    spec = (
        {"type": kind, "size_ms": 60_000} if kind != "session" else {"type": kind, "gap_ms": 5000}
    )
    window = {
        "kind": "window",
        "window": spec,
        "field": "v",
        "agg": "count",
        "op": "<",
        "value": 5,
        **({} if emit is None else {"emit": emit}),
    }
    return {"id": "r", "name": "r", "pattern": window}


def test_an_every_event_window_is_checked_on_every_event() -> None:
    rule = _count_window("every_event")
    events: list[Ev] = [({"v": 1}, i * 1000) for i in range(10)]
    assert [m.ts_ms for m in _run(rule, events, None)] == [0, 1000, 2000, 3000]
    assert len(_run({**rule, "cooldown_ms": 60_000}, events, None)) == 1
    assert Rule.model_validate(_count_window(kind="sliding")).pattern.emit == "every_event"  # type: ignore[union-attr]


@pytest.mark.parametrize("kind", ["tumbling", "session"])
def test_a_window_alerts_once_when_it_closes(kind: str) -> None:
    """The default: "fewer than N" is decided at the end, and a window without events never
    alerts."""
    rule = _count_window(kind=kind)
    many: list[Ev] = [({"v": 1}, i * 1000) for i in range(10)]
    few: list[Ev] = [({"v": 1}, i * 1000) for i in range(3)]
    end = 60_000 if kind == "tumbling" else 2000 + 5000
    assert _run(rule, many, 10 * 60_000) == []
    assert [m.ts_ms for m in _run(rule, few, end - 1)] == []
    assert [m.ts_ms for m in _run(rule, few, end)] == [end]
    assert _run(rule, [], 10 * 60_000) == []


def test_quantifier_bounds_default_to_one() -> None:
    def rule(q: dict[str, Any]) -> dict[str, Any]:
        return _seq(
            _on("a"), _on("b", contiguity="strict", quantifier=q), _on("c", contiguity="strict")
        )

    assert _count(rule({"min": 1}), "abc") == 1
    assert _count(rule({"min": 1}), "abbc") == 0
    assert _count(rule({"min": 1, "max": None}), "abbc") == 1
    with pytest.raises(ValueError, match="min must be <= max"):
        Rule.model_validate(rule({"min": 3}))


@pytest.mark.parametrize("contiguity,matches", [("strict", 0), ("relaxed", 1), ("any", 2)])
def test_contiguity(contiguity: str, matches: int) -> None:
    rule = _seq(_on("a"), _on("b", contiguity=contiguity), skip="no_skip")
    assert _count(rule, "axbb") == matches


@pytest.mark.parametrize(
    "skip,matches", [("skip_past_last", 1), ("skip_to_next", 2), ("no_skip", 4)]
)
def test_skip(skip: str, matches: int) -> None:
    rule = _seq(_on("a"), _on("b", contiguity="any"), skip=skip)
    assert _count(rule, "aabb") == matches


def test_until_and_greedy() -> None:
    anything = {"event": {"kind": "event"}}
    end = {"kind": "cmp", "field": "type", "op": "==", "value": "c"}

    def rule(**q: Any) -> dict[str, Any]:
        return _seq(_on("a"), {**anything, "quantifier": {"min": 1, "max": None, **q}}, _on("c"))

    assert _count(rule(), "abbc") == 0  # the greedy loop also takes the "c"
    assert _count(rule(until=end), "abbc") == 1
    assert _count(rule(greedy=False), "abbc") == 1


def test_a_missing_field_fails_every_comparison_but_not_its_negation() -> None:
    ne = {"kind": "cmp", "field": "host", "op": "!=", "value": "x"}
    eq = {"kind": "cmp", "field": "host", "op": "==", "value": "x"}
    for where, matches in ((ne, 0), ({"kind": "not", "item": eq}, 1)):
        rule = {"id": "r", "name": "r", "pattern": {"kind": "event", "where": where}}
        assert len(_run(rule, [({"other": 1}, 0)], None)) == matches


def test_an_absence_counts_from_the_first_event() -> None:
    rule = _seq(_on("a"), _on("b"), _on("c", mode="not"))
    [match] = _run(rule, [({"type": "a"}, 0), ({"type": "b"}, 59_900)], 60_000)
    assert match.ts_ms == 60_000

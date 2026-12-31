"""What a state TTL may remove: never what a rule with a time limit of its own still needs."""

from __future__ import annotations

from typing import Any

import pytest

from patternstudio.engine.engine import Engine
from patternstudio.ir.models import Rule

MIN = 60_000
HOUR = 60 * MIN


def _ev(t: str) -> dict[str, Any]:
    return {"kind": "event", "where": {"kind": "cmp", "field": "t", "op": "==", "value": t}}


def _window(size_ms: int, kind: str = "sliding") -> dict[str, Any]:
    window = {"type": kind, "gap_ms" if kind == "session" else "size_ms": size_ms}
    return {
        "kind": "window",
        "window": window,
        "field": "v",
        "agg": "count",
        "op": ">=",
        "value": 2,
        "emit": "every_event",
    }


def _sequence(**extra: Any) -> dict[str, Any]:
    return {"kind": "sequence", "steps": [{"event": _ev("A")}, {"event": _ev("B")}], **extra}


def _all_of(**extra: Any) -> dict[str, Any]:
    return {"kind": "all_of", "items": [_ev("A"), _ev("B")], **extra}


@pytest.mark.parametrize(
    ("pattern", "gap_ms", "ttl_ms", "matches"),
    [
        (_window(HOUR), 50 * MIN, HOUR, 1),
        (_window(HOUR, "tumbling"), 50 * MIN, HOUR, 1),
        (_window(HOUR, "session"), 50 * MIN, HOUR, 1),
        (_window(HOUR), 50 * MIN, HOUR // 2, 0),  # shorter than the window: the count is lost
        (_sequence(within_ms=3 * HOUR), 2 * HOUR, HOUR, 1),  # a deadline protects the state
        (_all_of(within_ms=3 * HOUR), 2 * HOUR, HOUR, 1),
        (_sequence(), 2 * HOUR, HOUR, 0),  # without one, the TTL is the limit
        (_all_of(), 2 * HOUR, HOUR, 0),
        (_sequence(), 2 * HOUR, 24 * HOUR, 1),
    ],
)
def test_two_events_of_a_key(
    pattern: dict[str, Any], gap_ms: int, ttl_ms: int, matches: int
) -> None:
    rule = Rule.model_validate({"id": "r", "name": "r", "partition_by": ["o"], "pattern": pattern})
    engine = Engine(state_ttl_ms=ttl_ms)
    engine.add_rule(rule)
    start = 1000 * HOUR
    n = len(engine.on_event({"o": 1, "t": "A", "v": 1}, start, now_ms=start))
    for now in range(start, start + gap_ms, MIN):
        n += len(engine.on_watermark(now))
    end = start + gap_ms
    n += len(engine.on_event({"o": 1, "t": "B", "v": 1}, end, now_ms=end))
    assert n == matches

"""``rate`` of processing-time rules when the caller's clock and the events' times differ."""

from __future__ import annotations

import json
from typing import Any

import pytest

from patternstudio.engine import Engine
from patternstudio.ir.models import Rule

T0 = 1_700_000_040_000
SLIDING = {"type": "sliding", "size_ms": 60_000}
SESSION = {"type": "session", "gap_ms": 5_000}


def _engine(window: dict[str, Any], **extra: Any) -> Engine:
    pattern = {
        "kind": "window",
        "window": window,
        "field": "v",
        "agg": "rate",
        "op": ">=",
        "value": 0,
    }
    e = Engine()
    e.add_rule(Rule.model_validate({"id": "r", "name": "r", "pattern": pattern, **extra}))
    return e


def _rates(e: Engine, events: list[tuple[int, int]]) -> list[float]:
    """The rate after each ``(event time, clock)``."""
    out = []
    for event_ts, now in events:
        (match,) = e.on_event({"v": 1}, event_ts, now_ms=now)
        out.append(match.details["value"])
    return out


@pytest.mark.parametrize("window", [SLIDING, SESSION], ids=["sliding", "session"])
def test_a_batch_uses_the_spread_of_its_event_times(window: dict[str, Any]) -> None:
    rates = _rates(_engine(window), [(T0 + i * 1000, T0 + 9_000 + i) for i in range(10)])
    assert rates[-1] == pytest.approx(10 / 9)


def test_a_constant_clock_offset_changes_nothing() -> None:
    events = [(T0 - 86_400_000 + i * 1000, T0 + i * 1000) for i in range(10)]
    assert _rates(_engine(SLIDING), events)[-1] == pytest.approx(10 / 9)


def test_event_times_in_any_order() -> None:
    events = [(T0 + (9 - i) * 1000, T0 + i) for i in range(10)]
    assert _rates(_engine(SLIDING), events)[-1] == pytest.approx(10 / 9)


def test_equal_event_times_fall_back_to_the_clock() -> None:
    assert _rates(_engine(SLIDING), [(T0, T0 + i * 1000) for i in range(10)])[-1] == pytest.approx(
        10 / 9
    )


def test_one_wrong_event_time_cannot_hide_a_high_rate() -> None:
    """It can stretch the span to the size of the window, or by one gap of a session."""
    events = [(0, T0), *((T0 + i * 100, T0 + i * 100) for i in range(1, 601))]
    assert _rates(_engine(SLIDING), events)[-1] == pytest.approx(10, rel=0.02)
    assert _rates(_engine(SESSION), events)[-1] == pytest.approx(601 / 64.9)


def test_the_event_times_survive_a_snapshot() -> None:
    events = [(T0 + i * 1000, T0 + 9_000 + i) for i in range(10)]
    for window in (SLIDING, SESSION, {"type": "tumbling", "size_ms": 60_000}):
        e, other = _engine(window), _engine(window)
        _rates(e, events[:5])
        other.restore(json.loads(json.dumps(e.snapshot())))
        assert _rates(other, events[5:]) == _rates(e, events[5:])

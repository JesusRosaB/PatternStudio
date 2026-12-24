"""Accepted late events: windows and sequences place them by timestamp, not by arrival."""

from __future__ import annotations

import json
import random
from typing import Any

import pytest

from patternstudio.engine.engine import Engine
from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule


def _is(t: str) -> dict[str, Any]:
    return {"kind": "cmp", "field": "t", "op": "==", "value": t}


# ------------------------------------------------------------------ windows
def _window(
    window: dict[str, Any], agg: str, op: str, value: float, lateness: int = 60_000
) -> Rule:
    return Rule.model_validate(
        {
            "id": "w",
            "name": "w",
            "pattern": {
                "kind": "window",
                "window": window,
                "field": "v",
                "agg": agg,
                "op": op,
                "value": value,
            },
            "time_semantics": "event",
            "allowed_lateness_ms": lateness,
        }
    )


SLIDING = {"type": "sliding", "size_ms": 1000}
TUMBLING = {"type": "tumbling", "size_ms": 1000}
SESSION = {"type": "session", "gap_ms": 1000}


def _engine(rule: Rule, watermark: int | None = None) -> Engine:
    e = Engine(strict=True)
    e.add_rule(rule)
    if watermark is not None:
        e.on_watermark(watermark)
    return e


def _run(e: Engine, events: list[tuple[int, Any]]) -> list[tuple[int, float]]:
    """``(ts, aggregate)`` of the matches of ``(ts, v)`` events."""
    return [(m.ts_ms, m.details["value"]) for ts, v in events for m in e.on_event({"v": v}, ts)]


@pytest.mark.parametrize("watermark", [None, 0])
@pytest.mark.parametrize(
    ("window", "agg", "op", "value", "events", "expected"),
    [
        # the window that ends at 4500 holds one event, not three
        (SLIDING, "count", ">=", 3, [(5000, 1), (5900, 1), (4500, 1)], []),
        (SLIDING, "max", ">=", 100, [(50_000, 100), (10_000, 1)], [(50_000, 100.0)]),
        # a late event counts in every later evaluation that covers it
        (SLIDING, "count", ">=", 3, [(5000, 1), (5900, 1), (5500, 1), (5950, 1)], [(5950, 4.0)]),
        (SESSION, "count", ">=", 3, [(5000, 1), (4500, 1), (5800, 1)], [(5800, 3.0)]),
        (SESSION, "count", ">=", 2, [(50_000, 1), (10_000, 1)], []),
        # a late event can join two sessions
        (SESSION, "count", ">=", 3, [(5000, 1), (6500, 1), (5700, 1)], [(5700, 3.0)]),
        (
            TUMBLING,
            "count",
            ">=",
            2,
            [(1000, 1), (5000, 1), (1100, 1), (1200, 1)],
            [(1100, 2.0), (1200, 3.0)],
        ),
        # order-dependent aggregates follow the timestamps
        (TUMBLING, "last", ">=", 0, [(1500, 5), (1200, 7)], [(1500, 5.0), (1200, 5.0)]),
        (TUMBLING, "delta", ">", 0, [(1500, 5), (1200, 2)], [(1200, 3.0)]),
        (TUMBLING, "rate", ">", 0, [(1500, 5), (1000, 2)], [(1000, 4.0)]),
    ],
)
def test_window_places_accepted_late_events_by_timestamp(
    window: dict[str, Any],
    agg: str,
    op: str,
    value: float,
    events: list[tuple[int, Any]],
    expected: list[tuple[int, float]],
    watermark: int | None,
) -> None:
    assert _run(_engine(_window(window, agg, op, value), watermark), events) == expected


@pytest.mark.parametrize("window", [SLIDING, TUMBLING, SESSION])
def test_window_agrees_with_a_reference_model_for_every_accepted_event(
    window: dict[str, Any],
) -> None:
    """Random disorder with a trailing watermark: every accepted event sees exactly the accepted
    events of its own window, although old state is pruned."""

    def members(ts: int, seen: list[int]) -> list[int]:
        if window["type"] == "sliding":
            return [t for t in seen if ts - 1000 < t <= ts]
        if window["type"] == "tumbling":
            return [t for t in seen if t // 1000 == ts // 1000]
        ordered = sorted(seen)
        groups: list[list[int]] = [[ordered[0]]]
        for t in ordered[1:]:
            if t - groups[-1][-1] > 1000:
                groups.append([])
            groups[-1].append(t)
        return next(g for g in groups if ts in g)

    rng = random.Random(7)
    dropped = 0
    for _ in range(30):
        lateness, bound = rng.choice([0, 300, 2500]), rng.choice([0, 700])
        e = _engine(_window(window, "count", ">=", 1, lateness))
        seen: list[int] = []
        now, wm = 100_000, None
        for _ in range(120):
            now += rng.choice([0, 50, 400, 1700])
            ts = now - rng.choice([0, 0, 0, 200, 900, 3000])
            got = _run(e, [(ts, 1)])
            if wm is not None and ts < wm - lateness:
                dropped += 1
                assert got == []
            else:
                seen.append(ts)
                assert got == [(ts, float(len(members(ts, seen))))]
            wm = max(seen) - bound - 1
            e.on_watermark(wm)
            if rng.random() < 0.05:
                snap = json.loads(json.dumps(e.snapshot()))
                e = Engine(strict=True)
                e.restore(snap)
        [slot] = e.snapshot()["partitions"]["w"]
        state = slot["state"]
        entries = (
            state["history"] if "history" in state else sum((b[1] for b in state["buckets"]), [])
        )
        horizon = max(seen) - bound - lateness
        assert all(h[0] >= horizon - 25_000 for h in entries)  # old state is freed
    assert dropped > 0


def test_session_activity_without_the_field_still_extends_the_session() -> None:
    e = _engine(_window(SESSION, "count", ">=", 2))
    for ts in range(900, 90_000, 900):
        assert e.on_event({"other": 1}, ts) == []
    assert e.state_size() == 0  # nothing to aggregate yet
    e.on_event({"v": 1}, 100_000)
    for ts in range(100_900, 200_000, 10):
        e.on_event({"other": 1}, ts)
    [slot] = e.snapshot()["partitions"]["w"]
    assert len(slot["state"]["history"]) < 250  # redundant activity is not stored
    [m] = e.on_event({"v": 1}, 200_500)
    assert m.details["value"] == 2.0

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
        None,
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
        None,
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

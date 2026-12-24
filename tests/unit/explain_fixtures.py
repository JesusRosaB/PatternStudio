"""Rules expressing the spec section 1 success examples (shared by the explain tests)."""

from __future__ import annotations

from typing import Any

from patternstudio.ir.models import Rule


def _is(field: str, value: Any) -> dict[str, Any]:
    return {"kind": "cmp", "field": field, "op": "==", "value": value}


def _ev(
    stream: str, where: dict[str, Any] | None = None, alias: str | None = None
) -> dict[str, Any]:
    ev: dict[str, Any] = {"kind": "event", "stream": stream}
    if where is not None:
        ev["where"] = where
    if alias is not None:
        ev["alias"] = alias
    return ev


def rule(pattern: dict[str, Any], **extra: Any) -> Rule:
    data: dict[str, Any] = {"id": "r1", "name": "R1", "pattern": pattern}
    data.update(extra)
    return Rule.model_validate(data)


def login_then_success() -> Rule:
    return rule(
        {
            "kind": "sequence",
            "within_ms": 300_000,
            "steps": [
                {
                    "event": _ev("auth", _is("status", "failure")),
                    "quantifier": {"min": 3, "max": None},
                },
                {"event": _ev("auth", _is("status", "mfa")), "mode": "not"},
                {"event": _ev("auth", _is("status", "success")), "contiguity": "relaxed"},
            ],
        },
        severity="critical",
        partition_by=["user"],
        time_semantics="event",
        allowed_lateness_ms=5000,
        cooldown_ms=60_000,
    )


def rising_temperature() -> Rule:
    return rule(
        {
            "kind": "sequence",
            "within_ms": 60_000,
            "steps": [
                {"event": _ev("sensor", alias="a")},
                {
                    "event": _ev(
                        "sensor",
                        {"kind": "cmp", "field": "temp", "op": ">", "value": {"ref": "a.temp"}},
                        alias="b",
                    )
                },
                {
                    "event": _ev(
                        "sensor",
                        {"kind": "cmp", "field": "temp", "op": ">", "value": {"ref": "b.temp"}},
                        alias="c",
                    ),
                    "contiguity": "strict",
                },
                {
                    "event": _ev(
                        "sensor", {"kind": "cmp", "field": "pressure", "op": ">", "value": 2}
                    )
                },
            ],
        },
        severity="warning",
        partition_by=["device"],
        skip="no_skip",
    )


def missing_payment() -> Rule:
    paid = {
        "kind": "and",
        "items": [
            _is("type", "payment"),
            {"kind": "cmp", "field": "order_id", "op": "==", "value": {"ref": "o.order_id"}},
        ],
    }
    return rule(
        {
            "kind": "sequence",
            "within_ms": 600_000,
            "steps": [
                {"event": _ev("orders", _is("type", "order_created"), alias="o")},
                {"event": _ev("orders", paid), "mode": "not"},
            ],
        },
        severity="warning",
        skip="no_skip",
    )


def busy_customer() -> Rule:
    return rule(
        {
            "kind": "window",
            "stream": "orders",
            "window": {"type": "tumbling", "size_ms": 3_600_000},
            "field": "amount",
            "agg": "avg",
            "op": ">",
            "value": 3,
        },
        partition_by=["customer"],
    )


def correlation() -> Rule:
    return rule(
        {
            "kind": "any_of",
            "items": [
                {
                    "kind": "all_of",
                    "within_ms": 90_000,
                    "items": [
                        _ev("a", {"kind": "cmp", "field": "x", "op": "exists"}),
                        _ev("b", {"kind": "cmp", "field": "y", "op": "in", "value": ["p", "q"]}),
                    ],
                },
                _ev("c"),
            ],
        },
    )

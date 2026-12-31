"""Rule builders shared by the live-path tests."""

from __future__ import annotations

from typing import Any

from patternstudio.ir.models import Rule


def cmp(field: str, op: str, value: Any) -> dict[str, Any]:
    return {"kind": "cmp", "field": field, "op": op, "value": value}


def threshold(rid: str = "hot", value: Any = 30, op: str = ">", **extra: Any) -> dict[str, Any]:
    return {
        "ir_version": 3,
        "id": rid,
        "name": f"name-{rid}",
        "pattern": {"kind": "event", "where": cmp("t", op, value)},
        **extra,
    }


def absence(rid: str = "abs") -> dict[str, Any]:
    """``a`` not followed by ``b`` within 1 s, per ``k``."""
    return {
        "ir_version": 3,
        "id": rid,
        "name": f"name-{rid}",
        "partition_by": ["k"],
        "pattern": {
            "kind": "sequence",
            "within_ms": 1000,
            "steps": [
                {"event": {"kind": "event", "where": cmp("t", "==", "a")}},
                {"event": {"kind": "event", "where": cmp("t", "==", "b")}, "mode": "not"},
            ],
        },
    }


def rule(doc: dict[str, Any]) -> Rule:
    return Rule.model_validate(doc)

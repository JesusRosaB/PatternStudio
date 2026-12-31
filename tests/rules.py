"""Rule bodies for the tests, in the format that the package writes (``ir_version: IR_VERSION``).

Each function returns a whole rule as a dict, with id ``r1`` and a name equal to the id unless
the keyword arguments say otherwise. Keyword arguments that are not part of the pattern are fields
of the rule (``id``, ``name``, ``partition_by``, ``severity``...).
"""

from __future__ import annotations

from typing import Any

from patternstudio.ir import IR_VERSION

_WINDOW_SPEC = frozenset({"size_ms", "gap_ms"})
_WINDOW_NODE = frozenset({"where", "stream", "emit"})


def cmp(field: str, op: str, value: Any = None) -> dict[str, Any]:
    """A comparison, as ``where`` of an event or a step of :func:`sequence`."""
    return {"kind": "cmp", "field": field, "op": op, "value": value}


def _rule(pattern: dict[str, Any], rule: dict[str, Any]) -> dict[str, Any]:
    rule_id = rule.pop("id", "r1")
    return {
        "ir_version": IR_VERSION,
        "id": rule_id,
        "name": rule.pop("name", rule_id),
        "pattern": pattern,
        **rule,
    }


def threshold(field: str, op: str, value: Any, **rule: Any) -> dict[str, Any]:
    """A rule that matches each event whose ``field`` compares ``op`` to ``value``."""
    return _rule({"kind": "event", "where": cmp(field, op, value)}, rule)


def window(kind: str, field: str, agg: str, op: str, value: Any, **spec: Any) -> dict[str, Any]:
    """A window rule: ``kind`` is the window type; ``size_ms`` and ``gap_ms`` go to the window,
    ``where``, ``stream`` and ``emit`` to the node, anything else to the rule."""
    win = {"type": kind, **{k: spec.pop(k) for k in _WINDOW_SPEC & spec.keys()}}
    node = {k: spec.pop(k) for k in _WINDOW_NODE & spec.keys()}
    pattern = {"kind": "window", **node, "window": win, "field": field, "agg": agg, "op": op}
    return _rule(pattern | {"value": value}, spec)


def _step(step: dict[str, Any]) -> dict[str, Any]:
    if "event" in step:
        return step  # a whole step
    if step.get("kind") == "event":
        return {"event": step}
    return {"event": {"kind": "event", "where": step}}  # a predicate


def sequence(*steps: dict[str, Any], within_ms: int | None = None, **rule: Any) -> dict[str, Any]:
    """A sequence rule. Each step is a predicate (see :func:`cmp`), an event node or a whole step."""
    pattern = {"kind": "sequence", "steps": [_step(s) for s in steps], "within_ms": within_ms}
    return _rule(pattern, rule)


PAPER_OPS = (">", "<", ">=", "<=", "==")
PAPER_THRESHOLDS = (0, 5, 10, 50, 100)


def paper_rules(n: int = 250) -> list[dict[str, Any]]:
    """The threshold rules of the 1.0 paper workload: ``value <op> <threshold>``, keyed by
    ``sensor_id``, with the operators and thresholds in turn."""
    return [
        threshold(
            "value",
            PAPER_OPS[i % len(PAPER_OPS)],
            PAPER_THRESHOLDS[i % len(PAPER_THRESHOLDS)],
            id=f"P-STATIC-{i:04d}",
            name=f"bench-rule-{i}",
            description=f"Static baseline rule {i}",
            severity=("info", "warning", "critical")[i % 3],
            tags=["benchmark", "static-baseline", f"batch-{i // 100}"],
            partition_by=["sensor_id"],
        )
        for i in range(n)
    ]

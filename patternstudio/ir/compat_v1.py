"""Compile v1 PatternStudio rule dicts into IR v2 rules."""

from __future__ import annotations

from typing import Any, cast, get_args

from pydantic import ValidationError

from patternstudio.ir.models import (
    AGGREGATORS,
    And,
    Cmp,
    EventNode,
    Not,
    Op,
    Or,
    PatternNode,
    Predicate,
    Rule,
    SequenceNode,
    Step,
    WindowNode,
    WindowSpec,
)
from patternstudio.ir.validate import refusal

# v1 runtime operators / aggregators. v1 evaluates an unknown operator as False and an unknown
# aggregator as 0 (so e.g. `first < 50` alerts on every event in v1). The v1 API never accepts
# them, so, like other unknown operators, the v2-only ones ("exists"; "first", "last",
# "distinct_count") are refused (documented deviation D6 in docs/v1-compat-notes.md).
_OPS = frozenset(get_args(Op)) - {"exists"}
_AGGS = frozenset(AGGREGATORS) - {"first", "last", "distinct_count"}


class UnsupportedV1Rule(ValueError):
    """Raised when a v1 rule uses a shape that cannot be expressed in IR v2."""


def _predicate(logic: dict[str, Any]) -> Predicate:
    ltype = logic.get("type")
    if ltype in ("AND", "OR", "NOT"):
        conds = logic.get("conditions") or []
        if not conds:
            raise UnsupportedV1Rule(f"{ltype} without conditions")
        if ltype == "NOT":
            return Not(item=_predicate(conds[0]))
        items = [_predicate(c) for c in conds]
        return And(items=items) if ltype == "AND" else Or(items=items)
    field = logic.get("field")
    if not field:
        raise UnsupportedV1Rule("condition without field")
    op = logic.get("operator")
    if op not in _OPS:
        raise UnsupportedV1Rule(f"unknown operator: {op!r}")
    return Cmp(field=field, op=cast(Op, op), value=logic.get("value"))


def _window(wtype: str, logic: dict[str, Any]) -> WindowNode:
    if wtype == "session":
        spec = WindowSpec(type="session", gap_ms=int(logic["session_gap_seconds"]) * 1000)
    else:
        spec = WindowSpec(type=cast(Any, wtype), size_ms=int(logic["window_seconds"]) * 1000)
    op = logic["operator"]
    if op not in _OPS:
        raise UnsupportedV1Rule(f"unknown operator: {op!r}")
    agg = logic["aggregator"]
    if agg not in _AGGS:
        raise UnsupportedV1Rule(f"unknown aggregator: {agg!r}")
    return WindowNode(
        window=spec,
        field=logic["field"],
        agg=agg,
        op=cast(Op, op),
        value=logic["value"],
    )


def _pattern(wtype: str, logic: dict[str, Any]) -> PatternNode:
    if wtype == "simple":
        return EventNode(where=_predicate(logic))
    if wtype in ("tumbling", "sliding", "session"):
        try:
            return _window(wtype, logic)
        except KeyError as exc:
            raise UnsupportedV1Rule(f"{wtype}: missing key {exc}") from exc
    if wtype == "sequence":
        try:
            steps = [
                Step(event=EventNode(where=_predicate(s)), contiguity="relaxed")
                for s in logic["steps"]
            ]
            within = int(logic["within_seconds"]) * 1000
        except KeyError as exc:
            raise UnsupportedV1Rule(f"sequence: missing key {exc}") from exc
        return SequenceNode(steps=steps, within_ms=within)
    if wtype == "join":
        raise UnsupportedV1Rule(
            "join: not supported in v2 (use a sequence whose second step has a ref to the first)"
        )
    raise UnsupportedV1Rule(f"unknown window_type: {wtype!r}")


def compile_v1(rule: dict[str, Any], key_field: str = "sensor_id") -> Rule:
    """Compile a v1 rule dict into an IR v2 ``Rule``."""
    pattern = _pattern(str(rule.get("window_type")), rule.get("logic") or {})
    try:
        return Rule(
            id=rule["id"],
            name=rule["name"],
            description=rule.get("description", ""),
            severity=rule.get("severity", "info"),
            enabled=rule.get("enabled", True),
            tags=list(rule.get("tags") or []),
            pattern=pattern,
            partition_by=[key_field],
            time_semantics="processing",
            skip="skip_past_last",
        )
    except ValidationError as exc:
        reason = refusal(exc)
        if reason is None:
            raise
        raise UnsupportedV1Rule(reason) from exc

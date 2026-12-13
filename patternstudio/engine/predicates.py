"""Predicate evaluation (port of v1 ``EnhancedPatternEngine._compare`` semantics).

Numeric operators convert both sides with ``float()``, so booleans compare as numbers
(``True == 1``, ``False < 0.5``), consistent with partition keys, where ``True``, ``1`` and
``1.0`` share one partition (``patternstudio.engine.engine.normalize_key_part``).
"""

from __future__ import annotations

import re
from functools import lru_cache
from typing import Any

from patternstudio.ir.models import And, Cmp, Not, Or, Predicate, Ref

_EPS = 1e-9


@lru_cache(maxsize=512)
def _regex(pattern: str) -> re.Pattern[str]:
    return re.compile(pattern)


def compare(value: Any, op: str, target: Any) -> bool:
    """Compare ``value`` with ``target`` using ``op``. Never raises."""
    try:
        return _compare(value, op, target)
    except (ValueError, TypeError, OverflowError, re.error):
        return False


def _compare(value: Any, op: str, target: Any) -> bool:
    if op == "exists":
        return value is not None
    try:
        if op in (">", "<", ">=", "<=", "==", "!="):
            a = float(value)
            b = float(target)
            if op == ">":
                return a > b
            if op == "<":
                return a < b
            if op == ">=":
                return a >= b
            if op == "<=":
                return a <= b
            if op == "==":
                return abs(a - b) < _EPS
            return abs(a - b) >= _EPS
        if op == "between":
            if isinstance(target, list) and len(target) == 2:
                return bool(target[0] <= float(value) <= target[1])
            return False
        value_s = str(value)
        target_s = str(target)
        if op == "regex":
            return _regex(target_s).search(value_s) is not None
        if op == "in":
            if isinstance(target, list):
                return value_s in [str(x) for x in target]
            return value_s in target_s
        if op == "contains":
            return target_s in value_s
        if op == "starts_with":
            return value_s.startswith(target_s)
        if op == "ends_with":
            return value_s.endswith(target_s)
    except (ValueError, TypeError):
        if op == "==":
            return str(value) == str(target)
        if op == "!=":
            return str(value) != str(target)
    return False


_MISSING = object()


def _last_bound(alias: str, bindings: dict[str, list[dict[str, Any]]]) -> dict[str, Any] | None:
    events = bindings.get(alias)
    return events[-1] if events else None


def _resolve_ref(ref: str, bindings: dict[str, list[dict[str, Any]]]) -> Any:
    alias, sep, name = ref.partition(".")
    if not sep:
        return _MISSING
    ev = _last_bound(alias, bindings)
    if ev is None:
        return _MISSING
    val = ev.get(name)
    return _MISSING if val is None else val


def _resolve_field(
    field: str, event: dict[str, Any], bindings: dict[str, list[dict[str, Any]]]
) -> Any:
    alias, sep, name = field.partition(".")
    if sep and alias in bindings:
        ev = _last_bound(alias, bindings)
        if ev is None:
            return _MISSING
        val = ev.get(name)
    else:
        val = event.get(field)
    return _MISSING if val is None else val


def evaluate(
    pred: Predicate | None,
    event: dict[str, Any],
    bindings: dict[str, list[dict[str, Any]]] | None = None,
) -> bool:
    """Evaluate ``pred`` against ``event``; ``None`` predicate is True."""
    if pred is None:
        return True
    b = bindings or {}
    if isinstance(pred, And):
        return all(evaluate(p, event, b) for p in pred.items)
    if isinstance(pred, Or):
        return any(evaluate(p, event, b) for p in pred.items)
    if isinstance(pred, Not):
        return not evaluate(pred.item, event, b)
    if isinstance(pred, Cmp):
        value = _resolve_field(pred.field, event, b)
        if pred.op == "exists":
            return value is not _MISSING
        if value is _MISSING:
            return False
        target = pred.value
        if isinstance(target, Ref):
            target = _resolve_ref(target.ref, b)
            if target is _MISSING:
                return False
        return compare(value, pred.op, target)
    return False

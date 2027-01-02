"""Numeric threshold index for single-comparison stateless rules (Plan 2, Task 5).

Many rules of the form ``field OP threshold`` (``OP`` in ``> >= < <=``, finite numeric
threshold) on the same field are answered with one ``float()`` of the event value and one
``bisect`` per operator instead of one predicate call per rule.

Exactness with :func:`patternstudio.engine.predicates.compare`: ``compare`` computes
``float(value) OP float(threshold)`` when both are JSON numbers (``int`` or ``float``, not
``bool``) and is false otherwise (R9: no text or boolean is read as a number).
:func:`event_number` performs the same ``float(value)`` (``None`` for a value that is not a
number and when ``float()`` overflows), and
:meth:`ThresholdIndex.matching` answers ``value OP t`` for every entry with the same IEEE
comparisons (``bisect`` only uses ``<``): ties follow ``>``/``>=`` exactly, ``-0.0 == 0.0``,
``inf``/``-inf`` values compare as usual and ``NaN`` matches nothing.
"""

from __future__ import annotations

import math
from bisect import bisect_left, bisect_right
from collections.abc import Sequence
from typing import Any

from patternstudio.ir.models import Cmp, Predicate

INDEX_ENABLED = True
"""Read by ``Engine()`` at construction; ``False`` gives the plain Task 4 dispatch."""

INDEX_OPS = frozenset({">", ">=", "<", "<="})


def index_term(pred: Predicate | None) -> tuple[str, str, float] | None:
    """``(field, op, threshold)`` if ``pred`` is a ``Cmp`` the index answers exactly.

    Only ``int``/``float`` targets (not ``bool``, strings or ``Ref``) whose ``float()`` is
    finite qualify; everything else keeps the predicate path.
    """
    if not isinstance(pred, Cmp) or pred.op not in INDEX_OPS:
        return None
    target = pred.value
    if type(target) is not int and type(target) is not float:
        return None
    try:
        threshold = float(target)
    except OverflowError:
        return None
    if not math.isfinite(threshold):
        return None
    return pred.field, pred.op, threshold


def event_number(value: Any) -> float | None:
    """``float(value)`` as ``compare`` computes it; ``None`` when no comparison can hold: the
    value is not a JSON number (text, ``bool``, ``None``...) or ``float()`` overflows.

    Exceptions ``compare`` does not swallow propagate (the engine counts them as rule
    errors, as the predicate path does).
    """
    kind = type(value)
    if kind is float:  # the common cases first, one check each
        return value  # type: ignore[no-any-return]
    if kind is int:
        try:
            return float(value)
        except OverflowError:
            return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        return float(value)
    except OverflowError:
        return None


class ThresholdIndex:
    """Entries ``(entry_index, op, threshold)``; ``matching(v)`` lists those with ``v op t``."""

    __slots__ = ("_ge_i", "_ge_t", "_gt_i", "_gt_t", "_le_i", "_le_t", "_lt_i", "_lt_t")

    def __init__(self, entries: Sequence[tuple[int, str, float]]) -> None:
        per_op: dict[str, list[tuple[float, int]]] = {op: [] for op in INDEX_OPS}
        for entry_index, op, threshold in entries:
            if op not in per_op:
                raise ValueError(f"unsupported operator for ThresholdIndex: {op!r}")
            threshold = float(threshold)
            if not math.isfinite(threshold):
                raise ValueError(f"threshold must be finite, got {threshold!r}")
            per_op[op].append((threshold, entry_index))
        for pairs in per_op.values():
            pairs.sort()
        self._gt_t, self._gt_i = _split(per_op[">"])
        self._ge_t, self._ge_i = _split(per_op[">="])
        self._lt_t, self._lt_i = _split(per_op["<"])
        self._le_t, self._le_i = _split(per_op["<="])

    def matching(self, value: float) -> list[int]:
        """Entry indices whose predicate holds for ``value``, ascending."""
        if math.isnan(value):  # every comparison with NaN is False
            return []
        out = self._gt_i[: bisect_left(self._gt_t, value)]  # t < value
        out += self._ge_i[: bisect_right(self._ge_t, value)]  # t <= value
        out += self._lt_i[bisect_right(self._lt_t, value) :]  # t > value
        out += self._le_i[bisect_left(self._le_t, value) :]  # t >= value
        out.sort()
        return out


def _split(pairs: list[tuple[float, int]]) -> tuple[list[float], list[int]]:
    return [t for t, _ in pairs], [i for _, i in pairs]

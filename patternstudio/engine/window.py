"""Window matcher: tumbling / sliding / session aggregations (v1 semantics).

The aggregate is evaluated on **every** event that passes ``stream`` and ``where`` and a match
is emitted whenever ``op(agg, value)`` holds (not on window close), so the matcher has no
deadlines. State is pruned lazily in ``on_event``.

History entries are ``[ts_ms, number | None]``: like v1, every event carrying the field is
recorded (so ``rate`` spans first to last entry, non-numeric ones included), but only entries
with a number feed the aggregate. v1 numeric rule: ``float(str(value))`` succeeds; booleans,
lists, dicts and non-numeric strings are ignored. Deviation: non-finite results (nan/inf) are
ignored too, to keep the state JSON-safe.

An aggregate that cannot be computed on finite inputs (``OverflowError`` in ``fmean`` /
``variance`` on values near ``1e308``, ...) or whose result is not finite (``sum`` overflowing
to ``inf``) is treated as **no match** for that event: no exception escapes and ``details``
never carry ``inf``/``nan`` (strict JSON). The event stays in the history (it is a valid
value); later events are evaluated normally and match again once the aggregate is finite.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any

from patternstudio.engine.aggregates import aggregate
from patternstudio.engine.match import RawMatch
from patternstudio.engine.matcher import MatchContext, register_matcher
from patternstudio.engine.predicates import Compiled, compare, compile_predicate
from patternstudio.ir.models import Rule, WindowNode

History = list[list[Any]]


def _to_number(value: Any) -> float | None:
    try:
        num = float(str(value))
    except (ValueError, TypeError):
        return None
    return num if math.isfinite(num) else None


@dataclass(frozen=True)
class WindowMatcher:
    node: WindowNode
    where: Compiled = field(init=False, repr=False, compare=False)  # compiled once

    def __post_init__(self) -> None:
        object.__setattr__(self, "where", compile_predicate(self.node.where))

    @property
    def streams(self) -> frozenset[str]:
        return frozenset({self.node.stream})

    def new_state(self) -> dict[str, Any]:
        wtype = self.node.window.type
        if wtype == "tumbling":
            return {"buckets": []}  # [[bucket_start, history], ...]
        if wtype == "session":
            return {"history": [], "last_ts": 0}
        return {"history": []}

    def _add(self, history: History, event: dict[str, Any], ts_ms: int) -> None:
        value = event.get(self.node.field)
        if value is not None:
            history.append([ts_ms, _to_number(value)])

    def _history(self, state: dict[str, Any], ts_ms: int, event: dict[str, Any]) -> History:
        spec = self.node.window
        if spec.type == "tumbling":
            size = spec.size_ms or 1
            start = ts_ms - ts_ms % size
            buckets: list[list[Any]] = state["buckets"]
            bucket = next((b for b in buckets if b[0] == start), None)
            if bucket is None:
                bucket = [start, []]
                buckets.append(bucket)
            self._add(bucket[1], event, ts_ms)
            newest = max(b[0] for b in buckets)
            buckets[:] = [b for b in buckets if b[0] >= newest - size]  # keep current + previous
            history: History = bucket[1]
            return history
        history = state["history"]
        if spec.type == "session":
            last_ts = state["last_ts"]
            if last_ts > 0 and ts_ms - last_ts > (spec.gap_ms or 0):
                history.clear()
            self._add(history, event, ts_ms)
            state["last_ts"] = ts_ms
            return history
        self._add(history, event, ts_ms)
        cutoff = ts_ms - (spec.size_ms or 0)
        history[:] = [h for h in history if h[0] > cutoff]
        return history

    def on_event(
        self,
        state: dict[str, Any],
        event: dict[str, Any],
        ts_ms: int,
        stream: str,
        ctx: MatchContext,
    ) -> list[RawMatch]:
        node = self.node
        if stream != node.stream or not self.where(event, None):
            return []
        history = self._history(state, ts_ms, event)
        if not history:
            return []
        values = [h[1] for h in history if h[1] is not None]
        if not values:
            return []
        try:
            result = aggregate(node.agg, values, [h[0] for h in history])
        except (OverflowError, ValueError, ZeroDivisionError):
            return []  # e.g. fsum/variance overflow on huge finite values: no match
        if not math.isfinite(result) or not compare(result, node.op, node.value):
            return []
        return [
            RawMatch(
                ts_ms=ts_ms,
                events={"_": [dict(event)]},
                event_ts={"_": [ts_ms]},
                details={"agg": node.agg, "value": float(result), "count": len(values)},
                event_ids={} if ctx.event_id is None else {"_": [ctx.event_id]},
            )
        ]

    def next_deadline(self, state: dict[str, Any]) -> int | None:
        return None

    def on_watermark(self, state: dict[str, Any], ts_ms: int, ctx: MatchContext) -> list[RawMatch]:
        return []

    def is_empty(self, state: dict[str, Any]) -> bool:
        if "buckets" in state:
            return all(not b[1] for b in state["buckets"])
        return not state["history"]  # session: last_ts is irrelevant without history

    def snapshot_state(self, state: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for key, val in state.items():
            if key == "buckets":
                out[key] = [[b[0], [list(h) for h in b[1]]] for b in val]
            elif key == "history":
                out[key] = [list(h) for h in val]
            else:
                out[key] = val
        return out

    def restore_state(self, data: dict[str, Any]) -> dict[str, Any]:
        return self.snapshot_state(data)  # deep copy of the same JSON shape


@register_matcher("window")
def _build_window(rule: Rule, node: WindowNode) -> WindowMatcher:
    return WindowMatcher(node)

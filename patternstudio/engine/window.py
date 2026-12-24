"""Window matcher: tumbling / sliding / session aggregations (v1 semantics for ordered input).

The aggregate is evaluated on **every** event that passes ``stream`` and ``where`` and a match
is emitted whenever ``op(agg, value)`` holds (not on window close), so the matcher has no
deadlines. State is pruned lazily in ``on_event``.

**Out-of-order events** are placed by timestamp, whatever their arrival order. An event is
evaluated against its own window: sliding, the entries with ``ts - size < t <= ts``; tumbling,
everything received so far for its bucket; session, everything received so far for its session
(a late event can join two sessions into one). ``first``, ``last``, ``delta`` and ``rate``
follow the timestamps too. For event-time rules the state keeps whatever an event that the
lateness filter still accepts can need (down to ``watermark - allowed_lateness_ms``; before the
first watermark, newest event - ``allowed_lateness_ms``). **Limitation:** a late event is
evaluated once, at its own position. Sliding windows that end at events already seen are not
evaluated again, so if the late event was the one that would have made such a window match,
that match is not emitted; later events do see it. Processing-time rules expect the clock as
time: they keep one window (tumbling: the current and the previous bucket).

History entries are ``[ts_ms, number | None]``: like v1, every event carrying the field is
recorded in timestamp order (so ``rate`` spans first to last entry, non-numeric ones included), but only entries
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
from bisect import bisect_right
from dataclasses import dataclass, field
from operator import itemgetter
from typing import Any

from patternstudio.engine.aggregates import aggregate
from patternstudio.engine.match import RawMatch
from patternstudio.engine.matcher import MatchContext, register_matcher
from patternstudio.engine.predicates import Compiled, compare, compile_predicate
from patternstudio.ir.models import Rule, WindowNode

History = list[list[Any]]

_TS = itemgetter(0)
_MARK = 1  # third item of a session entry that only records activity (event without the field)


def _to_number(value: Any) -> float | None:
    try:
        num = float(str(value))
    except (ValueError, TypeError):
        return None
    return num if math.isfinite(num) else None


@dataclass(frozen=True)
class WindowMatcher:
    node: WindowNode
    event_time: bool = False
    lateness: int = 0  # allowed_lateness_ms of event-time rules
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
            return {"history": []}  # also [ts, None, mark] for events without the field
        return {"history": []}

    @staticmethod
    def _insert(history: History, entry: list[Any]) -> int:
        """Insert ``entry`` in timestamp order (after equal ones); its index."""
        if not history or history[-1][0] <= entry[0]:  # in order: the usual case
            history.append(entry)
            return len(history) - 1
        i = bisect_right(history, entry[0], key=_TS)
        history.insert(i, entry)
        return i

    def _horizon(self, newest: int, ctx: MatchContext) -> int:
        """No event older than this is expected: state that only serves older ones is freed."""
        if not self.event_time:
            return newest
        return (newest if ctx.watermark is None else ctx.watermark) - self.lateness

    def _entries(
        self, state: dict[str, Any], ts_ms: int, event: dict[str, Any], ctx: MatchContext
    ) -> History:
        """Record ``event`` and return the entries of its window; prunes the state."""
        value = event.get(self.node.field)
        entry = None if value is None else [ts_ms, _to_number(value)]
        spec = self.node.window
        if spec.type == "tumbling":
            return self._tumbling(state["buckets"], spec.size_ms or 1, ts_ms, entry, ctx)
        if spec.type == "session":
            return self._session(state["history"], spec.gap_ms or 0, ts_ms, entry, ctx)
        size = spec.size_ms or 0
        history: History = state["history"]
        if entry is not None:
            self._insert(history, entry)
        if not history:
            return []
        newest = max(history[-1][0], ts_ms)
        first = bisect_right(history, ts_ms - size, key=_TS)
        window = history[first : bisect_right(history, ts_ms, key=_TS)]
        del history[: bisect_right(history, self._horizon(newest, ctx) - size, key=_TS)]
        return window

    def _tumbling(
        self,
        buckets: list[list[Any]],
        size: int,
        ts_ms: int,
        entry: list[Any] | None,
        ctx: MatchContext,
    ) -> History:
        start = ts_ms - ts_ms % size
        bucket = next((b for b in buckets if b[0] == start), None)
        if bucket is None:
            bucket = [start, []]
            buckets.append(bucket)
        if entry is not None:
            self._insert(bucket[1], entry)
        newest = max(b[0] for b in buckets)
        if self.event_time:  # keep every bucket an accepted event can still fall in
            horizon = self._horizon(max(newest, ts_ms), ctx)
            buckets[:] = [b for b in buckets if b[0] + size > horizon]
        else:
            buckets[:] = [b for b in buckets if b[0] >= newest - size]  # current + previous
        return list(bucket[1])

    def _session(
        self, history: History, gap: int, ts_ms: int, entry: list[Any] | None, ctx: MatchContext
    ) -> History:
        # an event without the field is activity: it extends the session, with a mark
        i = self._insert(history, [ts_ms, None, _MARK] if entry is None else entry)
        lo, hi = i, i + 1
        while lo > 0 and history[lo][0] - history[lo - 1][0] <= gap:
            lo -= 1
        while hi < len(history) and history[hi][0] - history[hi - 1][0] <= gap:
            hi += 1
        window = [h for h in history[lo:hi] if len(h) == 2]
        for j in (i + 1, i, i - 1):  # drop marks that no longer hold a session together
            if (
                0 < j < len(history) - 1
                and len(history[j]) > 2
                and history[j + 1][0] - history[j - 1][0] <= gap
            ):
                del history[j]
        # drop the leading sessions that no expected event can join
        limit = self._horizon(history[-1][0], ctx) - gap
        cut = 0
        for j, h in enumerate(history):
            if h[0] >= limit:
                break
            if j + 1 == len(history) or history[j + 1][0] - h[0] > gap:
                cut = j + 1
        del history[:cut]
        return window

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
        history = self._entries(state, ts_ms, event, ctx)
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
        return all(len(h) > 2 for h in state["history"])  # activity marks alone hold nothing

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
        state = self.snapshot_state(data)  # deep copy of the same JSON shape
        for history in (
            [state["history"]] if "history" in state else [b[1] for b in state["buckets"]]
        ):
            history.sort(key=_TS)  # older snapshots hold them in arrival order
        return state


@register_matcher("window")
def _build_window(rule: Rule, node: WindowNode) -> WindowMatcher:
    event_time = rule.time_semantics == "event"
    return WindowMatcher(node, event_time, rule.allowed_lateness_ms if event_time else 0)

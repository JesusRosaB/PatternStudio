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
that match is not emitted; later events do see it.

**Processing-time rules** expect the time of a clock, which normally grows. It can still step back:
the clock is corrected, or one event of an event-time worker is far ahead. The state (``"at"``:
time of the last event) therefore keeps what is within one window of the last **two** events and
drops the rest, older or newer. One event far ahead costs nothing, and after a correction the
window fills again from the first event, instead of waiting for time to catch up.

``rate`` is the one aggregate that divides by time, and the clock says little about events that
were sent in one batch. For processing-time rules the clock still decides which events are in the
window, but the time ``rate`` divides by is the greater of their spread on the clock and the
spread of the events' own times (``_rate_times``). A producer clock that is wrong by a constant
does not matter. One wrong time cannot hide a high rate: the spread of the events' times counts up
to the size of the window (session: every step between them up to the gap).

History entries are ``[ts_ms, number | None]``: like v1, every event carrying the field is
recorded in timestamp order (so ``rate`` spans first to last entry, non-numeric ones included),
but only entries with a number feed the aggregate. A ``rate`` rule in processing time adds the
event's own time when it differs: ``[ts_ms, number | None, 0, event_ts]``. v1 numeric rule:
``float(str(value))`` succeeds; booleans, lists, dicts and non-numeric strings are ignored.
Deviation: non-finite results (nan/inf) are ignored too, to keep the state JSON-safe.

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
from itertools import pairwise
from operator import itemgetter
from typing import Any

from patternstudio.engine.aggregates import aggregate
from patternstudio.engine.match import RawMatch
from patternstudio.engine.matcher import MatchContext, register_matcher
from patternstudio.engine.predicates import Compiled, check_regex, compare, compile_predicate
from patternstudio.ir.models import Rule, WindowNode

History = list[list[Any]]
Span = tuple[int, int | None]

_TS = itemgetter(0)
_MARK = 1  # third item of a session entry that only records activity (event without the field)


def _is_mark(entry: list[Any]) -> bool:
    return len(entry) > 2 and entry[2] == _MARK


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
        if self.node.op == "regex":
            check_regex(str(self.node.value))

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

    def _span(self, state: dict[str, Any], ts_ms: int, newest: int, ctx: MatchContext) -> Span:
        """``(oldest, newest)`` time an event is still expected at (newest ``None``: no limit):
        state that only serves other times is freed."""
        if self.event_time:
            return (newest if ctx.watermark is None else ctx.watermark) - self.lateness, None
        last = state.get("at", ts_ms)
        state["at"] = ts_ms
        return min(last, ts_ms), max(last, ts_ms)

    def _entries(
        self, state: dict[str, Any], ts_ms: int, event: dict[str, Any], ctx: MatchContext
    ) -> History:
        """Record ``event`` and return the entries of its window; prunes the state."""
        value = event.get(self.node.field)
        entry = None if value is None else [ts_ms, _to_number(value)]
        if (
            entry is not None
            and self.node.agg == "rate"
            and not self.event_time
            and ctx.event_ts not in (None, ts_ms)
        ):
            entry += [0, ctx.event_ts]
        spec = self.node.window
        if spec.type == "tumbling":
            return self._tumbling(state, spec.size_ms or 1, ts_ms, entry, ctx)
        if spec.type == "session":
            return self._session(state, spec.gap_ms or 0, ts_ms, entry, ctx)
        size = spec.size_ms or 0
        history: History = state["history"]
        if entry is not None:
            self._insert(history, entry)
        if not history:
            return []
        newest = max(history[-1][0], ts_ms)
        first = bisect_right(history, ts_ms - size, key=_TS)
        window = history[first : bisect_right(history, ts_ms, key=_TS)]
        lo, hi = self._span(state, ts_ms, newest, ctx)
        if hi is not None:
            del history[bisect_right(history, hi + size, key=_TS) :]
        del history[: bisect_right(history, lo - size, key=_TS)]
        return window

    def _tumbling(
        self,
        state: dict[str, Any],
        size: int,
        ts_ms: int,
        entry: list[Any] | None,
        ctx: MatchContext,
    ) -> History:
        buckets: list[list[Any]] = state["buckets"]
        start = ts_ms - ts_ms % size
        bucket = next((b for b in buckets if b[0] == start), None)
        if bucket is None:
            bucket = [start, []]
            buckets.append(bucket)
        if entry is not None:
            self._insert(bucket[1], entry)
        newest = max(b[0] for b in buckets)
        # keep every bucket an accepted event can still fall in
        lo, hi = self._span(state, ts_ms, max(newest, ts_ms), ctx)
        buckets[:] = [b for b in buckets if b[0] + size > lo and (hi is None or b[0] <= hi)]
        return list(bucket[1])

    def _session(
        self,
        state: dict[str, Any],
        gap: int,
        ts_ms: int,
        entry: list[Any] | None,
        ctx: MatchContext,
    ) -> History:
        history: History = state["history"]
        # an event without the field is activity: it extends the session, with a mark
        i = self._insert(history, [ts_ms, None, _MARK] if entry is None else entry)
        lo, hi = i, i + 1
        while lo > 0 and history[lo][0] - history[lo - 1][0] <= gap:
            lo -= 1
        while hi < len(history) and history[hi][0] - history[hi - 1][0] <= gap:
            hi += 1
        window = [h for h in history[lo:hi] if not _is_mark(h)]
        for j in (i + 1, i, i - 1):  # drop marks that no longer hold a session together
            if (
                0 < j < len(history) - 1
                and _is_mark(history[j])
                and history[j + 1][0] - history[j - 1][0] <= gap
            ):
                del history[j]
        # drop the leading sessions that no expected event can join
        oldest, newest = self._span(state, ts_ms, history[-1][0], ctx)
        limit = oldest - gap
        cut = 0
        for j, h in enumerate(history):
            if h[0] >= limit:
                break
            if j + 1 == len(history) or history[j + 1][0] - h[0] > gap:
                cut = j + 1
        del history[:cut]
        if newest is not None:  # and the sessions that start after the last events
            for j in range(len(history) - 1, 0, -1):
                if history[j][0] <= newest + gap:
                    break
                if history[j][0] - history[j - 1][0] > gap:
                    del history[j:]
        return window

    def _rate_times(self, history: History) -> list[int]:
        """The times ``rate`` divides by (first to last); see the module doc."""
        times = [h[0] for h in history]
        if self.node.agg != "rate" or not any(len(h) > 3 for h in history):
            return times
        own = sorted(h[3] if len(h) > 3 else h[0] for h in history)
        spec = self.node.window
        if spec.type == "session":
            gap = spec.gap_ms or 0
            spread = sum(min(b - a, gap) for a, b in pairwise(own))
        else:
            spread = min(own[-1] - own[0], spec.size_ms or 0)
        return times if spread <= times[-1] - times[0] else [0, spread]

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
            result = aggregate(node.agg, values, self._rate_times(history))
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
        return all(_is_mark(h) for h in state["history"])  # activity marks alone hold nothing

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

    def shift_state(self, state: dict[str, Any], ms: int) -> None:
        """Nothing: a window is the last minutes of the clock, whether the worker ran or not."""


@register_matcher("window")
def _build_window(rule: Rule, node: WindowNode) -> WindowMatcher:
    event_time = rule.time_semantics == "event"
    return WindowMatcher(node, event_time, rule.allowed_lateness_ms if event_time else 0)

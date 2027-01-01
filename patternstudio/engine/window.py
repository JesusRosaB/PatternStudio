"""Window matcher: tumbling / sliding / session aggregations.

**When a window alerts** (``WindowNode.emit``, R8 of 3.0):

* ``every_event`` (sliding windows, and rules upgraded from 2.x): the aggregate is evaluated on
  every event that passes ``stream`` and ``where``, and a match is emitted whenever
  ``op(agg, value)`` holds. The matcher has no deadlines. State is pruned lazily in ``on_event``,
  and dropped by the engine when its newest entry has left the window (``expires_at``): a key that
  never comes back costs one window, not a TTL.
* ``on_close`` (the default of new tumbling and session windows): events only fill the window. A
  window *closes* at its end: tumbling ``bucket start + size_ms``, session ``last event +
  gap_ms``. Its close is a deadline (``next_deadline`` and ``next_alert_deadline``): in processing
  time it fires once the watermark (the clock) reaches the end, in event time once it reaches
  ``end + allowed_lateness_ms`` (P7), when every event that the lateness filter still accepts
  belongs to a later window; later events of the window are late and counted as such. At the close
  the final aggregate decides: one match with ``ts_ms`` = the end, or none; the window is then
  gone. The match binds the last event of the window (greatest timestamp, the later one of equal
  ones), so its ``match_id`` names one window. An open window is never pruned before it closes.
  In processing time an event that comes after the close of its window, because the clock stepped
  back, opens that window again, which closes at the next watermark.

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

History entries are ``[ts_ms, number]``, in timestamp order, for the events whose field holds a
JSON number (R11 of 3.0): an ``int`` or a ``float``, not a ``bool``, that is finite as a
``float`` (no nan/inf, nor an int too large for a float), so the state stays JSON-safe. Any other
value (text such as ``"75"``, a boolean, a list, an object, ``null``) is recorded like a missing
field: not at all, except as an activity mark of a session. ``rate`` therefore spans the first
to the last numeric entry. 2.x also recorded ``[ts_ms, None]`` for the other values; restoring a
snapshot of version 1 drops them (:func:`patternstudio.engine.engine.convert_v1`).

An aggregate that cannot be computed on finite inputs (``OverflowError`` in ``fmean`` /
``variance`` on values near ``1e308``, ...) or whose result is not finite (``sum`` overflowing
to ``inf``) is treated as **no match** for that event: no exception escapes and ``details``
never carry ``inf``/``nan`` (strict JSON). The event stays in the history (it is a valid
value); later events are evaluated normally and match again once the aggregate is finite.
"""

from __future__ import annotations

import copy
import math
import sys
from bisect import bisect_right
from dataclasses import dataclass, field
from operator import itemgetter
from typing import Any

from patternstudio.engine.aggregates import aggregate
from patternstudio.engine.match import RawMatch
from patternstudio.engine.matcher import (
    MatchContext,
    expiry_margin,
    register_matcher,
    value_bytes,
)
from patternstudio.engine.predicates import Compiled, check_regex, compare, compile_predicate
from patternstudio.ir.models import Rule, WindowNode

History = list[list[Any]]
Span = tuple[int, int | None]

_TS = itemgetter(0)
MARK = 1  # third item of a session entry that only records activity (no number in the field)
# ``on_close``: the last event of a window, ``[ts_ms, event, event_id]``; the third item of a
# tumbling bucket, and one per session in ``state["lasts"]`` (in timestamp order)
Last = list[Any]


_sizeof = sys.getsizeof
_TS_BYTES = _sizeof(2**40)
"""A time in ms."""
_ENTRY_BYTES = _sizeof([0, 0.0]) + _TS_BYTES + _sizeof(0.0) + 8
"""A history entry ``[ts_ms, number]``, and its place in the history."""


def _last_bytes(last: Last) -> int:
    """Estimated bytes of the last event of a window, ``[ts_ms, event, event_id]``."""
    return _sizeof(last) + _TS_BYTES + value_bytes(last[1]) + value_bytes(last[2])


def _to_number(value: Any) -> float | None:
    """``value`` as a finite ``float`` if it is a JSON number, else ``None``: text is no number."""
    if type(value) is bool or not isinstance(value, (int, float)):
        return None
    try:
        num = float(value)
    except OverflowError:  # an int beyond float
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

    @property
    def on_close(self) -> bool:
        """Whether the window alerts once, at its close (validation allows it for tumbling and
        session windows only)."""
        return self.node.emit == "on_close" and self.node.window.type != "sliding"

    @property
    def alerts_by_time(self) -> bool:
        """A close can alert; a window that alerts at every event never alerts by time."""
        return self.on_close

    def new_state(self) -> dict[str, Any]:
        wtype = self.node.window.type
        if wtype == "tumbling":
            return {"buckets": []}  # [[bucket_start, history(, last)], ...]
        if wtype == "session":
            if self.on_close:
                return {"history": [], "lasts": []}
            return {"history": []}  # also [ts, None, MARK] for events without a number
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
        number = _to_number(event.get(self.node.field))
        entry = None if number is None else [ts_ms, number]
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
        # an event without a number is activity: it extends the session, with a mark
        i = self._insert(history, [ts_ms, None, MARK] if entry is None else entry)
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
        if self.on_close:
            return window  # an open session goes only when it closes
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
        if self.on_close:
            self._fill(state, event, ts_ms, ctx)
            return []
        history = self._entries(state, ts_ms, event, ctx)
        last = [ts_ms, event, ctx.event_id]
        match = self._evaluate(history, ts_ms, last)
        return [] if match is None else [match]

    def _evaluate(
        self, history: History, ts_ms: int, last: Last | None, *, close: bool = False
    ) -> RawMatch | None:
        """The match of a window that holds ``history``, at ``ts_ms``, binding ``last``. The match
        of a ``close`` names the end of its window in its ``match_id`` (``branch`` ``close@<end>``):
        two closes that bind the same last event, or one that binds the event of an earlier
        every-event alert, are different alerts, while the same close raised again after a restart
        keeps its id, so the consumers drop it as a repeat (R24)."""
        if not history:
            return None
        node = self.node
        values = [h[1] for h in history]  # numbers only (R11)
        try:
            result = aggregate(node.agg, values, [h[0] for h in history])
        except (OverflowError, ValueError, ZeroDivisionError):
            return None  # e.g. fsum/variance overflow on huge finite values: no match
        if not math.isfinite(result) or not compare(result, node.op, node.value):
            return None
        if last is None:  # a hand-built state without its last event: bind the last entry
            last = [history[-1][0], {}, None]
        event_ts, event, event_id = last
        return RawMatch(
            ts_ms=ts_ms,
            events={"_": [dict(event)]},
            event_ts={"_": [event_ts]},
            details={"agg": node.agg, "value": float(result), "count": len(values)},
            event_ids={} if event_id is None else {"_": [event_id]},
            branch=f"close@{ts_ms}" if close else "",
        )

    # ------------------------------------------------------------------ on_close
    def _fill(
        self, state: dict[str, Any], event: dict[str, Any], ts_ms: int, ctx: MatchContext
    ) -> None:
        """Record ``event`` in its open window; nothing is pruned before the window closes."""
        number = _to_number(event.get(self.node.field))
        entry = None if number is None else [ts_ms, number]
        last: Last = [ts_ms, dict(event), ctx.event_id]
        spec = self.node.window
        if spec.type == "tumbling":
            size = spec.size_ms or 1
            start = ts_ms - ts_ms % size
            buckets: list[list[Any]] = state["buckets"]
            bucket = next((b for b in buckets if b[0] == start), None)
            if bucket is None:
                if entry is None:
                    return  # a window without a number never alerts
                bucket = [start, [], None]
                buckets.append(bucket)
            if entry is not None:
                self._insert(bucket[1], entry)
            if len(bucket) < 3:
                bucket.append(None)
            if bucket[2] is None or bucket[2][0] <= ts_ms:
                bucket[2] = last
            return
        gap = spec.gap_ms or 0
        self._session(state, gap, ts_ms, entry, ctx)
        history: History = state["history"]
        # the session that holds ``ts_ms`` now (its own entry may be gone as a mark in between)
        lo = hi = max(bisect_right(history, ts_ms, key=_TS) - 1, 0)
        while lo > 0 and history[lo][0] - history[lo - 1][0] <= gap:
            lo -= 1
        while hi + 1 < len(history) and history[hi + 1][0] - history[hi][0] <= gap:
            hi += 1
        first, final = history[lo][0], history[hi][0]
        lasts: list[Last] = state.setdefault("lasts", [])
        inside = [r for r in lasts if first <= r[0] <= final]
        keep = max(inside, key=_TS) if inside else None
        if keep is None or keep[0] <= ts_ms:
            keep = last
        lasts[:] = sorted([r for r in lasts if not first <= r[0] <= final] + [keep], key=_TS)

    def _closes(self, state: dict[str, Any]) -> list[int]:
        """The ends of the open windows, in time order (``on_close`` only)."""
        spec = self.node.window
        if spec.type == "tumbling":
            size = spec.size_ms or 1
            return sorted(b[0] + size for b in state["buckets"])
        gap = spec.gap_ms or 0
        history: History = state["history"]
        return [
            h[0] + gap
            for j, h in enumerate(history)
            if j + 1 == len(history) or history[j + 1][0] - h[0] > gap
        ]

    def closes(self, state: dict[str, Any]) -> list[int]:
        """The ends of the windows of ``state`` that are still to close (snapshot ``closes``)."""
        return self._closes(state) if self.on_close else []

    def next_deadline(self, state: dict[str, Any]) -> int | None:
        if not self.on_close:
            return None
        ends = self._closes(state)
        return ends[0] + self.lateness if ends else None

    def next_alert_deadline(self, state: dict[str, Any]) -> int | None:
        return self.next_deadline(state)

    def on_watermark(self, state: dict[str, Any], ts_ms: int, ctx: MatchContext) -> list[RawMatch]:
        """Close every window whose end (+ lateness in event time) is at or before ``ts_ms``."""
        if not self.on_close:
            return []
        out: list[RawMatch] = []
        spec = self.node.window
        due = ts_ms - self.lateness  # the latest end that closes now
        if spec.type == "tumbling":
            size = spec.size_ms or 1
            buckets: list[list[Any]] = state["buckets"]
            for bucket in sorted((b for b in buckets if b[0] + size <= due), key=_TS):
                buckets.remove(bucket)
                last = bucket[2] if len(bucket) > 2 else None
                match = self._evaluate(bucket[1], bucket[0] + size, last, close=True)
                if match is not None:
                    out.append(match)
            return out
        gap = spec.gap_ms or 0
        history: History = state["history"]
        lasts: list[Last] = state.setdefault("lasts", [])
        while history:
            k = 0
            while k + 1 < len(history) and history[k + 1][0] - history[k][0] <= gap:
                k += 1
            final = history[k][0]
            if final + gap > due:
                break
            session = [h for h in history[: k + 1] if len(h) == 2]
            del history[: k + 1]
            mine = [r for r in lasts if r[0] <= final]
            lasts[:] = [r for r in lasts if r[0] > final]
            match = self._evaluate(session, final + gap, mine[-1] if mine else None, close=True)
            if match is not None:
                out.append(match)
        return out

    def is_empty(self, state: dict[str, Any]) -> bool:
        if "buckets" in state:
            return all(not b[1] for b in state["buckets"])
        return all(len(h) > 2 for h in state["history"])  # activity marks alone hold nothing

    def expires_at(self, state: dict[str, Any]) -> int | None:
        """When the newest entry has left every window that an event can still ask for."""
        spec = self.node.window
        if spec.type == "tumbling":
            length = spec.size_ms or 1
            end = max(b[0] for b in state["buckets"]) + length
        elif spec.type == "session":
            length = spec.gap_ms or 0
            end = state["history"][-1][0] + length + 1
        else:
            length = spec.size_ms or 0
            end = state["history"][-1][0] + length
        margin = expiry_margin(length, event_time=self.event_time, lateness_ms=self.lateness)
        return int(end + margin)

    def state_bytes(self, state: dict[str, Any]) -> int:
        """Estimated bytes of ``state`` (R30): a constant per history entry, the containers, and
        the last event of each open window of ``on_close``."""
        n = _sizeof(state) + _TS_BYTES  # ``at``, if any
        history = state.get("history")
        if history is not None:
            n += _sizeof(history) + len(history) * _ENTRY_BYTES
        buckets = state.get("buckets")
        if buckets is not None:
            n += _sizeof(buckets)
            for bucket in buckets:
                n += _sizeof(bucket) + _TS_BYTES + _sizeof(bucket[1])
                n += len(bucket[1]) * _ENTRY_BYTES
                if len(bucket) > 2 and bucket[2] is not None:
                    n += _last_bytes(bucket[2])
        lasts = state.get("lasts")
        if lasts is not None:
            n += _sizeof(lasts) + sum(_last_bytes(last) for last in lasts)
        return n

    def snapshot_state(self, state: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for key, val in state.items():
            if key == "buckets":
                out[key] = [[b[0], [list(h) for h in b[1]], *(copy.deepcopy(b[2:]))] for b in val]
            elif key == "history":
                out[key] = [list(h) for h in val]
            elif key == "lasts":
                out[key] = copy.deepcopy(val)
            else:
                out[key] = val
        return out

    def restore_state(self, data: dict[str, Any]) -> dict[str, Any]:
        state = self.snapshot_state(data)  # deep copy of the same JSON shape
        for history in (
            [state["history"]] if "history" in state else [b[1] for b in state["buckets"]]
        ):
            for h in history:  # version 2 holds numbers only (convert_v1 rewrote version 1)
                if len(h) == 2 and _to_number(h[1]) is None:
                    raise ValueError(f"invalid snapshot: a window entry without a number: {h!r}")
            history.sort(key=_TS)  # older snapshots hold them in arrival order
        lasts = [b[2] for b in state.get("buckets", ()) if len(b) > 2 and b[2] is not None]
        lasts += state.get("lasts", [])
        for last in lasts:
            if not (
                isinstance(last, list)
                and len(last) == 3
                and type(last[0]) is int
                and isinstance(last[1], dict)
            ):
                raise ValueError(f"invalid snapshot: not the last event of a window: {last!r}")
        if "lasts" in state:
            state["lasts"].sort(key=_TS)
        elif self.on_close and self.node.window.type == "session":
            state["lasts"] = []
        return state

    def shift_state(self, state: dict[str, Any], ms: int) -> None:
        """Nothing: a window is the last minutes of the clock, whether the worker ran or not."""


@register_matcher("window")
def _build_window(rule: Rule, node: WindowNode) -> WindowMatcher:
    event_time = rule.time_semantics == "event"
    return WindowMatcher(node, event_time, rule.allowed_lateness_ms if event_time else 0)

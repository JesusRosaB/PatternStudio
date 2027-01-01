"""Sequence matcher: per-partition NFA runs (contiguity, quantifiers, skip, within).

Semantics (Task 7; ``mode="not"`` steps, deadlines and expiry are Task 8):

* **Runs.** Each partition keeps a list of partial matches ("runs") in start order. A new run
  starts at every event that can be bound by the first takeable step (step 0, or a later one
  when leading steps are optional). Contiguity does not apply to a run's first event.
* **Position.** A run is at ``(step, count)``: ``count`` events are bound to ``step`` so far.
  When ``count`` reaches the step's ``max`` the run moves to ``(step + 1, 0)``. Steps without
  a quantifier are ``{min: 1, max: 1}``; ``max=None`` is unbounded; ``min=0`` is optional.
* **Contiguity** belongs to a step and applies to **every** event bound to it (entering the
  step and each further loop iteration). ``strict`` binds only the event immediately after
  the run's previous event; "immediately" counts every event this matcher receives for the
  partition, on any of its streams (the ``fresh`` flag records whether the run consumed the
  previous event). ``relaxed`` skips non-matching events and binds the first match (no
  branching). ``any`` forks: one copy binds the event, the original keeps waiting. Forks
  multiply: an ``any`` loop can double the runs of one start on every matching event (2^k),
  so growth is exponential and only contained by ``MAX_RUNS``; under ``no_skip`` one event can
  then emit up to ~``MAX_RUNS`` matches.
* **Choice.** At most one transition is taken per run and event. When the event could both
  loop on the current step and enter a later one, a greedy quantifier (default) loops, a
  reluctant one (``greedy=False``) moves on. Only an ``any`` transition forks. Hence a greedy
  unbounded loop whose predicate also accepts the next step's events (e.g. ``A, (t exists)
  {1,inf}, C``) starves the next step forever: use ``until`` or a reluctant quantifier.
* **until** is checked first while a run is inside a loop (``count >= 1``), under the loop's
  contiguity, on any stream. It closes the loop and is **never bound to the loop** (if
  ``count < min`` the run dies). The run moves to the next step and the until event is then
  offered to it as a fresh move (same option resolution, so optional steps may be skipped):
  if it binds there it is bound to that step (``B+ until C, C`` matches ``A B C``), otherwise
  it is consumed as an unbound terminator. An unbound terminator completes a match only if
  the run was not accepting before it (otherwise that match was already emitted). Closing via
  ``until`` never leaves a waiting fork, even under ``any`` contiguity.
* **Death.** A run that does not consume an event dies when every transition still open to it
  is ``strict``; otherwise it waits (and is no longer ``fresh``).
* **within_ms.** An event with ``ts - start_ts > within_ms`` (equal is valid) is outside the
  window of a run. In a processing-time rule it drops the run. In an event-time rule an older
  event may still arrive, so the run stays and the event is invisible to it (not bound, not
  "between" for a guard, no effect on strict contiguity); the watermark expires the run. Before
  the first watermark there is nothing to wait for, so such a run is dropped by an event more
  than ``within_ms + grace`` after its start. Runs also expire on the watermark: a run's
  deadline is ``start_ts + within_ms + grace`` (``grace`` =
  ``allowed_lateness_ms`` for event-time rules, else 0, so every event the lateness filter
  still accepts has had its chance); ``next_deadline`` is the
  earliest one and ``on_watermark(wm)`` resolves runs whose deadline is ``<= wm`` (a watermark
  ``wm`` promises no further events with ``ts <= wm``). Both prunings count in
  ``stats["runs_expired"]``.
* **not between steps** (Task 8). ``not`` steps are not NFA positions: they are guards on the
  gap before the next match step. A guard is active while the run could still take the next
  match step without binding anything else: at ``(i, 0)`` the guards before step ``i``; and,
  as soon as step ``i``'s ``min`` is met (also for an optional step, or inside a loop), the
  guards before step ``i + 1`` (and so on through optional steps). An event that the run does
  **not** consume and that satisfies an active guard (its stream and ``where``, Refs resolved
  against the run's bindings) kills the run; for ``any`` contiguity this kills the waiting copy
  only. An event bound by the run is never "between". Consequence: ``A, B+, not X, C`` dies on
  ``A B X B C`` (the gap opens with the first B; a loop does not reopen it). A ``not`` step's
  contiguity and quantifier are ignored. A sequence must start with a match step.
* **Trailing not** (absence; validation requires ``within_ms``). A run that becomes accepting
  is not emitted: it turns ``pending`` and binds nothing more (a trailing optional step or
  loop before the ``not`` closes at the first accepting point). A trailing-guard event with
  ``last_ts <= ts <= start_ts + within_ms`` cancels it. When the watermark reaches its deadline
  (``start_ts + within_ms + grace``) it emits a match whose ``ts_ms`` is ``start_ts +
  within_ms`` (when the absence became true, not when it was confirmed) with
  ``details={"duration_ms": within_ms, "absent": True}``. Pending runs are exempt from lazy
  ``within`` pruning: only the watermark resolves them (an event after the window does not
  fire them early). Per event, existing runs are handled first, then a new run may start, so
  an event can cancel a run **and** start a new one (heartbeat: ``[hb, not hb] within 30 s``
  keeps one run per device, armed at the last heartbeat). On the watermark the skip strategy
  applies to the fired runs in deadline order (``start_ts``, then arrival): ``no_skip`` emits
  all; ``skip_to_next`` the first per first event (dropping runs that share it);
  ``skip_past_last`` emits a run and drops every run that started at or before that run's
  **last bound event** (by timestamp, then arrival); runs started later survive and fire on
  their own deadlines. So the result does not depend on whether one watermark or several
  resolve the runs.
* **Out-of-order input — KNOWN LIMITATION.** Event-time rules match in **arrival order**;
  ``allowed_lateness_ms`` only bounds dropping, it does not reorder (no reorder buffer: a true
  ``A(1000) -> B(2000)`` arriving as ``B, A`` is missed; see spec section 9). To avoid
  backwards matches, an event whose ts is before the run's last bound event is invisible to
  that run: it is neither bound nor "between" for a guard, and it does not affect strict
  contiguity.
* **Completion.** A run that consumed the event (bind or until) and is now accepting (all
  remaining steps satisfied/optional) emits a match at that event. There is no lookahead: a
  trailing optional step or trailing greedy loop completes at the first opportunity; under
  ``skip_past_last``/``skip_to_next`` later iterations are not bound (``A B?`` on ``A B``
  emits ``{step_0: [A]}``; ``A B+`` on ``A B B B`` emits ``b=[B@1]``). Use ``no_skip`` (the run
  keeps going and emits again), or end the pattern with a non-optional terminator step.
  A deadline-based close for trailing loops is left for later (Task 8 machinery).
* **Skip** (after the matches of one event, in run start order): ``no_skip`` emits every
  completion and keeps all runs that can continue. ``skip_past_last`` emits only the
  earliest-started completion and drops every run that started at or before the match's last
  event: all of them, except runs with a later ``start_ts`` when that event is late.
  ``skip_to_next`` emits the first completion per first event and drops all runs
  sharing an emitted match's first event.
* **Cap.** At most ``MAX_RUNS`` runs per partition; the oldest are evicted and counted in
  ``stats["runs_evicted"]``. A repeating step without ``max`` holds at most its
  ``max_run_events`` events in one run (R26; the rule states it, 1 000 by default), clamped to the
  engine option ``max_run_events_cap`` (``MAX_RUN_EVENTS_CAP``) but never below the step's
  ``min``: a run that would bind one more to that step is dropped, logged and counted in
  ``stats["runs_capped"]``, and the engine reports it as an overflow. Steps with a ``max`` are
  bounded by it and never overflow. Without the bound an unbounded
  quantifier without ``within_ms`` grows for ever, and under ``no_skip`` each event costs
  (and emits) the product of runs and events per run.

State (JSON-safe): ``{"seq": int, "runs": [run, ...]}``; ``seq`` numbers this partition's events.
A run is ``{"start_ts", "start_seq", "last_ts", "last_seq", "end_ts", "step", "count", "fresh",
"pending", "events": {alias: [event]}, "ts": {alias: [ts]}, "ids": {alias: [event_id]}}``;
``last_seq``/``end_ts`` are the number and ts of the last event the run consumed (``last_ts``
that of the last one it bound); ``step`` indexes the *match* steps only; the alias of a step is
``event.alias`` or
``f"step_{i}"`` with ``i`` its index in ``node.steps`` (``not`` steps included). ``ids`` holds
the caller-given ``event_id`` of each bound event (``MatchContext.event_id``), parallel to
``ts``; a list may be shorter than its ``ts`` list (or the alias, or ``ids`` itself, missing, as
in snapshots taken before Plan 2 Task 6): the missing positions are ``None``.
"""

from __future__ import annotations

import copy
import sys
from dataclasses import dataclass, field
from typing import Any

from patternstudio.engine.match import EventId, RawMatch
from patternstudio.engine.matcher import (
    DEFAULT_MAX_RUN_EVENTS_CAP,
    MatchContext,
    register_matcher,
    value_bytes,
)
from patternstudio.engine.predicates import Compiled, compile_predicate
from patternstudio.ir.models import DEFAULT_MAX_RUN_EVENTS, Rule, SequenceNode, Step

_sizeof = sys.getsizeof
_PARTS = ("events", "ts", "ids")
_RUN_BYTES = _sizeof(
    dict.fromkeys(
        (*_PARTS, "start_ts", "start_seq", "step", "count", "fresh", "pending", "last_ts"),
    )
    | {"last_seq": 0, "end_ts": 0}
) + 3 * _sizeof({"a": []})
"""A run: its dict and the three dicts of its bound events, times and ids."""
_ALIAS_BYTES = 3 * _sizeof([])
"""A step that a run bound events to: its list in each of the three dicts."""
_BOUND_BYTES = 3 * 8 + _sizeof(2**40)
"""A bound event: its place in the three lists, and its time (the times of the run itself are those
of its events). The event and its id are counted apart."""

MAX_RUNS = 1000

MAX_RUN_EVENTS_CAP = DEFAULT_MAX_RUN_EVENTS_CAP
"""Default of the engine option ``max_run_events_cap``: the ``max_run_events`` of a step is
clamped to it."""

Run = dict[str, Any]
Option = tuple[int, int, str]  # (step bound, its new count, contiguity of that step)
Guard = tuple[str, Compiled]  # (stream, compiled where) of a ``not`` step


def _run_bound(step: Step) -> tuple[int, int] | None:
    """``(max_run_events, min)`` of a repeating step without ``max``; ``None`` for the others."""
    q = step.quantifier
    if q is None or q.max is not None:
        return None
    stated = DEFAULT_MAX_RUN_EVENTS if q.max_run_events is None else q.max_run_events
    return stated, q.min


def _bounds(step: Step) -> tuple[int, int | None]:
    q = step.quantifier
    return (1, 1) if q is None else (q.min, q.max)


def _below_max(count: int, mx: int | None) -> bool:
    return mx is None or count < mx


def _start_of(run: Run) -> tuple[int, int]:
    return run["start_ts"], run["start_seq"]


def _end_of(run: Run) -> tuple[int, int]:
    """Ts and number of the last event ``run`` consumed (with fallbacks for older snapshots)."""
    old = {"end_ts": run.get("last_ts", run["start_ts"]), "last_seq": run["start_seq"]}
    whole = {**old, **run}
    return whole["end_ts"], whole["last_seq"]


@dataclass(frozen=True)
class SequenceMatcher:
    node: SequenceNode
    skip: str
    max_runs: int = MAX_RUNS
    grace: int = 0  # allowed_lateness_ms for event-time rules, added to every deadline
    event_time: bool = False
    rule_id: str = ""
    # derived in __post_init__: match steps, their index in node.steps, and the guards
    # (``not`` steps) before each match step; ``guards[len(steps)]`` are the trailing ones.
    # Predicates are compiled here once: ``wheres[i]``/``untils[i]`` belong to ``steps[i]``.
    steps: list[Step] = field(init=False, repr=False, compare=False)
    orig: list[int] = field(init=False, repr=False, compare=False)
    guards: list[list[Guard]] = field(init=False, repr=False, compare=False)
    wheres: list[Compiled] = field(init=False, repr=False, compare=False)
    untils: list[Compiled | None] = field(init=False, repr=False, compare=False)
    # per match step: the ``max_run_events`` of a step without ``max`` (else None), and its min
    bounds: list[tuple[int, int] | None] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        steps: list[Step] = []
        orig: list[int] = []
        guards: list[list[Guard]] = [[]]
        for i, step in enumerate(self.node.steps):
            if step.mode == "not":
                guards[-1].append((step.event.stream, compile_predicate(step.event.where)))
            else:
                steps.append(step)
                orig.append(i)
                guards.append([])
        wheres = [compile_predicate(s.event.where) for s in steps]
        untils: list[Compiled | None] = [
            None if s.quantifier is None or s.quantifier.until is None
            else compile_predicate(s.quantifier.until)
            for s in steps
        ]  # fmt: skip
        object.__setattr__(self, "steps", steps)
        object.__setattr__(self, "orig", orig)
        object.__setattr__(self, "guards", guards)
        object.__setattr__(self, "wheres", wheres)
        object.__setattr__(self, "untils", untils)
        object.__setattr__(self, "bounds", [_run_bound(s) for s in steps])

    @property
    def streams(self) -> frozenset[str]:
        return frozenset(s.event.stream for s in self.node.steps)

    def _alias(self, i: int) -> str:
        return self.steps[i].event.alias or f"step_{self.orig[i]}"

    # ------------------------------------------------------------- guards
    def _active_guards(self, i: int, c: int) -> list[Guard]:
        """``not`` steps guarding the gap(s) a run at ``(i, c)`` could close next."""
        steps = self.steps
        active = list(self.guards[i]) if c == 0 else []
        while i < len(steps) and c >= _bounds(steps[i])[0]:
            i, c = i + 1, 0
            active.extend(self.guards[i])
        return active

    @staticmethod
    def _hits(guards: list[Guard], event: dict[str, Any], stream: str, run: Run) -> bool:
        return any(stream == g_stream and where(event, run["events"]) for g_stream, where in guards)

    def _blocked(self, run: Run, event: dict[str, Any], stream: str) -> bool:
        guards = self._active_guards(run["step"], run["count"])
        return bool(guards) and self._hits(guards, event, stream, run)

    # ------------------------------------------------------------- positions
    def _normalize(self, i: int, c: int) -> tuple[int, int]:
        steps = self.steps
        while i < len(steps) and not _below_max(c, _bounds(steps[i])[1]):
            i, c = i + 1, 0
        return i, c

    def _accepting(self, i: int, c: int) -> bool:
        steps = self.steps
        if i >= len(steps):
            return True
        if c < _bounds(steps[i])[0]:
            return False
        return all(_bounds(s)[0] == 0 for s in steps[i + 1 :])

    def _can_wait(self, i: int, c: int) -> bool:
        """True if some transition still open to ``(i, c)`` is not strict."""
        steps = self.steps
        while i < len(steps):
            mn, mx = _bounds(steps[i])
            if _below_max(c, mx) and steps[i].contiguity != "strict":
                return True
            if c < mn:
                return False
            i, c = i + 1, 0
        return False

    def _option(
        self, i: int, c: int, event: dict[str, Any], stream: str, binds: Run, fresh: bool
    ) -> Option | None:
        """Preferred transition binding ``event`` from ``(i, c)``, or None."""
        steps = self.steps
        if i >= len(steps):
            return None
        step = steps[i]
        where = self.wheres[i]
        mn, mx = _bounds(step)

        def loop() -> Option | None:
            if (
                _below_max(c, mx)
                and (fresh or step.contiguity != "strict")
                and stream == step.event.stream
                and where(event, binds)
            ):
                return (i, c + 1, step.contiguity)
            return None

        def onward() -> Option | None:
            return self._option(i + 1, 0, event, stream, binds, fresh) if c >= mn else None

        greedy = step.quantifier is None or step.quantifier.greedy
        first, second = (loop, onward) if greedy else (onward, loop)
        return first() or second()

    def _until(self, run: Run, event: dict[str, Any]) -> bool | None:
        """None: no until fired; True: loop closed; False: closed before min (run dies)."""
        i, c = run["step"], run["count"]
        if i >= len(self.steps) or c == 0:
            return None
        step = self.steps[i]
        q = step.quantifier
        until = self.untils[i]
        if q is None or until is None:
            return None
        if step.contiguity == "strict" and not run["fresh"]:
            return None
        if not until(event, run["events"]):
            return None
        closed: bool = c >= q.min
        return closed

    # ------------------------------------------------------------- transitions
    @staticmethod
    def _copy(run: Run) -> Run:
        new = dict(run)
        new["events"] = {a: list(evs) for a, evs in run["events"].items()}
        new["ts"] = {a: list(ts) for a, ts in run["ts"].items()}
        new["ids"] = {a: list(ids) for a, ids in run.get("ids", {}).items()}
        return new

    def _bind(
        self, run: Run, opt: Option, event: dict[str, Any], ts_ms: int, event_id: EventId
    ) -> Run:
        j, count, _ = opt
        new = self._copy(run)
        alias = self._alias(j)
        new["events"].setdefault(alias, []).append(event)  # ``on_event``'s own copy, shared
        ts_list: list[int] = new["ts"].setdefault(alias, [])
        ts_list.append(ts_ms)
        if event_id is not None:  # a missing trailing id means None: pad, then append
            ids: list[EventId] = new["ids"].setdefault(alias, [])
            ids.extend([None] * (len(ts_list) - 1 - len(ids)))
            ids.append(event_id)
        new["step"], new["count"] = self._normalize(j, count)
        new["fresh"] = True
        new["last_ts"] = ts_ms
        return new

    def _advance(
        self, run: Run, event: dict[str, Any], ts_ms: int, stream: str, ctx: MatchContext
    ) -> list[tuple[Run, bool]]:
        """Successors of ``run`` for ``event`` as ``(run, consumed_event)`` pairs."""
        event_id = ctx.event_id
        within = self.node.within_ms
        last_ts: int = run["last_ts"] if "last_ts" in run else run["start_ts"]  # Task 7 states
        if ts_ms < last_ts:
            return [(run, False)]  # out of order: before the run's last binding, invisible
        if within is not None and ts_ms - run["start_ts"] > within:
            return [(run, False)]  # after the run's window, which a late event may still complete
        if run.get("pending"):
            if self._hits(self.guards[-1], event, stream, run):
                return []  # absence violated: cancelled
            return [(run, False)]
        closed = self._until(run, event)
        if closed is not None:
            if not closed:
                return []
            new = self._copy(run)
            new["step"], new["count"] = self._normalize(run["step"] + 1, 0)
            new["fresh"] = True
            # the until event is offered to the next step(s) as a fresh move
            nxt = self._option(new["step"], 0, event, stream, new["events"], True)
            if nxt is not None:
                if self._full(nxt, ctx):
                    return []
                return [(self._bind(new, nxt, event, ts_ms, event_id), True)]
            # nothing was bound: a run that was already accepting emitted this very match when
            # it bound its last event, so closing the loop is not a new completion
            return [(new, not self._accepting(run["step"], run["count"]))]
        opt = self._option(run["step"], run["count"], event, stream, run["events"], run["fresh"])
        if opt is None:
            if not self._can_wait(run["step"], run["count"]) or self._blocked(run, event, stream):
                return []
            run["fresh"] = False
            return [(run, False)]
        if self._full(opt, ctx):
            return []
        out = [(self._bind(run, opt, event, ts_ms, event_id), True)]
        if opt[2] == "any" and not self._blocked(run, event, stream):
            run["fresh"] = False
            out.append((run, False))
        return out

    def _full(self, opt: Option, ctx: MatchContext) -> bool:
        """True (and counted) if the move ``opt`` would bind more events to its step than the step
        may hold (module doc, Cap): the run must be dropped."""
        step, count, _ = opt
        bound = self.bounds[step]
        if bound is None:
            return False
        stated, floor = bound
        limit = max(min(stated, ctx.max_run_events_cap), floor)
        if count <= limit:
            return False
        ctx.run_capped(self.rule_id, limit)
        return True

    def _start(
        self, event: dict[str, Any], ts_ms: int, stream: str, seq: int, event_id: EventId
    ) -> Run | None:
        opt = self._option(0, 0, event, stream, {}, True)
        if opt is None:
            return None
        empty: Run = {"start_ts": ts_ms, "start_seq": seq, "step": 0, "count": 0}
        empty.update({"fresh": True, "pending": False, "events": {}, "ts": {}, "ids": {}})
        return self._bind(empty, opt, event, ts_ms, event_id)

    def _match(self, run: Run, ts_ms: int, absent: bool = False) -> RawMatch:
        details: dict[str, Any] = {"duration_ms": ts_ms - run["start_ts"]}
        if absent:
            details["absent"] = True
        return RawMatch(
            ts_ms=ts_ms,
            events={a: [dict(e) for e in evs] for a, evs in run["events"].items()},
            event_ts={a: list(ts) for a, ts in run["ts"].items()},
            details=details,
            event_ids={a: list(ids) for a, ids in run.get("ids", {}).items()},
        )

    def _apply_skip(
        self, succ: list[tuple[Run, bool]], ts_ms: int, seq: int
    ) -> tuple[list[RawMatch], list[Run]]:
        n = len(self.steps)
        done: list[Run] = []
        for r, consumed in succ:
            if consumed:
                r["last_seq"], r["end_ts"] = seq, ts_ms  # consumed runs are fresh copies
            if consumed and self._accepting(r["step"], r["count"]):
                if self.guards[-1]:
                    r["pending"] = True  # trailing not: wait for the watermark
                else:
                    done.append(r)
        alive = [r for r, _ in succ if r.get("pending") or r["step"] < n]
        if not done:
            return [], alive
        if self.skip == "skip_past_last":
            # drop every run started at or before this event, the match's last one: all of them,
            # unless the event is late
            return [self._match(done[0], ts_ms)], [r for r in alive if r["start_ts"] > ts_ms]
        if self.skip == "skip_to_next":
            emitted: list[Run] = []
            starts: set[int] = set()
            for r in done:
                if r["start_seq"] not in starts:
                    starts.add(r["start_seq"])
                    emitted.append(r)
            keep = [r for r in alive if r["start_seq"] not in starts]
            return [self._match(r, ts_ms) for r in emitted], keep
        return [self._match(r, ts_ms) for r in done], alive  # no_skip

    # ------------------------------------------------------------- protocol
    def new_state(self) -> dict[str, Any]:
        return {"seq": 0, "runs": []}

    def on_event(
        self,
        state: dict[str, Any],
        event: dict[str, Any],
        ts_ms: int,
        stream: str,
        ctx: MatchContext,
    ) -> list[RawMatch]:
        state["seq"] += 1
        seq: int = state["seq"]
        runs: list[Run] = state["runs"]
        within = self.node.within_ms
        # event time: a late event may still complete the run, the watermark expires it
        if within is not None and not (self.event_time and ctx.watermark is not None):
            limit = within + self.grace
            kept = [r for r in runs if r.get("pending") or ts_ms - r["start_ts"] <= limit]
            if len(kept) < len(runs):
                ctx.incr("runs_expired", len(runs) - len(kept))
            runs = kept
        succ: list[tuple[Run, bool]] = []
        event = dict(event)  # one shallow copy, shared by every run that binds it
        for run in runs:
            succ.extend(self._advance(run, event, ts_ms, stream, ctx))
        started = self._start(event, ts_ms, stream, seq, ctx.event_id)
        if started is not None:
            succ.append((started, True))
        matches, alive = self._apply_skip(succ, ts_ms, seq)
        excess = len(alive) - self.max_runs
        if excess > 0:
            del alive[:excess]  # oldest first: runs are kept in start order
            ctx.incr("runs_evicted", excess)
        state["runs"] = alive
        return matches

    def next_deadline(self, state: dict[str, Any]) -> int | None:
        """Earliest ``start_ts + within_ms + grace`` (absence to fire / run to expire), or None."""
        within = self.node.within_ms
        runs: list[Run] = state["runs"]
        if within is None or not runs:
            return None
        earliest: int = min(r["start_ts"] for r in runs)
        return earliest + within + self.grace

    @property
    def alerts_by_time(self) -> bool:
        """Only a sequence that ends with ``not`` alerts by time; other runs just expire."""
        return self.node.within_ms is not None and bool(self.guards[-1])

    def next_alert_deadline(self, state: dict[str, Any]) -> int | None:
        """The deadline of the earliest pending run (waiting for its absence), or None."""
        within = self.node.within_ms
        if within is None:
            return None
        starts = [r["start_ts"] for r in state["runs"] if r.get("pending")]
        if not starts:
            return None
        earliest: int = min(starts)
        return earliest + within + self.grace

    def on_watermark(self, state: dict[str, Any], ts_ms: int, ctx: MatchContext) -> list[RawMatch]:
        within = self.node.within_ms
        if within is None:
            return []
        runs: list[Run] = state["runs"]
        horizon = ts_ms - within - self.grace  # runs with start_ts <= horizon are due
        due = [r for r in runs if r["start_ts"] <= horizon]
        rest = [r for r in runs if r["start_ts"] > horizon]
        fired = [r for r in due if r.get("pending")]
        fired.sort(key=_start_of)  # deadline order
        if len(due) > len(fired):
            ctx.incr("runs_expired", len(due) - len(fired))
        emitted: list[Run] = []
        if self.skip == "no_skip":
            emitted = fired
        elif self.skip == "skip_to_next":
            starts: set[int] = set()
            for r in fired:
                if r["start_seq"] not in starts:
                    starts.add(r["start_seq"])
                    emitted.append(r)
            rest = [r for r in rest if r["start_seq"] not in starts]
        else:  # skip_past_last: drop runs started at or before the match's last bound event
            cutoff: tuple[int, int] | None = None
            for r in fired:
                if cutoff is None or _start_of(r) > cutoff:
                    emitted.append(r)
                    end = _end_of(r)
                    cutoff = end if cutoff is None else max(cutoff, end)
            if cutoff is not None:
                rest = [r for r in rest if _start_of(r) > cutoff]
        state["runs"] = rest
        return [self._match(r, r["start_ts"] + within, absent=True) for r in emitted]

    def is_empty(self, state: dict[str, Any]) -> bool:
        return not state["runs"]

    def expires_at(self, state: dict[str, Any]) -> int | None:
        return None  # an open run has a deadline, or no limit at all

    def state_bytes(self, state: dict[str, Any]) -> int:
        """Estimated bytes of ``state`` (R30): a constant per run, per step it bound events to and
        per bound event, and the events and ids themselves, once each even where runs share them."""
        runs: list[Run] = state["runs"]
        bound = [evs for run in runs for evs in run["events"].values()]
        events = {id(e): e for evs in bound for e in evs}
        ids = {id(i): i for run in runs for b in run.get("ids", {}).values() for i in b}
        ids.pop(id(None), None)
        return (
            _sizeof(state)
            + _sizeof(runs)
            + len(runs) * _RUN_BYTES
            + len(bound) * _ALIAS_BYTES
            + sum(map(len, bound)) * _BOUND_BYTES
            + sum(map(value_bytes, events.values()))
            + sum(map(_sizeof, ids.values()))
        )

    def snapshot_state(self, state: dict[str, Any]) -> dict[str, Any]:
        return {"seq": state["seq"], "runs": copy.deepcopy(state["runs"])}

    def restore_state(self, data: dict[str, Any]) -> dict[str, Any]:
        return {"seq": int(data["seq"]), "runs": copy.deepcopy(data["runs"])}

    def shift_state(self, state: dict[str, Any], ms: int) -> None:
        for run in state["runs"]:  # not ``ts``: when the events arrived does not change
            for name in ("start_ts", "last_ts", "end_ts"):
                if name in run:
                    run[name] += ms


@register_matcher("sequence")
def _build_sequence(rule: Rule, node: SequenceNode) -> SequenceMatcher:
    if node.steps[0].mode == "not":
        raise ValueError("a sequence must start with a 'match' step")
    event_time = rule.time_semantics == "event"
    grace = rule.allowed_lateness_ms if event_time else 0
    return SequenceMatcher(node, rule.skip, MAX_RUNS, grace, event_time, rule.id)

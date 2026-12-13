"""Sequence matcher: per-partition NFA runs (contiguity, quantifiers, skip, within).

Semantics (Task 7; ``mode="not"`` steps are Task 8):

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
  it is consumed as an unbound terminator. Closing via ``until`` never leaves a waiting fork,
  even under ``any`` contiguity.
* **Death.** A run that does not consume an event dies when every transition still open to it
  is ``strict``; otherwise it waits (and is no longer ``fresh``).
* **within_ms.** Before handling an event, runs with ``ts - start_ts > within_ms`` are dropped
  (equal is valid). Pruning is lazy, so ``next_deadline`` is ``None``.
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
  event, i.e. all of them. ``skip_to_next`` emits the first completion per first event and
  drops all runs sharing an emitted match's first event.
* **Cap.** At most ``MAX_RUNS`` runs per partition; the oldest are evicted and counted in
  ``stats["runs_evicted"]``.

State (JSON-safe): ``{"seq": int, "runs": [run, ...]}``; ``seq`` numbers this partition's events.
A run is ``{"start_ts", "start_seq", "step", "count", "fresh", "events": {alias: [event]},
"ts": {alias: [ts]}}``; the alias of step ``i`` is ``event.alias`` or ``f"step_{i}"``.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass
from typing import Any

from patternstudio.engine.match import RawMatch
from patternstudio.engine.matcher import MatchContext, register_matcher
from patternstudio.engine.predicates import evaluate
from patternstudio.ir.models import Rule, SequenceNode, Step

MAX_RUNS = 1000

Run = dict[str, Any]
Option = tuple[int, int, str]  # (step bound, its new count, contiguity of that step)


def _bounds(step: Step) -> tuple[int, int | None]:
    q = step.quantifier
    return (1, 1) if q is None else (q.min, q.max)


def _below_max(count: int, mx: int | None) -> bool:
    return mx is None or count < mx


@dataclass(frozen=True)
class SequenceMatcher:
    node: SequenceNode
    skip: str
    max_runs: int = MAX_RUNS

    @property
    def streams(self) -> frozenset[str]:
        return frozenset(s.event.stream for s in self.node.steps)

    def _alias(self, i: int) -> str:
        return self.node.steps[i].event.alias or f"step_{i}"

    # ------------------------------------------------------------- positions
    def _normalize(self, i: int, c: int) -> tuple[int, int]:
        steps = self.node.steps
        while i < len(steps) and not _below_max(c, _bounds(steps[i])[1]):
            i, c = i + 1, 0
        return i, c

    def _accepting(self, i: int, c: int) -> bool:
        steps = self.node.steps
        if i >= len(steps):
            return True
        if c < _bounds(steps[i])[0]:
            return False
        return all(_bounds(s)[0] == 0 for s in steps[i + 1 :])

    def _can_wait(self, i: int, c: int) -> bool:
        """True if some transition still open to ``(i, c)`` is not strict."""
        steps = self.node.steps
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
        steps = self.node.steps
        if i >= len(steps):
            return None
        step = steps[i]
        mn, mx = _bounds(step)

        def loop() -> Option | None:
            if (
                _below_max(c, mx)
                and (fresh or step.contiguity != "strict")
                and stream == step.event.stream
                and evaluate(step.event.where, event, binds)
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
        if i >= len(self.node.steps) or c == 0:
            return None
        step = self.node.steps[i]
        q = step.quantifier
        if q is None or q.until is None:
            return None
        if step.contiguity == "strict" and not run["fresh"]:
            return None
        if not evaluate(q.until, event, run["events"]):
            return None
        closed: bool = c >= q.min
        return closed

    # ------------------------------------------------------------- transitions
    @staticmethod
    def _copy(run: Run) -> Run:
        new = dict(run)
        new["events"] = {a: list(evs) for a, evs in run["events"].items()}
        new["ts"] = {a: list(ts) for a, ts in run["ts"].items()}
        return new

    def _bind(self, run: Run, opt: Option, event: dict[str, Any], ts_ms: int) -> Run:
        j, count, _ = opt
        new = self._copy(run)
        alias = self._alias(j)
        new["events"].setdefault(alias, []).append(dict(event))
        new["ts"].setdefault(alias, []).append(ts_ms)
        new["step"], new["count"] = self._normalize(j, count)
        new["fresh"] = True
        return new

    def _advance(
        self, run: Run, event: dict[str, Any], ts_ms: int, stream: str
    ) -> list[tuple[Run, bool]]:
        """Successors of ``run`` for ``event`` as ``(run, consumed_event)`` pairs."""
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
                new = self._bind(new, nxt, event, ts_ms)
            return [(new, True)]
        opt = self._option(run["step"], run["count"], event, stream, run["events"], run["fresh"])
        if opt is None:
            if not self._can_wait(run["step"], run["count"]):
                return []
            run["fresh"] = False
            return [(run, False)]
        out = [(self._bind(run, opt, event, ts_ms), True)]
        if opt[2] == "any":
            run["fresh"] = False
            out.append((run, False))
        return out

    def _start(self, event: dict[str, Any], ts_ms: int, stream: str, seq: int) -> Run | None:
        opt = self._option(0, 0, event, stream, {}, True)
        if opt is None:
            return None
        empty: Run = {"start_ts": ts_ms, "start_seq": seq, "step": 0, "count": 0}
        empty.update({"fresh": True, "events": {}, "ts": {}})
        return self._bind(empty, opt, event, ts_ms)

    def _match(self, run: Run, ts_ms: int) -> RawMatch:
        return RawMatch(
            ts_ms=ts_ms,
            events={a: [dict(e) for e in evs] for a, evs in run["events"].items()},
            event_ts={a: list(ts) for a, ts in run["ts"].items()},
            details={"duration_ms": ts_ms - run["start_ts"]},
        )

    def _apply_skip(
        self, succ: list[tuple[Run, bool]], ts_ms: int, seq: int
    ) -> tuple[list[RawMatch], list[Run]]:
        n = len(self.node.steps)
        done = [r for r, consumed in succ if consumed and self._accepting(r["step"], r["count"])]
        alive = [r for r, _ in succ if r["step"] < n]
        if not done:
            return [], alive
        if self.skip == "skip_past_last":
            # every run started at or before this event, the match's last one
            return [self._match(done[0], ts_ms)], [r for r in alive if r["start_seq"] > seq]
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
        if within is not None:
            runs = [r for r in runs if ts_ms - r["start_ts"] <= within]
        succ: list[tuple[Run, bool]] = []
        for run in runs:
            succ.extend(self._advance(run, event, ts_ms, stream))
        started = self._start(event, ts_ms, stream, seq)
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
        return None  # within is pruned lazily; Task 8 adds deadlines for trailing `not`

    def on_watermark(self, state: dict[str, Any], ts_ms: int, ctx: MatchContext) -> list[RawMatch]:
        return []

    def snapshot_state(self, state: dict[str, Any]) -> dict[str, Any]:
        return {"seq": state["seq"], "runs": copy.deepcopy(state["runs"])}

    def restore_state(self, data: dict[str, Any]) -> dict[str, Any]:
        return {"seq": int(data["seq"]), "runs": copy.deepcopy(data["runs"])}


@register_matcher("sequence")
def _build_sequence(rule: Rule, node: SequenceNode) -> SequenceMatcher:
    if any(s.mode == "not" for s in node.steps):
        raise NotImplementedError("not step: planned for Task 8")
    return SequenceMatcher(node, rule.skip, MAX_RUNS)

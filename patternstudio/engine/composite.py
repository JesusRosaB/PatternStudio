"""``any_of`` / ``all_of`` composite patterns, built by composing child matchers.

Children are built with ``build_matcher(rule, child)`` and share the composite's partition
key. The composite state is ``{"children": [child_state, ...], "last": [None | match, ...]}``
(``last`` is only used by ``all_of``); it is JSON-serializable through the children's own
``snapshot_state``. A remembered match keeps its ``event_ids`` (absent in snapshots taken
before Plan 2 Task 6: restored as ``{}``, i.e. ``None`` ids).

``any_of``: every child match is re-emitted as a match of the parent rule (same bindings and
details plus ``details["branch"] = child index``). If several children match on the same
event, one RawMatch per matching child is emitted, in child order. Their ``match_id`` differ:
the path of the branch (``"1"``, or ``"1.0"`` for a nested ``any_of``) is part of the id.

``all_of``: the composite fires when every child has produced a match, in any order, within
``within_ms`` of the first one. Memory holds only each child's LATEST match. Before checking,
child matches older than ``within_ms`` relative to the incoming child match are discarded.
With ``within_ms=None`` there is no time bound: memory is kept until the match fires (or the
engine's state TTL evicts the partition). On firing, the memory resets. The match ts is the
latest child-match ts; details are ``{"duration_ms": last - first, "branches": n}``.
Bindings are merged (validation forbids duplicate aliases). Absence children fire from
``on_watermark`` and are handled exactly like event matches. With a ``within_ms`` the
all_of also has a deadline (oldest remembered match + within_ms + grace + 1) at which stale
memory is pruned, so an idle partition becomes empty. ``grace`` is ``allowed_lateness_ms`` for
event-time rules (else 0), as in sequences: every event the lateness filter still accepts has
had its chance. Boundaries are non-strict: a pair exactly ``within_ms`` apart matches, and
memory is pruned only when the watermark is strictly beyond ``ts + within_ms + grace``. The
bound is symmetric: a late child match more than ``within_ms`` older than a remembered one is
ignored, so a fired match never has ``duration_ms > within_ms``.

Aliases: two UNALIASED event children both bind under ``"_"``; the later overwrites the
earlier in the merged bindings. Give every all_of child an alias.

Limitation: child matches are consumed in arrival order, and only the latest one of each child
(greatest ts) is remembered: a late match older than its child's remembered one is ignored, and a
late match that would have completed a pair with a match already replaced or discarded does not.
"""

from __future__ import annotations

import copy
import sys
from dataclasses import dataclass
from typing import Any

from patternstudio.engine.match import RawMatch
from patternstudio.engine.matcher import (
    MatchContext,
    Matcher,
    build_matcher,
    register_matcher,
    value_bytes,
)
from patternstudio.ir.models import AllOf, AnyOf, Rule

_sizeof = sys.getsizeof


def _dump(m: RawMatch) -> dict[str, Any]:
    out = {
        "ts": m.ts_ms,
        "events": m.events,
        "event_ts": m.event_ts,
        "details": m.details,
        "event_ids": m.event_ids,
    }
    if m.branch:
        out["branch"] = m.branch
    return out


def _load(d: dict[str, Any]) -> RawMatch:
    return RawMatch(
        ts_ms=d["ts"],
        events=d["events"],
        event_ts=d["event_ts"],
        details=d["details"],
        event_ids=d.get("event_ids", {}),  # absent in snapshots taken before Plan 2 Task 6
        branch=d.get("branch", ""),
    )


@dataclass(frozen=True)
class CompositeMatcher:
    children: tuple[Matcher[Any], ...]
    all_of: bool
    within_ms: int | None = None
    grace: int = 0  # allowed_lateness_ms for event-time rules, added to the all_of deadline
    event_time: bool = False

    @property
    def streams(self) -> frozenset[str]:
        out: frozenset[str] = frozenset()
        for c in self.children:
            out |= c.streams
        return out

    def new_state(self) -> dict[str, Any]:
        return {
            "children": [c.new_state() for c in self.children],
            "last": [None] * len(self.children),
        }

    # ------------------------------------------------------------------ events
    def on_event(
        self,
        state: dict[str, Any],
        event: dict[str, Any],
        ts_ms: int,
        stream: str,
        ctx: MatchContext,
    ) -> list[RawMatch]:
        found: list[tuple[int, RawMatch]] = []
        for i, child in enumerate(self.children):
            if stream in child.streams:
                for m in child.on_event(state["children"][i], event, ts_ms, stream, ctx):
                    found.append((i, m))
        if self.all_of and not self.event_time:
            for i, _ in found:  # arrival order counts: after a clock correction the new match has
                rec = state["last"][i]  # an earlier time than the remembered one it replaces
                if rec is not None and rec["ts"] > ts_ms:
                    state["last"][i] = None
        return self._combine(state, found)

    def on_watermark(self, state: dict[str, Any], ts_ms: int, ctx: MatchContext) -> list[RawMatch]:
        found: list[tuple[int, RawMatch]] = []
        for i, child in enumerate(self.children):
            d = child.next_deadline(state["children"][i])
            if d is not None and d <= ts_ms:
                for m in child.on_watermark(state["children"][i], ts_ms, ctx):
                    found.append((i, m))
        out = self._combine(state, found)
        if self.all_of and self.within_ms is not None:
            last = state["last"]
            for i, rec in enumerate(last):
                if rec is not None and ts_ms > rec["ts"] + self.within_ms + self.grace:
                    last[i] = None  # no later child match can complete it any more
        return out

    def _combine(self, state: dict[str, Any], found: list[tuple[int, RawMatch]]) -> list[RawMatch]:
        if not self.all_of:
            return [
                RawMatch(
                    m.ts_ms,
                    m.events,
                    m.event_ts,
                    {**m.details, "branch": i},
                    m.event_ids,
                    f"{i}.{m.branch}" if m.branch else str(i),
                )
                for i, m in found
            ]
        out: list[RawMatch] = []
        last: list[dict[str, Any] | None] = state["last"]
        for i, m in found:
            known = last[i]
            if known is not None and m.ts_ms < known["ts"]:
                continue  # a late match does not replace the child's latest one
            if self.within_ms is not None:
                for j, rec in enumerate(last):
                    if j != i and rec is not None and rec["ts"] < m.ts_ms - self.within_ms:
                        last[j] = None
                if self.event_time and any(
                    j != i and rec is not None and rec["ts"] > m.ts_ms + self.within_ms
                    for j, rec in enumerate(last)
                ):
                    continue  # too early to combine with a remembered match: ignored
            last[i] = _dump(m)
            if all(rec is not None for rec in last):
                recs = [r for r in last if r is not None]
                if (
                    self.within_ms is not None
                    and max(r["ts"] for r in recs) - min(r["ts"] for r in recs) > self.within_ms
                ):
                    continue
                events: dict[str, Any] = {}
                event_ts: dict[str, Any] = {}
                event_ids: dict[str, Any] = {}
                for r in recs:
                    events.update(r["events"])
                    event_ts.update(r["event_ts"])
                    # keep ids aligned with event_ts when a later child rebinds an alias
                    for alias in r["event_ts"]:
                        event_ids.pop(alias, None)
                    event_ids.update(r.get("event_ids", {}))
                first = min(r["ts"] for r in recs)
                latest = max(r["ts"] for r in recs)
                out.append(
                    RawMatch(
                        latest,
                        events,
                        event_ts,
                        {"duration_ms": latest - first, "branches": len(recs)},
                        event_ids,
                        # any_of children: which branch each remembered match came from
                        ",".join(
                            f"{j}:({r['branch']})" for j, r in enumerate(recs) if r.get("branch")
                        ),
                    )
                )
                state["last"] = last = [None] * len(self.children)
        return out

    # ------------------------------------------------------------------- time
    def next_deadline(self, state: dict[str, Any]) -> int | None:
        ds = [
            d
            for i, c in enumerate(self.children)
            if (d := c.next_deadline(state["children"][i])) is not None
        ]
        if self.all_of and self.within_ms is not None:
            ds += [
                r["ts"] + self.within_ms + self.grace + 1 for r in state["last"] if r is not None
            ]
        return min(ds) if ds else None

    @property
    def alerts_by_time(self) -> bool:
        return any(getattr(c, "alerts_by_time", True) for c in self.children)

    def next_alert_deadline(self, state: dict[str, Any]) -> int | None:
        """The earliest of the children: forgetting an ``all_of`` part alerts nobody."""
        ds = []
        for i, child in enumerate(self.children):
            ask = getattr(child, "next_alert_deadline", child.next_deadline)
            if (d := ask(state["children"][i])) is not None:
                ds.append(d)
        return min(ds) if ds else None

    def closes(self, state: dict[str, Any]) -> list[int]:
        """The window closes of the children (snapshot ``closes``)."""
        out: list[int] = []
        for i, child in enumerate(self.children):
            ask = getattr(child, "closes", None)
            if ask is not None:
                out += ask(state["children"][i])
        return sorted(out)

    def is_empty(self, state: dict[str, Any]) -> bool:
        return all(r is None for r in state["last"]) and all(
            c.is_empty(state["children"][i]) for i, c in enumerate(self.children)
        )

    def expires_at(self, state: dict[str, Any]) -> int | None:
        if any(r is not None for r in state["last"]):
            return None  # remembered without a limit; with one there is a deadline
        asks = [
            (getattr(c, "expires_at", None), state["children"][i])  # optional, as in the engine
            for i, c in enumerate(self.children)
            if not c.is_empty(state["children"][i])
        ]
        ends = [None if ask is None else ask(child) for ask, child in asks]
        known = [end for end in ends if end is not None]
        return max(known) if known and len(known) == len(ends) else None

    def state_bytes(self, state: dict[str, Any]) -> int:
        """Estimated bytes of ``state`` (R30): the states of the children and the remembered
        matches of an ``all_of``."""
        children, last = state["children"], state["last"]
        n = _sizeof(state) + _sizeof(children) + _sizeof(last)
        for i, child in enumerate(self.children):
            ask = getattr(child, "state_bytes", None)
            n += _sizeof(children[i]) if ask is None else ask(children[i])
        for rec in last:
            if rec is not None:  # its keys are the same few strings in every record
                n += _sizeof(rec) + sum(value_bytes(value) for value in rec.values())
        return n

    # --------------------------------------------------------------- snapshot
    def snapshot_state(self, state: dict[str, Any]) -> dict[str, Any]:
        return {
            "children": [
                c.snapshot_state(state["children"][i]) for i, c in enumerate(self.children)
            ],
            "last": copy.deepcopy(state["last"]),
        }

    def restore_state(self, data: dict[str, Any]) -> dict[str, Any]:
        return {
            "children": [c.restore_state(data["children"][i]) for i, c in enumerate(self.children)],
            "last": [None if r is None else _dump(_load(r)) for r in data["last"]],
        }

    def shift_state(self, state: dict[str, Any], ms: int) -> None:
        for i, child in enumerate(self.children):
            child.shift_state(state["children"][i], ms)
        for rec in state["last"]:
            if rec is not None:
                rec["ts"] += ms


def _build(rule: Rule, node: AllOf | AnyOf, all_of: bool) -> CompositeMatcher:
    if not node.items:
        raise ValueError("composite pattern must have at least one item")
    children = tuple(build_matcher(rule, item) for item in node.items)
    within = node.within_ms if isinstance(node, AllOf) else None
    grace = rule.allowed_lateness_ms if rule.time_semantics == "event" else 0
    return CompositeMatcher(children, all_of, within, grace, rule.time_semantics == "event")


@register_matcher("any_of")
def _build_any_of(rule: Rule, node: AnyOf) -> CompositeMatcher:
    return _build(rule, node, False)


@register_matcher("all_of")
def _build_all_of(rule: Rule, node: AllOf) -> CompositeMatcher:
    return _build(rule, node, True)

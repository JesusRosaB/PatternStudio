"""Matcher protocol, matcher registry and the single-event matcher.

A :class:`Matcher` is compiled once per rule (or per pattern node, for composites) and is
stateless itself: all mutable data lives in per-partition *state* objects created by
``new_state`` and owned by the engine. Matchers mutate the state in place.

New pattern kinds plug in by registering a factory for their ``kind``::

    @register_matcher("window")
    def _build_window(rule: Rule, node: WindowNode) -> WindowMatcher: ...

and the module must be imported once (``patternstudio.engine.engine`` imports the
matcher modules so their registrations run).
"""

from __future__ import annotations

import logging
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, ClassVar, Protocol, TypeVar

from patternstudio.engine.match import EventId, EventIds, RawMatch
from patternstudio.engine.predicates import Compiled, compile_predicate, predicate_key
from patternstudio.engine.threshold_index import index_term
from patternstudio.ir.models import EventNode, PatternNode, Rule

S = TypeVar("S")

DEFAULT_MAX_RUN_EVENTS_CAP = 10_000
"""Most events one run of a repeating step may hold, whatever its rule says (R26)."""

logger = logging.getLogger(__name__)

_CAP_LOG_EVERY_S = 600.0
_MAX_CAP_LOGGED = 1024
_cap_logged: dict[str, float] = {}  # rule id -> when its dropped runs were last logged


@dataclass
class MatchContext:
    """Engine services handed to matchers on every call.

    ``stats`` is the engine's own ``stats`` dict (same object), so counters a matcher
    increments (e.g. ``"runs_evicted"``) show up in ``Engine.stats`` and its snapshot.

    ``event_id`` is the caller-given id of the event being offered to ``on_event`` (``None``
    when the caller gave none, and outside ``on_event``). A matcher that binds the event
    records it in ``RawMatch.event_ids`` (parallel to ``event_ts``); one that keeps bound
    events in its state must keep their ids too (and snapshot/restore them).

    ``watermark`` is the engine's current watermark (``None`` before the first one).
    ``max_run_events_cap`` is the engine option of that name: the ``max_run_events`` of a step
    is clamped to it. ``capped`` counts the runs dropped at their bound, by rule id, and
    ``overflowed`` the runs dropped since the engine last set it to 0 (to report overflows).
    """

    stats: dict[str, int]
    event_id: EventId = None
    watermark: int | None = None
    max_run_events_cap: int = DEFAULT_MAX_RUN_EVENTS_CAP
    capped: dict[str, int] = field(default_factory=dict)
    overflowed: int = 0

    def run_capped(self, rule_id: str, cap: int) -> None:
        """Count a sequence run dropped at ``cap`` events of one step; log it at most once per rule
        every ten minutes (in the whole process: a worker has one engine per partition)."""
        self.incr("runs_capped")
        self.overflowed += 1
        self.capped[rule_id] = self.capped.get(rule_id, 0) + 1
        now = time.monotonic()
        last = _cap_logged.get(rule_id)
        if last is not None and now - last < _CAP_LOG_EVERY_S:
            return
        _cap_logged.pop(rule_id, None)
        _cap_logged[rule_id] = now
        if len(_cap_logged) > _MAX_CAP_LOGGED:
            _cap_logged.pop(next(iter(_cap_logged)), None)
        logger.warning(
            "rule %r: a step of a sequence reached %d events and the sequence was dropped without "
            "a match (max_run_events); it is reported as an overflow, and further drops are only "
            "counted (runs_capped)",
            rule_id,
            cap,
        )

    def incr(self, name: str, n: int = 1) -> None:
        self.stats[name] = self.stats.get(name, 0) + n


class Matcher(Protocol[S]):
    """Per-rule compiled pattern; ``S`` is its per-partition state type."""

    @property
    def streams(self) -> frozenset[str]:
        """Streams this matcher consumes; the engine skips it for other streams."""
        ...

    def new_state(self) -> S: ...

    def on_event(
        self, state: S, event: dict[str, Any], ts_ms: int, stream: str, ctx: MatchContext
    ) -> list[RawMatch]:
        """Feed one event of this partition; mutate ``state``; return completed matches."""
        ...

    def next_deadline(self, state: S) -> int | None:
        """Earliest time at which ``on_watermark`` has work to do for ``state``.

        Contract: the engine calls ``on_watermark(state, wm, ctx)`` for a partition **iff**
        ``next_deadline(state)`` is not ``None`` and ``<= wm``. A matcher that never needs
        time-driven work returns ``None``. Re-read after every call (state may change).
        """
        ...

    @property
    def alerts_by_time(self) -> bool:
        """False if ``on_watermark`` never returns a match, whatever the state."""
        ...

    def next_alert_deadline(self, state: S) -> int | None:
        """Earliest time at which ``on_watermark`` can return a match for ``state``, or None.

        Never later than that match and never earlier than ``next_deadline``, which also counts
        work that alerts nobody (expiry). A matcher that has neither this nor ``alerts_by_time``
        is taken to alert at each of its deadlines.
        """
        ...

    def on_watermark(self, state: S, ts_ms: int, ctx: MatchContext) -> list[RawMatch]:
        """Time reached a deadline of this partition (timeouts / absence); return matches."""
        ...

    def is_empty(self, state: S) -> bool:
        """True if ``state`` holds nothing that a fresh ``new_state()`` would not.

        The engine then drops the partition slot (unless it still needs it for cooldown), so
        events that leave no trace do not create state. Must imply ``next_deadline is None``.
        """
        ...

    def state_bytes(self, state: S) -> int:
        """Estimated bytes that ``state`` holds in memory (R30): a constant per run, window entry
        or container, plus the events kept (:func:`value_bytes`). It is computed afresh after each
        change, so it walks the whole state: every run and bound event of a sequence, which costs
        about as much as the event itself where a key holds many open runs (the cost is in
        ``docs/runtime.md``, Capacity). Optional: the engine counts a constant without it."""
        ...

    def expires_at(self, state: S) -> int | None:
        """First watermark at which ``state`` can no longer change what any event gives, so that
        it is as good as ``new_state()``; ``None``: never, or not before its deadline.

        Asked only for a state that is not empty and has no deadline. The engine then drops the
        slot. Without it (or with ``None``) such a state stays until the TTL, if there is one."""
        ...

    def snapshot_state(self, state: S) -> dict[str, Any]:
        """JSON-serializable representation of ``state``."""
        ...

    def restore_state(self, data: dict[str, Any]) -> S:
        """Inverse of :meth:`snapshot_state`."""
        ...

    def shift_state(self, state: S, ms: int) -> None:
        """Move what a time limit is counted from ``ms`` later: the limits (``within_ms``) then
        leave out a pause of ``ms`` (``Engine.shift_time``; negative: earlier). The reported
        event times stay."""
        ...


class StatelessMatcher(Protocol):
    """Optional capability: a matcher that never needs per-partition state.

    A matcher advertises it with the class attribute ``stateless: ClassVar[bool] = True``.
    The engine then calls ``match_stateless`` instead of ``new_state``/``on_event``/``settle``
    for rules with ``cooldown_ms == 0`` (no partition slot is ever created); rules with a
    cooldown keep the stateful path, because the cooldown memory is per-partition state.
    It must return exactly what ``on_event`` on a fresh state would return. Without state,
    every event it binds is the current one, so the engine sets every entry of the match's
    ``event_ids`` to the current ``event_id`` itself (``match_stateless`` gets no id).
    """

    stateless: ClassVar[bool]

    def match_stateless(self, event: dict[str, Any], ts_ms: int, stream: str) -> list[RawMatch]: ...


MatcherFactory = Callable[[Rule, Any], Matcher[Any]]
"""``factory(rule, node) -> Matcher``; ``node`` is the concrete PatternNode of its kind."""

_REGISTRY: dict[str, MatcherFactory] = {}

F = TypeVar("F", bound=MatcherFactory)


def register_matcher(kind: str) -> Callable[[F], F]:
    """Register a factory for PatternNode ``kind`` (``"event"``, ``"window"``, ...)."""

    def deco(factory: F) -> F:
        _REGISTRY[kind] = factory
        return factory

    return deco


def build_matcher(rule: Rule, node: PatternNode | None = None) -> Matcher[Any]:
    """Build the matcher for ``node`` (default: ``rule.pattern``).

    Composite matchers call this recursively on their children with the same ``rule``.
    Raises ``NotImplementedError("<kind>: planned")`` for kinds without a factory.
    """
    target = rule.pattern if node is None else node
    factory = _REGISTRY.get(target.kind)
    if factory is None:
        raise NotImplementedError(f"{target.kind}: planned")
    return factory(rule, target)


_sizeof = sys.getsizeof


_NESTED = frozenset({dict, list, tuple})


def value_bytes(value: Any) -> int:
    """Estimated bytes that ``value``, a JSON value such as an event, holds in memory: its own
    size and that of what it contains, counted again where it is shared (R30).

    The keys of a dict count: a decoded event has its own. ``None`` and ``bool`` count as much as a
    small number (they are one object each in the process: a small excess)."""
    kind = type(value)
    if kind is dict:
        items = value.values()
        n = _sizeof(value) + sum(map(_sizeof, value)) + sum(map(_sizeof, items))
        if not _NESTED.isdisjoint(map(type, items)):  # rare: only then look inside
            n += sum(value_bytes(item) - _sizeof(item) for item in items if type(item) in _NESTED)
        return n
    if kind is list or kind is tuple:
        n = _sizeof(value) + sum(map(_sizeof, value))
        if not _NESTED.isdisjoint(map(type, value)):
            n += sum(value_bytes(item) - _sizeof(item) for item in value if type(item) in _NESTED)
        return n
    return _sizeof(value)


CLOCK_MARGIN_MS = 60_000


def expiry_margin(length_ms: int, *, event_time: bool, lateness_ms: int) -> int:
    """How long after its end something of ``length_ms`` can still matter.

    In event time: the allowed lateness. In processing time the clock may be corrected backwards,
    and the next events then fall into a window that had ended: up to a minute, but never more
    than the length itself, so that at most twice the state is kept."""
    return lateness_ms if event_time else min(length_ms, CLOCK_MARGIN_MS)


@dataclass(frozen=True)
class EventMatcher:
    """Single-event pattern: every event satisfying ``where`` on ``stream`` is a match.

    Implements :class:`StatelessMatcher` (its state is always empty). ``match_stateless`` is
    ``where`` followed by ``bind``; the engine may evaluate one ``where`` for several matchers
    with the same ``where_key`` and call ``bind`` on each (predicate deduplication).
    """

    stateless: ClassVar[bool] = True
    alerts_by_time: ClassVar[bool] = False

    node: EventNode
    where: Compiled = field(init=False, repr=False, compare=False)  # compiled once
    where_key: str = field(init=False, repr=False, compare=False)  # taken with ``where``
    # ``(field, op, threshold)`` if ``where`` is one numeric comparison (threshold index)
    index_term: tuple[str, str, float] | None = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "where", compile_predicate(self.node.where))
        object.__setattr__(self, "where_key", predicate_key(self.node.where))
        object.__setattr__(self, "index_term", index_term(self.node.where))

    @property
    def streams(self) -> frozenset[str]:
        return frozenset({self.node.stream})

    @property
    def alias(self) -> str:
        return self.node.alias or "_"

    def new_state(self) -> dict[str, Any]:
        return {}

    def on_event(
        self,
        state: dict[str, Any],
        event: dict[str, Any],
        ts_ms: int,
        stream: str,
        ctx: MatchContext,
    ) -> list[RawMatch]:
        if stream != self.node.stream or not self.where(event, None):
            return []
        return self.bind(event, ts_ms, ctx.event_id)

    def match_stateless(self, event: dict[str, Any], ts_ms: int, stream: str) -> list[RawMatch]:
        if stream != self.node.stream or not self.where(event, None):
            return []
        return self.bind(event, ts_ms)

    def bind(self, event: dict[str, Any], ts_ms: int, event_id: EventId = None) -> list[RawMatch]:
        """The match for an ``event`` of ``node.stream`` that satisfied ``where``."""
        bound = dict(event)  # shallow copy: later caller mutation must not alter the Match
        alias = self.alias
        ids: EventIds = {} if event_id is None else {alias: [event_id]}
        return [
            RawMatch(ts_ms=ts_ms, events={alias: [bound]}, event_ts={alias: [ts_ms]}, event_ids=ids)
        ]

    def next_deadline(self, state: dict[str, Any]) -> int | None:
        return None

    def next_alert_deadline(self, state: dict[str, Any]) -> int | None:
        return None

    def on_watermark(self, state: dict[str, Any], ts_ms: int, ctx: MatchContext) -> list[RawMatch]:
        return []

    def is_empty(self, state: dict[str, Any]) -> bool:
        return True  # stateless: only cooldown memory (engine-owned) can keep a slot alive

    def expires_at(self, state: dict[str, Any]) -> int | None:
        return None

    def state_bytes(self, state: dict[str, Any]) -> int:
        """Estimated bytes of ``state``: an empty dict (the cooldown is the engine's)."""
        return _sizeof(state)

    def snapshot_state(self, state: dict[str, Any]) -> dict[str, Any]:
        return {}

    def restore_state(self, data: dict[str, Any]) -> dict[str, Any]:
        return {}

    def shift_state(self, state: dict[str, Any], ms: int) -> None:
        """Nothing: there is no state."""


@register_matcher("event")
def _build_event(rule: Rule, node: EventNode) -> EventMatcher:
    return EventMatcher(node)

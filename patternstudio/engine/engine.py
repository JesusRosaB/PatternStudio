"""PatternStudio v2 matching engine (embedded, single-process core).

Time model (Task 8):

* **Watermark.** The caller supplies time through ``on_watermark(ts)``; events never advance
  it. The engine keeps one watermark: the max ever passed (monotonic; a lower value is ignored
  and returns ``[]``). A watermark ``W`` promises no further events with ``ts <= W``: deadlines
  ``<= W`` are final (absence fires, ``within`` runs expire). The same watermark drives
  processing-time rules (the caller passes its clock).
* **Event time and processing time of an event.** ``on_event(event, ts_ms, now_ms=...)``: rules
  with ``time_semantics="event"`` use ``ts_ms``. Processing-time rules that keep state (sequences,
  windows, composites, a cooldown) use ``now_ms``, the caller's clock, so an event with a wrong
  timestamp cannot disturb them; their matches and ``event_ts`` carry that time. After a pause in
  which nobody could offer events, ``shift_time`` leaves the pause out of their limits. A caller
  that goes on with another clock calls ``change_clock``: a state then gets no event at a time
  before its last one. Without ``now_ms`` they use ``ts_ms`` too: the caller states that events
  happen when they arrive.
  Single-event rules without a cooldown keep no state and report ``ts_ms``.
* **Lateness.** For ``time_semantics="event"`` rules an event with ``ts < W -
  allowed_lateness_ms`` is dropped for that rule (not offered to its matcher) and counted in
  ``stats["late_dropped"]`` once per dropping rule. Processing-time rules skip the check.
  For event-time sequence rules every deadline (absence, ``within`` expiry) is extended by
  ``allowed_lateness_ms`` so an accepted late event can still cancel an absence.
  **Known limitation:** there is no reorder buffer. Windows place a late event by its timestamp,
  but sequences match in arrival order (``B, A`` never completes ``A -> B``; see spec section 9).
* **Window closes** (R8 of 3.0). A tumbling or session window with ``emit: on_close`` alerts once,
  when it closes: its end is a deadline that can alert, like an absence, so
  ``next_alert_deadline`` includes it and the time markers of a quiet partition ask for it. In
  event time the close waits for ``allowed_lateness_ms`` after the end. See
  :mod:`patternstudio.engine.window`.
* **Deadlines.** Per rule, a min-heap of ``(deadline, tick, key)`` is kept in step with
  ``matcher.next_deadline`` after every matcher call (lazy invalidation: popped entries are
  re-checked against the slot's current deadline). Stale entries are compacted away when a
  heap exceeds ``2 * slots + 64`` (bounded even if no watermark ever comes). It is not
  snapshotted; ``restore`` rebuilds
  it from the slots. Rules that can alert by time have a second heap of the same kind, over
  ``matcher.next_alert_deadline``. ``next_deadline`` and ``next_alert_deadline`` of the engine
  read the tops, so their cost does not grow with the number of open runs.
* **Slot retention.** A slot is dropped right after a matcher call that leaves its state empty
  (``matcher.is_empty``), unless it holds cooldown memory (``cooldown_ms > 0`` and a previous
  match). So events that leave no trace (e.g. non-matching ones) create no state, and
  ``state_size`` counts only partitions with real state.
* **Release.** A slot without a deadline is also dropped, after the deadlines of
  ``on_watermark(W)`` have fired, once nothing in it can matter any more: the last window of its
  key has ended (``matcher.expires_at``) and so has its cooldown. This changes no match and is not
  counted. So the state is what the keys of the last window need, however many came before. It
  relies on the promise of the watermark, with a margin (``expiry_margin``): the allowed lateness
  of an event-time rule, or up to a minute for a clock that steps back.
* **TTL** (``state_ttl_ms``) limits what has no end of its own, e.g. a sequence without
  ``within_ms``. The same pass evicts slots with ``last_seen_ts < W - state_ttl_ms``
  (``stats["evicted_partitions"]``), except slots with a pending deadline (``next_deadline``
  not None: they are evicted only after it fired, so the effective idle bound is ``max(ttl,
  within_ms + allowed_lateness_ms)`` for event-time rules and ``max(ttl, within_ms)`` for
  processing-time ones) or with a cooldown
  still running at ``W``. Neither looks at slots that are not due: each slot without a deadline is
  in a second heap per rule, ordered by the earlier of the two times (kept like that of the
  deadlines). Empty per-rule dicts are deleted. A disabled rule normally has no
  slots: disabling goes through ``add_rule``, which discards the rule's state. Its slots can
  only come from ``restore`` of a snapshot whose rule is disabled but still holds partition
  state. Such slots follow the same TTL pass, so those **without** a pending deadline are
  evicted; but deadlines of a disabled rule are not fired, so its slots **with** a pending
  deadline are never evicted while it stays disabled (they are freed by ``add_rule`` of the
  rule, which discards the old state, or by ``remove_rule``).
* **Partition keys** (``partition_key`` / ``normalize_key_part``) compare with Python
  equality, so values that are equal across types share a partition: ``True``, ``1`` and
  ``1.0`` are one partition (``match_id`` hashes ``1`` and ``1.0`` equally but still tells
  ``True`` apart, see ``make_match_id``), and so are the string ``"[1]"`` and the list ``[1]``
  (a list becomes its JSON text). See spec section 9.
* **Event identity** (``on_event(..., event_id=...)``). The caller may give each event an id
  (``str`` or ``int``, e.g. a Kafka ``topic:partition:offset``). ``Match.event_ids`` carries
  the id of every bound event (``None`` where none was given) and ``match_id`` hashes the ids
  when all are given, else the bound events' timestamps: without ids, two matches of one rule
  and partition over same-millisecond events share a ``match_id``. ``match_id`` is computed
  lazily, on first read.

Error isolation: an exception raised by a matcher call (``on_event``, ``on_watermark``,
``next_deadline``, ``is_empty``) is caught per rule and partition and counted in
``stats["rule_errors"]``; that call yields no matches and the other rules still see the event.
If the matcher cannot even inspect the slot's state afterwards (also during the TTL eviction
pass), the slot is dropped.

Slot quarantine: a slot whose deadline firing (``matcher.on_watermark``, or the
``next_deadline`` check right before it) raises ``quarantine_after`` (default 3) consecutive
times is dropped and counted in ``stats["quarantined_slots"]`` (a key that only appears once a
slot was quarantined, so default stats are unchanged); it is never re-armed. A successful
firing resets the slot's count. The count is not snapshotted: a restored slot starts at 0.

Strict mode (``Engine(strict=True)``, for tests and fail-fast deployments): every exception
that would be isolated above is re-raised to the caller instead (not counted, no quarantine);
the engine state may then be partially updated. The default (``strict=False``) behaves exactly
as before.
"""

from __future__ import annotations

import copy
import heapq
import itertools
import json
import sys
import time
from collections import OrderedDict, deque
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Literal, NamedTuple, cast

from patternstudio.engine import composite, sequence, window  # noqa: F401  (register matchers)
from patternstudio.engine import threshold_index as _threshold_index
from patternstudio.engine.match import EventId, Match, RawMatch, flat_event_ids
from patternstudio.engine.matcher import (
    EventMatcher,
    MatchContext,
    Matcher,
    StatelessMatcher,
    build_matcher,
    expiry_margin,
    value_bytes,
)
from patternstudio.engine.predicates import Compiled
from patternstudio.engine.sequence import MAX_RUN_EVENTS_CAP
from patternstudio.engine.threshold_index import ThresholdIndex, event_number
from patternstudio.ir.models import Rule
from patternstudio.ir.upgrade import upgrade

PartitionKey = tuple[Any, ...]
HeapEntry = tuple[int, int, PartitionKey]  # (deadline, unique tick, key): keys never compared

SNAPSHOT_VERSION = 2
"""Version of :meth:`Engine.snapshot`. ``restore`` reads 1 (2.0 and 2.1, see :func:`convert_v1`)
and 2. Version 2 has a numeric window history (R11 of 3.0), ``event_seen`` (event dedup state)
and ``closes`` (windows still to close, ``[rule_id, key, end_ms]``, R8); both sections are
optional on read. ``event_seen`` belongs to the owner of the engine: the engine writes ``{}`` and
does not read it; a worker's partition puts its seen ids there
(:class:`~patternstudio.runtime.partition.PartitionRuntime`, R25)."""

READ_VERSIONS = (1, 2)

_SCALARS = (str, int, float, bool)

AddResult = Literal["added", "replaced", "kept"]
"""What :meth:`Engine.add_rule` did."""

MAX_PENDING_OVERFLOWS = 1024
"""Overflows kept until :meth:`Engine.take_overflows`; older ones are forgotten (still counted)."""

MAX_KEY_TEXT = 1000
"""Longest :func:`key_text`."""


class Overflow(NamedTuple):
    """A run of ``rule_id`` in the partition ``key`` (:func:`key_text`) was dropped at its bound by
    the event of time ``ts_ms`` (R26). Runs that one event drops in one partition are one
    overflow."""

    rule_id: str
    key: str
    ts_ms: int


def key_text(key: tuple[Any, ...]) -> str:
    """A partition key as text: ``""`` without ``partition_by``, the value itself for one text
    value, else the JSON list of the values; at most :data:`MAX_KEY_TEXT` characters."""
    if not key:
        return ""
    if len(key) == 1 and isinstance(key[0], str):
        text = key[0]
    else:
        text = json.dumps(list(key), separators=(",", ":"), default=str)
    return text[:MAX_KEY_TEXT]


class Shed(NamedTuple):
    """The state of ``rule_id`` in the partition ``key`` (:func:`key_text`) was dropped to stay
    within the memory limit (R30), at the time ``ts_ms`` of the event or watermark that went over
    it."""

    rule_id: str
    key: str
    ts_ms: int


SHED_RECORDS_PER_MINUTE = 1000
"""Sheds that :meth:`StateBudget.take_shed` gives out per minute; the others are only counted."""

SHEDDING_WINDOW_S = 60.0
"""How long after the last shed :meth:`StateBudget.shedding` stays true."""

MAX_SHED_RULES = 1024
"""Rules whose sheds :attr:`StateBudget.shed_by_rule` counts by id (the oldest is forgotten)."""

_SLOT_BYTES = 400
"""What the engine keeps per partition state besides the state and the key: the slot, its place
in the dict of the rule and on a heap, and its place in the order of the budget (measured on
CPython 3.12, ``tests/benchmarks/memory_estimate_bench.py``)."""

_BudgetKey = tuple[int, str, PartitionKey]  # (engine token, rule id, partition key)


class StateBudget:
    """A bound on the estimated bytes of the partition states of the engines that joined it (R30).

    Each engine tells the budget the size of a state after every change (:meth:`Matcher.state_bytes
    <patternstudio.engine.matcher.Matcher.state_bytes>` and a constant per state,
    ``_SLOT_BYTES``). The budget keeps the states in the order they were last **updated** by an
    event: an ordered dict in which a state moves to the end at each event (a deadline that fires
    changes its size but not its place). When an event or a watermark leaves :attr:`used` above
    :attr:`limit`, the states that were updated longest ago go first, across the rules and engines
    of the budget, until it is within the limit again; the state just updated is the last to go.
    Its open runs and windows are dropped, as if the key had never been seen: a later event of it
    starts afresh. So alerts are lost, and some can come **again**: the cooldown of the key goes
    with it (it alerts again within its cooldown), a window of "fewer than" (``<``, ``<=``) can
    alert on the fresh state, and an ``all_of`` forgets the matches it remembered. Nothing is kept
    of a shed key (no tombstone).

    Every shed counts in :attr:`shed_by_rule` and :attr:`keys_shed`; :meth:`take_shed` gives the
    sheds as :class:`Shed` records, at most :data:`SHED_RECORDS_PER_MINUTE` a minute (the others
    count in :attr:`records_omitted`). :meth:`shedding` is true for :data:`SHEDDING_WINDOW_S` after
    the last shed. ``limit=None`` bounds nothing (the sizes are still known). Not thread-safe: the
    engines of one budget run in one thread.
    """

    def __init__(
        self,
        limit: int | None,
        *,
        monotonic: Callable[[], float] = time.monotonic,
        records_per_minute: int = SHED_RECORDS_PER_MINUTE,
    ) -> None:
        if limit is not None and (type(limit) is not int or limit <= 0):
            raise ValueError(f"limit must be None or a positive int, got {limit!r}")
        self.limit = limit
        self.used = 0
        """Estimated bytes of the states of the engines that joined."""
        self.keys_shed = 0
        self.shed_by_rule: dict[str, int] = {}
        self.records_omitted = 0
        self._monotonic = monotonic
        self._per_minute = records_per_minute
        self._minute: tuple[float, int] | None = None  # start of the minute, records given in it
        self._last_shed: float | None = None
        self._order: OrderedDict[_BudgetKey, int] = OrderedDict()  # -> bytes, least recent first
        self._engines: dict[int, Engine] = {}
        self._keys: dict[int, set[_BudgetKey]] = {}  # the keys of ``_order`` of each engine
        self._tokens = itertools.count()
        self._pending: list[Shed] = []
        self._touched: dict[int, None] = {}  # tokens of engines that shed since the last take

    def join(self, engine: Engine) -> None:
        """Count the states of ``engine`` from now on (the oldest first, by their last event)."""
        if engine._budget is self:
            return
        if engine._budget is not None:
            engine._budget.leave(engine)
        token = next(self._tokens)
        self._engines[token] = engine
        self._keys[token] = set()
        engine._budget, engine._budget_token = self, token
        engine._account_all()

    def leave(self, engine: Engine) -> None:
        """Stop counting the states of ``engine`` (its partition was revoked or dropped)."""
        if engine._budget is not self:
            return
        token = engine._budget_token
        for key in self._keys.pop(token, ()):
            self.used -= self._order.pop(key)
        self._engines.pop(token, None)
        self._touched.pop(token, None)
        engine._budget, engine._budget_token = None, -1

    def put(self, token: int, rule_id: str, key: PartitionKey, size: int, *, touch: bool) -> None:
        """The state of ``(rule_id, key)`` of an engine holds ``size`` bytes now; ``touch``: an
        event updated it."""
        k = (token, rule_id, key)
        old = self._order.get(k)
        self._order[k] = size
        if old is None:
            self.used += size
            self._keys[token].add(k)
        else:
            self.used += size - old
            if touch:
                self._order.move_to_end(k)

    def drop(self, token: int, rule_id: str, key: PartitionKey) -> None:
        """The state of ``(rule_id, key)`` of an engine is gone."""
        k = (token, rule_id, key)
        size = self._order.pop(k, None)
        if size is not None:
            self.used -= size
            self._keys[token].discard(k)

    def over(self) -> bool:
        return self.limit is not None and self.used > self.limit

    def shed(self, ts_ms: int) -> int:
        """Drop the states updated longest ago until :attr:`used` is within :attr:`limit`; how
        many went."""
        n = 0
        while self.limit is not None and self.used > self.limit and self._order:
            k, size = self._order.popitem(last=False)
            token, rule_id, key = k
            self.used -= size
            self._keys[token].discard(k)
            self._engines[token]._shed_slot(rule_id, key)
            self._touched[token] = None
            self._count(rule_id, key, ts_ms)
            n += 1
        return n

    def _count(self, rule_id: str, key: PartitionKey, ts_ms: int) -> None:
        self.keys_shed += 1
        counts = self.shed_by_rule
        if rule_id not in counts and len(counts) >= MAX_SHED_RULES:
            del counts[next(iter(counts))]
        counts[rule_id] = counts.get(rule_id, 0) + 1
        now = self._monotonic()
        self._last_shed = now
        start, given = self._minute if self._minute is not None else (now, 0)
        if now - start >= 60.0:
            start, given = now, 0
        if given >= self._per_minute:
            self.records_omitted += 1
        else:
            given += 1
            self._pending.append(Shed(rule_id, key_text(key), ts_ms))
        self._minute = (start, given)

    def take_shed(self) -> list[Shed]:
        """The sheds given out since the last call, oldest first."""
        taken, self._pending = self._pending, []
        return taken

    def take_touched(self) -> list[Engine]:
        """The engines that lost a state since the last call: their next save must not hold it."""
        tokens, self._touched = self._touched, {}
        return [self._engines[t] for t in tokens if t in self._engines]

    def shedding(self) -> bool:
        """Whether a state was shed in the last :data:`SHEDDING_WINDOW_S`."""
        last = self._last_shed
        return last is not None and self._monotonic() - last < SHEDDING_WINDOW_S


STAT_NAMES = ("events", "matches", "late_dropped", "evicted_partitions", "rule_errors")
"""Counters every engine's ``stats`` holds (starting at 0); ``restore`` adds any missing one."""


def normalize_key_part(value: Any) -> Any:
    """Canonical, hashable, JSON-stable form of one partition-field value.

    ``None``/str/int/float/bool are kept as-is. Anything else (list, dict, ...) becomes its
    canonical JSON text (``sort_keys``, compact separators, ``default=str``), so equal values
    share a partition regardless of dict order, and the key, ``Match.partition_key`` and
    ``match_id`` are identical before and after a JSON snapshot round trip (idempotent).

    Known collisions (Python equality; tracked in spec section 9): ``True``/``1``/``1.0``
    land in the same partition, and a list ``[1]`` shares the partition of the string
    ``"[1]"``.
    """
    if value is None or isinstance(value, _SCALARS):
        return value
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
    except (TypeError, ValueError):  # e.g. dict with mixed-type keys, circular data
        return repr(value)


def partition_key(event: dict[str, Any], fields: Sequence[str]) -> PartitionKey:
    return tuple(normalize_key_part(event.get(f)) for f in fields)


@dataclass(slots=True)
class PartitionSlot:
    """Engine-owned bookkeeping around one matcher state (one rule x one partition)."""

    state: Any
    last_seen_ts: int
    last_match_ts: int | None = None
    armed: int | None = None  # deadline last pushed on the rule's heap (not snapshotted)
    wm_failures: int = 0  # consecutive failed deadline firings (not snapshotted)
    alert_armed: int | None = None  # as ``armed``, on the rule's alert heap
    idle: int | None = None  # time of its entry on the rule's idle heap (not snapshotted)


@dataclass(frozen=True, slots=True)
class RuleEntry:
    """Per-rule values precomputed for the hot path (taken by ``_make_entry`` when the rule
    is added, so later mutation of the stored ``Rule`` does not change dispatch)."""

    rule_id: str
    rule: Rule
    matcher: Matcher[Any]
    streams: frozenset[str]
    partition_by: tuple[str, ...]
    time_semantics: str
    allowed_lateness_ms: int
    stateless: bool  # matcher is a StatelessMatcher and the rule has no cooldown
    alerts_by_time: bool  # a deadline of this rule can raise an alert


def _make_entry(rule: Rule, matcher: Matcher[Any]) -> RuleEntry | None:
    """The dispatch entry of ``rule`` (``None`` while it is disabled)."""
    if not rule.enabled:
        return None
    return RuleEntry(
        rule_id=rule.id,
        rule=rule,
        matcher=matcher,
        streams=matcher.streams,
        partition_by=tuple(rule.partition_by),
        time_semantics=rule.time_semantics,
        allowed_lateness_ms=rule.allowed_lateness_ms,
        stateless=getattr(matcher, "stateless", False) is True and rule.cooldown_ms == 0,
        alerts_by_time=_alerts_by_time(matcher),
    )


def _alerts_by_time(matcher: Matcher[Any]) -> bool:
    return bool(getattr(matcher, "alerts_by_time", True))


def _alert_deadline(matcher: Matcher[Any], state: Any, deadline: int | None) -> int | None:
    """``matcher.next_alert_deadline``; without it, ``deadline`` (its ``next_deadline``)."""
    ask = getattr(matcher, "next_alert_deadline", None)
    if deadline is None or ask is None:
        return deadline
    alert: int | None = ask(state)
    return alert


def _idle_times(
    rule: Rule, matcher: Matcher[Any], slot: PartitionSlot, ttl_ms: int | None
) -> tuple[int | None, int | None]:
    """The first watermarks at which a slot without a deadline can go: because nothing in it
    matters any more, and because of the TTL (``None``: never)."""
    cooldown = rule.cooldown_ms if slot.last_match_ts is not None else 0
    cooled = (slot.last_match_ts or 0) + cooldown
    ttl = None
    if ttl_ms is not None:
        ttl = slot.last_seen_ts + ttl_ms + 1
        if cooldown > 0:
            ttl = max(ttl, cooled)
    release: int | None = None
    if not matcher.is_empty(slot.state):
        expires_at = getattr(matcher, "expires_at", None)  # optional
        release = None if expires_at is None else expires_at(slot.state)
        if release is None:
            return None, ttl
    if cooldown > 0:
        event_time = rule.time_semantics == "event"
        cooled += expiry_margin(
            cooldown, event_time=event_time, lateness_ms=rule.allowed_lateness_ms
        )
        release = cooled if release is None else max(release, cooled)
    return release, ttl


def _earlier(a: int | None, b: int | None) -> int | None:
    return b if a is None else a if b is None else min(a, b)


GroupMember = tuple[int, Rule, EventMatcher]  # (position in the stream's rule order, ...)


@dataclass(frozen=True, slots=True)
class PredicateGroup:
    """Stateless event rules of one stream that share ``(where_key, time_semantics,
    allowed_lateness_ms, partition_by)``: ``where`` (the first member's compiled predicate)
    is evaluated once per event, then each member binds its own match."""

    where: Compiled
    time_semantics: str
    allowed_lateness_ms: int
    partition_by: tuple[str, ...]
    members: tuple[GroupMember, ...]  # in stream rule order


@dataclass(frozen=True, slots=True)
class ThresholdGroup:
    """Stateless event rules of one stream whose ``where`` is a single ``field OP number``
    comparison (``threshold_index.index_term``) sharing ``(field, time_semantics,
    allowed_lateness_ms, partition_by)``: the event value is converted once and the matching
    members are found by ``index`` (keyed by member position), then each binds its match."""

    field: str
    index: ThresholdIndex
    time_semantics: str
    allowed_lateness_ms: int
    partition_by: tuple[str, ...]
    members: tuple[GroupMember, ...]  # in stream rule order
    by_position: dict[int, GroupMember]


Step = tuple[int, RuleEntry | PredicateGroup | ThresholdGroup]  # (position of entry/1st member)
Dispatch = dict[str, tuple[Step, ...]]
_GroupKey = tuple[str, str, int, tuple[str, ...]]
_IndexKey = tuple[str, str, int, tuple[str, ...]]  # (field, time_semantics, lateness, part.)


def _index_candidates(
    entries: list[RuleEntry], use_index: bool
) -> dict[int, tuple[_IndexKey, str, float]]:
    """Positions served by a threshold index -> ``(index key, op, threshold)``.

    A ``(field, time_semantics, allowed_lateness_ms, partition_by)`` family is indexed only
    when its members carry at least two distinct predicates (``where_key``): one shared
    predicate is already evaluated once per event by its :class:`PredicateGroup`.
    """
    if not use_index:
        return {}
    families: dict[_IndexKey, list[tuple[int, str, float, str]]] = {}
    for pos, entry in enumerate(entries):
        matcher = entry.matcher
        if not (entry.stateless and isinstance(matcher, EventMatcher)):
            continue
        term = matcher.index_term
        if term is None:
            continue
        field, op, threshold = term
        ikey = (field, entry.time_semantics, entry.allowed_lateness_ms, entry.partition_by)
        families.setdefault(ikey, []).append((pos, op, threshold, matcher.where_key))
    served: dict[int, tuple[_IndexKey, str, float]] = {}
    for ikey, family in families.items():
        if len({where_key for _, _, _, where_key in family}) < 2:
            continue
        for pos, op, threshold, _ in family:
            served[pos] = (ikey, op, threshold)
    return served


def _plan_stream(entries: list[RuleEntry], use_index: bool) -> tuple[Step, ...]:
    """Steps of one stream: one per stateful/other entry, one per predicate group, one per
    threshold group."""
    served = _index_candidates(entries, use_index)
    steps: list[Step] = []
    groups: dict[_GroupKey, list[GroupMember]] = {}
    indexed: dict[_IndexKey, list[tuple[GroupMember, str, float]]] = {}
    for pos, entry in enumerate(entries):
        matcher = entry.matcher
        term = served.get(pos)
        if term is not None:
            assert isinstance(matcher, EventMatcher)
            ikey, op, threshold = term
            indexed.setdefault(ikey, []).append(((pos, entry.rule, matcher), op, threshold))
        elif entry.stateless and isinstance(matcher, EventMatcher):
            gkey = (
                matcher.where_key,
                entry.time_semantics,
                entry.allowed_lateness_ms,
                entry.partition_by,
            )
            groups.setdefault(gkey, []).append((pos, entry.rule, matcher))
        else:
            steps.append((pos, entry))
    for gkey, members in groups.items():
        group = PredicateGroup(
            where=members[0][2].where,
            time_semantics=gkey[1],
            allowed_lateness_ms=gkey[2],
            partition_by=gkey[3],
            members=tuple(members),
        )
        steps.append((members[0][0], group))
    for ikey, family in indexed.items():
        index_members = tuple(member for member, _, _ in family)
        tgroup = ThresholdGroup(
            field=ikey[0],
            index=ThresholdIndex([(m[0], op, t) for m, op, t in family]),
            time_semantics=ikey[1],
            allowed_lateness_ms=ikey[2],
            partition_by=ikey[3],
            members=index_members,
            by_position={m[0]: m for m in index_members},
        )
        steps.append((family[0][0][0], tgroup))
    steps.sort(key=_step_position)  # each step at its first member's position
    return tuple(steps)


def _step_position(step: Step) -> int:
    return step[0]


def _build_dispatch(
    entries: Iterable[RuleEntry | None], use_index: bool = True
) -> tuple[Dispatch, tuple[RuleEntry, ...]]:
    """Return ``(stream -> steps, all enabled entries)``, both in insertion order."""
    by_stream: dict[str, list[RuleEntry]] = {}
    enabled: list[RuleEntry] = []
    for entry in entries:
        if entry is None:
            continue  # disabled rule
        enabled.append(entry)
        for stream in entry.streams:
            by_stream.setdefault(stream, []).append(entry)
    dispatch = {s: _plan_stream(es, use_index) for s, es in by_stream.items()}
    return dispatch, tuple(enabled)


class Engine:
    """Evaluates IR v2 rules over a stream of events (see the module docstring for time).

    State layout: ``_partitions[rule_id][partition_key] -> PartitionSlot``. A rule's inner
    dict exists only while it has slots; it is dropped by ``add_rule`` (upsert),
    ``remove_rule`` and when its last slot goes away.

    Dispatch: ``_dispatch[stream]`` is an immutable tuple of steps over the enabled rules
    consuming that stream (in rule-insertion order). ``add_rule`` and ``remove_rule`` only
    mark it stale (so loading N rules costs one rebuild, not N); it is rebuilt on first use
    (``on_event``, ``on_watermark``, reading ``_dispatch``/``_enabled``), and eagerly by
    ``restore``. Rules whose matcher is a ``StatelessMatcher`` and whose ``cooldown_ms``
    is 0 take the stateless fast path: no partition slot is created and the partition key is
    computed only when a match is produced. Stateless event rules sharing ``(predicate_key,
    time_semantics, allowed_lateness_ms, partition_by)`` form one :class:`PredicateGroup`
    whose predicate is evaluated once per event. Stateless event rules whose predicate is a
    single ``field OP number`` comparison (``OP`` in ``> >= < <=``) and that share ``(field,
    time_semantics, allowed_lateness_ms, partition_by)`` with at least one *different* such
    predicate form one :class:`ThresholdGroup` answered by a ``bisect`` index (disabled for
    engines built while ``threshold_index.INDEX_ENABLED`` is False). Matches are still
    returned in rule-insertion order (each step's matches are tagged with the rule's
    position and sorted at the end).

    ``rule.enabled`` (and ``partition_by``, ``time_semantics``, ``allowed_lateness_ms``,
    ``cooldown_ms == 0``) are read at ``add_rule`` time; mutating the stored ``Rule`` later
    does not change dispatch. To disable a rule call
    ``add_rule(rule.model_copy(update={"enabled": False}))`` (an upsert: its state is
    discarded); to re-enable it, ``add_rule`` the enabled rule again.
    """

    def __init__(
        self,
        state_ttl_ms: int | None = None,
        *,
        strict: bool = False,
        quarantine_after: int = 3,
        max_run_events_cap: int = MAX_RUN_EVENTS_CAP,
        state_budget: StateBudget | None = None,
    ) -> None:
        if type(quarantine_after) is not int or quarantine_after <= 0:
            raise ValueError(f"quarantine_after must be a positive int, got {quarantine_after!r}")
        if type(max_run_events_cap) is not int or max_run_events_cap <= 0:
            msg = f"max_run_events_cap must be a positive int, got {max_run_events_cap!r}"
            raise ValueError(msg)
        self.max_run_events_cap = max_run_events_cap
        self.state_ttl_ms = state_ttl_ms
        self.strict = bool(strict)
        self.quarantine_after = quarantine_after
        self._rules: dict[str, Rule] = {}
        self._matchers: dict[str, Matcher[Any]] = {}
        self._partitions: dict[str, dict[PartitionKey, PartitionSlot]] = {}
        self._deadlines: dict[str, list[HeapEntry]] = {}
        self._alerts: dict[str, list[HeapEntry]] = {}  # only rules that can alert by time
        # slots without a deadline, by when they are to be dropped (module doc, Release and TTL)
        self._idle: dict[str, list[HeapEntry]] = {}
        self._idle_next: int | None = None  # no entry of those heaps is earlier
        self._overdue: dict[str, dict[PartitionKey, None]] = {}  # past the TTL, not evicted yet
        self._entries: dict[str, RuleEntry | None] = {}  # per rule, None while disabled
        self._use_index = _threshold_index.INDEX_ENABLED
        # (dispatch, enabled entries); None = stale, rebuilt by ``_tables`` on first use
        self._table: tuple[Dispatch, tuple[RuleEntry, ...]] | None = ({}, ())
        self._tick = itertools.count()
        self._watermark: int | None = None
        # The time of the caller never steps back, except where a state is ahead of it since before
        # ``change_clock``: that state then gets its own last time. Not snapshotted.
        self.steady_clock = False
        self.stats: dict[str, int] = dict.fromkeys(STAT_NAMES, 0)
        # shares the ``stats`` dict object: never rebind ``self.stats`` (restore updates it)
        self._ctx = MatchContext(self.stats, max_run_events_cap=max_run_events_cap)
        self._overflows: deque[Overflow] = deque(maxlen=MAX_PENDING_OVERFLOWS)
        self._budget: StateBudget | None = None  # set by ``StateBudget.join``
        self._budget_token = -1
        if state_budget is not None:
            state_budget.join(self)

    # ------------------------------------------------------------------ rules
    def add_rule(self, rule: Rule) -> AddResult:
        """Insert or replace ``rule``; returns what happened.

        ``"added"``: no rule had its id. ``"kept"``: the active rule of that id is equal to
        ``rule`` (same model, compared by its JSON dump, so that ``1``, ``1.0`` and ``true``
        differ): nothing changes, its open windows, sequences and cooldowns stay (R37; a rule of
        format 2 and its upgrade to 3 are equal, whatever the bytes they came from).
        ``"replaced"``: any other rule; the state of the previous version is discarded.
        Re-adding the same ``Rule`` object after mutating it is a no-op (``"kept"``): build a
        changed copy instead (``rule.model_copy(update=...)``).

        ``rule`` is already semantically valid: ``Rule`` runs ``validate_rule`` in its model
        validator (``model_validate`` / construction); ``model_construct`` bypasses it.
        """
        active = self._rules.get(rule.id)
        if active is not None and (
            active is rule or active.model_dump_json() == rule.model_dump_json()
        ):
            return "kept"
        matcher = build_matcher(rule)  # raises before any mutation
        entry = _make_entry(rule, matcher)
        self._rules[rule.id] = rule
        self._matchers[rule.id] = matcher
        self._entries[rule.id] = entry  # same key order as ``_rules``
        self._drop_rule_state(rule.id)
        self._table = None  # rebuilt on first use: N add_rule calls cost one rebuild
        return "added" if active is None else "replaced"

    def remove_rule(self, rule_id: str) -> None:
        """Remove ``rule_id`` and free all its state (no-op if unknown)."""
        self._rules.pop(rule_id, None)
        self._matchers.pop(rule_id, None)
        self._entries.pop(rule_id, None)
        self._ctx.capped.pop(rule_id, None)
        self._drop_rule_state(rule_id)
        self._table = None  # rebuilt on first use

    def _tables(self) -> tuple[Dispatch, tuple[RuleEntry, ...]]:
        """The dispatch table and enabled entries, rebuilt first if a rule changed."""
        table = self._table
        if table is None:
            table = self._table = _build_dispatch(self._entries.values(), self._use_index)
        return table

    @property
    def _dispatch(self) -> Dispatch:
        return self._tables()[0]

    @property
    def _enabled(self) -> tuple[RuleEntry, ...]:
        return self._tables()[1]

    def reads(self, stream: str) -> bool:
        """Whether an enabled rule reads events of ``stream``."""
        return stream in self._dispatch

    def _drop_rule_state(self, rule_id: str) -> None:
        budget = self._budget
        if budget is not None:
            for key in self._partitions.get(rule_id, ()):
                budget.drop(self._budget_token, rule_id, key)
        self._partitions.pop(rule_id, None)
        self._deadlines.pop(rule_id, None)
        self._alerts.pop(rule_id, None)
        self._idle.pop(rule_id, None)
        self._overdue.pop(rule_id, None)

    def state_size(self) -> int:
        """Total number of live partition states across all rules."""
        return sum(len(parts) for parts in self._partitions.values())

    # ------------------------------------------------------------ state budget
    @property
    def state_budget(self) -> StateBudget | None:
        """The :class:`StateBudget` this engine joined, if any (R30)."""
        return self._budget

    def state_bytes(self) -> int:
        """Estimated bytes of all partition states, as a :class:`StateBudget` counts them
        (computed now: it walks every state)."""
        return sum(
            self._slot_bytes(rule_id, key, slot)
            for rule_id, parts in self._partitions.items()
            for key, slot in parts.items()
        )

    def _slot_bytes(self, rule_id: str, key: PartitionKey, slot: PartitionSlot) -> int:
        ask = getattr(self._matchers[rule_id], "state_bytes", None)
        size = _SLOT_BYTES + value_bytes(key)
        return size + (sys.getsizeof(slot.state) if ask is None else int(ask(slot.state)))

    def _account(
        self, rule_id: str, key: PartitionKey, slot: PartitionSlot, *, touch: bool
    ) -> None:
        """Tell the budget the size of a state after a matcher call (``touch``: an event)."""
        budget = self._budget
        if budget is None:
            return
        parts = self._partitions.get(rule_id)
        if parts is None or parts.get(key) is not slot:
            budget.drop(self._budget_token, rule_id, key)  # the call left nothing
            return
        try:
            size = self._slot_bytes(rule_id, key, slot)
        except Exception:  # a state that cannot be measured still counts
            if self.strict:
                raise
            size = _SLOT_BYTES
        budget.put(self._budget_token, rule_id, key, size, touch=touch)

    def _forget(self, rule_id: str, key: PartitionKey) -> None:
        if self._budget is not None:
            self._budget.drop(self._budget_token, rule_id, key)

    def _account_all(self) -> None:
        """Tell a budget just joined every state, the one with the oldest last event first."""
        slots = [
            (slot.last_seen_ts, i, rule_id, key, slot)
            for i, (rule_id, parts) in enumerate(self._partitions.items())
            for key, slot in parts.items()
        ]
        slots.sort(key=_by_last_seen)
        for _, _, rule_id, key, slot in slots:
            self._account(rule_id, key, slot, touch=True)

    def _shed_slot(self, rule_id: str, key: PartitionKey) -> None:
        """Drop a state for the budget (which no longer counts it)."""
        slot = self._partitions.get(rule_id, {}).get(key)
        if slot is not None:
            self._drop_slot(rule_id, key, slot)

    @property
    def runs_capped_by_rule(self) -> dict[str, int]:
        """``stats["runs_capped"]`` by rule id, since this engine was built (not in snapshots)."""
        return dict(self._ctx.capped)

    def take_overflows(self) -> list[Overflow]:
        """The overflows since the last call (at most :data:`MAX_PENDING_OVERFLOWS`, the newest),
        oldest first; whoever reports them calls this after each event."""
        if not self._overflows:
            return []
        taken = list(self._overflows)
        self._overflows.clear()
        return taken

    def has_pending_deadlines(self) -> bool:
        """True when some partition slot has a live scheduled deadline (``slot.armed``).

        Stale heap entries (dropped, evicted or re-armed slots) are ignored. Read-only.
        """
        return any(
            slot.armed is not None for parts in self._partitions.values() for slot in parts.values()
        )

    def next_deadline(self) -> int | None:
        """Earliest time at which ``on_watermark`` changes a state (an absence fires, a window
        closes, a run or an ``all_of`` part expires), or None. Dropping a slot that matters no
        more (Release) and the TTL eviction are not counted. It can be at or before the
        watermark (a state restored or shifted into the past)."""
        return self._earliest(self._deadlines, alerts=False)

    def next_alert_deadline(self) -> int | None:
        """Earliest time at which ``on_watermark`` can return a match, or None.

        No ``on_watermark`` below it returns one, as long as no event is offered and no rule
        changes. A cooldown, or the other parts of an ``all_of``, can still keep the alert back.
        """
        return self._earliest(self._alerts, alerts=True)

    def _earliest(self, heaps: dict[str, list[HeapEntry]], *, alerts: bool) -> int | None:
        """The least live top of ``heaps``; stale entries met on the way are dropped."""
        best: int | None = None
        for rule_id, heap in heaps.items():
            if self._entries.get(rule_id) is None:
                continue  # disabled: its deadlines are not fired
            parts = self._partitions.get(rule_id, {})
            while heap:
                deadline, _, key = heap[0]
                slot = parts.get(key)
                if slot is not None and (slot.alert_armed if alerts else slot.armed) == deadline:
                    if best is None or deadline < best:
                        best = deadline
                    break
                heapq.heappop(heap)
        return best

    # ------------------------------------------------------------------ input
    def on_event(
        self,
        event: dict[str, Any],
        ts_ms: int,
        stream: str = "default",
        event_id: EventId = None,
        now_ms: int | None = None,
    ) -> list[Match]:
        """Offer one event of ``stream`` at ``ts_ms``; return the matches it completes.

        ``now_ms`` is the caller's clock, the time of stateful processing-time rules (default
        ``ts_ms``; see the module doc).

        ``event_id`` (optional, ``str`` or ``int``) identifies the event, e.g. a Kafka
        ``topic:partition:offset``. It is recorded in ``Match.event_ids`` (also for events a
        sequence or ``all_of`` keeps in its state, and through ``snapshot``/``restore``) and,
        when every bound event of a match has one, ``match_id`` is derived from the ids
        instead of the timestamps. Callers that deduplicate by ``match_id`` must pass it:
        without ids, distinct same-millisecond events of one partition give the same id.

        ``event_id`` must be ``None``, a ``str`` or an ``int``; ``bool`` is rejected (it would
        be hashed as JSON ``true``/``false``, and ``True`` equals ``1``). Anything else raises
        ``TypeError`` here, before the event is counted or offered to any rule, instead of
        later when ``match_id`` or ``snapshot`` is computed.
        """
        if event_id is not None and (
            isinstance(event_id, bool) or not isinstance(event_id, (str, int))
        ):
            msg = f"event_id must be a str, an int or None, got {type(event_id).__name__}"
            raise TypeError(msg)
        self.stats["events"] += 1
        self._ctx.event_id = event_id
        table = self._table
        if table is None:
            table = self._tables()
        steps = table[0].get(stream)
        if not steps:
            return []
        wm = self._watermark
        event_ts = ts_ms
        hits: list[tuple[int, list[Match]]] = []  # (position in rule order, matches)
        for pos, step in steps:
            if (
                step.time_semantics == "event"
                and wm is not None
                and event_ts < wm - step.allowed_lateness_ms
            ):
                n = 1 if isinstance(step, RuleEntry) else len(step.members)
                self.stats["late_dropped"] += n  # once per dropping rule
                continue
            if isinstance(step, PredicateGroup):
                self._run_group(step, event, event_ts, event_id, hits)
                continue
            if isinstance(step, ThresholdGroup):
                self._run_index(step, event, event_ts, event_id, hits)
                continue
            entry = step
            rule_id, rule, matcher = entry.rule_id, entry.rule, entry.matcher
            if entry.stateless:
                try:
                    raw = cast(StatelessMatcher, matcher).match_stateless(event, event_ts, stream)
                except Exception:  # isolate, as on the stateful path
                    if self.strict:
                        raise
                    self._ctx.incr("rule_errors")
                    continue
                if raw:
                    key = partition_key(event, entry.partition_by)  # only when matched
                    hits.append((pos, self._emit_stateless(rule, key, raw, event_id)))
                continue
            if entry.time_semantics == "event":
                ts_ms = event_ts
            else:
                ts_ms = event_ts if now_ms is None else now_ms
            key = partition_key(event, entry.partition_by)
            parts = self._partitions.setdefault(rule_id, {})
            slot = parts.get(key)
            if slot is None:
                slot = parts[key] = PartitionSlot(matcher.new_state(), ts_ms)
            elif self.steady_clock and entry.time_semantics != "event":
                ts_ms = slot.last_seen_ts = max(slot.last_seen_ts, ts_ms)
            else:
                slot.last_seen_ts = max(slot.last_seen_ts, ts_ms)
                last = slot.last_match_ts
                if last is not None and last > ts_ms and entry.time_semantics != "event":
                    slot.last_match_ts = ts_ms  # time stepped back: do not wait for it to return
            self._ctx.overflowed = 0
            try:
                raw = matcher.on_event(slot.state, event, ts_ms, stream, self._ctx)
            except Exception:  # isolate: a faulty rule must not break the others
                if self.strict:
                    raise
                self._ctx.incr("rule_errors")
                raw = []
            if self._ctx.overflowed:
                self._overflows.append(Overflow(rule_id, key_text(key), event_ts))
            emitted = self._emit(rule, key, slot, raw)
            if emitted:
                hits.append((pos, emitted))
            self._settle_safe(rule_id, key, slot)
            if self._budget is not None:
                self._account(rule_id, key, slot, touch=True)
        budget = self._budget
        if budget is not None and budget.over():
            budget.shed(event_ts)
        if len(hits) > 1:
            hits.sort(key=_position)  # a group emits for all its members at its first one
        out: list[Match] = []
        for _, matches in hits:
            out.extend(matches)
        return out

    def _run_group(
        self,
        group: PredicateGroup,
        event: dict[str, Any],
        ts_ms: int,
        event_id: EventId,
        hits: list[tuple[int, list[Match]]],
    ) -> None:
        """Evaluate a group's shared predicate once; bind and emit one match per member."""
        try:
            matched = group.where(event, None)
        except Exception:  # each member would have raised: count per rule
            if self.strict:
                raise
            self._ctx.incr("rule_errors", len(group.members))
            return
        if not matched:
            return
        key = partition_key(event, group.partition_by)  # only when matched; shared
        for pos, rule, matcher in group.members:
            try:
                raw = matcher.bind(event, ts_ms)
            except Exception:  # isolate, as on the stateful path
                if self.strict:
                    raise
                self._ctx.incr("rule_errors")
                continue
            hits.append((pos, self._emit_stateless(rule, key, raw, event_id)))

    def _run_index(
        self,
        group: ThresholdGroup,
        event: dict[str, Any],
        ts_ms: int,
        event_id: EventId,
        hits: list[tuple[int, list[Match]]],
    ) -> None:
        """Convert the event value once, find the satisfied members by bisect, bind each.

        Same outcome as evaluating every member's ``where`` (``field OP threshold``): a
        missing/``None``/unconvertible value matches nothing; an unexpected exception from
        the conversion counts one rule error per member, as each predicate would have raised.
        """
        try:
            number = event_number(event.get(group.field))
        except Exception:  # each member would have raised: count per rule
            if self.strict:
                raise
            self._ctx.incr("rule_errors", len(group.members))
            return
        if number is None:
            return
        positions = group.index.matching(number)
        if not positions:
            return
        key = partition_key(event, group.partition_by)  # only when matched; shared
        by_position = group.by_position
        for pos in positions:
            _, rule, matcher = by_position[pos]
            try:
                raw = matcher.bind(event, ts_ms)
            except Exception:  # isolate, as on the stateful path
                if self.strict:
                    raise
                self._ctx.incr("rule_errors")
                continue
            hits.append((pos, self._emit_stateless(rule, key, raw, event_id)))

    def on_watermark(self, ts_ms: int, *, evict: bool = True) -> list[Match]:
        """Advance time to ``ts_ms``: fire due deadlines, then drop the slots that can no longer
        matter and evict the idle ones (TTL).

        ``evict=False`` leaves out the eviction: a caller that moves the watermark after each event
        can run it less often.

        ``matcher.on_watermark`` is called for a slot only when ``matcher.next_deadline`` is
        not None and ``<= ts_ms``. Dropping slots is a separate pass, outside that loop.
        """
        if self._watermark is not None and ts_ms < self._watermark:
            return []  # monotonic: never moves backwards
        self._watermark = self._ctx.watermark = ts_ms
        self._ctx.event_id = None  # no event is being offered
        out: list[Match] = []
        enabled = self._enabled  # immutable tuple: safe to iterate while firing
        # a loop, not ``any()`` over a generator: called before every event in broker time
        for heap in self._deadlines.values():
            if heap and heap[0][0] <= ts_ms:
                for entry in enabled:
                    if not entry.stateless:  # stateless rules never hold deadlines
                        out.extend(self._fire_deadlines(entry.rule_id, entry.rule, ts_ms))
                self._earliest(self._alerts, alerts=True)  # drops the entries that are over now
                break
        if self._idle_next is not None and self._idle_next <= ts_ms:
            self._drop_idle(ts_ms)
        if evict and self._overdue:
            self._evict_overdue(ts_ms)
        budget = self._budget
        if budget is not None and budget.over():
            budget.shed(ts_ms)
        return out

    def change_clock(self) -> None:
        """The caller goes on with another clock, which does not step back (:attr:`steady_clock`)
        but may be behind the old one.

        The watermark of the old clock is forgotten: it would make events late and hold back
        deadlines and the release of states. States stay. One whose last event is ahead of the new
        clock takes each event at the time of that last one until the clock gets there, so nothing
        is offered to it out of order. The other states are not held back."""
        self._watermark = self._ctx.watermark = None
        self.steady_clock = True

    def newest_state_ms(self) -> int | None:
        """The latest time of an event that a state of a processing-time rule has seen."""
        return max(
            (
                slot.last_seen_ts
                for rule_id, parts in self._partitions.items()
                if self._rules[rule_id].time_semantics != "event"
                for slot in parts.values()
            ),
            default=None,
        )

    def _holds_runs(self, rule_id: str, slot: PartitionSlot) -> bool:
        """Whether ``shift_time`` moves something in it: it is over at a limit, or never, and not
        some time after its last event as windows and cooldowns are."""
        matcher = self._matchers[rule_id]
        if matcher.is_empty(slot.state):
            return False
        expires_at = getattr(matcher, "expires_at", None)  # optional
        return expires_at is None or expires_at(slot.state) is None

    def shift_time(self, ms: int, *, runs_only: bool = False) -> None:
        """Leave a pause of ``ms`` out of the time limits of processing-time rules.

        Open sequence runs and the remembered parts of an ``all_of`` move ``ms`` later, and so do
        their deadlines (absence, ``within_ms``) and the idle time of every state (TTL). Windows
        and cooldowns do not: they are about the clock. Event-time rules are not touched.
        A negative ``ms`` moves runs and parts back: they continue on a clock that is behind.

        ``runs_only``: a state without runs or parts keeps its idle time too."""
        if type(ms) is not int:
            raise ValueError(f"shift_time needs an int, got {ms!r}")
        if ms == 0:
            return
        for rule_id, parts in list(self._partitions.items()):
            if self._rules[rule_id].time_semantics == "event":
                continue
            matcher = self._matchers[rule_id]
            for key, slot in list(parts.items()):
                try:
                    if self._holds_runs(rule_id, slot):
                        slot.last_seen_ts += ms
                    elif runs_only:
                        continue
                    else:
                        slot.last_seen_ts += max(0, ms)  # windows do not move back
                    matcher.shift_state(slot.state, ms)
                    slot.armed = matcher.next_deadline(slot.state)
                    if slot.alert_armed is not None:
                        slot.alert_armed = _alert_deadline(matcher, slot.state, slot.armed)
                except Exception:  # isolate, as in _settle_safe: drop the slot
                    if self.strict:
                        raise
                    self._ctx.incr("rule_errors")
                    self._drop_slot(rule_id, key, slot)
            if rule_id in self._deadlines:
                self._rebuild_heap(rule_id, alerts=False)
            if rule_id in self._alerts:
                self._rebuild_heap(rule_id, alerts=True)
            for key, slot in list(self._partitions.get(rule_id, {}).items()):
                slot.idle = None
                self._idle_safe(rule_id, key, slot)
            if rule_id in self._partitions:
                self._rebuild_idle(rule_id)

    def _fire_deadlines(self, rule_id: str, rule: Rule, ts_ms: int) -> list[Match]:
        heap = self._deadlines.get(rule_id)
        parts = self._partitions.get(rule_id)
        if not heap or parts is None:
            return []
        due: dict[PartitionKey, None] = {}  # ordered set, deadline order
        while heap and heap[0][0] <= ts_ms:
            at, _, key = heapq.heappop(heap)
            slot = parts.get(key)
            # only the live entry places a slot: a stale one (an older deadline) would put it
            # before others armed earlier, and whether it is still here depends on who asked for
            # ``next_deadline`` before, which drops stale entries (``_earliest``)
            if slot is not None and slot.armed == at:
                due[key] = None
        matcher = self._matchers[rule_id]
        out: list[Match] = []
        for key in due:
            slot = parts.get(key)
            if slot is None:
                continue  # stale entry: slot dropped or evicted
            try:
                deadline = matcher.next_deadline(slot.state)
                if deadline is None or deadline > ts_ms:
                    continue  # stale entry: its current deadline has its own heap entry
                raw = matcher.on_watermark(slot.state, ts_ms, self._ctx)
            except Exception:  # isolate, as in on_event
                if self.strict:
                    raise
                self._ctx.incr("rule_errors")
                slot.wm_failures += 1
                if slot.wm_failures >= self.quarantine_after:
                    self._quarantine(rule_id, key, slot)
                    continue
                raw = []
            else:
                slot.wm_failures = 0
            out.extend(self._emit(rule, key, slot, raw))
            slot.armed = None  # force re-arming even if the deadline did not change
            self._settle_safe(rule_id, key, slot)
            if self._budget is not None:
                self._account(rule_id, key, slot, touch=False)
        return out

    def _settle_safe(self, rule_id: str, key: PartitionKey, slot: PartitionSlot) -> None:
        """``_settle`` that never raises: a slot whose state the matcher cannot inspect any
        more (``is_empty`` / ``next_deadline`` raise) is dropped and counted in
        ``stats["rule_errors"]``."""
        try:
            self._settle(rule_id, key, slot)
        except Exception:  # counted, never swallowed silently
            if self.strict:
                raise
            self._ctx.incr("rule_errors")
            self._drop_slot(rule_id, key, slot)

    def _drop_slot(self, rule_id: str, key: PartitionKey, slot: PartitionSlot) -> None:
        """Remove ``slot`` (if still current) and the rule's state once it has no slot.

        Heap entries of the slot become stale and are skipped when popped."""
        parts = self._partitions.get(rule_id)
        if parts is not None:
            if parts.get(key) is slot:
                del parts[key]
                self._forget(rule_id, key)
            if not parts:
                self._drop_rule_state(rule_id)

    def _quarantine(self, rule_id: str, key: PartitionKey, slot: PartitionSlot) -> None:
        """Drop a slot whose deadline firing failed ``quarantine_after`` times in a row."""
        self._ctx.incr("quarantined_slots")
        self._drop_slot(rule_id, key, slot)

    def _settle(self, rule_id: str, key: PartitionKey, slot: PartitionSlot) -> None:
        """After a matcher call: drop the slot if it holds nothing, else re-arm its deadline."""
        rule, matcher = self._rules[rule_id], self._matchers[rule_id]
        parts = self._partitions[rule_id]
        cooling = rule.cooldown_ms > 0 and slot.last_match_ts is not None
        if matcher.is_empty(slot.state) and not cooling:
            if parts.get(key) is slot:
                del parts[key]
                self._forget(rule_id, key)
            if not parts:
                self._drop_rule_state(rule_id)
            return
        deadline = matcher.next_deadline(slot.state)
        push = deadline is not None and deadline != slot.armed
        slot.armed = deadline
        if push:
            assert deadline is not None
            self._push(rule_id, key, deadline, alerts=False)
        if deadline is None:
            self._arm_idle(rule_id, key, slot)
        entry = self._entries.get(rule_id)
        if entry is None or not entry.alerts_by_time:
            return
        alert = _alert_deadline(matcher, slot.state, deadline)
        push = alert is not None and alert != slot.alert_armed
        slot.alert_armed = alert
        if push:
            assert alert is not None
            self._push(rule_id, key, alert, alerts=True)

    def _arm_idle(self, rule_id: str, key: PartitionKey, slot: PartitionSlot) -> None:
        """Put a slot without a deadline on the idle heap, unless it is there for an earlier time:
        it is looked at then, and put back if events came since."""
        rule, matcher = self._rules[rule_id], self._matchers[rule_id]
        at = _earlier(*_idle_times(rule, matcher, slot, self.state_ttl_ms))
        if at is None or (slot.idle is not None and slot.idle <= at):
            return
        slot.idle = at
        heap = self._idle.setdefault(rule_id, [])
        heapq.heappush(heap, (at, next(self._tick), key))
        if self._idle_next is None or at < self._idle_next:
            self._idle_next = at
        if len(heap) > 2 * len(self._partitions[rule_id]) + 64:
            self._rebuild_idle(rule_id)

    def _idle_safe(self, rule_id: str, key: PartitionKey, slot: PartitionSlot) -> None:
        """Look at a slot again; drop it if the matcher cannot inspect it (as in _settle_safe)."""
        try:
            if self._matchers[rule_id].next_deadline(slot.state) is None:
                self._arm_idle(rule_id, key, slot)
        except Exception:
            if self.strict:
                raise
            self._ctx.incr("rule_errors")
            self._drop_slot(rule_id, key, slot)

    def _rebuild_idle(self, rule_id: str) -> None:
        """Replace the rule's idle heap with one entry per slot that has one."""
        heap: list[HeapEntry] = [
            (slot.idle, next(self._tick), key)
            for key, slot in self._partitions[rule_id].items()
            if slot.idle is not None
        ]
        heapq.heapify(heap)
        self._idle[rule_id] = heap

    def _push(self, rule_id: str, key: PartitionKey, deadline: int, *, alerts: bool) -> None:
        heaps = self._alerts if alerts else self._deadlines
        heap = heaps.setdefault(rule_id, [])
        heapq.heappush(heap, (deadline, next(self._tick), key))
        if len(heap) > 2 * len(self._partitions[rule_id]) + 64:
            self._rebuild_heap(rule_id, alerts=alerts)  # nobody advances the watermark or asks

    def _rebuild_heap(self, rule_id: str, *, alerts: bool) -> None:
        """Replace the rule's heap with one live entry per armed slot (drops stale entries)."""
        heap: list[HeapEntry] = []
        for key, slot in self._partitions[rule_id].items():
            armed = slot.alert_armed if alerts else slot.armed
            if armed is not None:
                heap.append((armed, next(self._tick), key))
        heapq.heapify(heap)
        (self._alerts if alerts else self._deadlines)[rule_id] = heap

    def _drop_idle(self, ts_ms: int) -> None:
        """Drop the slots that nothing needs any more; those past the TTL go to ``_overdue``."""
        for rule_id, heap in list(self._idle.items()):
            parts = self._partitions[rule_id]
            while heap and heap[0][0] <= ts_ms:
                at, _, key = heapq.heappop(heap)
                slot = parts.get(key)
                if slot is None or slot.idle != at:
                    continue  # stale entry: slot dropped, or armed again
                slot.idle = None
                try:
                    if self._matchers[rule_id].next_deadline(slot.state) is not None:
                        continue  # armed again once the deadline has fired
                    release, ttl = _idle_times(
                        self._rules[rule_id], self._matchers[rule_id], slot, self.state_ttl_ms
                    )
                except Exception:  # isolate, as in _settle_safe: drop the slot
                    if self.strict:
                        raise
                    self._ctx.incr("rule_errors")
                    del parts[key]
                    self._forget(rule_id, key)
                    continue
                if release is not None and release <= ts_ms:
                    del parts[key]
                    self._forget(rule_id, key)
                elif ttl is not None and ttl <= ts_ms:
                    self._overdue.setdefault(rule_id, {})[key] = None
                else:
                    self._arm_idle(rule_id, key, slot)
                    heap = self._idle[rule_id]  # it may have been rebuilt
            if not parts:
                self._drop_rule_state(rule_id)
            elif not heap:
                self._idle.pop(rule_id, None)
        self._idle_next = min((heap[0][0] for heap in self._idle.values() if heap), default=None)

    def _evict_overdue(self, ts_ms: int) -> None:
        """Evict the slots past the TTL, except those that got events or a deadline since."""
        evicted = 0
        overdue, self._overdue = self._overdue, {}
        for rule_id, keys in overdue.items():
            rule, matcher = self._rules[rule_id], self._matchers[rule_id]
            parts = self._partitions[rule_id]
            for key in keys:
                slot = parts.get(key)
                if slot is None:
                    continue
                try:
                    if matcher.next_deadline(slot.state) is not None:
                        continue
                    ttl = _idle_times(rule, matcher, slot, self.state_ttl_ms)[1]
                except Exception:  # isolate, as in _settle_safe: drop the slot
                    if self.strict:
                        raise
                    self._ctx.incr("rule_errors")
                    del parts[key]
                    self._forget(rule_id, key)
                    continue
                if ttl is not None and ttl <= ts_ms:
                    del parts[key]
                    self._forget(rule_id, key)
                    evicted += 1
                else:
                    self._arm_idle(rule_id, key, slot)
            if not parts:
                self._drop_rule_state(rule_id)
        if evicted:
            self.stats["evicted_partitions"] += evicted

    def _emit(
        self, rule: Rule, key: PartitionKey, slot: PartitionSlot, raw: list[RawMatch]
    ) -> list[Match]:
        out: list[Match] = []
        for r in raw:
            if (
                rule.cooldown_ms > 0
                and slot.last_match_ts is not None
                and r.ts_ms < slot.last_match_ts + rule.cooldown_ms
            ):
                continue
            # never backwards: an absence match carries ts = start + within, which can be
            # older than a match already emitted for this slot
            if slot.last_match_ts is None or r.ts_ms > slot.last_match_ts:
                slot.last_match_ts = r.ts_ms
            out.append(_make_match(rule, key, r, flat_event_ids(r.event_ts, r.event_ids)))
        self.stats["matches"] += len(out)
        return out

    def _emit_stateless(
        self, rule: Rule, key: PartitionKey, raw: list[RawMatch], event_id: EventId
    ) -> list[Match]:
        """``_emit`` for a stateless rule: no cooldown (``cooldown_ms == 0``), no slot.

        A stateless match binds only the current event, so each of its ids is ``event_id``.
        """
        out = [
            _make_match(rule, key, r, (event_id,) * sum(map(len, r.event_ts.values()))) for r in raw
        ]
        self.stats["matches"] += len(out)
        return out

    # --------------------------------------------------------------- snapshot
    def snapshot(self) -> dict[str, Any]:
        """JSON-serializable snapshot of rules, partition states, watermark and stats.

        Pending deadlines live in the matcher states; the heaps are rebuilt on ``restore``.
        ``closes`` lists the windows that are still to close (``emit: on_close``) as ``[rule_id,
        partition key, window end]``, in rule and partition order: for readers of the snapshot.
        The states hold the same, and ``restore`` takes them from there. ``event_seen`` is ``{}``:
        the owner of the engine fills it (``SNAPSHOT_VERSION``).
        """
        partitions: dict[str, list[dict[str, Any]]] = {}
        closes: list[list[Any]] = []
        for rule_id, parts in self._partitions.items():
            matcher = self._matchers[rule_id]
            partitions[rule_id] = [
                {
                    "key": list(key),
                    "state": matcher.snapshot_state(slot.state),
                    "last_seen_ts": slot.last_seen_ts,
                    "last_match_ts": slot.last_match_ts,
                }
                for key, slot in parts.items()
            ]
            ask = getattr(matcher, "closes", None)  # windows that alert at their close
            if ask is not None:
                for key, slot in parts.items():
                    closes += ([rule_id, list(key), end] for end in ask(slot.state))
        return {
            "version": SNAPSHOT_VERSION,
            "watermark": self._watermark,
            "stats": dict(self.stats),
            "rules": [rule.model_dump(mode="json") for rule in self._rules.values()],
            "partitions": partitions,
            "event_seen": {},
            "closes": closes,
        }

    def restore(self, snap: dict[str, Any], *, now_ms: int | None = None) -> None:
        """Replace this engine's rules and state with those of ``snap`` (atomically).

        Everything is rebuilt and validated into locals first (rules, matchers, partition
        states, stats, watermark, deadline heaps); only then are the engine's fields swapped
        in one block. On any error (``ValueError``; pydantic's ``ValidationError`` for an
        invalid rule; ``ValueError("invalid snapshot: ...")`` for malformed data) the engine
        is left exactly as it was.

        ``now_ms``: the clock when ``snap`` was taken. With it, slots that its watermark had made
        useless are left out (2.0.0 kept them until the TTL). The watermark alone does not say so:
        after a step back of the clock it is ahead of events that still count.

        ``stats``: counters missing from the snapshot's ``stats`` start at 0 (every name in
        ``STAT_NAMES`` is always present after ``restore``); counters the engine does not know
        are kept as they are.
        """
        try:
            built = _build_restore(snap, self.state_ttl_ms, now_ms)
        except ValueError:
            raise
        except Exception as exc:  # malformed snapshot data of any shape
            raise ValueError(f"invalid snapshot: {type(exc).__name__}: {exc}") from exc
        rules, matchers, partitions, deadlines, alerts, idle, tick, watermark, stats = built
        # before any mutation
        entries = {rule_id: _make_entry(rule, matchers[rule_id]) for rule_id, rule in rules.items()}
        table = _build_dispatch(entries.values(), self._use_index)
        budget = self._budget
        if budget is not None:  # counted again below, from the restored states
            budget.leave(self)
        self._rules = rules
        self._matchers = matchers
        self._entries = entries
        self._table = table
        self._partitions = partitions
        self._deadlines = deadlines
        self._alerts = alerts
        self._idle = idle
        self._idle_next = min((heap[0][0] for heap in idle.values()), default=None)
        self._overdue = {}
        self._tick = tick
        self._watermark = self._ctx.watermark = watermark
        self.stats.clear()  # in place: self._ctx shares this dict
        self.stats.update(stats)
        if budget is not None:
            budget.join(self)


def _position(hit: tuple[int, list[Match]]) -> int:
    return hit[0]


def _by_last_seen(item: tuple[int, int, str, PartitionKey, PartitionSlot]) -> tuple[int, int]:
    return item[0], item[1]


def _make_match(
    rule: Rule, key: PartitionKey, r: RawMatch, event_ids: tuple[EventId, ...]
) -> Match:
    """``match_id`` is not computed here: ``Match`` derives it on first read."""
    return Match(
        rule_id=rule.id,
        rule_name=rule.name,
        severity=rule.severity,
        ts_ms=r.ts_ms,
        partition_key=key,
        events=r.events,
        details=r.details,
        event_ts=r.event_ts,
        event_ids=event_ids,
        branch=r.branch,
    )


_Restored = tuple[
    dict[str, Rule],
    dict[str, Matcher[Any]],
    dict[str, dict[PartitionKey, PartitionSlot]],
    dict[str, list[HeapEntry]],
    dict[str, list[HeapEntry]],
    dict[str, list[HeapEntry]],
    "itertools.count[int]",
    int | None,
    dict[str, int],
]


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _check_int(value: Any, what: str, optional: bool = False) -> None:
    if optional and value is None:
        return
    if not _is_int(value):
        kind = "an int or None" if optional else "an int"
        raise ValueError(f"invalid snapshot: {what} must be {kind}, got {value!r}")


def _build_restore(snap: dict[str, Any], ttl_ms: int | None, now_ms: int | None) -> _Restored:
    """Rebuild and validate the content of ``snap`` without touching any engine."""
    version = snap.get("version") if isinstance(snap, dict) else None
    if type(version) is not int or version not in READ_VERSIONS:
        raise ValueError(f"unsupported snapshot version: {version!r}")
    if version == 1:
        snap = convert_v1(snap)
    _check_closes(snap.get("closes", []))
    watermark = snap["watermark"]
    _check_int(watermark, "watermark", optional=True)
    useless = None if now_ms is None or watermark is None else min(watermark, now_ms)
    # missing counters start at 0 (the hot path increments them without ``get``); unknown
    # counters of the snapshot (e.g. from a newer engine or a matcher's ``ctx.incr``) are kept
    stats: dict[str, int] = dict.fromkeys(STAT_NAMES, 0)
    for name, value in snap["stats"].items():
        _check_int(value, f"stats[{name!r}]")
        stats[str(name)] = value
    rules: dict[str, Rule] = {}
    for data in snap["rules"]:
        rule = upgrade(data)  # a snapshot of 2.x holds rules of format 2
        if rule.id in rules:
            raise ValueError(f"invalid snapshot: duplicate rule id {rule.id!r}")
        rules[rule.id] = rule
    matchers = {rule_id: build_matcher(rule) for rule_id, rule in rules.items()}
    partitions: dict[str, dict[PartitionKey, PartitionSlot]] = {}
    deadlines: dict[str, list[HeapEntry]] = {}
    alerts: dict[str, list[HeapEntry]] = {}
    idles: dict[str, list[HeapEntry]] = {}
    tick = itertools.count()
    for rule_id, entries in snap["partitions"].items():
        matcher = matchers.get(rule_id)
        if matcher is None:
            raise ValueError(f"snapshot has partitions for unknown rule {rule_id!r}")
        rule = rules[rule_id]
        parts: dict[PartitionKey, PartitionSlot] = {}
        heap: list[HeapEntry] = []
        alert_heap: list[HeapEntry] = []
        alerts_by_time = _alerts_by_time(matcher)
        idle: list[HeapEntry] = []
        for e in entries:
            if not isinstance(e["key"], list):
                msg = f"invalid snapshot: partition key must be a list, got {e['key']!r}"
                raise ValueError(msg)  # noqa: TRY004  (restore reports bad data as ValueError)
            _check_int(e["last_seen_ts"], "last_seen_ts")
            _check_int(e["last_match_ts"], "last_match_ts", optional=True)
            key = tuple(normalize_key_part(p) for p in e["key"])
            slot = PartitionSlot(
                state=matcher.restore_state(e["state"]),
                last_seen_ts=e["last_seen_ts"],
                last_match_ts=e["last_match_ts"],
            )
            # same decision as Engine._settle: drop empty slots, arm pending deadlines
            cooling = rule.cooldown_ms > 0 and slot.last_match_ts is not None
            if matcher.is_empty(slot.state) and not cooling:
                continue
            deadline = matcher.next_deadline(slot.state)
            if deadline is not None:
                _check_int(deadline, f"deadline of a {rule_id!r} partition")
                slot.armed = deadline
                heap.append((deadline, next(tick), key))
            else:
                release, ttl = _idle_times(rule, matcher, slot, ttl_ms)
                if release is not None and useless is not None and release <= useless:
                    continue
                slot.idle = _earlier(release, ttl)
                if slot.idle is not None:
                    idle.append((slot.idle, next(tick), key))
            alert = _alert_deadline(matcher, slot.state, deadline) if alerts_by_time else None
            if alert is not None:
                _check_int(alert, f"alert deadline of a {rule_id!r} partition")
                slot.alert_armed = alert
                alert_heap.append((alert, next(tick), key))
            parts[key] = slot
        if parts:
            partitions[rule_id] = parts
        if heap:
            heapq.heapify(heap)
            deadlines[rule_id] = heap
        if alert_heap:
            heapq.heapify(alert_heap)
            alerts[rule_id] = alert_heap
        if idle:
            heapq.heapify(idle)
            idles[rule_id] = idle
    return rules, matchers, partitions, deadlines, alerts, idles, tick, watermark, stats


def _check_closes(closes: Any) -> None:
    """``closes`` of a version 2 snapshot is a list of ``[rule_id, key, end_ms]``. It says what the
    partition states say, which decide."""
    if not isinstance(closes, list):
        raise ValueError(f"invalid snapshot: closes must be a list, got {closes!r}")  # noqa: TRY004
    for close in closes:
        if not (
            isinstance(close, list)
            and len(close) == 3
            and isinstance(close[0], str)
            and isinstance(close[1], list)
            and _is_int(close[2])
        ):
            raise ValueError(f"invalid snapshot: a close must be [rule_id, key, end_ms]: {close!r}")


def convert_v1(snap: dict[str, Any]) -> dict[str, Any]:
    """A snapshot of version 1 (2.0 and 2.1) as version 2; ``snap`` itself is left alone.

    2.x recorded a window value that was no number as ``[ts, None]``, so that ``rate`` spanned
    it. Version 2 holds numbers only (R11 of 3.0): such an entry goes, except in a session,
    where it becomes an activity mark (``[ts, None, 1]``, as for an event without the field),
    so that the session it held together stays one. The empty ``event_seen`` and ``closes``
    are added. A snapshot of version 2 comes back unchanged (as a copy). Malformed data raises
    ``ValueError("invalid snapshot: ...")``, as :meth:`Engine.restore` does.
    """
    if not isinstance(snap, dict):
        raise ValueError(f"invalid snapshot: not an object: {type(snap).__name__}")  # noqa: TRY004
    out: dict[str, Any] = copy.deepcopy(snap)
    if out.get("version") == SNAPSHOT_VERSION:
        return out
    try:
        rules = out.get("rules", ())
        patterns = {r.get("id"): r.get("pattern") for r in rules if isinstance(r, dict)}
        for rule_id, slots in out.get("partitions", {}).items():
            pattern = patterns.get(rule_id)
            if isinstance(pattern, dict):
                for slot in slots:
                    _numeric_history(pattern, slot["state"])
    except (KeyError, TypeError, AttributeError, IndexError) as exc:
        raise ValueError(f"invalid snapshot: {type(exc).__name__}: {exc}") from exc
    out["version"] = SNAPSHOT_VERSION
    out.setdefault("event_seen", {})
    out.setdefault("closes", [])
    return out


def _numeric_history(pattern: dict[str, Any], state: dict[str, Any]) -> None:
    """Rewrite in place the window histories of ``state``, the state of ``pattern``."""
    if not isinstance(state, dict):
        raise TypeError(f"a state must be an object, got {type(state).__name__}")
    kind = pattern.get("kind")
    if kind in ("all_of", "any_of"):
        for item, child in zip(pattern.get("items", ()), state.get("children", ()), strict=False):
            if isinstance(item, dict) and isinstance(child, dict):
                _numeric_history(item, child)
        return
    if kind != "window":
        return
    if "buckets" in state:
        for bucket in state["buckets"]:
            bucket[1] = [h for h in bucket[1] if len(h) != 2 or h[1] is not None]
    elif "history" in state:
        session = (pattern.get("window") or {}).get("type") == "session"
        state["history"] = [
            h if len(h) != 2 or h[1] is not None else [h[0], None, window.MARK]
            for h in state["history"]
            if session or len(h) != 2 or h[1] is not None
        ]

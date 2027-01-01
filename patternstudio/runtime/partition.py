"""One engine per assigned log partition, with versioned rule updates and snapshots.

**Rule versions.** A :class:`PartitionRuntime` remembers, per ``rule_id``, the version of the
last update it applied, upserts and tombstones alike (:attr:`PartitionRuntime.rules_version`),
plus the rule of the last applied upsert. :meth:`PartitionRuntime.apply_rule` ignores an
update whose version is older than the remembered one, and an update of the **same** version
unless it is an upsert whose rule differs (JSON dump comparison) from the rule currently
applied: such an upsert replaces the rule (state discarded) like a newer version would. So
replaying a rule feed (or the same update twice) is idempotent and does not reset the state of
a rule that did not change (``Engine.add_rule`` discards the state of a changed rule), while an
edited rule with an unchanged version (e.g. a static config without versions) still takes effect. A
**newer** upsert whose rule equals (JSON dump) the applied rule only bumps the remembered
version and **keeps the state** (an API that re-publishes every rule at startup must not
discard open runs); a changed rule, or an upsert after a tombstone, replaces it. A
tombstone newer than the remembered version removes the rule (no-op on the engine for an
unknown id) and its version is remembered, so an upsert of an older or equal version arriving
later cannot bring the rule back. Versions are ints ``>= 0``.

**Watermark.** :meth:`PartitionRuntime.advance_watermark` is the only way the worker moves
time: it calls ``engine.on_watermark`` only with a value strictly greater than the last one
(:attr:`PartitionRuntime.watermark`, ``None`` before the first), so it never moves backwards. Only a
partition that enters broker time starts again without one.

**Timers.** The time a partition had no worker does not count against ``within_ms``. A snapshot
holds the wall time it stands for (``saved_at_ms``); :attr:`stopped_ms` of the restored runtime is
that time, and :meth:`start_timers` moves the open runs of processing-time rules by what has passed
since then. Until it is called the runtime is asleep: nothing may advance its watermark or offer it
an event, and a snapshot of it still stands for the old time. Windows do not move: a window that
alerts at its close (``emit: on_close``) and ended while the partition slept closes at its first
watermark, with the time of its end.

**Broker time.** From :meth:`PartitionRuntime.enter_broker_time` on, the time of the partition is
the append time of its records (:attr:`PartitionRuntime.clock`), for good. :meth:`advance_to` then
moves the watermark, and nothing else does. No clock of a worker counts any more, so there are no
pauses either: the timers never sleep.

**Snapshot.** ``{"v": 1, "topic", "partition", "next_offset", "engine": Engine.snapshot(),
"rules_version": {rule_id: version}, "watermark": int | None, "saved_at_ms": int | None}``, and
in broker time ``"broker_time": {"t": int, "newest": int | None}``: the partition time, and the
largest append time read (``None`` before the first). A partition of a routed topic also has
``"routed"``, the order of its copies
(:meth:`~patternstudio.runtime.routed_order.RoutedOrder.snapshot`), and its ``next_offset`` is that
of its oldest held copy. 2.0 rejects that key and loses the
open runs, so it is only there once the partition has switched.
``saved_at_ms`` may be missing or ``None`` (an older release, or a caller without a clock): the
downtime is then unknown and counts as none. ``watermark`` was added in
Plan 3 Task 5 without bumping ``v``: :meth:`PartitionRuntime.restore` accepts a document
without it (written before) and restores the engine snapshot's ``watermark`` (``None`` if
that has none either); a restored watermark is never below the engine's. When present it
must be ``None`` or an exact ``int`` in the int64 range (event-time watermarks may be
negative). An older reader rejects the new key and treats the snapshot as corrupt, exactly
as it would treat a bumped ``v``, so a bump would buy nothing. Strict JSON as long as the
events held in matcher states are (``json.dumps(..., allow_nan=False)`` succeeds when no
event carries a non-finite float; the snapshot stores reject such data on save). Rules
travel inside the engine snapshot.
The returned dict may share event objects with the live engine: serialise it (a
:class:`~patternstudio.runtime.snapshot.SnapshotStore` does) before the engine moves on.

**Resent events** (R25). :attr:`PartitionRuntime.event_dedup` holds the ids of the events that the
partition saw (:class:`~patternstudio.runtime.event_dedup.EventDedup`); the worker asks it before
the engine. It is saved in the field ``event_seen`` of the engine snapshot
(:meth:`EventDedup.snapshot`; ``{}`` while no id was seen, as the engine writes it), so a takeover
and a replay from the snapshot know the ids that its state holds. A snapshot without the field (2.x)
restores an empty one; one whose field cannot be read restores an empty one as well, and keeps the
rest (:attr:`PartitionRuntime.event_seen_error` says why, without the ids).
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from pydantic import ValidationError

from patternstudio.engine.engine import Engine
from patternstudio.engine.match import Match
from patternstudio.engine.matcher import build_matcher
from patternstudio.engine.sequence import MAX_RUN_EVENTS_CAP
from patternstudio.ir.models import Rule
from patternstudio.ir.upgrade import UpgradeError, upgrade
from patternstudio.ir.validate import RuleValidationError, refusal
from patternstudio.runtime.broker_time import BrokerClock
from patternstudio.runtime.contracts import RuleUpdate
from patternstudio.runtime.event_dedup import DEFAULT_WINDOW_MS, MAX_KEYS, EventDedup
from patternstudio.runtime.routed_order import RoutedOrder

SNAPSHOT_VERSION = 1

_KEYS = frozenset(
    {
        "v",
        "topic",
        "partition",
        "next_offset",
        "engine",
        "rules_version",
        "watermark",
        "saved_at_ms",
        "broker_time",
        "routed",
    }
)
# absent in older snapshots; ``broker_time`` also in those of a partition that is not in it, and
# ``routed`` in those of a partition that is not one of a routed topic
_OPTIONAL_KEYS = frozenset({"watermark", "saved_at_ms", "broker_time", "routed"})


_MAX_INT64 = 2**63 - 1
_MIN_INT64 = -(2**63)


def is_watermark(value: Any) -> bool:
    """An exact ``int`` (no bool, no subclass) in the int64 range."""
    return type(value) is int and _MIN_INT64 <= value <= _MAX_INT64


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_offset(value: Any) -> bool:
    """An exact ``int`` (no bool, no subclass) in ``0..2**63-1`` (Kafka's int64 range)."""
    return type(value) is int and 0 <= value <= _MAX_INT64


def _rule_json(rule: Rule) -> str:
    """The JSON text of ``rule``: as text, ``1``, ``1.0`` and ``true`` differ (as dicts they are
    equal in Python)."""
    return rule.model_dump_json()


def _invalid(msg: str) -> ValueError:
    return ValueError(f"invalid partition snapshot: {msg}")


def _refused_rules(engine_snap: dict[str, Any]) -> dict[str, str]:
    """``rule_id -> reason`` of the rules that this release refuses, when they are validated or when
    their matcher is built (an invalid regex). The rules of a snapshot of 2.x are in format 2 and
    are upgraded (:func:`~patternstudio.ir.upgrade`). Anything else wrong with the snapshot is left
    for ``Engine.restore`` to report."""
    refused: dict[str, str] = {}
    rules = engine_snap.get("rules")
    for data in rules if isinstance(rules, list) else ():
        try:
            rule = upgrade(data)
            try:
                build_matcher(rule)
            except RuleValidationError as exc:
                refused[rule.id] = str(exc)
        except UpgradeError as exc:
            cause = exc.__cause__
            reason = refusal(cause) if isinstance(cause, ValidationError) else None
            if reason is not None and isinstance(data, dict) and isinstance(data.get("id"), str):
                refused[data["id"]] = reason
    return refused


def _without_rules(engine_snap: dict[str, Any], ids: Mapping[str, str]) -> dict[str, Any]:
    partitions = engine_snap.get("partitions")
    if isinstance(partitions, dict):
        partitions = {k: v for k, v in partitions.items() if k not in ids}
    rules = [r for r in engine_snap["rules"] if not isinstance(r, dict) or r.get("id") not in ids]
    return {**engine_snap, "rules": rules, "partitions": partitions}


class PartitionRuntime:
    """The engine of one ``(topic, partition)`` plus its read position and rule versions.

    ``rules`` is the current rule set (``rule_id -> Rule``) and ``versions`` the feed version
    of each rule (missing: ``0``). An id present in ``versions`` but absent from ``rules`` is
    a tombstone: it is remembered (not applied to the engine) so a stale older upsert cannot
    create the rule later. ``next_offset`` is the next log offset to read (the caller advances
    it after each processed record). ``strict`` (rule errors raise instead of being isolated)
    and ``max_run_events_cap`` (the ``max_run_events`` of a rule is clamped to it) are passed to the
    :class:`Engine`; they are construction parameters, never snapshotted, so :meth:`restore`
    takes them again, as ``event_dedup_window_ms`` and ``event_dedup_max_keys`` of
    :attr:`event_dedup`.
    """

    def __init__(
        self,
        topic: str,
        partition: int,
        rules: Mapping[str, Rule],
        state_ttl_ms: int | None,
        *,
        versions: Mapping[str, int] | None = None,
        next_offset: int = 0,
        strict: bool = False,
        max_run_events_cap: int = MAX_RUN_EVENTS_CAP,
        event_dedup_window_ms: int = DEFAULT_WINDOW_MS,
        event_dedup_max_keys: int = MAX_KEYS,
    ) -> None:
        if not isinstance(topic, str):
            raise TypeError(f"topic must be a str, got {type(topic).__name__}")
        if not _is_offset(partition):
            raise ValueError(f"partition must be an int in 0..2**63-1, got {partition!r}")
        if not _is_offset(next_offset):
            raise ValueError(f"next_offset must be an int in 0..2**63-1, got {next_offset!r}")
        self.topic = topic
        self.partition = partition
        self.next_offset = next_offset
        self.skipped_rules: dict[str, str] = {}  # rule_id -> why ``restore`` left it out
        self.watermark: int | None = None  # last value passed to ``engine.on_watermark``
        self.stopped_ms: int | None = None  # asleep since (wall time); ``None``: timers running
        self.shift_ms = 0  # how far the runs were moved for pauses since the last save
        self.clock: BrokerClock | None = None  # ``None``: not in broker time
        self.routed: RoutedOrder | None = None  # the order of the copies of a routed partition
        self._first_advance = False  # something may be due although time stands still
        self.engine = Engine(
            state_ttl_ms=state_ttl_ms, strict=strict, max_run_events_cap=max_run_events_cap
        )
        self.event_dedup = EventDedup(event_dedup_window_ms, event_dedup_max_keys)
        self.event_seen_error: str | None = None  # why ``restore`` could not read ``event_seen``
        self._versions: dict[str, int] = {}
        self._applied: dict[str, str] = {}  # rule_id -> JSON dump of applied rule
        self._apply_rule_set(rules, versions)

    @property
    def rules_version(self) -> dict[str, int]:
        """Copy of ``rule_id -> version of the last applied update`` (tombstones included)."""
        return dict(self._versions)

    def advance_watermark(self, wm: int, *, every_event: bool = False) -> list[Match]:
        """Move time to ``wm`` if it is strictly greater than :attr:`watermark`.

        Returns the matches of the deadlines that fired (``engine.on_watermark``; state TTL
        eviction runs on the same call), or ``[]`` when ``wm`` is not newer. ``wm`` must be
        an exact ``int`` in the int64 range (``ValueError`` otherwise, nothing changed).

        ``every_event``: the caller moves the watermark after each event, so the eviction,
        which scans every state, only runs when the watermark enters a new tenth of the TTL.
        That depends on the two watermarks alone, so a replay evicts at the same events."""
        if not is_watermark(wm):
            raise ValueError(f"watermark must be an int in the int64 range, got {wm!r}")
        if self.watermark is not None and wm <= self.watermark:
            return []
        previous, self.watermark = self.watermark, wm
        ttl = self.engine.state_ttl_ms
        evict = True
        if every_event and ttl is not None and previous is not None:
            part = max(1, ttl // 10)
            evict = wm // part > previous // part
        return self.engine.on_watermark(wm, evict=evict)

    def start_timers(self, now_ms: int) -> None:
        """Wake up at ``now_ms``: the time since :attr:`stopped_ms` is left out of the limits of
        the open runs. The difference may be negative: the clock of this host is behind the one
        that wrote the snapshot, or was set back. The runs then move back with it, or the next
        event would be older than theirs. No-op when the timers run, as always in broker time."""
        if self.stopped_ms is not None:
            self._end_pause(now_ms - self.stopped_ms)

    def _end_pause(self, pause: int, *, runs_only: bool = False) -> None:
        self.shift_ms += pause
        self.stopped_ms = None
        self.engine.shift_time(pause, runs_only=runs_only)

    def stop_timers(self, since_ms: int) -> None:
        """Fall asleep again, as of ``since_ms`` (wall time). No-op when already asleep, and in
        broker time."""
        if self.stopped_ms is None and self.clock is None:
            self.stopped_ms = since_ms

    def enter_broker_time(self, now_ms: int, append_ms: int) -> None:
        """Take the time from the log from now on (module doc); ``now_ms`` is the wall time and
        ``append_ms`` the append time of the record that is read. No-op when it already does.

        A runtime that is asleep wakes up first, for the last time: as in :meth:`start_timers`,
        except that a clock that is behind moves nothing back: the open runs would only lose time.

        Partition time starts at ``append_ms``, whatever the watermark was, so a backlog gives the
        same alerts as if it had been read at once. The open state may be ahead of it: the runs that
        were just moved, or events that were read late. An event must not be older than the state it
        meets, or it would be ignored: a false absence, or a lost sequence. So each state (one rule,
        one key) takes its events at the time of its last one until the log gets there
        (:meth:`Engine.change_clock`). For a window, a cooldown or a run that was not moved, that is
        when its last event was read. Only for a run that was moved does it depend on ``now_ms``."""
        if self.clock is not None:
            return
        if self.stopped_ms is not None:
            self._end_pause(max(0, now_ms - self.stopped_ms), runs_only=True)
        self.engine.change_clock()
        self.watermark = None
        self.clock = BrokerClock(append_ms)
        self._first_advance = True

    def leave_broker_time(self) -> None:
        """For a worker in event-time mode, which does not look at append times."""
        self.clock = None
        self.engine.steady_clock = False

    def advance_to(self, append_ms: int) -> tuple[int, list[Match]]:
        """Partition time at a record appended at ``append_ms``, and the matches that were due
        before it. Offer its event to the engine afterwards, at that time: an event exactly at the
        limit still cancels an absence. ``RuntimeError`` outside broker time."""
        clock = self.clock
        if clock is None:
            raise RuntimeError("advance_to needs broker time (enter_broker_time)")
        before = clock.time_ms
        now = clock.read(append_ms)
        if now == before and not self._first_advance:
            return now, []  # the records of one batch share their append time
        self._first_advance = False
        previous = self.watermark
        if previous is not None and now - 1 <= previous:
            # runs that ``start_timers`` moved back can be due although time stands still
            return now, self.engine.on_watermark(previous, evict=False)
        # ``advance_watermark(now - 1, every_event=True)``, without a call: this runs before
        # every event whose append time is new
        wm = now - 1
        if type(wm) is not int or not _MIN_INT64 <= wm <= _MAX_INT64:  # ``is_watermark``
            raise ValueError(f"watermark must be an int in the int64 range, got {wm!r}")
        self.watermark = wm
        ttl = self.engine.state_ttl_ms
        evict = True
        if ttl is not None and previous is not None:
            part = max(1, ttl // 10)
            evict = wm // part > previous // part
        return now, self.engine.on_watermark(wm, evict=evict)

    def stopped_since(self, now_ms: int) -> int:
        """The wall time from which to count downtime if this runtime is dropped at ``now_ms`` and
        restored from its last snapshot, provided it processed no event after it."""
        return (now_ms if self.stopped_ms is None else self.stopped_ms) - self.shift_ms

    def apply_rule(self, update: RuleUpdate) -> None:
        """Apply an upsert or tombstone if it is newer than the applied update.

        Ignored: an older version; an equal version, unless it is an upsert whose rule
        differs from the applied rule (then it replaces it). A newer upsert identical to the
        applied rule only records the new version (state kept). An upsert replaces the rule and
        discards its state (``Engine.add_rule``); an invalid rule raises before anything
        changes. Deleting an unknown id leaves the engine as it was (its version is still
        remembered). A version that is not an int ``>= 0`` raises ``ValueError``.
        """
        version, rule_id, rule = update.version, update.rule_id, update.rule
        if not _is_int(version) or version < 0:
            raise ValueError(f"rule update version must be an int >= 0, got {version!r}")
        applied = self._versions.get(rule_id)
        if applied is not None and version < applied:
            return
        dumped = None if rule is None else _rule_json(rule)
        current = self._applied.get(rule_id)
        if version == applied:
            if dumped is None or current is None or dumped == current:
                return  # replay, or same-version tombstone/upsert after a tombstone
        elif dumped is not None and dumped == current:
            self._versions[rule_id] = version  # newer but identical: keep the state
            return
        if rule is None:
            self.engine.remove_rule(rule_id)
            self._applied.pop(rule_id, None)
        else:
            self.engine.add_rule(rule)
            assert dumped is not None
            self._applied[rule_id] = dumped
        self._versions[rule_id] = version

    def forget_rule(self, rule_id: str) -> bool:
        """Remove a rule with its state and forget its version, as if this partition had never
        heard of it: a later upsert of any version applies. For a rule that runs on other
        partitions only (a routed rule, :mod:`patternstudio.runtime.topics`). Whether it was
        known."""
        known = rule_id in self._versions
        if rule_id in self._applied:
            self.engine.remove_rule(rule_id)
            del self._applied[rule_id]
        self._versions.pop(rule_id, None)
        return known

    def _apply_rule_set(
        self, rules: Mapping[str, Rule], versions: Mapping[str, int] | None
    ) -> None:
        """Apply a full rule set with its versions through :meth:`apply_rule` semantics."""
        versions = {} if versions is None else versions
        for rule_id, rule in rules.items():
            self.apply_rule(RuleUpdate(rule_id, rule, versions.get(rule_id, 0)))
        for rule_id, version in versions.items():
            if rule_id not in rules:
                self.apply_rule(RuleUpdate(rule_id, None, version))

    def reconcile(
        self,
        rules: Mapping[str, Rule],
        versions: Mapping[str, int] | None = None,
        *,
        authoritative: bool = False,
    ) -> list[str]:
        """Bring the runtime in line with the caller's rule set; returns the removed ids.

        ``rules`` / ``versions`` are applied with :meth:`apply_rule` semantics (the higher
        version wins, as in :meth:`restore`). With ``authoritative=True`` the caller states
        that its rule set is **complete** (e.g. its rule feed has caught up): every rule id
        it does not know at all (neither in ``rules`` nor in ``versions``) is removed from the
        engine (its state discarded) and forgotten (its remembered version dropped). That is
        the "zombie rule" case: a rule restored from an old snapshot whose delete tombstone
        was later dropped by log compaction, so no update will ever remove it.
        """
        self._apply_rule_set(rules, versions)
        if not authoritative:
            return []
        known = set(rules) | set(versions or ())
        removed = sorted(rule_id for rule_id in self._applied if rule_id not in known)
        for rule_id in removed:
            self.engine.remove_rule(rule_id)
            del self._applied[rule_id]
        for rule_id in [r for r in self._versions if r not in known]:
            del self._versions[rule_id]
        return removed

    def snapshot(self, now_ms: int | None = None) -> dict[str, Any]:
        """The document of the module doc; ``now_ms`` is the wall clock (``None``: unknown)."""
        data: dict[str, Any] = {
            "v": SNAPSHOT_VERSION,
            "topic": self.topic,
            "partition": self.partition,
            "next_offset": self.next_offset,
            "engine": self.engine.snapshot(),
            "rules_version": dict(self._versions),
            "watermark": self.watermark,
            "saved_at_ms": now_ms if self.stopped_ms is None else self.stopped_ms,
        }
        if len(self.event_dedup):
            data["engine"]["event_seen"] = self.event_dedup.snapshot()
        if self.clock is not None:
            data["broker_time"] = {"t": self.clock.time_ms, "newest": self.clock.newest_ms}
        if self.routed is not None:
            data["routed"] = self.routed.snapshot()
        return data

    @classmethod
    def restore(
        cls,
        data: Mapping[str, Any],
        rules: Mapping[str, Rule],
        state_ttl_ms: int | None,
        *,
        versions: Mapping[str, int] | None = None,
        strict: bool = False,
        max_run_events_cap: int = MAX_RUN_EVENTS_CAP,
        event_dedup_window_ms: int = DEFAULT_WINDOW_MS,
        event_dedup_max_keys: int = MAX_KEYS,
    ) -> PartitionRuntime:
        """Rebuild a runtime from :meth:`snapshot` data, then reconcile it with ``rules``.

        The engine (rules, partition states, watermark, stats), ``next_offset`` and the rule
        versions come from ``data``. Then the caller's current rule set ``rules`` /
        ``versions`` (same meaning as in the constructor) is applied with
        :meth:`apply_rule` semantics, so per ``rule_id`` the higher version wins:

        * same version and same rule as the snapshot: the rule **and its state** are kept;
        * same version but a different rule: replaced (its state discarded);
        * newer in ``rules`` and changed: the rule is replaced (its state discarded); newer but
          identical content only bumps the version and keeps the state;
        * older in ``rules`` (the caller's feed lags behind the snapshot's writer): ignored;
        * a tombstone in ``versions`` newer than the snapshot's version: the rule is removed;
        * a snapshot rule the caller does not know at all: kept (a lagging feed will deliver
          its update later and the version check sorts it out);
        * a rule unknown to the snapshot: added (unless the snapshot holds a newer tombstone).

        Without ``versions`` every rule in ``rules`` has version 0: a rule identical to the
        snapshot's keeps its state, an edited one replaces it (so edited static rule configs
        take effect), and snapshot rules absent from ``rules`` are kept.

        The runtime comes back in broker time if the snapshot was taken in it; else asleep if the
        snapshot holds its wall time (module doc, Timers).

        ``strict`` and ``max_run_events_cap`` are engine options, ``event_dedup_window_ms`` and
        ``event_dedup_max_keys`` those of :attr:`event_dedup` (see the constructor; not part of
        ``data``). The seen ids come from ``event_seen`` of the engine snapshot (module doc): when
        they are more than ``event_dedup_max_keys``, the newest are kept and the others count in
        ``event_dedup.shed``.

        A rule of the snapshot that is well formed but that :func:`validate_rule` refuses (the
        checks grew stricter since it was saved) is left out with its state and version, so that
        the other rules keep theirs; :attr:`skipped_rules` says which and why.

        Validating and atomic: malformed data (``v`` not exactly the int 1, missing/extra
        keys (``watermark``, ``saved_at_ms`` and ``broker_time`` may be missing), bad types,
        ``partition``/``next_offset`` outside ``0..2**63-1``, a ``watermark`` or ``saved_at_ms``
        neither ``None`` nor an int64, a ``broker_time`` that is not
        ``{"t": int64, "newest": int64 | None}``, a negative or non-int version, an engine rule
        without a version, an invalid engine snapshot) raises ``ValueError``; no runtime is built.
        Do not mutate ``data`` afterwards:
        restored matcher states may keep references to its event objects.
        """
        if not isinstance(data, Mapping):
            raise _invalid(f"expected a mapping, got {type(data).__name__}")
        if type(data.get("v")) is not int or data.get("v") != SNAPSHOT_VERSION:
            raise ValueError(f"unsupported partition snapshot version: {data.get('v')!r}")
        keys = set(data)
        if not (_KEYS - _OPTIONAL_KEYS <= keys <= _KEYS):
            raise _invalid(f"expected keys {sorted(_KEYS)}, got {sorted(map(str, data))}")
        watermark = data.get("watermark")
        if watermark is not None and not is_watermark(watermark):
            raise _invalid(f"watermark must be None or an int in the int64 range: {watermark!r}")
        saved_at = data.get("saved_at_ms")
        if saved_at is not None and not is_watermark(saved_at):
            raise _invalid(f"saved_at_ms must be None or an int in the int64 range: {saved_at!r}")
        broker_time = data.get("broker_time")
        if "broker_time" in data and not (
            isinstance(broker_time, dict)
            and set(broker_time) == {"t", "newest"}
            and is_watermark(broker_time["t"])
            and (broker_time["newest"] is None or is_watermark(broker_time["newest"]))
        ):
            raise _invalid(
                f"broker_time must be {{'t': int64, 'newest': int64 | None}}: {broker_time!r}"
            )
        topic, partition, next_offset = data["topic"], data["partition"], data["next_offset"]
        if not isinstance(topic, str):
            raise _invalid(f"topic must be a str, got {topic!r}")
        if not _is_offset(partition):
            raise _invalid(f"partition must be an int in 0..2**63-1, got {partition!r}")
        if not _is_offset(next_offset):
            raise _invalid(f"next_offset must be an int in 0..2**63-1, got {next_offset!r}")
        rules_version = data["rules_version"]
        if not isinstance(rules_version, Mapping) or not all(
            isinstance(k, str) and _is_int(v) and v >= 0 for k, v in rules_version.items()
        ):
            raise _invalid(f"rules_version must map str to int >= 0, got {rules_version!r}")
        engine_snap = data["engine"]
        if not isinstance(engine_snap, dict):
            raise _invalid(f"engine must be an object, got {type(engine_snap).__name__}")
        routed = None
        if "routed" in data:
            try:
                routed = RoutedOrder.restore(data["routed"], next_offset)
            except ValueError as exc:
                raise _invalid(str(exc)) from None

        rt = cls(
            topic,
            partition,
            {},
            state_ttl_ms,
            next_offset=next_offset,
            strict=strict,
            max_run_events_cap=max_run_events_cap,
            event_dedup_window_ms=event_dedup_window_ms,
            event_dedup_max_keys=event_dedup_max_keys,
        )
        rt.routed = routed
        rt.skipped_rules = _refused_rules(engine_snap)
        if rt.skipped_rules:
            engine_snap = _without_rules(engine_snap, rt.skipped_rules)
            rules_version = {k: v for k, v in rules_version.items() if k not in rt.skipped_rules}
        # ValueError (pydantic's included) on bad data
        # (broker time does not step back, so there the watermark alone says what is useless)
        rt.engine.restore(engine_snap, now_ms=saved_at if broker_time is None else watermark)
        # every rule dict was validated by ``Engine.restore``, so each has a str ``id``
        missing = sorted(r["id"] for r in engine_snap["rules"] if r["id"] not in rules_version)
        if missing:
            raise _invalid(f"engine rules without a version: {missing}")
        rt._versions = dict(rules_version)
        # never below the engine's own watermark (a snapshot written before Task 5 has no
        # ``watermark`` key but its engine may hold one)
        engine_wm = engine_snap.get("watermark")
        if is_watermark(engine_wm) and (watermark is None or watermark < engine_wm):
            watermark = engine_wm
        rt.watermark = watermark
        if broker_time is None:
            rt.stopped_ms = saved_at
        else:
            start, newest = broker_time["t"], broker_time["newest"]
            if watermark is not None:
                start = max(start, watermark + 1)
            rt.clock = BrokerClock(start if newest is None else max(start, newest), newest)
            rt.engine.steady_clock = True
            rt._first_advance = True
        rt._applied = {r["id"]: _rule_json(upgrade(r)) for r in engine_snap["rules"]}
        rt._apply_rule_set(rules, versions)
        seen = engine_snap.get("event_seen")
        if seen:  # ``None`` (2.x) and ``{}``: no id seen
            try:
                rt.event_dedup = EventDedup.restore(
                    seen, event_dedup_window_ms, event_dedup_max_keys
                )
            except ValueError as exc:  # the ids are not named: they come from the clients
                rt.event_seen_error = str(exc)
        return rt

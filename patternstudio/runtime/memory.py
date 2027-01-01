"""Deterministic, single-threaded in-memory broker implementing the runtime contracts.

It models the parts of Kafka the worker relies on:

* topics with a fixed number of partitions; a keyed record goes to
  ``crc32(key) % partitions`` (stable across processes, unlike ``hash()``); unkeyed records
  are spread round robin per topic;
* consumer groups with **eager** rebalancing: on every join/leave all current members are
  revoked synchronously (the group barrier, in sorted member order), then the partitions are
  reassigned round robin (sorted member ids over sorted ``(topic, partition)`` pairs) and each
  member receives its assignment inside its next :meth:`MemorySource.poll`, before records are
  fetched. So every ``revoked`` callback of a rebalance runs before any ``assigned`` callback;
* manual offset commit per group (the committed value is the next offset to read); a newly
  assigned partition resumes from the committed offset (or 0), so uncommitted records are
  redelivered; :meth:`MemorySource.seek` overrides the position; a member that does not own a
  partition (revoked, crashed or left) cannot commit it (:class:`CommitFailedError`);
* a compacted rules log: last write per ``rule_id`` wins, tombstones are kept;
* time markers (:class:`MemoryMarkerWriter`), stored at once with the time of the broker's clock.

Topics created after a member joined with ``topics=None`` are picked up at the next rebalance.
"""

from __future__ import annotations

import zlib
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field

from patternstudio.engine.match import Match
from patternstudio.runtime.contracts import (
    TIME_HEADER,
    CommitFailedError,
    Headers,
    RebalanceCallback,
    Record,
    RuleUpdate,
    TopicPartition,
)
from patternstudio.runtime.markers import MarkerDone


def partition_for_key(key: bytes, partitions: int) -> int:
    """Deterministic partition of ``key`` (``crc32``), identical in every process."""
    if partitions <= 0:
        raise ValueError(f"partitions must be positive, got {partitions}")
    return zlib.crc32(key) % partitions


@dataclass
class _Group:
    members: dict[str, MemorySource] = field(default_factory=dict)
    committed: dict[TopicPartition, int] = field(default_factory=dict)


class MemoryBroker:
    """In-memory partitioned log, consumer groups and compacted rules log."""

    def __init__(self, topics: Mapping[str, int] | None = None) -> None:
        self._logs: dict[str, list[list[Record]]] = {}
        self._unkeyed_rr: dict[str, int] = {}
        self._groups: dict[str, _Group] = {}
        self._rules: dict[str, tuple[int, RuleUpdate]] = {}
        self._rules_end = 0
        for name, n in (topics or {}).items():
            self.create_topic(name, n)

    # -- topics -----------------------------------------------------------------------------

    def create_topic(self, topic: str, partitions: int) -> None:
        if topic in self._logs:
            raise ValueError(f"topic {topic!r} already exists")
        if partitions <= 0:
            raise ValueError(f"partitions must be positive, got {partitions}")
        self._logs[topic] = [[] for _ in range(partitions)]
        self._unkeyed_rr[topic] = 0

    def topics(self) -> dict[str, int]:
        """Topic name -> partition count."""
        return {t: len(parts) for t, parts in self._logs.items()}

    def partitions(self, topic: str) -> int:
        return len(self._log(topic))

    def end_offset(self, topic: str, partition: int) -> int:
        """Offset the next produced record of this partition will get."""
        return len(self._partition_log(topic, partition))

    def records(self, topic: str, partition: int) -> list[Record]:
        """A copy of the partition's log."""
        return list(self._partition_log(topic, partition))

    def produce(
        self,
        topic: str,
        key: bytes | None,
        value: bytes,
        ts_ms: int = 0,
        *,
        partition: int | None = None,
        append_time: bool = False,
        headers: Headers = (),
    ) -> Record:
        """Append a record. An explicit ``partition`` wins over the key's."""
        parts = self._log(topic)
        if partition is not None:
            pass
        elif key is None:
            partition = self._unkeyed_rr[topic] % len(parts)
            self._unkeyed_rr[topic] += 1
        else:
            partition = partition_for_key(key, len(parts))
        log = self._partition_log(topic, partition)
        rec = Record(topic, partition, len(log), key, value, ts_ms, append_time, headers)
        log.append(rec)
        return rec

    def _log(self, topic: str) -> list[list[Record]]:
        try:
            return self._logs[topic]
        except KeyError:
            raise KeyError(f"unknown topic {topic!r}") from None

    def _partition_log(self, topic: str, partition: int) -> list[Record]:
        parts = self._log(topic)
        if not 0 <= partition < len(parts):
            raise ValueError(f"topic {topic!r} has no partition {partition}")
        return parts[partition]

    # -- consumer groups --------------------------------------------------------------------

    def join(self, group: str, member: str, topics: Iterable[str] | None = None) -> MemorySource:
        """Add ``member`` to ``group`` subscribed to ``topics`` (``None``: all topics).

        Triggers a rebalance: current members are revoked now, the new assignment is delivered
        inside each member's next ``poll``.
        """
        g = self._groups.setdefault(group, _Group())
        if member in g.members:
            raise ValueError(f"member {member!r} already in group {group!r}")
        subscription = None if topics is None else frozenset(topics)
        for t in subscription or ():
            self._log(t)
        src = MemorySource(self, group, member, subscription)
        self._revoke_all(g)
        g.members[member] = src
        self._assign_all(g)
        return src

    def leave(self, group: str, member: str, *, graceful: bool = True) -> None:
        """Remove ``member`` and rebalance the rest.

        ``graceful=True`` (clean close) fires the member's ``revoked`` callback first, giving it
        a chance to commit; ``graceful=False`` simulates a crash: no callback, nothing committed.
        """
        g = self._groups.get(group)
        if g is None or member not in g.members:
            raise ValueError(f"member {member!r} is not in group {group!r}")
        src = g.members.pop(member)
        if graceful:
            src._revoke()
        else:
            src._drop()
        self._revoke_all(g)
        self._assign_all(g)

    def resubscribe(self, group: str, member: str, topics: Iterable[str]) -> None:
        """Subscribe ``member`` to ``topics`` instead, and rebalance the group. As with Kafka, a
        topic that does not exist yet gets its partitions at a rebalance after it is made."""
        g = self._groups.get(group)
        if g is None or member not in g.members:
            raise ValueError(f"member {member!r} is not in group {group!r}")
        self._revoke_all(g)
        g.members[member]._subscription = frozenset(topics)
        self._assign_all(g)

    def members(self, group: str) -> list[str]:
        g = self._groups.get(group)
        return sorted(g.members) if g else []

    def committed(self, group: str, topic: str, partition: int) -> int | None:
        g = self._groups.get(group)
        return None if g is None else g.committed.get((topic, partition))

    def _group(self, group: str) -> _Group:
        return self._groups[group]

    def _revoke_all(self, g: _Group) -> None:
        for name in sorted(g.members):
            g.members[name]._revoke()

    def _assign_all(self, g: _Group) -> None:
        names = sorted(g.members)
        new: dict[str, set[TopicPartition]] = {n: set() for n in names}
        if names:
            tps = sorted(
                (t, p)
                for t, parts in self._logs.items()
                for p in range(len(parts))
                if any(g.members[n]._subscribes(t) for n in names)
            )
            cursor = 0
            for tp in tps:
                # next member in circular order that subscribes to the topic (Kafka RoundRobin)
                for step in range(len(names)):
                    n = names[(cursor + step) % len(names)]
                    if g.members[n]._subscribes(tp[0]):
                        new[n].add(tp)
                        cursor = (cursor + step + 1) % len(names)
                        break
        for n in names:
            g.members[n]._pending = new[n]

    # -- rules log --------------------------------------------------------------------------

    def publish_rule(self, update: RuleUpdate) -> int:
        """Append ``update`` to the compacted rules log; returns its offset."""
        offset = self._rules_end
        self._rules_end += 1
        self._rules[update.rule_id] = (offset, update)
        return offset

    def _rules_from(self, offset: int) -> tuple[list[RuleUpdate], int]:
        live = sorted((o, u) for o, u in self._rules.values() if o >= offset)
        return [u for _, u in live], self._rules_end


class MemorySource:
    """One consumer-group member of a :class:`MemoryBroker` (implements ``Source``)."""

    def __init__(
        self,
        broker: MemoryBroker,
        group: str,
        member: str,
        subscription: frozenset[str] | None,
    ) -> None:
        self._broker = broker
        self.group = group
        self.member = member
        self._subscription = subscription
        self._owned: set[TopicPartition] = set()
        self._delivered = False
        self._pending: set[TopicPartition] | None = None
        self._positions: dict[TopicPartition, int] = {}
        self._revoked_cb: RebalanceCallback | None = None
        self._assigned_cb: RebalanceCallback | None = None
        self._paused: set[TopicPartition] = set()
        self._rr = 0

    def _subscribes(self, topic: str) -> bool:
        return self._subscription is None or topic in self._subscription

    def _revoke(self) -> None:
        """Group barrier: fire ``revoked`` (if an assignment was delivered), then drop it."""
        if self._delivered and self._revoked_cb is not None:
            self._revoked_cb(set(self._owned))
        self._drop()

    def _drop(self) -> None:
        self._owned = set()
        self._positions = {}
        self._paused = set()
        self._delivered = False
        self._pending = None

    def _deliver(self) -> None:
        if self._pending is None:
            return
        tps, self._pending = self._pending, None
        g = self._broker._group(self.group)
        self._owned = set(tps)
        self._positions = {tp: g.committed.get(tp, 0) for tp in sorted(tps)}
        self._paused = set()  # a new assignment starts unpaused (Kafka eager rebalance)
        self._delivered = True
        if self._assigned_cb is not None:
            self._assigned_cb(set(tps))

    # -- Source -----------------------------------------------------------------------------

    def assign(self) -> set[TopicPartition]:
        return set(self._owned)

    def on_rebalance(
        self,
        revoked: Callable[[set[tuple[str, int]]], None],
        assigned: Callable[[set[tuple[str, int]]], None],
    ) -> None:
        self._revoked_cb = revoked
        self._assigned_cb = assigned

    def poll(self, max_records: int = 500) -> list[Record]:
        if max_records <= 0:
            raise ValueError(f"max_records must be positive, got {max_records}")
        self._deliver()
        tps = sorted(self._owned - self._paused)
        out: list[Record] = []
        if not tps:
            return out
        start = self._rr % len(tps)
        self._rr += 1
        for i in range(len(tps)):
            tp = tps[(start + i) % len(tps)]
            log = self._broker._partition_log(*tp)
            pos = self._positions[tp]
            take = log[pos : pos + (max_records - len(out))]
            out.extend(take)
            self._positions[tp] = pos + len(take)
            if len(out) >= max_records:
                break
        return out

    def position(self, topic: str, partition: int) -> int:
        """Next offset :meth:`poll` will return for an owned partition."""
        return self._positions[self._owned_tp(topic, partition)]

    def seek(self, topic: str, partition: int, offset: int) -> None:
        tp = self._owned_tp(topic, partition)
        if offset < 0:
            raise ValueError(f"offset must be non-negative, got {offset}")
        self._positions[tp] = offset

    def end_offset(self, topic: str, partition: int) -> int:
        """Log end offset of the partition (optional ``Source`` method)."""
        return self._broker.end_offset(topic, partition)

    def pause(self, topic: str, partition: int) -> None:
        """Stop returning records of an owned partition (position kept) until :meth:`resume`
        or the next rebalance (optional ``Source`` method)."""
        self._paused.add(self._owned_tp(topic, partition))

    def resume(self, topic: str, partition: int) -> None:
        """Undo :meth:`pause`; a no-op for a partition not paused or not owned."""
        self._paused.discard((topic, partition))

    def paused(self) -> set[TopicPartition]:
        """The currently paused partitions."""
        return set(self._paused)

    def commit(self, offsets: Mapping[TopicPartition, int]) -> None:
        for tp, off in offsets.items():
            if off < 0:
                raise ValueError(f"offset must be non-negative, got {off} for {tp}")
            if tp not in self._owned:
                raise CommitFailedError(
                    f"member {self.member!r} of group {self.group!r} does not own {tp}"
                )
        committed = self._broker._group(self.group).committed
        for tp, off in offsets.items():
            committed[tp] = off

    def committed(self, topic: str, partition: int) -> int | None:
        return self._broker.committed(self.group, topic, partition)

    def subscribe(self, topics: Iterable[str]) -> None:
        """Read ``topics`` from now on (optional ``Source`` method): a rebalance of the group."""
        self._broker.resubscribe(self.group, self.member, topics)

    def close(self) -> None:
        """Leave the group gracefully (fires ``revoked``)."""
        self._broker.leave(self.group, self.member)

    def _owned_tp(self, topic: str, partition: int) -> TopicPartition:
        tp = (topic, partition)
        if tp not in self._owned:
            raise ValueError(f"member {self.member!r} does not own {tp}")
        return tp


class MemoryRuleFeed:
    """Reader of a broker's compacted rules log (implements ``RuleFeed``).

    A fresh feed replays the compacted log from the beginning: the last update per
    ``rule_id`` (tombstones included), in log order. Later polls return only newer updates.
    It implements the optional :meth:`caught_up` (see ``RuleFeed``): after one poll it is
    caught up unless a rule was published since.
    """

    def __init__(self, broker: MemoryBroker) -> None:
        self._broker = broker
        self._offset = 0

    def poll(self) -> list[RuleUpdate]:
        updates, self._offset = self._broker._rules_from(self._offset)
        return updates

    def caught_up(self) -> bool:
        """True when every update published so far has been returned by :meth:`poll`
        (the read offset reached the end of the rules log)."""
        return self._offset >= self._broker._rules_end


class MemoryMarkerWriter:
    """Writes time markers to a :class:`MemoryBroker` (implements ``MarkerWriter``). ``now_ms`` is
    the clock of the broker."""

    def __init__(self, broker: MemoryBroker, now_ms: Callable[[], int]) -> None:
        self._broker = broker
        self._now_ms = now_ms

    def write(self, topic: str, partition: int, done: MarkerDone) -> None:
        rec = self._broker.produce(
            topic,
            None,
            b"",
            self._now_ms(),
            partition=partition,
            append_time=True,
            headers=((TIME_HEADER, b"1"),),
        )
        done(None, rec.offset)

    def serve(self) -> None:
        """Nothing waits."""

    def close(self) -> None:
        """Nothing to close."""


class MemorySink:
    """Collects emitted matches in order (implements ``Sink``)."""

    def __init__(self) -> None:
        self.matches: list[Match] = []

    def emit(self, match: Match) -> None:
        self.matches.append(match)

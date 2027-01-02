"""I/O contracts of the runtime: records, rule updates and the Source/RuleFeed/Sink protocols.

Every concrete transport (the in-memory broker in :mod:`patternstudio.runtime.memory`, the
Kafka adapter) implements these protocols; the worker depends on nothing else.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule

TopicPartition = tuple[str, int]
"""``(topic, partition)``."""

RebalanceCallback = Callable[[set[TopicPartition]], None]

Headers = tuple[tuple[str, bytes | None], ...]
"""Record headers in the order of the log; a name may repeat."""

TIME_HEADER = "patternstudio-time"
"""Header of a time marker: a record without a value that states only the broker's time."""


def shown(text: str, limit: int = 100) -> str:
    """An id read from a record, as a log line or an answer shows it: as it is when it is printable
    and at most ``limit`` characters long, else quoted, with escapes, and cut. Whoever writes a
    topic must not write lines into the log of those who read it."""
    if text.isprintable() and len(text) <= limit:
        return text
    return repr(text[:limit]) + ("..." if len(text) > limit else "")


class SourceError(RuntimeError):
    """The source cannot deliver records (a non-transient consumer error, e.g. Kafka's
    ``UNKNOWN_TOPIC_OR_PART`` or a fatal client error). Raised from ``Source.poll``; the worker
    does not catch it (``Worker.run`` ends with it: restart the process)."""


class TransientSinkError(RuntimeError):
    """A sink could not accept or deliver matches for now (queue full, broker unreachable,
    delivery failed). Raised from ``Sink.emit`` or ``Sink.flush``; the worker treats it like
    any sink failure: never poison, the partition is reset and retried with backoff, and every
    match is emitted again once the sink recovers."""


class FatalSinkError(RuntimeError):
    """The sink can never deliver again without a restart (e.g. a fatal Kafka producer error:
    idempotence or fencing failure). Unlike other sink failures the worker does **not**
    absorb it: it propagates out of ``Worker.step``/``Worker.run`` without any checkpoint
    (the process must restart; replay from the last good snapshot re-emits the matches)."""


class CommitFailedError(RuntimeError):
    """A commit was rejected because the member does not own the partition (any more).

    Mirrors Kafka's group fencing: a member that was revoked, crashed or left can no longer
    commit offsets for partitions now owned by someone else.
    """


@dataclass(frozen=True, slots=True)
class Record:
    """One record of a partitioned log.

    ``ts_ms`` is the broker/producer timestamp; ``append_time`` is true when it is the time at
    which the leader broker appended the record (``LogAppendTime``). A record without a value
    has ``value == b""``. ``headers_unreadable`` is true when the record has headers that the
    client cannot decode: ``headers`` is then empty, and what they said is not known.
    """

    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes
    ts_ms: int
    append_time: bool = False
    headers: Headers = ()
    headers_unreadable: bool = False

    @property
    def is_time_marker(self) -> bool:
        """No value and the :data:`TIME_HEADER` header: not an event."""
        return not self.value and any(name == TIME_HEADER for name, _ in self.headers)


@dataclass(frozen=True, slots=True)
class RuleUpdate:
    """An upsert (``rule`` set) or a delete tombstone (``rule is None``) for ``rule_id``."""

    rule_id: str
    rule: Rule | None
    version: int

    def __post_init__(self) -> None:
        if self.rule is not None and self.rule.id != self.rule_id:
            raise ValueError(f"rule_id {self.rule_id!r} does not match rule.id {self.rule.id!r}")


@runtime_checkable
class Source(Protocol):
    """A consumer-group member reading a partitioned log (Kafka consumer semantics).

    Offsets passed to :meth:`commit` and returned by :meth:`committed` are the **next**
    offset to read. Rebalance callbacks run inside :meth:`poll` (assignment) or at the group
    barrier (revocation); every member's ``revoked`` runs before any member's ``assigned`` of
    the same rebalance. A newly assigned partition starts at its committed offset (or the
    beginning of the log); :meth:`seek` overrides that position.

    Optional methods (looked up with ``getattr``, not protocol members):

    * ``end_offset(topic, partition) -> int | None``: the log end offset (offset of the next
      record to be written); ``None`` or a negative value means unknown. Used for lag metrics
      and to reject a snapshot whose ``next_offset`` is past the end of the log.
    * ``pause(topic, partition)`` / ``resume(topic, partition)``: stop / restart fetching an
      owned partition (its position is kept). The worker pauses a partition while it waits
      for a delayed rebuild (backoff) and resumes it when the partition is rebuilt or
      released. ``resume`` of a partition that is not owned (any more) must be a no-op.
    * ``seek_pending(topic, partition) -> bool``: a seek of that partition was accepted but
      not applied yet (it is retried later). The worker never accepts an offset gap of a
      partition while its seek is pending; such records are discarded.
    * ``stall_ms: int`` and ``confirm_ownership() -> bool`` (both or none), for a source whose
      partitions can move to another member before a poll reports it. After any pause of
      ``stall_ms`` or longer the worker processes and saves nothing until ``confirm_ownership``
      returns true, which must mean that the group still counts this member as the owner of
      everything :meth:`assign` returns. False: not, or not known; the worker polls and asks again.
    * ``metrics() -> Mapping[str, float]``: source counters, exported with a ``source_``
      prefix by :meth:`patternstudio.runtime.metrics.Metrics.from_worker`.
    """

    def assign(self) -> set[TopicPartition]:
        """The (topic, partition) pairs currently owned."""
        ...

    def poll(self, max_records: int = 500) -> list[Record]: ...

    def seek(self, topic: str, partition: int, offset: int) -> None: ...

    def commit(self, offsets: Mapping[TopicPartition, int]) -> None: ...

    def committed(self, topic: str, partition: int) -> int | None: ...

    def on_rebalance(
        self,
        revoked: Callable[[set[tuple[str, int]]], None],
        assigned: Callable[[set[tuple[str, int]]], None],
    ) -> None: ...


@runtime_checkable
class RuleFeed(Protocol):
    """Compacted rule log; a fresh feed replays it from the beginning.

    Optional method ``caught_up() -> bool`` (not part of the protocol, looked up with
    ``getattr``): true when the feed has returned everything published so far. The worker
    uses it to decide when its rule set is complete; a feed without it is considered caught
    up after a poll that returns no update.

    Optional method ``authoritative() -> bool`` (default true when absent): whether the rule
    set the feed delivered is complete enough to **remove** rules restored from snapshots
    that the feed does not know (the worker's reconcile). A feed that could not read its
    source (e.g. a missing Kafka rules topic) returns false; the worker then keeps restored
    rules and counts ``metrics["rules_reconcile_skipped"]``.

    Optional method ``require(version: int) -> bool``: whether the feed has read every update up to
    this version. A partition is restored only when that is true of every version in its
    snapshot: else its former owner knew changes that this worker does not know yet. A feed that
    finds that its log never held this version raises from ``poll``. No method: whatever the feed
    does not know is taken for deleted.

    Optional method ``last_version(rule_id: str) -> int | None``: the version of the newest message
    about a rule, also of one that was refused. If a snapshot holds a newer one, although the feed
    has read past it, the log is not the one that the snapshot was made with.
    """

    def poll(self) -> list[RuleUpdate]: ...


@runtime_checkable
class Sink(Protocol):
    """Destination of matches.

    Optional methods (looked up with ``getattr``, not protocol members):

    * ``flush() -> None``: make every match emitted so far durable. The worker calls it first
      in each checkpoint, before saving the snapshot and committing the offset. **Contract:**
      ``flush`` must raise if any match emitted since the last successful ``flush`` was not
      durably delivered (a sink must never report success over a dropped match). After it
      raised, the sink may assume that those matches will be emitted again: the worker
      abandons the checkpoint and replays every partition processed since its last good
      checkpoint from its last good snapshot.
    * ``on_flush_failed() -> None``: called by the worker after a failed ``flush``, before
      the replay (e.g. ``DedupSink`` forgets the ids it saw since its last good flush so the
      replayed matches are not suppressed).
    """

    def emit(self, match: Match) -> None: ...

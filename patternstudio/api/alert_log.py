"""The alerts of an instance that shares its state with others (design 6.6).

:class:`AlertLog` keeps the newest alerts of the alerts topic in memory, like
:class:`AlertBuffer`, and knows the place of each one in the topic. So a client can go on at any
instance with a :class:`Cursor`, the next offset of every partition.

**What the memory covers.** ``floor`` has for each partition the offset from which on every alert is
in memory. A cursor that is not below it is served from memory. Any other is served from the topic
through a temporary consumer, at most ``MAX_REPLAYS`` at a time, until it reaches the floor
(:class:`LogStream`).

**Repeats** (R24). A worker that restarts writes the alerts since its last commit again, with the
same ``match_id``. The log drops such a repeat before the memory
(:mod:`patternstudio.runtime.dedup`), so ``GET /v2/alerts``, the streams and the webhooks never
get it, and counts it in ``repeats``. At the start it reads back from the topic what lies a
window before its memory; a stream that reads old alerts from the topic reads back before its
cursor in the same way, and keeps its own set for the rest of its life.

**A gap** is told only if alerts between the cursor and the next alert are gone: retention removed
them, the topic was created again, or it lost its end. The same goes for a cursor that says
nothing, such as a number of 2.0, which goes on from the end of the topic. A cursor with more
offsets than this instance knows partitions is no gap: another instance saw a new partition first.

A lost end is known only while the topic is shorter than the position. If new alerts reach that
offset before the brokers were asked, those written at the offsets that were used before are left
out in silence: an offset does not tell which of two records it means.

**Offsets that hold no alert.** The markers of transactions take up offsets, and no record shows
them; the client reports only the end of the partition. The position of a stream follows that too,
so that a quiet one does not fall behind the oldest offset when retention removes a marker. Its
client learns of it with the next frame. One that leaves before that comes back with a cursor in
front of the marker, and if retention has removed the marker by then it is told a gap although no
alert is lost.

:class:`AlertLogReader` fills the log. It starts some way before the end of the topic, so there is a
history after a restart. If the topic is another one than before, or no longer fits the positions,
it empties the log and ends the streams: the clients come back with their cursors, which then tell
what they missed. A topic that no longer fits is read again only after its id was said twice in a
row: right after a topic was created again, a broker can still name the id of the old one.
"""

from __future__ import annotations

import base64
import heapq
import json
import logging
import threading
import time
from collections import deque
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from functools import partial
from typing import Any, Protocol

from patternstudio.api.alerts import (
    MAX_BYTES,
    MAX_SUBSCRIBERS,
    SUBSCRIBER_QUEUE,
    AlertBuffer,
    StoredAlert,
    Subscription,
    TooManySubscribers,
)
from patternstudio.api.backend import AlertsNotRead, StreamStep, TooManyReplays
from patternstudio.api.cursor import SAFE_PARTITIONS, Cursor
from patternstudio.api.limits import exceeds_depth
from patternstudio.runtime.contracts import TopicPartition
from patternstudio.runtime.decode import MAX_DEPTH
from patternstudio.runtime.dedup import DEFAULT_WINDOW_MS, AlertDedup, Readback
from patternstudio.runtime.kafka import (
    CONSUMER_TOLERATED,
    ERR_PARTITION_EOF,
    TopicPartitionFactory,
    _close_quietly,
    _code,
    _TopicPartition,
)
from patternstudio.runtime.kafka_calls import BoundedCalls, ClientHungError
from patternstudio.runtime.kafka_logs import LogLimit, left_out
from patternstudio.runtime.kafka_probe import View

log = logging.getLogger("patternstudio.api")

MAX_REPLAYS = 8
TEMPORARY_CONSUMER: Mapping[str, Any] = {
    "queued.max.messages.kbytes": 4096,
    "fetch.max.bytes": 2_000_000,
    "fetch.message.max.bytes": 262_144,
}
"""Options of a consumer that reads old alerts for one client. By default each one fetches up to
64 MB ahead, also while its client reads nothing. A larger record still arrives."""


def bounded(config: Mapping[str, Any]) -> dict[str, Any]:
    """``config`` with :data:`TEMPORARY_CONSUMER`. ``message.max.bytes``, which only limits what a
    producer sends, is left out: the client refuses a smaller ``fetch.max.bytes``."""
    kept = {name: value for name, value in config.items() if name != "message.max.bytes"}
    return {**kept, **TEMPORARY_CONSUMER}


MAX_ALERT_DEPTH = MAX_DEPTH + 16
"""Deepest container nesting of an alert. A worker wraps events (up to ``MAX_DEPTH``) in three
levels; the alerts route cannot serialise much more than this (it fails near 100)."""
ANSWERS_TO_BELIEVE = 2
"""So many in a row must say that the topic is another one, or shorter: one may be out of date."""
UNNAMED_ANSWERS = 3
"""A partition that so many answers in a row do not name, such as one without a leader, no longer
counts as behind: else every instance would be unfit to deliver webhooks until it is back. One
answer that lacks it keeps since when it is behind."""
_READ_S = 0.5
_OFFSETS_TIMEOUT_S = 5.0
_GRACE_S = 3.0
_BATCH_RECORDS = 500
_BATCH_BYTES = 1_000_000
_READBACK_IDLE_S = 10.0
"""A readback that gets nothing for so long fails (and is tried again)."""
_READBACK_BUDGET_S = 30.0
"""A readback that takes longer stops there: the alerts further back are not known, and a repeat of
one of them is not recognised (logged)."""


def parse_alert(value: bytes | None) -> dict[str, Any] | None:
    """The alert of a record, or ``None`` if it is none that the routes could answer."""
    try:
        alert = json.loads(value or b"")
        if exceeds_depth(alert, MAX_ALERT_DEPTH):
            return None
        # what cannot be written back as JSON would break every response that holds it
        json.dumps(alert, allow_nan=False, ensure_ascii=False).encode()
    except (ValueError, RecursionError):
        return None
    valid = (
        isinstance(alert, dict)
        and isinstance(alert.get("match_id"), str)
        and isinstance(alert.get("rule_id"), str)
        and type(alert.get("ts_ms")) is int
    )
    return alert if valid else None


@dataclass(frozen=True, slots=True)
class Place:
    """Of an alert in memory. ``after``: the position of the instance once it had read it."""

    partition: int
    offset: int
    after: Cursor


_URL_SAFE = str.maketrans("+/", "-_", "=")


def _id_of(view: View) -> str | None:
    """The id of the topic with the characters that a cursor can have, or ``None`` if the brokers do
    not say it for sure.

    Of the 16 bytes, those are taken that are right on every system: where a C ``long`` has 32 bits,
    as on Windows, the client library loses the upper half of both 64-bit numbers. Else the
    cursors of two instances would never fit together."""
    if not view.conclusive or view.topic_id is None:
        return None
    text = view.topic_id.translate(_URL_SAFE)
    with suppress(ValueError):
        raw = base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))
        if len(raw) == 16:
            text = base64.urlsafe_b64encode(raw[4:8] + raw[12:]).decode().rstrip("=")
    return text


def _drop(client: Any) -> None:
    """Close a client without waiting for it."""
    if client is not None:
        threading.Thread(target=_close_quietly, args=(client,), daemon=True).start()


def _advance(position: list[int], other: Sequence[int]) -> None:
    """Move ``position`` forward to ``other``, partition by partition; it never goes back."""
    position.extend([0] * (len(other) - len(position)))
    for p, offset in enumerate(other):
        position[p] = max(position[p], offset)


class AlertLog(AlertBuffer):
    """See the module doc. Implements ``CursorFeed``.

    ``connect`` makes a consumer for a replay: with ``enable.partition.eof``, without commits, and
    with an error for an offset that is not there. Only the thread that reads the topic calls
    :meth:`begin`, :meth:`add`, :meth:`move` and :meth:`reset`."""

    def __init__(
        self,
        topic: str,
        size: int = 10_000,
        *,
        connect: Callable[[], Any],
        topic_partition: TopicPartitionFactory = _TopicPartition,
        max_bytes: int = MAX_BYTES,
        max_subscribers: int = MAX_SUBSCRIBERS,
        subscriber_queue: int = SUBSCRIBER_QUEUE,
        max_replays: int = MAX_REPLAYS,
        retry_s: float = 1.0,
        monotonic: Callable[[], float] = time.monotonic,
        dedup_window_ms: int = DEFAULT_WINDOW_MS,
    ) -> None:
        super().__init__(
            size,
            max_bytes=max_bytes,
            max_subscribers=max_subscribers,
            subscriber_queue=subscriber_queue,
        )
        self.topic = topic
        self.connect = connect
        self.topic_partition = topic_partition
        self.calls = BoundedCalls(_GRACE_S)
        self.retry_s = retry_s
        self.monotonic = monotonic
        self.errors = LogLimit()
        self._max_replays = max_replays
        # guarded by the lock of the buffer, like the ring
        self._topic_id: str | None = None  # None: nothing is known
        self._filled_from = ""  # the id of the topic while the history is added
        self._positions: list[int] = []
        self._floor: list[int] = []
        self._ends: tuple[float, dict[int, int]] = (float("-inf"), {})  # asked at; proven ends
        self._known_at = float("-inf")  # the last time that the ends were known
        self._behind_since: dict[int, float] = {}  # partitions with more to read, not moving
        self._unnamed: dict[int, int] = {}  # answers in a row without the partition
        self._former: tuple[str, tuple[int, ...]] = ("", ())
        self._streams: set[LogStream] = set()
        self._replays = 0
        self.dedup_window_ms = dedup_window_ms
        AlertDedup(dedup_window_ms)  # checks the window
        self._readback: Readback | None = None  # for the thread that reads
        self.repeats = 0
        """Alerts of the topic that were dropped as repeats (R24)."""

    # -- for the thread that reads ------------------------------------------------------------

    @property
    def topic_id(self) -> str | None:
        return self._topic_id

    def positions(self) -> tuple[int, ...]:
        """The next offset to read of each partition."""
        with self._lock:
            return tuple(self._positions)

    def ends(self) -> tuple[int, ...]:
        """How far each partition reaches, as far as is known: what the brokers named can be more
        than was read."""
        with self._lock:
            return self._known_ends()

    def _known_ends(self) -> tuple[int, ...]:
        named = self._ends[1]
        return tuple(max(at, named.get(p, 0)) for p, at in enumerate(self._positions))

    @property
    def former(self) -> tuple[str, tuple[int, ...]]:
        """The id and the known ends of the topic before the last :meth:`reset`."""
        return self._former

    def stalled_s(self) -> float:
        """For how long this instance does not read what is there, or cannot know it; infinite if it
        has read nothing yet."""
        with self._lock:
            return self.monotonic() - min([self._known_at, *self._behind_since.values()])

    def oldest_after(self, position: Cursor) -> dict[str, Any] | None:
        """The first alert in memory that ``position`` does not cover."""
        at = position.offsets
        with self._lock:
            if self._topic_id != position.topic_id:
                return None
            for alert in self._ring:
                p, offset = alert.place.partition, alert.place.offset
                if offset >= (at[p] if p < len(at) else 0):
                    return alert
        return None

    def begin(
        self,
        topic_id: str,
        starts: Sequence[int],
        history: Sequence[tuple[int, int, dict[str, Any]]],
        positions: Sequence[int],
        readback: Readback | None = None,
    ) -> None:
        """From now on the log is known. ``history`` has every alert (partition, offset, alert)
        between ``starts`` and ``positions``. ``readback`` knows the alerts before ``starts`` that
        the repeats among them need; ``None``: there are none."""
        if readback is None:
            readback = Readback(AlertDedup(self.dedup_window_ms), (), lambda *_: ())
        self._readback = readback
        with self._lock:
            self._positions, self._floor = list(starts), list(starts)
        self._filled_from = topic_id
        for p, offset, alert in history:
            if not self._repeat(p, offset, alert):
                self.publish(alert, (p, offset))
        with self._lock:
            _advance(self._positions, positions)
            self._topic_id = topic_id
            self._known_at = self.monotonic()
            self._behind_since, self._unnamed = {}, {}

    def add(self, partition: int, offset: int, alert: dict[str, Any] | None) -> None:
        """A record was read; ``alert`` is ``None`` if it holds none. Raises if the readback that
        a repeat needs fails (it is read again then)."""
        if alert is None or self._repeat(partition, offset, alert):
            self.move(partition, offset + 1)
        else:
            self.publish(alert, (partition, offset))

    def _repeat(self, partition: int, offset: int, alert: Mapping[str, Any]) -> bool:
        readback = self._readback
        if readback is None or not readback.seen(
            partition, offset, alert["match_id"], alert["ts_ms"]
        ):
            return False
        self.repeats += 1
        return True

    def move(self, partition: int, position: int) -> None:
        """There is no alert before ``position`` that was not added."""
        with self._lock:
            self._reach(partition, position)

    def reset(self) -> None:
        """Forget everything and end the streams."""
        with self._lock:
            if self._topic_id is not None:
                self._former = (self._topic_id, self._known_ends())
            self._topic_id = None
            self._readback = None
            self._behind_since, self._unnamed = {}, {}
            self._positions, self._floor = [], []
            self._ends = (float("-inf"), {})
            self._ring.clear()
            self._sizes.clear()
            self._bytes = 0
            streams = list(self._streams)
        for stream in streams:
            stream.close()

    def note_ends(self, ends: Mapping[int, int], asked_at: float) -> None:
        """More than half of the brokers say that these partitions reached so far. Of a partition
        that the answer does not name, it is still known since when it is behind, for up to
        ``UNNAMED_ANSWERS`` answers."""
        with self._lock:
            self._ends = (asked_at, dict(ends))
            self._known_at = max(self._known_at, asked_at)
            behind = {}
            for p, at in self._behind_since.items():
                if p not in ends:
                    self._unnamed[p] = self._unnamed.get(p, 0) + 1
                    if self._unnamed[p] < UNNAMED_ANSWERS:
                        behind[p] = at
            for p in ends:
                self._unnamed.pop(p, None)
            for p, end in ends.items():
                if p < len(self._positions) and end > self._positions[p]:
                    behind[p] = self._behind_since.get(p, asked_at)
            self._behind_since = behind

    def _reach(self, partition: int, position: int) -> None:
        missing = partition + 1 - len(self._positions)
        self._positions.extend([0] * missing)
        self._floor.extend([0] * missing)
        if position <= self._positions[partition]:
            return
        self._positions[partition] = position
        if partition in self._behind_since:
            if position >= self._ends[1].get(partition, 0):
                del self._behind_since[partition]
            else:
                self._behind_since[partition] = self.monotonic()

    def _place_of(self, source: Any) -> Place:
        partition, offset = source
        self._reach(partition, offset + 1)
        topic_id = self._topic_id or self._filled_from
        return Place(partition, offset, Cursor(topic_id, tuple(self._positions)))

    def _forgotten(self, alert: StoredAlert) -> None:
        place = alert.place
        self._floor[place.partition] = max(self._floor[place.partition], place.offset + 1)

    # -- for the routes -----------------------------------------------------------------------

    def latest_cursor(self) -> str:
        return self.latest().encode()

    def query(
        self, *, rule_id: str | None = None, since_ms: int | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        if self._topic_id is None:
            raise AlertsNotRead
        found: list[Any] = super().query(rule_id=rule_id, since_ms=since_ms, limit=limit)
        return [_public(alert) | {"cursor": alert.place.after.encode()} for alert in found]

    def latest(self) -> Cursor:
        """The position of this instance. Raises ``AlertsNotRead``."""
        with self._lock:
            if self._topic_id is None:
                raise AlertsNotRead
            return Cursor(self._topic_id, tuple(self._positions))

    def subscribe_from(self, cursor: str | Cursor | None, *, counted: bool = True) -> LogStream:
        """``counted=False``: for a reader that is no client. It takes no place of theirs, and
        whoever calls this limits the replays."""
        wanted: Cursor | None = None
        if isinstance(cursor, Cursor):
            wanted = cursor
        elif cursor is not None:
            with suppress(ValueError):
                wanted = Cursor.parse(cursor)
        with self._lock:
            if self._topic_id is None:
                raise AlertsNotRead
            if counted and sum(s.counted for s in self._streams) >= self._max_subscribers:
                raise TooManySubscribers(f"at most {self._max_subscribers} streams")
            count = len(self._positions)
            gap = cursor is not None
            if wanted is None:
                position = list(self._positions)
            elif wanted.topic_id != self._topic_id:
                position = [0] * count  # or the oldest that is left, see LogStream
            else:
                gap = False
                # offsets of partitions that are not known here yet stay for later
                position = list(wanted.offsets)
                position += [0] * (count - len(position))
            replay = bool(self._behind(position))
            if counted and replay:
                if self._replays >= self._max_replays:
                    raise TooManyReplays
                self._replays += 1
            stream = LogStream(
                self,
                self._topic_id,
                position,
                gap=gap,
                replay=replay,
                counted=counted,
                known=count,
            )
            self._streams.add(stream)
            if not replay:
                self._enter(stream)
            return stream

    # -- for the streams ----------------------------------------------------------------------

    def _behind(self, position: Sequence[int]) -> set[int]:
        """The partitions of which the memory lacks alerts after ``position``. The lock is held."""
        return {
            p
            for p, floor in enumerate(self._floor)
            if (position[p] if p < len(position) else 0) < floor
        }

    def behind(self, position: Sequence[int]) -> set[int]:
        with self._lock:
            return self._behind(position)

    def enter(self, stream: LogStream) -> bool:
        """Let ``stream`` go on from memory, if that has all it needs."""
        with self._lock:
            if self._topic_id != stream.topic_id or self._behind(stream.position):
                return False
            self._enter(stream)
            return True

    def _enter(self, stream: LogStream) -> None:
        """Together, so that no alert falls between those in memory and those that come."""
        _advance(stream.position, [0] * len(self._positions))
        kept = [
            (alert.place.partition, alert.place.offset, alert)
            for alert in self._ring
            if alert.place.offset >= stream.position[alert.place.partition]
        ]
        stream.enter(kept, self._new_subscription())

    def end_replay(self) -> None:
        with self._lock:
            self._replays -= 1

    def forget_stream(self, stream: LogStream) -> None:
        with self._lock:
            self._streams.discard(stream)

    def lost_end(self, position: Sequence[int], since: Mapping[int, float]) -> list[int] | None:
        """``position`` without what lies beyond the end of the topic, or ``None`` if nothing does,
        as far as is known. ``since``: when each partition had reached its position. Only an answer
        to a later question counts."""
        with self._lock:
            asked_at, ends = self._ends
            out = list(position)
            for p, here in enumerate(self._positions[: len(out)]):
                # not ahead of this instance: then the position may be newer than the answer
                if (
                    out[p] > here
                    and out[p] > ends.get(p, out[p])
                    and asked_at > since.get(p, float("inf"))
                ):
                    out[p] = ends[p]
            return None if out == list(position) else out


class TopicSource(Protocol):
    """What :func:`read_back` needs; an :class:`AlertLog` is one. ``connect`` makes a consumer
    without commits, with ``enable.partition.eof`` and an error for an offset that is not there."""

    topic: str
    calls: BoundedCalls

    def connect(self) -> Any: ...

    def topic_partition(self, topic: str, partition: int, offset: int = ...) -> Any: ...


@dataclass
class Topic:
    """A :class:`TopicSource` of its own."""

    topic: str
    connect: Callable[[], Any]
    topic_partition: TopicPartitionFactory = _TopicPartition
    calls: BoundedCalls = field(default_factory=lambda: BoundedCalls(_GRACE_S))


def read_back(
    log: TopicSource, start: Sequence[int], since_ms: int, until_ms: int | None
) -> list[tuple[int, str, int]]:
    """``Fetch`` of a :class:`~patternstudio.runtime.dedup.Readback` at ``start``: ``(partition,
    match_id, ts_ms)`` of the alerts before ``start`` from ``offsets_for_times(since_ms)`` on, up to
    ``offsets_for_times(until_ms)``, through a temporary consumer. Raises if that fails."""
    wanted = [p for p, end in enumerate(start) if end > 0]
    if not wanted:
        return []
    client = log.connect()
    try:

        def first_at(when: int) -> dict[int, int]:
            # a time below 0 names the ends of a partition; no record is older than 0
            parts = [log.topic_partition(log.topic, p, max(when, 0)) for p in wanted]
            found = log.calls.run(
                lambda timeout_s: client.offsets_for_times(parts, timeout=timeout_s),
                _OFFSETS_TIMEOUT_S,
            )
            out = {}
            for part in found:
                if part.error is not None:
                    raise _ReplayError("the offsets of a time were not found")
                end = start[part.partition]
                out[part.partition] = end if part.offset < 0 else min(part.offset, end)
            return out

        lo = first_at(since_ms)
        hi = {p: start[p] for p in wanted} if until_ms is None else first_at(until_ms)
        spans = {p: (lo[p], hi[p]) for p in wanted if lo.get(p, 0) < hi.get(p, 0)}
        if not spans:
            return []
        parts = [log.topic_partition(log.topic, p, begin) for p, (begin, _) in spans.items()]
        log.calls.run(lambda _: client.assign(parts), _OFFSETS_TIMEOUT_S)
        return _read_spans(log, client, spans)
    finally:
        _drop(client)


def _read_spans(
    log: TopicSource, client: Any, spans: Mapping[int, tuple[int, int]]
) -> list[tuple[int, str, int]]:
    out: list[tuple[int, str, int]] = []
    left = set(spans)
    idle_until = time.monotonic() + _READBACK_IDLE_S
    over_at = time.monotonic() + _READBACK_BUDGET_S
    while left:
        if time.monotonic() > over_at:
            log_readback_cut(log.topic, len(out))
            return out
        batch = log.calls.run(partial(_read_batch, client), _READ_S)
        if batch:
            idle_until = time.monotonic() + _READBACK_IDLE_S
        elif time.monotonic() > idle_until:
            raise _ReplayError("the readback got nothing")
        for msg in batch:
            p, err = msg.partition(), msg.error()
            if p not in left:
                continue
            if err is not None:
                code = _code(err)
                if code == ERR_PARTITION_EOF:
                    left.discard(p)
                elif code not in CONSUMER_TOLERATED:
                    raise _ReplayError(f"code {code}")
                continue
            offset, end = msg.offset(), spans[p][1]
            alert = parse_alert(msg.value()) if offset < end else None
            if alert is not None:
                out.append((p, alert["match_id"], alert["ts_ms"]))
            if offset >= end - 1:
                left.discard(p)
    return out


READBACKS_CUT = LogLimit()


def log_readback_cut(topic: str, read: int) -> None:
    more = READBACKS_CUT.check(topic)
    if more is not None:
        log.warning(
            "reading back alerts topic %r took more than %.0f s and stopped after %d alerts: a "
            "repeat of an older alert is not recognised%s",
            *(topic, _READBACK_BUDGET_S, read, left_out(more)),
        )


def _public(alert: Mapping[str, Any]) -> dict[str, Any]:
    """Without ``seq``, which means nothing on another instance."""
    return {name: value for name, value in alert.items() if name != "seq"}


class LogStream:
    """The alerts for one client: from the topic, then from memory, then as they come. Implements
    ``AlertStreamSource``."""

    def __init__(
        self,
        source: AlertLog,
        topic_id: str,
        position: list[int],
        *,
        gap: bool,
        replay: bool,
        counted: bool = True,
        known: int | None = None,
    ) -> None:
        """``known``: the partitions that the log knows (all of ``position`` by default)."""
        known = len(position) if known is None else known
        self.topic_id = topic_id
        self.counted = counted
        self.position = position
        self._log = source
        self._gap = gap
        self._told = False  # the position after which the first alert comes
        self._settled = not replay  # else the topic may not reach back so far
        # when the topic was at least as long as the position, by partition
        self._since = dict.fromkeys(range(len(position)), source.monotonic())
        self._waiting: deque[tuple[int, int, dict[str, Any] | None]] = deque()
        self._sub: Subscription | None = None
        self._closed = threading.Event()
        self._state = threading.Lock()  # guards the end of the replay, which comes once
        self._replaying = replay
        self._using = threading.Lock()  # held while the client is used
        self._client: Any = None
        self._assigned: frozenset[int] = frozenset()  # the partitions that the client reads
        self._again_at = 0.0  # not before that a new client for other partitions
        # the memory holds no repeats, but one that reads the topic must find them itself
        self._readback = self._new_readback(known) if replay else None

    def _new_readback(self, known: int) -> Readback:
        # a partition that this instance does not know yet has nothing to read back here
        start = tuple(self.position[:known])
        dedup = AlertDedup(self._log.dedup_window_ms)
        return Readback(dedup, start, partial(read_back, self._log, start))

    @property
    def dropped(self) -> bool:
        sub = self._sub
        return sub is not None and sub.dropped

    @property
    def closed(self) -> bool:
        return self._closed.is_set()

    @property
    def replaying(self) -> bool:
        return self._replaying

    def place(self) -> Cursor | None:
        """:meth:`cursor`, not as text."""
        # a position after a gap is told with the gap, never before it
        if not self._settled or self._gap:
            return None
        return Cursor(self.topic_id, tuple(self.position))

    def cursor(self) -> str | None:
        place = self.place()
        return None if place is None else place.encode()

    def _here(self) -> str:
        return Cursor(self.topic_id, tuple(self.position)).encode()

    def close(self) -> None:
        self._closed.set()
        sub = self._sub  # the thread of the client may take it away at any time
        if sub is not None:
            sub.close()
        self._log.forget_stream(self)
        self._end_replay()

    def _end_replay(self) -> None:
        with self._state:
            replaying, self._replaying = self._replaying, False
        if replaying:  # the client may be in use: whoever uses it ends soon, but not at once
            threading.Thread(target=self._release, name="alert-replay-end", daemon=True).start()

    def _release(self) -> None:
        with self._using:
            client, self._client = self._client, None
        if self.counted:
            self._log.end_replay()
        if client is not None:
            _close_quietly(client)

    def enter(self, kept: Sequence[tuple[int, int, dict[str, Any]]], sub: Subscription) -> None:
        """Called by the log, which holds its lock."""
        self._waiting.extend(self._checked(*item) for item in kept)
        # from now on only what the log let through comes, which has no repeats: its own set is no
        # longer needed (copies in two partitions that the log met in another order stay a limit)
        self._readback = None
        self._sub = sub
        self._settled = True

    # -- the thread of the client -------------------------------------------------------------

    def get(self, timeout_s: float) -> StreamStep | None:
        until = time.monotonic() + max(0.0, timeout_s)
        while not self.closed:
            if self._settled and (self._gap or not self._told):
                gap, self._gap, self._told = self._gap, False, True
                return StreamStep(self._here(), gap=gap)
            if self._waiting:
                step = self._take(*self._waiting.popleft())
                if step is not None:
                    return step
                continue
            left = until - time.monotonic()
            if self._sub is None:
                if self._log.enter(self):
                    if self.closed:  # meanwhile: close() may not have seen the subscription
                        self.close()
                    self._end_replay()
                    continue
                if not self._replaying:  # the memory was emptied: the client must come back
                    self.close()
                    return None
                if self._lost_end():
                    continue
                if left <= 0:
                    return None
                self._read_topic(min(left, _READ_S))
                continue
            alert = self._next_live(self._sub, left)
            if alert is None:
                if self._gap:
                    continue
                return None
            self._waiting.append(self._checked(alert.place.partition, alert.place.offset, alert))
        return None

    def _checked(
        self, partition: int, offset: int, alert: dict[str, Any] | None
    ) -> tuple[int, int, dict[str, Any] | None]:
        """Without the alert if this stream has a set of its own, and the alert is a repeat."""
        readback = self._readback
        if (
            readback is not None
            and alert is not None
            and readback.dedup.seen(partition, alert["match_id"], alert["ts_ms"])
        ):
            return partition, offset, None
        return partition, offset, alert

    def _take(self, partition: int, offset: int, alert: dict[str, Any] | None) -> StreamStep | None:
        _advance(self.position, [0] * (partition + 1))
        if offset < self.position[partition]:
            return None  # the client has it
        self.position[partition] = offset + 1
        return None if alert is None else StreamStep(self._here(), _public(alert))

    def _next_live(self, sub: Subscription, left: float) -> StoredAlert | None:
        alert = sub.get(0) or self._idle(sub)
        if alert is None and left > 0 and not (sub.dropped or sub.closed):
            alert = sub.get(left) or self._idle(sub)
        if alert is None:
            self._check_end(sub)
        return alert

    def _idle(self, sub: Subscription) -> StoredAlert | None:
        """Nothing waits, so the client is where the instance is, also after offsets that hold no
        alert. The position is taken first: what is added later is in the queue."""
        reached = self._log.positions()
        alert = sub.get(0)
        if alert is None and not (sub.dropped or sub.closed):
            _advance(self.position, reached)
        return alert

    def _check_end(self, sub: Subscription) -> None:
        if not (sub.dropped or sub.closed) and self._lost_end():
            self._sub = None
            sub.close()

    def _lost_end(self) -> bool:
        """A topic that lost its end uses the offsets again: this client would miss those alerts.
        So it goes back, with a gap."""
        shorter = self._log.lost_end(self.position, self._since)
        if shorter is None or self._log.topic_id != self.topic_id:
            return False
        self.position, self._gap = shorter, True
        self._since = dict.fromkeys(range(len(shorter)), self._log.monotonic())
        if self._readback is not None:  # what it had read is gone, and the offsets come again
            self._readback = self._new_readback(len(self._readback.start))
        with self._using:  # what it fetched before would move the position up again
            client, self._client = self._client, None
        _drop(client)
        return True

    # -- from the topic -----------------------------------------------------------------------

    def _read_topic(self, timeout_s: float) -> None:
        with self._using:
            if self.closed:
                return
            try:
                if (
                    self._client is not None
                    and time.monotonic() >= self._again_at
                    and self._log.behind(self.position) - self._assigned
                ):
                    _drop(self._client)  # it does not read all that the memory lacks
                    self._client = None
                if self._client is None:
                    self._client = self._connect()
                batch = self._log.calls.run(partial(_read_batch, self._client), timeout_s)
                self._receive(batch)
                return
            except Exception as exc:  # noqa: BLE001 - tried again with a new client
                if not isinstance(exc, ClientHungError):
                    _drop(self._client)
                self._client = None
                more = self._log.errors.check(type(exc).__name__)
                if more is not None:
                    log.warning(
                        "old alerts could not be read, trying again: %s%s",
                        *(type(exc).__name__, left_out(more)),
                    )
        self._closed.wait(self._log.retry_s)

    def _receive(self, batch: Sequence[Any]) -> None:
        """Raises for an error only after all that is good was taken."""
        now = self._log.monotonic()
        failed: dict[int, int] = {}  # code by partition
        good: list[tuple[int, int, dict[str, Any] | None]] = []
        for msg in batch:
            p, err = msg.partition(), msg.error()
            code = None if err is None else _code(err)
            if code is not None and code != ERR_PARTITION_EOF:
                if code not in CONSUMER_TOLERATED:
                    failed.setdefault(p, code)
            elif p not in failed:  # else alerts could be missing in between
                self._since[p] = now
                if err is None:
                    good.append((p, msg.offset(), parse_alert(msg.value())))
                else:
                    good.append((p, msg.offset() - 1, None))
        times = [alert["ts_ms"] for _, _, alert in good if alert is not None]
        if self._readback is not None and times:
            self._readback.cover(min(times))  # if it fails, the batch is read again
        self._waiting.extend(self._checked(*item) for item in good)
        if failed:
            raise _ReplayError(f"code {next(iter(failed.values()))}")

    def _connect(self) -> Any:
        """A consumer at the position, which moves to the oldest offsets that are left.

        A partition that ends before the position is left out, or the consumer would fail again and
        again. Either the end is lost, which is confirmed elsewhere, or that broker is behind."""
        source = self._log
        client = source.connect()
        count = len(source.positions())
        _advance(self.position, [0] * count)

        def limits(timeout_s: float) -> list[tuple[int, int]]:
            until = time.monotonic() + timeout_s
            out = []
            for p in range(count):
                left = max(0.1, until - time.monotonic())
                part = source.topic_partition(source.topic, p)
                out.append(client.get_watermark_offsets(part, timeout=left, cached=False))
            return out

        try:
            found = source.calls.run(limits, _OFFSETS_TIMEOUT_S)
            low = [oldest for oldest, _ in found]
            if any(oldest > self.position[p] for p, oldest in enumerate(low)):
                self._gap = True
                _advance(self.position, low)
            parts = [
                source.topic_partition(source.topic, p, offset)
                for p, offset in enumerate(self.position[:count])
                if offset <= found[p][1]
            ]
            source.calls.run(lambda _: client.assign(parts), _OFFSETS_TIMEOUT_S)
        except Exception as exc:
            if not isinstance(exc, ClientHungError):
                _drop(client)
            raise
        self._assigned = frozenset(part.partition for part in parts)
        self._again_at = time.monotonic() + source.retry_s
        self._settled = True
        return client


class _ReplayError(Exception):
    """An error that the client does not recover from."""


def _read_batch(client: Any, timeout_s: float) -> list[Any]:
    """What is there now, or comes within ``timeout_s``."""
    batch: list[Any] = []
    size = 0
    msg = client.poll(timeout_s)
    while msg is not None:
        batch.append(msg)
        if msg.error() is None:
            size += len(msg.value() or b"")
        if len(batch) >= _BATCH_RECORDS or size >= _BATCH_BYTES:
            break
        msg = client.poll(0)
    return batch


@dataclass
class _Filling:
    """The alerts from ``starts`` on, until ``ends`` is reached."""

    starts: list[int]
    ends: list[int]
    positions: list[int]
    kept: list[deque[tuple[int, int, dict[str, Any], int]]]  # time, offset, alert, bytes
    sizes: list[int]
    low: list[int]  # the oldest offsets: nothing to read back before them

    @property
    def complete(self) -> bool:
        return all(at >= end for at, end in zip(self.positions, self.ends, strict=True))

    def in_order(self) -> Iterator[tuple[int, int, dict[str, Any]]]:
        """By the time of writing; within a partition always by offset."""

        def of(p: int) -> Iterator[tuple[int, int, int, dict[str, Any]]]:
            newest = 0
            for written, offset, alert, _ in self.kept[p]:
                newest = max(newest, written)
                yield newest, p, offset, alert

        for _, p, offset, alert in heapq.merge(*map(of, range(len(self.kept)))):
            yield p, offset, alert


@dataclass
class _Doubt:
    """Counts answers in a row that say the same surprising thing."""

    what: Any = None
    count: int = 0

    def believe(self, what: Any) -> bool:
        self.count = self.count + 1 if what == self.what else 1
        self.what = what
        return self.count >= ANSWERS_TO_BELIEVE


@dataclass
class AlertLogReader:
    """Fills an :class:`AlertLog` for the thread that polls the consumer, which must call
    :meth:`identify` before it makes a consumer, and make a new one when ``again`` is set.
    ``look`` asks the brokers (:class:`patternstudio.runtime.kafka_probe.KafkaProbe`)."""

    alerts: AlertLog
    look: Callable[[Collection[TopicPartition]], View]
    again: threading.Event = field(default_factory=threading.Event)
    _filling: _Filling | None = None
    _topic_id: str | None = None
    _other: _Doubt = field(default_factory=_Doubt)
    _unsure: bool = False  # the topic did not fit: its id counts only when it is said again

    def identify(self) -> bool:
        """Find out which topic it is, before anything is read. False: not known now."""
        self.again.clear()
        topic_id = _id_of(self.look([]))
        if topic_id is None:
            more = self.alerts.errors.check("identify")
            if more is not None:
                log.warning(
                    "the alerts are not read: more than half of the brokers must say which id "
                    "topic %r has%s",
                    *(self.alerts.topic, left_out(more)),
                )
            return False
        other = self._topic_id not in (None, topic_id)
        if (other or self._unsure) and not self._other.believe(topic_id):
            return False
        if other:
            log.warning(
                "alerts topic %r was deleted and created again: the alerts in memory are gone",
                self.alerts.topic,
            )
            self.alerts.reset()
        self._unsure = False
        self._other = _Doubt()
        self._topic_id = topic_id
        return True

    def assigned(self, consumer: Any, partitions: Sequence[Any], timeout_s: float) -> None:
        """Choose where to start. Raises if the broker does not tell the offsets."""
        if not partitions:
            return
        count = max(part.partition for part in partitions) + 1
        offsets = {
            part.partition: consumer.get_watermark_offsets(part, timeout=timeout_s, cached=False)
            for part in partitions
        }
        known = self.alerts.positions() if self.alerts.topic_id is not None else ()
        fits = known and len(offsets) == count >= len(known)
        if (
            fits
            and all(offsets[p][0] <= at <= offsets[p][1] for p, at in enumerate(known))
            and not any(offsets[p][0] for p in range(len(known), count))
        ):
            self._filling = None
            starts = [*known, *([0] * (count - len(known)))]  # a new partition: all of it
            self.alerts.move(count - 1, 0)
        else:
            if known:
                log.warning(
                    "alerts topic %r no longer has the alerts where this instance was: the memory "
                    "is filled again",
                    self.alerts.topic,
                )
                self.alerts.reset()
                # it may be another topic, while a broker still names the id of the old one
                self._unsure = True
                self.again.set()
                return
            if count > SAFE_PARTITIONS:
                log.warning(
                    "alerts topic %r has %d partitions: with more than %d the position of a client "
                    "can get too long to be sent",
                    *(self.alerts.topic, count, SAFE_PARTITIONS),
                )
            each = -(-self.alerts.size // count)
            ends = [offsets[p][1] for p in range(count)]
            starts = [max(offsets[p][0], end - each) for p, end in enumerate(ends)]
            low = [offsets[p][0] for p in range(count)]
            self._filling = _Filling(
                starts, ends, list(starts), [deque() for _ in starts], [0] * count, low
            )
        for part in partitions:
            part.offset = starts[part.partition]
        consumer.assign(partitions)
        self._finish()

    def take(self, msg: Any) -> bool | None:
        """A record. Whether it is an alert that was written after the start; ``None`` if it is no
        alert."""
        partition, offset = msg.partition(), msg.offset()
        alert = parse_alert(msg.value())
        filling = self._filling
        if filling is None:
            self.alerts.add(partition, offset, alert)
            return None if alert is None else True
        filling.positions[partition] = offset + 1
        if alert is not None:
            kept, nbytes = filling.kept[partition], len(msg.value())
            kept.append((msg.timestamp()[1], offset, alert, nbytes))
            filling.sizes[partition] += nbytes
            while len(kept) > 1 and filling.sizes[partition] > self.alerts.max_bytes // len(
                filling.starts
            ):
                _, gone, _, size = kept.popleft()
                filling.starts[partition] = gone + 1
                filling.sizes[partition] -= size
        new = offset >= filling.ends[partition]
        self._finish()
        return None if alert is None else new

    def reached_end(self, msg: Any) -> None:
        """The consumer reports the end of a partition."""
        filling, partition, end = self._filling, msg.partition(), msg.offset()
        if filling is None:
            self.alerts.move(partition, end)
        else:
            filling.positions[partition] = max(filling.positions[partition], end)
            self._finish()

    def _finish(self) -> None:
        filling = self._filling
        if filling is None or not filling.complete or self._topic_id is None:
            return
        history = list(filling.in_order())
        alerts = self.alerts
        before = [start if start > low else 0 for start, low in zip(filling.starts, filling.low)]
        dedup = AlertDedup(alerts.dedup_window_ms)
        times = [(p, alert["ts_ms"]) for p, _, alert in history]
        # no further back than the set keeps of the history, partition by partition
        oldest = dedup.lowest_kept(times)
        readback = Readback(dedup, before, partial(read_back, alerts, before), not_before_ms=oldest)
        if times:  # raises if it fails: the memory is filled again
            readback.cover(min(ts for _, ts in times))
        self._filling = None
        alerts.begin(self._topic_id, filling.starts, history, filling.positions, readback)

    def watch(self, stopping: threading.Event, every_s: float) -> None:
        """Thread body: notice when the topic is another one, or shorter than what was read."""
        doubt = _Doubt()
        while not stopping.wait(every_s):
            known, positions = self.alerts.topic_id, self.alerts.positions()
            if known is None or self.again.is_set():
                continue
            try:
                view = self.look([(self.alerts.topic, p) for p in range(len(positions))])
            except Exception as exc:  # noqa: BLE001 - the thread must outlive any client error
                log.warning("the brokers could not be asked: %s", type(exc).__name__)
                continue
            topic_id = _id_of(view)
            if topic_id is None:
                continue
            ends = {p: end for (t, p), end in view.ends.items() if (t, p) in view.proven}
            shorter = tuple(p for p, end in ends.items() if end < positions[p])
            if topic_id != known or shorter:
                if doubt.believe((topic_id, shorter)):
                    doubt = _Doubt()
                    self.again.set()
                continue
            doubt = _Doubt()
            self.alerts.note_ends(ends, view.started)

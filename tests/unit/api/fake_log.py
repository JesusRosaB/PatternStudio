"""Topics with transactions, held in memory, and Kafka clients shaped like ``confluent_kafka``.

It models what the replicated API relies on: markers and aborted records take up offsets, a
``read_committed`` reader stops at the last stable offset, a new writer with the same
``transactional.id`` ends the transaction of the older one and fences it, and a broker that is cut
off goes on answering with what it had. The behaviour was compared with ``apache/kafka:3.8.0`` and
confluent-kafka 2.15.1.
"""

from __future__ import annotations

import threading
import time
import uuid
from collections import deque
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

from patternstudio.runtime.kafka import KAFKA_ERROR_CODES, OFFSET_BEGINNING
from patternstudio.runtime.kafka_probe import Answer, KafkaProbe, View
from tests.unit.runtime.fakes import FakeError, FakeKafkaException, FakeMessage

FENCED = -144  # _FENCED
STATE = -172  # _STATE
PURGE_QUEUE = -152  # _PURGE_QUEUE
AUTO_OFFSET_RESET = -140  # _AUTO_OFFSET_RESET
BOOTSTRAP = "k1:9092,k2:9092,k3:9092"


@dataclass
class LogError(FakeError):
    abort: bool = False

    def txn_requires_abort(self) -> bool:
        return self.abort


def kafka_error(
    code: int, name: str, *, fatal: bool = False, abort: bool = False, retriable: bool = False
) -> FakeKafkaException:
    return FakeKafkaException(LogError(code, name, fatal, retriable, abort))


@dataclass
class Entry:
    """A record, or the marker that ends the transaction ``txn``. ``gone``: compacted away."""

    key: bytes | None
    value: bytes | None
    headers: Any = None
    txn: int | None = None
    marker: str | None = None  # "commit" or "abort"
    gone: bool = False


Log = list[Entry]


@dataclass
class _Topic:
    logs: list[Log]
    config: dict[str, str]
    id: str = field(default_factory=lambda: uuid.uuid4().hex)


@dataclass
class _Writer:
    """What the brokers know of a ``transactional.id``."""

    epoch: int = 0
    txn: int | None = None
    touched: set[tuple[str, int]] = field(default_factory=set)


class Stop:
    """A call that waits (:meth:`FakeLog.stop_at`)."""

    def __init__(self) -> None:
        self.reached = threading.Event()
        self._released = threading.Event()

    def release(self) -> None:
        self._released.set()

    def wait_here(self) -> None:
        self.reached.set()
        self._released.wait(60)


def _outcomes(log: Log) -> dict[int, str]:
    return {e.txn: e.marker for e in log if e.marker is not None and e.txn is not None}


def _stable_end(log: Log) -> int:
    """The last stable offset: the first record of a transaction without an end."""
    ended = _outcomes(log)
    for offset, entry in enumerate(log):
        if entry.txn is not None and entry.txn not in ended:
            return offset
    return len(log)


class FakeLog:
    """``calls`` are the calls of the producers, in order. Names of steps, for :meth:`stop_at` and
    :meth:`fail_at`: ``init``, ``begin``, ``produce``, ``flush``, ``commit``, ``abort``,
    ``list_topics`` and ``poll``."""

    def __init__(self) -> None:
        self.changed = threading.Condition(threading.RLock())
        self.topics: dict[str, _Topic] = {}
        self.calls: list[str] = []
        self.producers: list[Producer] = []
        self.consumers: list[Consumer] = []
        self.silent = False
        """Less than half of the brokers answer a look."""
        self.asked: list[bool] = []
        """``committed`` of each :meth:`ask_broker`."""
        self._writers: dict[str, _Writer] = {}
        self._next_txn = 0
        self._cut_off: dict[str, dict[tuple[str, int], int]] = {}
        self._stops: dict[str, list[Stop]] = {}
        self._errors: deque[LogError] = deque()
        self._failures: dict[str, deque[tuple[Exception, bool]]] = {}
        self._refusals: deque[FakeKafkaException] = deque()

    # -- what a test does ---------------------------------------------------------------------

    def create(self, topic: str, partitions: int = 1, **config: str) -> None:
        settings = {name.replace("_", "."): value for name, value in config.items()}
        with self.changed:
            self.topics[topic] = _Topic(
                [[] for _ in range(partitions)], {"cleanup.policy": "compact"} | settings
            )
            self.changed.notify_all()

    def delete(self, topic: str) -> None:
        with self.changed:
            del self.topics[topic]
            self.changed.notify_all()

    def append(self, topic: str, key: bytes, value: bytes | None, partition: int = 0) -> int:
        """A record without a transaction; its offset."""
        return self._append(topic, partition, Entry(key, value))

    def transaction(
        self, topic: str, *records: tuple[bytes, bytes | None], end: str | None = "commit"
    ) -> int:
        """The records and the marker of a transaction of its own; the offset of the first.
        ``end=None`` leaves it open, for :meth:`end`."""
        with self.changed:
            self._next_txn += 1
            offsets = [self._append(topic, 0, Entry(k, v, txn=self._next_txn)) for k, v in records]
            if end is not None:
                self.end(topic, end)
        return offsets[0]

    def end(self, topic: str, how: str = "commit") -> None:
        """End the newest transaction."""
        self._append(topic, 0, Entry(None, None, txn=self._next_txn, marker=how))

    def compact(self, topic: str) -> None:
        """Remove every record but the newest committed one of its key."""
        with self.changed:
            for log in self.topics[topic].logs:
                seen: set[bytes | None] = set()
                for _, entry in reversed(self.committed_entries(log)):
                    entry.gone = entry.key in seen
                    seen.add(entry.key)

    def cut_off(self, address: str) -> None:
        """This broker still leads every partition, in its own opinion, and learns nothing new.
        Clients that know its address talk to it."""
        with self.changed:
            self._cut_off[address] = {
                (name, i): len(log)
                for name, topic in self.topics.items()
                for i, log in enumerate(topic.logs)
            }

    def stop_at(self, step: str) -> Stop:
        """The next call of ``step`` waits until ``release()``."""
        stop = Stop()
        self._stops.setdefault(step, []).append(stop)
        return stop

    def fail_at(self, step: str, error: Exception, *, done: bool = False) -> None:
        """The next call of ``step`` raises. ``done``: it is carried out all the same."""
        self._failures.setdefault(step, deque()).append((error, done))

    def refuse(self, reason: FakeKafkaException) -> None:
        """The records that are sent next are thrown away. Their delivery reports say only that;
        the commit tells the reason. A record above ``max.message.bytes`` of its topic is refused
        without this."""
        self._refusals.append(reason)

    def report(self, code: int, name: str) -> None:
        """A consumer that polls gets this error instead of a record."""
        self._errors.append(LogError(code, name))

    def expire(self, transactional_id: str) -> None:
        """The brokers end a transaction that took longer than ``transaction.timeout.ms``."""
        with self.changed:
            self._fence(self._writers[transactional_id])

    def release_all(self) -> None:
        for stops in self._stops.values():
            for stop in stops:
                stop.release()

    # -- what it holds ------------------------------------------------------------------------

    @staticmethod
    def committed_entries(log: Log) -> list[tuple[int, Entry]]:
        ended = _outcomes(log)
        return [
            (offset, e)
            for offset, e in enumerate(log[: _stable_end(log)])
            if e.marker is None and not e.gone and (e.txn is None or ended[e.txn] == "commit")
        ]

    def committed(self, topic: str, partition: int = 0) -> list[tuple[bytes | None, bytes | None]]:
        with self.changed:
            entries = self.committed_entries(self.topics[topic].logs[partition])
            return [(e.key, e.value) for _, e in entries]

    def metadata(self, topic: str) -> Any:
        found = self.topics.get(topic)
        if found is None:
            error = LogError(KAFKA_ERROR_CODES["UNKNOWN_TOPIC_OR_PART"], "UNKNOWN_TOPIC")
            return SimpleNamespace(topics={topic: SimpleNamespace(error=error, partitions={})})
        parts = dict.fromkeys(range(len(found.logs)))
        return SimpleNamespace(topics={topic: SimpleNamespace(error=None, partitions=parts)})

    def describe(self, topic: str, timeout_s: float = -1) -> str:
        """The id of the topic, as ``ConfigFollower`` asks for it (``describe``)."""
        with self.changed:
            found = self.topics.get(topic)
            if found is None:
                raise LookupError(topic)
            return found.id

    def end_of(self, topic: str, partition: int = 0) -> int:
        with self.changed:
            return len(self.topics[topic].logs[partition])

    # -- what the code under test gets --------------------------------------------------------

    def producer(self, conf: dict[str, Any]) -> Producer:
        self.producers.append(Producer(conf, self))
        return self.producers[-1]

    def consumer(self, conf: dict[str, Any]) -> Consumer:
        self.consumers.append(Consumer(conf, self))
        return self.consumers[-1]

    def read_config(self, topic: str) -> Mapping[str, str]:
        return self.topics[topic].config

    def probe(
        self, monotonic: Callable[[], float] = time.monotonic
    ) -> Callable[[Collection[tuple[str, int]]], View]:
        """``KafkaProbe.look`` of a cluster of which more than half answers."""

        def look(parts: Collection[tuple[str, int]]) -> View:
            started = monotonic()
            if self.silent:
                return View(started, False)
            address = next(a for a in BOOTSTRAP.split(",") if a not in self._cut_off)
            with self.changed:
                there = [(t, p) for t, p in parts if t in self.topics]
                ends = {(t, p): len(self.topics[t].logs[p]) for t, p in there}
                topic_id = self.topics[there[0][0]].id if there else None
            where = dict.fromkeys(ends, address)
            return View(started, True, ends, where, topic_id, proven=frozenset(ends))

        return look

    def real_probe(
        self,
        topic: str,
        monotonic: Callable[[], float],
        *,
        silent: Collection[str] = (),
        endless: Collection[str] = (),
        committed: bool = False,
    ) -> Callable[[Collection[tuple[str, int]]], View]:
        """The real ``KafkaProbe``, with a scripted answer of each broker: ``silent`` ones do not
        answer, ``endless`` ones cannot tell an end, and those cut off tell the one they know.
        The collections may change later. ``committed``: the ends for a ``read_committed``
        reader (the last stable offsets), else the high watermarks."""
        ask = self._asker(topic, silent, endless, committed)
        return KafkaProbe(BOOTSTRAP, ask, monotonic=monotonic).look

    def ask_broker(
        self, config: Mapping[str, Any], topic: str, timeout_s: float, *, committed: bool = False
    ) -> Callable[[str, Collection[tuple[str, int]]], Answer]:
        """Shaped like :func:`patternstudio.runtime.kafka_probe.ask_broker`; ``asked`` notes the
        ``committed`` of each call."""
        self.asked.append(committed)
        return self._asker(topic, (), (), committed)

    def _asker(
        self, topic: str, silent: Collection[str], endless: Collection[str], committed: bool
    ) -> Callable[[str, Collection[tuple[str, int]]], Answer]:
        brokers = frozenset(BOOTSTRAP.split(","))

        def ask(address: str, parts: Collection[tuple[str, int]]) -> Answer:
            if address in silent:
                raise kafka_error(KAFKA_ERROR_CODES["_TRANSPORT"], "_TRANSPORT")
            conf = {"bootstrap.servers": address}
            with self.changed:
                ends: dict[tuple[str, int], int] = {}
                if address not in endless:
                    logs = {tp: self._view(conf, *tp) for tp in parts}
                    ends = {
                        tp: _stable_end(log) if committed else len(log) for tp, log in logs.items()
                    }
                return Answer(brokers, ends, self.topics[topic].id)

        return ask

    # -- inside -------------------------------------------------------------------------------

    def _append(self, topic: str, partition: int, entry: Entry) -> int:
        with self.changed:
            log = self.topics[topic].logs[partition]
            log.append(entry)
            self.changed.notify_all()
            return len(log) - 1

    def _fence(self, writer: _Writer, how: str = "abort") -> None:
        self._end(writer, how)
        writer.epoch += 1

    def _end(self, writer: _Writer, how: str) -> None:
        for topic, partition in sorted(writer.touched):
            self._append(topic, partition, Entry(None, None, txn=writer.txn, marker=how))
        writer.txn = None
        writer.touched = set()

    def _step(self, step: str, work: Callable[[], Any]) -> Any:
        """``work``, unless the test wants something else at this step."""
        stops = self._stops.get(step)
        if stops:
            stops.pop(0).wait_here()
        failures = self._failures.get(step)
        if failures:
            error, done = failures.popleft()
            if done:
                work()
            raise error
        return work()

    def _view(self, conf: Mapping[str, Any], topic: str, partition: int) -> Log:
        """The log as the leader that this client talks to knows it."""
        if topic not in self.topics:
            return []
        log = self.topics[topic].logs[partition]
        for address in str(conf["bootstrap.servers"]).split(","):
            if address in self._cut_off:
                return log[: self._cut_off[address].get((topic, partition), 0)]
        return log


class Producer:
    """A record is stored by ``poll``, ``flush`` or ``commit_transaction``, which report it too."""

    def __init__(self, conf: dict[str, Any], log: FakeLog) -> None:
        self.conf = conf
        self._log = log
        self._epoch: int | None = None
        self._open = False
        self._fatal = False
        self._failed: FakeKafkaException | None = None  # until the transaction is aborted
        self._queue: list[tuple[str, int, Entry, Any]] = []

    @property
    def _writer(self) -> _Writer:
        return self._log._writers.setdefault(self.conf["transactional.id"], _Writer())

    def _check(self) -> None:
        if self._epoch != self._writer.epoch:
            self._fatal = True
            raise kafka_error(FENCED, "_FENCED", fatal=True)

    def init_transactions(self, timeout: float = -1) -> None:
        def work() -> None:
            with self._log.changed:
                if self._epoch is not None:
                    self._check()
                    raise kafka_error(STATE, "_STATE")
                self._log._fence(self._writer)
                self._epoch = self._writer.epoch

        self._log.calls.append("init")
        self._log._step("init", work)

    def list_topics(self, topic: str, timeout: float = -1) -> Any:
        return self._log.metadata(topic)

    def begin_transaction(self) -> None:
        def work() -> None:
            if self._fatal:
                self._check()
            if self._open:
                raise kafka_error(STATE, "_STATE")
            self._open = True

        self._log.calls.append("begin")
        self._log._step("begin", work)

    def produce(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        partition: int = 0,
        headers: Any = None,
        on_delivery: Any = None,
    ) -> None:
        def work() -> None:
            if self._fatal:
                raise kafka_error(KAFKA_ERROR_CODES["_FATAL"], "_FATAL")
            if not self._open:
                raise kafka_error(STATE, "_STATE")
            self._queue.append((topic, partition, Entry(key, value, headers), on_delivery))

        self._log.calls.append("produce")
        self._log._step("produce", work)

    def _send(self) -> None:
        with self._log.changed:
            queue, self._queue = self._queue, []
            if not queue:
                return
            self._check()
            writer = self._writer
            reports: list[tuple[Any, LogError | None, FakeMessage]] = []
            if self._log._refusals:
                self._failed = self._log._refusals.popleft()
            for topic, partition, entry, report in queue:
                limit = int(self._log.topics[topic].config.get("max.message.bytes", 1_048_588))
                error = None
                if self._failed is not None:
                    error = LogError(PURGE_QUEUE, "_PURGE_QUEUE")
                elif len(entry.value or b"") > limit:
                    error = LogError(KAFKA_ERROR_CODES["MSG_SIZE_TOO_LARGE"], "MSG_SIZE_TOO_LARGE")
                    self._failed = FakeKafkaException(error)
                if error is not None:
                    lost = FakeMessage(topic, partition, -1001, entry.key, entry.value)
                    reports.append((report, error, lost))
                    continue
                if writer.txn is None:
                    self._log._next_txn += 1
                    writer.txn = self._log._next_txn
                entry.txn = writer.txn
                writer.touched.add((topic, partition))
                offset = self._log._append(topic, partition, entry)
                stored = FakeMessage(topic, partition, offset, entry.key, entry.value)
                reports.append((report, None, stored))
        for report, error, message in reports:
            if report is not None:
                report(error, message)

    def poll(self, timeout: float = 0) -> int:
        self._send()
        return 0

    def flush(self, timeout: float = -1) -> int:
        self._log.calls.append("flush")
        self._log._step("flush", self._send)
        return len(self._queue)

    def _finish(self, how: str) -> None:
        with self._log.changed:
            if how == "commit":
                self._send()
            self._queue = []
            self._check()
            if not self._open:
                raise kafka_error(STATE, "_STATE")
            if how == "commit" and self._failed is not None:
                raise self._failed
            self._failed = None
            self._log._end(self._writer, how)
            self._open = False

    def commit_transaction(self, timeout: float = -1) -> None:
        self._log.calls.append("commit")
        self._log._step("commit", lambda: self._finish("commit"))

    def abort_transaction(self, timeout: float = -1) -> None:
        self._log.calls.append("abort")
        self._log._step("abort", lambda: self._finish("abort"))

    def purge(self) -> None:
        self._queue = []


class Consumer:
    """Reads the partitions given to :meth:`assign`; no groups."""

    def __init__(self, conf: dict[str, Any], log: FakeLog) -> None:
        self.conf = conf
        self.closed = False
        self._log = log
        self._committed = conf.get("isolation.level", "read_committed") == "read_committed"
        self._at: dict[tuple[str, int], int] = {}
        self._eof: dict[tuple[str, int], int] = {}
        self._high: dict[tuple[str, int], int] = {}

    def assign(self, parts: list[Any]) -> None:
        self._at = {
            (p.topic, p.partition): 0 if p.offset == OFFSET_BEGINNING else p.offset for p in parts
        }
        self._eof, self._high = {}, {}

    def unassign(self) -> None:
        self.assign([])

    def _next(self) -> FakeMessage | None:
        for tp, at in self._at.items():
            if self._log._errors:
                return FakeMessage(*tp, at, _error=self._log._errors.popleft())
            log = self._log._view(self.conf, *tp)
            if tp[0] not in self._log.topics:
                continue
            self._high[tp] = len(log)
            if at > len(log):
                del self._at[tp]
                error = LogError(AUTO_OFFSET_RESET, "_AUTO_OFFSET_RESET")
                return FakeMessage(*tp, at, _error=error)
            end = _stable_end(log) if self._committed else len(log)
            ended = _outcomes(log)
            while at < end:
                entry = log[at]
                at += 1
                aborted = entry.txn is not None and ended.get(entry.txn) == "abort"
                if entry.marker is None and not entry.gone and not (self._committed and aborted):
                    self._at[tp] = at
                    return FakeMessage(*tp, at - 1, entry.key, entry.value, _headers=entry.headers)
            self._at[tp] = at
            if self.conf.get("enable.partition.eof") and self._eof.get(tp) != at:
                self._eof[tp] = at
                error = LogError(KAFKA_ERROR_CODES["_PARTITION_EOF"], "_PARTITION_EOF")
                return FakeMessage(*tp, at, _error=error)
        return None

    def poll(self, timeout: float = -1) -> FakeMessage | None:
        def work() -> FakeMessage | None:
            until = time.monotonic() + (60 if timeout < 0 else timeout)
            with self._log.changed:
                while True:
                    found = self._next()
                    left = until - time.monotonic()
                    if found is not None or left <= 0:
                        return found
                    self._log.changed.wait(left)

        found: FakeMessage | None = self._log._step("poll", work)
        return found

    def get_watermark_offsets(
        self, part: Any, timeout: float = -1, cached: bool = False
    ) -> tuple[int, int]:
        """``cached``: the high watermark of the last fetch, behind an open transaction too.
        Otherwise a ``read_committed`` client gets the last stable offset."""
        tp = (part.topic, part.partition)
        if cached:
            return (0, self._high[tp]) if tp in self._high else (-1001, -1001)
        with self._log.changed:
            log = self._log._view(self.conf, *tp)
            return 0, _stable_end(log) if self._committed else len(log)

    def list_topics(self, topic: str, timeout: float = -1) -> Any:
        return self._log._step("list_topics", lambda: self._log.metadata(topic))

    def close(self) -> None:
        self.closed = True

"""Snapshots in a compacted Kafka topic, for workers that share no file system.

:class:`KafkaSnapshotStore` is a :class:`~patternstudio.runtime.snapshot.SnapshotStore` whose
only shared storage is the broker that the workers use anyway.

**Records.** A snapshot is the strict JSON envelope of ``FileSnapshotStore`` plus the consumer
group, compressed with zlib and cut into parts of ``chunk_bytes`` (500 000, below the 1 MB that a
broker accepts by default). Part ``i`` has the key ``[group, topic, partition, i]`` (JSON) and the
headers ``snapshot`` (an id, the same for all parts) and ``parts`` (how many there are). Each save
writes the same keys again, so compaction keeps one snapshot; parts that a smaller snapshot no
longer has are deleted with tombstones. All parts of one snapshot go to one partition of the
topic: ``(crc32(group, topic) + partition) % n``. ``n`` is the number of partitions that the topic
had when it got its first snapshot. Every record says it (header ``of``) and a new store reads it
from the last record of each partition, so partitions added later stay empty and hide nothing. If
workers started before and after such a change while the topic was still empty, the records
disagree and :meth:`KafkaSnapshotStore.ready` raises.

**All or nothing, and only from the owner.** Each save is one Kafka transaction that holds the
parts, their tombstones and the group's offset (the snapshot's ``next_offset``), with ``acks=all``.

* Readers use ``read_committed``: a snapshot whose transaction did not commit is never seen, and
  the log cleaner does not count its records, so the previous snapshot stays readable.
* The offset carries the member id and the generation that the worker had when its partitions were
  assigned (:meth:`KafkaSource.group_metadata`). The broker refuses it, and with it the whole
  transaction, if the group has moved on. So a worker that stalled or was cut off cannot replace
  the snapshot of the new owner. It is asked for after every part is stored, so whatever a stale
  owner still gets committed lies before the new owner's first record.
* ``save`` returns after the commit, so the worker does not commit the offset itself
  (``commits_offsets``): the broker would log a warning for a group that uses both ways.

**Load.** The newest record with part 0 tells the snapshot; its other parts follow it. The
topic partition is therefore read backwards from its end, in windows that grow, until part 0 is
found or the start is reached: a recent snapshot is found at once, however long the log is, and an
old one is never missed. If a transaction is still open somewhere in that topic partition (a worker
died while it was saving), later snapshots are hidden until the broker ends it. ``load`` then
raises instead of returning an older snapshot, and the worker tries again every second: at most
for ``transaction.timeout.ms`` (15 s) plus the broker's check interval (10 s by default). Only the
first load waits a moment (``settle_s``) for a save that is about to end; the others fail at once,
so that the partitions that are not affected go on.

**At the start** :meth:`KafkaSnapshotStore.ready` checks what would otherwise go wrong in silence:
that the topic exists, that its ``cleanup.policy`` does not delete snapshots, and that a
transaction can be written, committed and read back. For that it writes a tombstone with the key
``["check", group]``, which compaction removes.

**Failures.** ``load`` returns ``None`` when there is no snapshot. Damaged data (a missing part,
bad zlib or JSON, another envelope) gives ``None`` too and counts in :attr:`corrupt_count`, like
``FileSnapshotStore``. A broker that does not answer raises: that is no evidence that the snapshot
is gone. ``save`` raises :class:`SnapshotNotSavedError`; the worker counts a failed checkpoint and
commits nothing. After a timeout the outcome is unknown, which is safe: the producer is replaced by
one with the same ``transactional.id``, which ends the old transaction, and if that one did commit,
its snapshot and offset are both in place. For ``COOLDOWN_S`` after a timeout further saves fail at
once, so that a dead broker does not cost one timeout per partition.

**Calls that never return.** ``send_offsets_to_transaction`` can ignore its timeout when a broker
went away: always after a restart with confluent-kafka 2.16, now and then with 2.15.1 and three
brokers. So the calls of a transaction run in a thread of their own, and the store waits
``grace_s`` longer than the client should. Then it leaves the client and the thread behind
(``hung_calls``) and goes on as after a timeout. The broker refuses whatever the old client may
still send.
"""

from __future__ import annotations

import json
import logging
import queue
import threading
import time
import uuid
import zlib
from collections.abc import Callable, Iterator, Mapping, Sequence
from functools import partial
from typing import Any, Protocol, TypeVar

from patternstudio.runtime.contracts import SourceError, TopicPartition
from patternstudio.runtime.kafka import (
    ERR_PARTITION_EOF,
    KAFKA_ERROR_CODES,
    ClientFactory,
    ConfigReader,
    TopicPartitionFactory,
    _clients,
    _code,
    _config_reader,
    _error_text,
    _is_fatal,
    _merge_config,
    check_topic_keeps_everything,
)
from patternstudio.runtime.kafka_logs import LogLimit, left_out
from patternstudio.runtime.snapshot import FORMAT, _check_tp, _dumps, _loads

logger = logging.getLogger(__name__)
_T = TypeVar("_T")

__all__ = ["KafkaSnapshotStore", "SnapshotNotSavedError", "SnapshotUnavailableError"]

CHUNK_BYTES = 500_000
FIRST_WINDOW = 64
"""Offsets read first, counted from the end of the log; each further window is 8 times larger."""
COOLDOWN_S = 5.0
ERR_TOPIC_AUTHORIZATION = KAFKA_ERROR_CODES["TOPIC_AUTHORIZATION_FAILED"]
_THROWN_AWAY = (-152, -151)  # _PURGE_QUEUE, _PURGE_INFLIGHT

_Part = tuple[bytes, int, bytes]  # snapshot id, number of parts, data


class SnapshotNotSavedError(RuntimeError):
    """The snapshot was not saved, or nobody knows (a timeout)."""


class SnapshotUnavailableError(RuntimeError):
    """The topic could not be read completely: try again (after ``retry_ms``, if that is known)."""

    retry_ms: int | None = None


class _ClientHungError(RuntimeError):
    """The client did not come back; it must not be called again."""


class Owner(Protocol):
    """What the store needs from the event source (:class:`KafkaSource`)."""

    def assign(self) -> set[TopicPartition]: ...

    def group_metadata(self) -> Any | None: ...


def _kafka_error(exc: BaseException) -> Any | None:
    """The ``KafkaError`` in a ``KafkaException``."""
    arg = exc.args[0] if exc.args else None
    return arg if callable(getattr(arg, "code", None)) else None


def _yes(err: Any, method: str) -> bool:
    fn = getattr(err, method, None)
    return bool(fn()) if callable(fn) else False


class KafkaSnapshotStore:
    """See the module doc. ``group`` is the consumer group of the workers: several groups can share
    the topic. Call :meth:`attach` with the event source before the first :meth:`save`. ``config``
    holds connection options; the factories replace the ``confluent_kafka`` clients in tests, and
    ``read_config`` the request for the settings of the topic. ``beat`` is called before every call
    that may wait (:mod:`patternstudio.runtime.watchdog`)."""

    commits_offsets = True

    def __init__(
        self,
        bootstrap: str,
        topic: str,
        group: str,
        *,
        config: Mapping[str, Any] | None = None,
        chunk_bytes: int = CHUNK_BYTES,
        timeout_s: float = 10.0,
        grace_s: float = 5.0,
        settle_s: float = 1.0,
        retry_s: float = 5.0,
        fail_after_s: float = 60.0,
        beat: Callable[[], None] = lambda: None,
        read_config: ConfigReader | None = None,
        consumer_factory: ClientFactory | None = None,
        producer_factory: ClientFactory | None = None,
        topic_partition: TopicPartitionFactory | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if chunk_bytes <= 0:
            raise ValueError(f"chunk_bytes must be positive, got {chunk_bytes}")
        self.topic = topic
        self.group = group
        self.chunk_bytes = chunk_bytes
        self.timeout_s = timeout_s
        self.grace_s = grace_s
        self.settle_s = settle_s
        self.retry_s = retry_s
        self.fail_after_s = fail_after_s
        self.corrupt_count = 0
        self._counts = dict.fromkeys(
            ("saves", "save_failures", "saved_bytes", "loads", "hung_calls"), 0
        )
        self._monotonic = monotonic
        self._sleep = sleep
        self._owner: Owner | None = None
        self._partitions: int | None = None  # n of the module doc
        self._ready = False
        self._beat = beat
        self._unsettled: set[int] = set()  # state partitions with an unfinished save
        self._parts: dict[TopicPartition, int] = {}  # parts that may exist, for the tombstones
        self._down_until = float("-inf")
        self._down_why = ""
        self._failing_since: float | None = None
        self._next_try = float("-inf")
        self._error_logs = LogLimit()
        if read_config is None and consumer_factory is None:
            read_config = _config_reader(bootstrap, config or {}, timeout_s)
        self._read_config = read_config
        new_consumer, self._tp = _clients(consumer_factory, topic_partition, "Consumer")
        self._new_producer, _ = _clients(producer_factory, None, "Producer")
        reader = _merge_config(
            {
                "socket.timeout.ms": 10_000,
                # the end of the log is always asked for; do not wait there for more
                "fetch.wait.max.ms": 10,
            },
            config,
        ) | {
            "bootstrap.servers": bootstrap,
            "group.id": f"{group}-state-reader-{uuid.uuid4().hex}",  # never joins nor commits
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "enable.partition.eof": True,
        }
        self._producer_conf: dict[str, Any] = _merge_config(
            {
                "socket.timeout.ms": 10_000,
                "message.timeout.ms": 10_000,
                "transaction.timeout.ms": 15_000,
            },
            config,
        ) | {
            "bootstrap.servers": bootstrap,
            "acks": "all",
            "enable.idempotence": True,
            "transactional.id": f"{group}-state-{uuid.uuid4().hex}",
            "error_cb": self._on_error,
        }
        # the client refuses a request that may outlive the transaction
        socket_ms = min(int(self._producer_conf["socket.timeout.ms"]), 10_000)
        self._producer_conf["socket.timeout.ms"] = socket_ms
        self._new_consumer = new_consumer
        self._reader_conf = reader
        self._connect_readers()
        self._producer: Any = None

    def _connect_readers(self) -> None:
        conf = self._reader_conf
        self._reader = self._new_consumer({**conf, "isolation.level": "read_committed"})
        self._ends = self._new_consumer({**conf, "isolation.level": "read_uncommitted"})

    def _replace_readers(self) -> None:
        """After an error. A client that asked while a partition had no leader can go on saying that
        the partition does not exist, long after it has one again."""
        for client in (self._reader, self._ends):
            self._beat()
            try:
                client.close()
            except Exception:
                logger.debug("a reader could not be closed", exc_info=True)
        self._connect_readers()

    def attach(self, owner: Owner) -> None:
        """The event source whose group membership entitles this worker to save."""
        self._owner = owner

    # -- topic ------------------------------------------------------------------------------

    def ready(self) -> bool:
        """Whether the topic and transactions can be used. Asks the broker every ``retry_s``;
        raises :class:`SourceError` when there was no good answer for ``fail_after_s``, or at once
        if the settings of the topic lose snapshots."""
        if self._ready:
            return True
        now = self._monotonic()
        if now < self._next_try:
            return False
        self._next_try = now + self.retry_s
        try:
            self._topic_partitions()
            check_topic_keeps_everything("state", self.topic, self._read_config, self._sleep)
            self._check_transactions()
            self._check_round_trip()
        except SnapshotUnavailableError as exc:
            since = self._failing_since = (
                now if self._failing_since is None else self._failing_since
            )
            if now - since >= self.fail_after_s:
                raise SourceError(f"{exc} (for {now - since:.0f} s)") from exc
            logger.warning("%s; retrying", exc)
            self._replace_readers()
            return False
        self._ready = True
        return True

    def _check_transactions(self) -> None:
        self._beat()
        try:
            self._connected()
        except Exception as exc:
            raise SnapshotUnavailableError(
                f"state topic {self.topic!r}: the broker does not do transactions: {exc}. With "
                "fewer than 3 brokers it needs transaction.state.log.replication.factor=1 and "
                "transaction.state.log.min.isr=1; each broker must reach its own advertised "
                "address; with ACLs, the user needs Write on the transactional ids that start with "
                f"{self.group + '-state-'!r}"
            ) from exc

    def _check_round_trip(self) -> None:
        """Write a record in a transaction and read it: what a save and a load need."""
        producer = self._connected()
        deadline = self._monotonic() + self.timeout_s
        stored: list[Any] = []

        def delivered(err: Any, msg: Any) -> None:
            stored.append(err if err is not None else msg.offset())

        self._beat()
        try:
            producer.begin_transaction()
            producer.produce(
                self.topic,
                key=json.dumps(["check", self.group]).encode(),
                value=None,
                partition=0,
                on_delivery=delivered,
            )
            waiting = producer.flush(self._left(deadline))
            if waiting or not stored:
                raise TimeoutError(f"not stored in {self.timeout_s:.0f} s")
            if not isinstance(stored[0], int):
                raise self._not_stored(producer, stored[0])
            self._retry(producer.commit_transaction, deadline)
        except Exception as exc:
            self._abandon(producer, exc)
            self._down_until = float("-inf")  # the next try has its own pause
            raise SnapshotUnavailableError(
                f"state topic {self.topic!r}: a test record could not be written: {exc}"
            ) from exc
        offset = stored[0]
        while True:
            _, end = self._watermarks(self._reader, 0)
            if end > offset:
                break
            if self._monotonic() >= deadline:
                raise SnapshotUnavailableError(
                    f"state topic {self.topic!r}: a transaction was committed, but the broker did "
                    "not end it: can it reach its own advertised address, and the leaders of "
                    "__transaction_state?"
                )
            self._sleep(0.05)
        for _ in self._scan(0, offset, offset + 1):
            pass

    def _not_stored(self, producer: Any, err: Any) -> SnapshotNotSavedError:
        """The reason why a record was not stored. If the transaction failed as a whole, the client
        reports only that it threw the record away, and tells the reason when asked to commit."""
        if _code(err) in _THROWN_AWAY:
            try:
                self._bounded(producer.commit_transaction, 1.0)
            except Exception as exc:  # noqa: BLE001 - its text is the answer
                err = _kafka_error(exc) or err
        return SnapshotNotSavedError(f"not stored: {self._explained(err, 'Write')}")

    def _explained(self, err: Any, operation: str) -> str:
        text = _error_text(err)
        if _code(err) == ERR_TOPIC_AUTHORIZATION or "Topic authorization failed" in text:
            return f"no permission: the user needs {operation} on topic {self.topic!r} ({text})"
        return text

    def _topic_partitions(self) -> int:
        if self._partitions is None:
            try:
                meta = self._reader.list_topics(self.topic, timeout=self.timeout_s)
            except Exception as exc:
                raise SnapshotUnavailableError(
                    f"state topic {self.topic!r}: metadata request failed: {exc}"
                ) from exc
            found = meta.topics.get(self.topic)
            err = None if found is None else getattr(found, "error", None)
            if found is None or err is not None or not found.partitions:
                why = "does not exist" if err is None else _error_text(err)
                raise SnapshotUnavailableError(f"state topic {self.topic!r}: {why}")
            self._partitions = self._count_in_use(len(found.partitions))
        return self._partitions

    def _count_in_use(self, count: int) -> int:
        """The number of partitions that the snapshots in the topic were placed with."""
        used = set()
        for where in range(count):
            self._beat()
            start, end = self._watermarks(self._reader, where)
            window = 8
            while end > start:
                begin = max(start, end - window)
                found = [n for msg in self._scan(where, begin, end) if (n := _placed_with(msg))]
                if found:
                    used.add(found[-1])
                    break
                end, window = begin, window * 8
        if len(used) > 1:
            counts = " and ".join(map(str, sorted(used)))
            raise SourceError(
                f"state topic {self.topic!r} holds snapshots written when it had {counts} "
                "partitions, so each worker looks for them somewhere else. Stop every worker and "
                "use a new state topic"
            )
        if used and used != {count}:
            [old] = used
            logger.warning(
                "state topic %r went from %d to %d partitions; only the first %d are used",
                *(self.topic, old, count, old),
            )
            return old
        return count

    def _watermarks(self, reader: Any, where: int) -> tuple[int, int]:
        part = self._tp(self.topic, where)
        try:
            start, end = reader.get_watermark_offsets(part, timeout=self.timeout_s, cached=False)
        except Exception as exc:
            raise SnapshotUnavailableError(
                f"the end of {self.topic}[{where}] is unknown: {exc}"
            ) from exc
        if start < 0 or end < 0:
            raise SnapshotUnavailableError(f"the end of {self.topic}[{where}] is unknown")
        return start, end

    def _partition_of(self, topic: str, partition: int) -> int:
        base = zlib.crc32(json.dumps([self.group, topic]).encode())
        return (base + partition) % self._topic_partitions()

    def _key(self, topic: str, partition: int, part: int) -> bytes:
        return json.dumps([self.group, topic, partition, part]).encode()

    def _part_of(self, key: bytes | None, topic: str, partition: int) -> int | None:
        """The number of the part if ``key`` belongs to this snapshot."""
        try:
            group, key_topic, key_partition, part = json.loads(key or b"")
        except (ValueError, TypeError, RecursionError):
            return None
        mine = [group, key_topic, key_partition] == [self.group, topic, partition]
        return part if mine and type(part) is int else None

    # -- save -------------------------------------------------------------------------------

    def save(self, topic: str, partition: int, data: Mapping[str, Any]) -> None:
        _check_tp(topic, partition)
        envelope = {
            "format": FORMAT,
            "group": self.group,
            "topic": topic,
            "partition": partition,
            "data": dict(data),
        }
        payload = zlib.compress(_dumps(envelope).encode("utf-8"), 1)
        next_offset = data["next_offset"]
        tp = (topic, partition)
        try:
            owner = self._owner
            member = None if owner is None or tp not in owner.assign() else owner.group_metadata()
            if member is None:
                raise SnapshotNotSavedError(f"partition {tp} is not owned")
            size = self.chunk_bytes
            chunks = [payload[i : i + size] for i in range(0, len(payload), size)]
            headers = [("snapshot", uuid.uuid4().bytes), ("parts", str(len(chunks)).encode())]
            headers.append(("of", str(self._topic_partitions()).encode()))
            before = self._parts.get(tp, 0)
            self._parts[tp] = max(before, len(chunks))  # until it is known which ones are left
            self._write(
                tp,
                [(chunk, headers) for chunk in chunks]
                + [(None, headers[-1:])] * (before - len(chunks)),
                self._tp(topic, partition, next_offset),
                member,
            )
        except Exception:
            self._counts["save_failures"] += 1
            raise
        self._parts[tp] = len(chunks)
        self._counts["saves"] += 1
        self._counts["saved_bytes"] += len(payload)

    def delete(self, topic: str, partition: int) -> None:
        self.forget(topic, partition)

    def forget(self, topic: str, partition: int) -> bool:
        """Delete the snapshot; whether there was one. For tools: it is not bound to the ownership
        of the partition."""
        _check_tp(topic, partition)
        tp = (topic, partition)
        self._parts.pop(tp, None)
        self.load(topic, partition)  # how many parts there are
        n = self._parts.get(tp, 0)
        if n:
            of = ("of", str(self._topic_partitions()).encode())
            self._write(tp, [(None, [of])] * n, None, None)
            self._parts.pop(tp, None)
        return n > 0

    def _write(
        self,
        tp: TopicPartition,
        parts: Sequence[tuple[bytes | None, list[tuple[str, bytes]]]],
        offset: Any | None,
        member: Any | None,
    ) -> None:
        """One transaction: ``parts`` in order, and the group's ``offset``."""
        if self._monotonic() < self._down_until:
            raise SnapshotNotSavedError(f"it failed a moment ago: {self._down_why}")
        where = self._partition_of(*tp)
        deadline = self._monotonic() + self.timeout_s
        failed: list[Any] = []

        def delivered(err: Any, msg: Any) -> None:
            if err is not None:
                failed.append(err)

        producer = None
        try:
            self._beat()
            producer = self._connected()
            self._beat()
            producer.begin_transaction()
            for i, (value, headers) in enumerate(parts):
                producer.produce(
                    self.topic,
                    key=self._key(*tp, i),
                    value=value,
                    partition=where,
                    headers=headers,
                    on_delivery=delivered,
                )
            waiting = producer.flush(self._left(deadline))
            if failed:
                raise self._not_stored(producer, failed[0])
            if waiting:
                raise TimeoutError(f"{waiting} parts not stored in {self.timeout_s} s")
            if offset is not None:
                self._retry(
                    partial(producer.send_offsets_to_transaction, [offset], member), deadline
                )
            self._retry(producer.commit_transaction, deadline)
        except Exception as exc:
            self._abandon(producer, exc)
            raise SnapshotNotSavedError(f"snapshot of {tp} not saved: {exc}") from exc

    def _left(self, deadline: float) -> float:
        return max(0.0, deadline - self._monotonic())

    def _retry(self, call: Callable[[float], Any], deadline: float) -> None:
        """Repeat ``call`` while the client says that it may, until ``deadline``."""
        while True:
            self._beat()
            try:
                self._bounded(call, self._left(deadline))
                return
            except Exception as exc:
                err = _kafka_error(exc)
                if not _yes(err, "retriable") or self._monotonic() >= deadline:
                    raise
            self._sleep(0.05)

    def _bounded(self, call: Callable[[float], _T], timeout_s: float) -> _T:
        """``call(timeout_s)``, also if the client does not keep to the timeout (module doc)."""
        answer: queue.SimpleQueue[tuple[_T | None, BaseException | None]] = queue.SimpleQueue()

        def run() -> None:
            try:
                answer.put((call(timeout_s), None))
            except BaseException as exc:  # noqa: BLE001 - raised below
                answer.put((None, exc))

        threading.Thread(target=run, name="state-transaction", daemon=True).start()
        try:
            result, error = answer.get(timeout=timeout_s + self.grace_s)
        except queue.Empty:
            self._counts["hung_calls"] += 1
            raise _ClientHungError(
                f"the Kafka client did not return in {timeout_s + self.grace_s:.0f} s; "
                "it is replaced by a new one"
            ) from None
        if error is not None:
            raise error
        return result  # type: ignore[return-value]

    def _connected(self) -> Any:
        if self._producer is None:
            producer = self._new_producer(dict(self._producer_conf))
            # also ends what a former one left open
            self._bounded(producer.init_transactions, self.timeout_s)
            self._producer = producer
        return self._producer

    def _abandon(self, producer: Any, exc: Exception) -> None:
        """End the failed transaction, or replace the producer if that is not possible."""
        self._beat()
        self._down_why = str(exc)[:300]
        err = _kafka_error(exc)
        if producer is not None and (
            isinstance(exc, SnapshotNotSavedError) or _yes(err, "txn_requires_abort")
        ):
            try:
                self._bounded(producer.abort_transaction, self.timeout_s)
                return
            except Exception as abort_exc:  # noqa: BLE001 - replaced below
                logger.warning("a transaction could not be aborted: %s", abort_exc)
                exc = abort_exc
        self._producer = None
        self._down_until = self._monotonic() + COOLDOWN_S
        if producer is not None and not isinstance(exc, _ClientHungError):
            try:
                producer.purge()  # or its destructor waits for what is queued
            except Exception:
                logger.debug("purge failed", exc_info=True)

    def _on_error(self, err: Any) -> None:
        more = self._error_logs.check(_code(err))
        if more is not None:
            logger.warning("state producer error: %s%s", _error_text(err), left_out(more))

    # -- load -------------------------------------------------------------------------------

    def load(self, topic: str, partition: int) -> dict[str, Any] | None:
        _check_tp(topic, partition)
        self._counts["loads"] += 1
        try:
            where = self._partition_of(topic, partition)
            found: dict[int, _Part | None] = {}
            for _ in range(2):  # compaction may remove a part of an old snapshot while it is read
                found = self._newest(where, topic, partition)
                payload = _join(found)
                if payload is not None:
                    break
        except SnapshotUnavailableError as exc:
            if exc.retry_ms is None:  # not an unfinished save: that is no fault of the client
                self._replace_readers()
            raise
        except Exception as exc:
            self._replace_readers()
            raise SnapshotUnavailableError(
                f"snapshot of {(topic, partition)} could not be read: {exc}"
            ) from exc
        self._parts[(topic, partition)] = max((i + 1 for i, p in found.items() if p), default=0)
        if found.get(0) is None:
            return None
        data = None if payload is None else self._open(payload, topic, partition)
        if data is None:
            self.corrupt_count += 1
        return data

    def _open(self, payload: bytes, topic: str, partition: int) -> dict[str, Any] | None:
        try:
            envelope = _loads(zlib.decompress(payload).decode("utf-8"))
        except (ValueError, RecursionError, zlib.error):
            return None
        expected = {"format": FORMAT, "group": self.group, "topic": topic, "partition": partition}
        if not isinstance(envelope, dict) or not isinstance(envelope.get("data"), dict):
            return None
        data: dict[str, Any] = envelope.pop("data")
        return data if envelope == expected else None

    def _newest(self, where: int, topic: str, partition: int) -> dict[int, _Part | None]:
        """The newest record of each part (``None``: a tombstone), read backwards from the end of
        the log until part 0 is among them."""
        start, end = self._committed_range(where)
        found: dict[int, _Part | None] = {}
        window = FIRST_WINDOW
        self._unsettled.discard(where)
        while end > start and 0 not in found:
            begin = max(start, end - window)
            found = self._read(where, begin, end, topic, partition) | found
            end, window = begin, window * 8
        return found

    def _committed_range(self, where: int) -> tuple[int, int]:
        """The start and the end of the log; raises while an open transaction hides its end."""
        deadline = self._monotonic() + (0.0 if where in self._unsettled else self.settle_s)
        self._beat()
        _, end = self._watermarks(self._ends, where)
        while True:
            self._beat()
            start, stable = self._watermarks(self._reader, where)
            if stable >= end:
                return start, stable
            if self._monotonic() >= deadline:
                self._unsettled.add(where)
                error = SnapshotUnavailableError(
                    f"{self.topic}[{where}] has an unfinished save; the broker ends it within "
                    "transaction.timeout.ms"
                )
                error.retry_ms = 1000
                raise error
            self._sleep(0.02)

    def _read(
        self, where: int, begin: int, end: int, topic: str, partition: int
    ) -> dict[int, _Part | None]:
        found: dict[int, _Part | None] = {}
        for msg in self._scan(where, begin, end):
            part = self._part_of(msg.key(), topic, partition)
            if part is not None:
                found[part] = _parse(msg)
        return found

    def _scan(self, where: int, begin: int, end: int) -> Iterator[Any]:
        """The committed records from ``begin`` to before ``end``."""
        self._reader.assign([self._tp(self.topic, where, begin)])
        try:
            deadline = self._monotonic() + self.timeout_s
            while True:
                self._beat()
                msg = self._reader.poll(0.2)
                if msg is None:
                    if self._monotonic() >= deadline:
                        raise SnapshotUnavailableError(f"{self.topic}[{where}]: no answer in time")
                    continue
                err = msg.error()
                if err is not None:
                    if _code(err) == ERR_PARTITION_EOF:
                        return
                    if (
                        _is_fatal(err)
                        or _code(err) == ERR_TOPIC_AUTHORIZATION
                        or self._monotonic() >= deadline
                    ):
                        raise SnapshotUnavailableError(
                            f"{self.topic}[{where}]: {self._explained(err, 'Read')}"
                        )
                    continue
                if msg.offset() >= end:
                    return
                deadline = self._monotonic() + self.timeout_s
                yield msg
        finally:
            self._reader.unassign()

    # -- the rest ---------------------------------------------------------------------------

    def serve(self) -> None:
        """Handle what the clients have to report; never waits."""
        for client in (self._producer, self._reader, self._ends):
            if client is not None:
                client.poll(0)

    def metrics(self) -> dict[str, int]:
        return dict(self._counts)

    def close(self) -> None:
        self._producer = None
        self._reader.close()
        self._ends.close()


def _headers_of(msg: Any) -> dict[str, Any]:
    """The headers of a record; none if the client cannot decode them (a name that is not UTF-8
    makes it raise ``SystemError``). The message is not asked a second time."""
    try:
        return dict(msg.headers() or ())
    except Exception:  # noqa: BLE001 - one record must not end the worker
        return {}


def _placed_with(msg: Any) -> int | None:
    """How many partitions the state topic had for the writer of this record."""
    try:
        return int(_headers_of(msg)["of"]) or None
    except (KeyError, TypeError, ValueError):
        return None


def _parse(msg: Any) -> _Part | None:
    value = msg.value()
    if value is None:
        return None
    headers = _headers_of(msg)
    try:
        return bytes(headers["snapshot"]), int(headers["parts"]), bytes(value)
    except (KeyError, TypeError, ValueError):
        return b"", 0, b""  # never complete: corrupt


def _join(found: Mapping[int, _Part | None]) -> bytes | None:
    """The data of the snapshot that part 0 belongs to; ``None`` if a part is missing."""
    head = found.get(0)
    if head is None:
        return b""  # there is no snapshot
    snapshot, n, _ = head
    parts = [found.get(i) for i in range(n)]
    data = [p[2] for p in parts if p is not None and p[:2] == (snapshot, n)]
    return b"".join(data) if n > 0 and len(data) == n else None

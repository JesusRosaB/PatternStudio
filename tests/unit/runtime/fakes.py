"""Fake confluent-kafka-shaped clients shared by the tests of the Kafka adapters.

They model what the adapters rely on: rebalance callbacks run inside ``Consumer.poll``,
``Consumer.seek`` is refused inside the assignment callback, ``Consumer.assign`` inside it
sets the start offsets, the committed offset is the next offset to read, a producer's
delivery reports are served by ``poll``/``flush``. They are **not** a substitute for a real
broker: see ``tests/integration/test_kafka_worker.py``.
"""

from __future__ import annotations

import json
from collections import deque
from dataclasses import dataclass, field
from typing import Any

from patternstudio.ir.models import Rule
from patternstudio.runtime.kafka import (
    OFFSET_BEGINNING,
    OFFSET_STORED,
    _TopicPartition,
)


@dataclass
class FakeError:
    _code: int
    _name: str = "ERR"
    _fatal: bool = False
    _retriable: bool = False

    def code(self) -> int:
        return self._code

    def name(self) -> str:
        return self._name

    def str(self) -> str:
        return f"{self._name} happened"

    def fatal(self) -> bool:
        return self._fatal

    def retriable(self) -> bool:
        return self._retriable


@dataclass
class FakeMessage:
    _topic: str
    _partition: int
    _offset: int
    _key: bytes | None = None
    _value: bytes | None = None
    _ts: tuple[int, int] = (1, 1000)
    _error: FakeError | None = None
    _headers: list[tuple[str, bytes | None]] | None = None

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def key(self) -> bytes | None:
        return self._key

    def value(self) -> bytes | None:
        return self._value

    def timestamp(self) -> tuple[int, int]:
        return self._ts

    def error(self) -> FakeError | None:
        return self._error

    def headers(self) -> list[tuple[str, bytes | None]] | None:
        return self._headers


class FakeKafkaException(Exception):
    pass


@dataclass
class FakeCluster:
    """Partition logs (``(key, value, ts)`` per offset, ``None`` = compacted away) and the
    committed offsets of every group. ``meta`` has the timestamp type and the headers of the
    records that were produced with other than the defaults (create time, none)."""

    logs: dict[tuple[str, int], list[tuple[bytes | None, bytes | None, int] | None]] = field(
        default_factory=dict
    )
    committed: dict[str, dict[tuple[str, int], int]] = field(default_factory=dict)
    meta: dict[tuple[str, int, int], tuple[int, list[tuple[str, bytes | None]] | None]] = field(
        default_factory=dict
    )

    def produce(
        self,
        topic: str,
        partition: int,
        key: bytes | None,
        value: bytes | None,
        *,
        ts_type: int = 1,
        headers: list[tuple[str, bytes | None]] | None = None,
    ) -> int:
        log = self.logs.setdefault((topic, partition), [])
        self.meta[(topic, partition, len(log))] = (ts_type, headers)
        log.append((key, value, 1000 + len(log)))
        return len(log) - 1


@dataclass
class _TMeta:
    partitions: dict[int, Any]
    error: Any = None


@dataclass
class _Meta:
    topics: dict[str, _TMeta]


class FakeConsumer:
    """A confluent-kafka-shaped consumer over a :class:`FakeCluster`.

    Group membership is scripted: :meth:`rebalance` queues ``("revoke"|"assign"|"lost",
    partitions)`` events that the next :meth:`poll` delivers to the callbacks."""

    def __init__(self, conf: dict[str, Any], cluster: FakeCluster) -> None:
        self.conf = conf
        self.cluster = cluster
        self.group = conf["group.id"]
        self.events: deque[tuple[str, list[tuple[str, int]]]] = deque()
        self.errors: deque[FakeMessage] = deque()
        self.callbacks: dict[str, Any] = {}
        self.subscribed: list[str] = []
        self.assignment_: dict[tuple[str, int], int] = {}  # tp -> position
        self.paused: set[tuple[str, int]] = set()
        self.in_callback = False
        self.assign_calls: list[list[tuple[str, int, int]]] = []
        self.commits: list[list[tuple[str, int, int]]] = []
        self.seeks: list[tuple[str, int, int]] = []
        self.watermark_calls: list[bool] = []
        self.eof_sent: set[tuple[str, int]] = set()
        self.fail_seek = 0
        self.metadata_error: FakeError | None = None
        self.resumed: list[list[tuple[str, int]]] = []
        self.closed = False
        self.rr = 0
        self.generation = 1

    # -- group ------------------------------------------------------------------------------
    def subscribe(self, topics: list[str], on_assign: Any, on_revoke: Any, on_lost: Any) -> None:
        self.subscribed = list(topics)
        self.callbacks = {"assign": on_assign, "revoke": on_revoke, "lost": on_lost}

    def rebalance(self, kind: str, tps: list[tuple[str, int]]) -> None:
        self.events.append((kind, tps))

    def _start(self, tp: tuple[str, int], offset: int) -> int:
        if offset == OFFSET_BEGINNING:
            return 0
        if offset < 0:  # stored: committed, else earliest
            return self.cluster.committed.get(self.group, {}).get(tp, 0)
        return offset

    def assign(self, partitions: list[Any]) -> None:
        self.assign_calls.append([(p.topic, p.partition, p.offset) for p in partitions])
        self.assignment_ = {
            (p.topic, p.partition): self._start((p.topic, p.partition), p.offset)
            for p in partitions
        }

    def consumer_group_metadata(self) -> int:
        return self.generation

    def assignment(self) -> list[Any]:
        return [_TopicPartition(t, p) for t, p in sorted(self.assignment_)]

    def _deliver_event(self) -> None:
        kind, tps = self.events.popleft()
        parts = [_TopicPartition(t, p) for t, p in tps]
        self.in_callback = True
        before = len(self.assign_calls)
        try:
            self.callbacks[kind](self, parts)
        finally:
            self.in_callback = False
        if kind == "assign" and len(self.assign_calls) == before:  # automatic assign
            self.assign([_TopicPartition(t, p, OFFSET_STORED) for t, p in tps])
        elif kind in ("revoke", "lost"):
            for tp in tps:
                self.assignment_.pop(tp, None)
                self.paused.discard(tp)

    # -- consume ----------------------------------------------------------------------------
    def poll(self, timeout: float | None = None) -> FakeMessage | None:
        if self.events:
            self._deliver_event()
        if self.errors:
            return self.errors.popleft()
        tps = [tp for tp in sorted(self.assignment_) if tp not in self.paused]
        for i in range(len(tps)):
            tp = tps[(self.rr + i) % len(tps)]
            log = self.cluster.logs.get(tp, [])
            pos = self.assignment_[tp]
            while pos < len(log) and log[pos] is None:  # compacted offsets
                pos += 1
            if pos < len(log):
                entry = log[pos]
                assert entry is not None
                self.assignment_[tp] = pos + 1
                self.rr += 1
                key, value, ts = entry
                ts_type, headers = self.cluster.meta.get((*tp, pos), (1, None))
                return FakeMessage(tp[0], tp[1], pos, key, value, (ts_type, ts), _headers=headers)
            if self.conf.get("enable.partition.eof") and tp not in self.eof_sent:
                self.eof_sent.add(tp)
                return FakeMessage(tp[0], tp[1], pos, _error=FakeError(-191, "_PARTITION_EOF"))
        return None

    def seek(self, part: Any) -> None:
        if self.in_callback:
            raise FakeKafkaException("_STATE: seek is not allowed in the rebalance callback")
        if self.fail_seek:
            self.fail_seek -= 1
            raise FakeKafkaException("_STATE: fetcher not started")
        tp = (part.topic, part.partition)
        if tp not in self.assignment_:
            raise FakeKafkaException("_UNKNOWN_PARTITION")
        self.seeks.append((part.topic, part.partition, part.offset))
        self.assignment_[tp] = part.offset
        self.eof_sent.discard(tp)

    def commit(self, offsets: list[Any], asynchronous: bool = True) -> list[Any]:
        assert asynchronous is False
        self.commits.append([(p.topic, p.partition, p.offset) for p in offsets])
        group = self.cluster.committed.setdefault(self.group, {})
        for p in offsets:
            group[(p.topic, p.partition)] = p.offset
        return offsets

    def committed(self, partitions: list[Any], timeout: float | None = None) -> list[Any]:
        group = self.cluster.committed.get(self.group, {})
        return [
            _TopicPartition(p.topic, p.partition, group.get((p.topic, p.partition), -1001))
            for p in partitions
        ]

    def get_watermark_offsets(
        self, part: Any, timeout: float | None = None, cached: bool = False
    ) -> tuple[int, int]:
        self.watermark_calls.append(cached)
        log = self.cluster.logs.get((part.topic, part.partition))
        if log is None:
            return (-1001, -1001)
        return (0, len(log))

    def list_topics(self, topic: str | None = None, timeout: float = -1) -> _Meta:
        if self.metadata_error is not None:
            return _Meta({str(topic): _TMeta({}, error=self.metadata_error)})
        parts = sorted(p for t, p in self.cluster.logs if t == topic)
        if not parts:  # what a broker without auto-create answers for a missing topic
            return _Meta({str(topic): _TMeta({}, error=FakeError(3, "UNKNOWN_TOPIC_OR_PART"))})
        return _Meta({str(topic): _TMeta(dict.fromkeys(parts))})

    def pause(self, partitions: list[Any]) -> None:
        self.paused |= {(p.topic, p.partition) for p in partitions}

    def resume(self, partitions: list[Any]) -> None:
        self.resumed.append([(p.topic, p.partition) for p in partitions])
        self.paused -= {(p.topic, p.partition) for p in partitions}

    def close(self) -> None:
        self.closed = True


class FakeProducer:
    """Queues messages; ``poll``/``flush`` serve delivery reports (``fail_next`` of them
    fail with ``fail_code``); ``stuck`` makes ``flush`` leave messages queued; ``capacity``
    bounds the queue; values longer than ``max_bytes`` fail delivery with MSG_SIZE_TOO_LARGE
    (or raise in ``produce`` with ``size_check_in_produce``). ``conf["error_cb"]`` is the
    adapter's error callback (``fire_error``). ``sent`` has the delivered messages with their
    partition and headers."""

    def __init__(self, conf: dict[str, Any]) -> None:
        self.conf = conf
        self.fail_code = -192
        self.max_bytes: int | None = None
        self.size_check_in_produce = False
        self.queue: list[tuple[FakeMessage, Any]] = []
        self.delivered: list[tuple[str, bytes | None, bytes | None]] = []
        self.sent: list[FakeMessage] = []
        self.capacity = 1000
        self.fail_next = 0
        self.stuck = False
        self.full_forever = False
        self.polls: list[float] = []

    def produce(
        self,
        topic: str,
        key: bytes | None = None,
        value: bytes | None = None,
        partition: int = -1,
        headers: list[tuple[str, bytes | None]] | None = None,
        on_delivery: Any = None,
        timestamp: int = 0,
    ) -> None:
        if self.full_forever or len(self.queue) >= self.capacity:
            raise BufferError("Local: Queue full")
        too_large = self.max_bytes is not None and len(value or b"") > self.max_bytes
        if too_large and self.size_check_in_produce:
            raise FakeKafkaException(FakeError(10, "MSG_SIZE_TOO_LARGE"))
        # 0: the client takes the time of sending (CreateTime)
        when = (1, timestamp) if timestamp else (1, 1000)
        msg = FakeMessage(topic, max(partition, 0), -1, key, value, when, _headers=headers)
        self.queue.append((msg, on_delivery))

    def fire_error(self, err: FakeError) -> None:
        self.conf["error_cb"](err)

    def _serve(self) -> None:
        while self.queue:  # callbacks may produce again (flush waits for those too)
            queue, self.queue = self.queue, []
            for item in queue:
                self._deliver(*item)

    def _deliver(self, msg: FakeMessage, cb: Any) -> None:
        err = None
        if self.max_bytes is not None and len(msg.value() or b"") > self.max_bytes:
            err = FakeError(10, "MSG_SIZE_TOO_LARGE")
        elif self.fail_next:
            self.fail_next -= 1
            err = FakeError(self.fail_code, "DELIVERY_FAILED")
        else:
            msg._offset = len(self.delivered)
            self.delivered.append((msg.topic(), msg.key(), msg.value()))
            self.sent.append(msg)
        if cb is not None:
            cb(err, None if err else msg)

    def poll(self, timeout: float = 0) -> int:
        self.polls.append(timeout)
        if timeout > 0 and not self.stuck:
            self._serve()
        return 0

    def flush(self, timeout: float = -1) -> int:
        if self.stuck:
            return len(self.queue)
        self._serve()
        return 0


def _rule(rule_id: str = "a", t: str = "A") -> Rule:
    return Rule.model_validate(
        {
            "id": rule_id,
            "name": rule_id,
            "pattern": {
                "kind": "event",
                "where": {"kind": "cmp", "field": "t", "op": "==", "value": t},
            },
        }
    )


def _rule_json(rule_id: str = "a", t: str = "A") -> bytes:
    return _rule(rule_id, t).model_dump_json().encode()


def _ev(**event: Any) -> bytes:
    return json.dumps(event).encode()

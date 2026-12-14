"""Task 7 (Plan 3): Kafka adapters against fake confluent-kafka-shaped clients (no broker).

The fakes model what the adapters rely on: rebalance callbacks run inside ``Consumer.poll``,
``Consumer.seek`` is refused inside the assignment callback, ``Consumer.assign`` inside it
sets the start offsets, the committed offset is the next offset to read, a producer's
delivery reports are served by ``poll``/``flush``. They are **not** a substitute for a real
broker: see ``tests/integration/test_kafka_worker.py``.
"""

from __future__ import annotations

import json
import subprocess
import sys
from collections import deque
from dataclasses import dataclass, field
from typing import Any

import pytest

from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule
from patternstudio.runtime import (
    CommitFailedError,
    DedupSink,
    FatalSinkError,
    ManualClock,
    MemoryDeadLetter,
    MemorySnapshotStore,
    SourceError,
    TransientSinkError,
    Worker,
    WorkerConfig,
    match_to_dict,
)
from patternstudio.runtime.kafka import (
    CONSUMER_TOLERATED,
    KAFKA_ERROR_CODES,
    OFFSET_BEGINNING,
    OFFSET_STORED,
    KafkaRuleFeed,
    KafkaSink,
    KafkaSource,
    KafkaUnavailableError,
    _TopicPartition,
    parse_rule_document,
)

# ------------------------------------------------------------------------------ fakes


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


class FakeKafkaException(Exception):
    pass


@dataclass
class FakeCluster:
    """Partition logs (``(key, value, ts)`` per offset, ``None`` = compacted away) and the
    committed offsets of every group."""

    logs: dict[tuple[str, int], list[tuple[bytes | None, bytes | None, int] | None]] = field(
        default_factory=dict
    )
    committed: dict[str, dict[tuple[str, int], int]] = field(default_factory=dict)

    def produce(self, topic: str, partition: int, key: bytes | None, value: bytes | None) -> int:
        log = self.logs.setdefault((topic, partition), [])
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
                return FakeMessage(tp[0], tp[1], pos, key, value, (1, ts))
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
    adapter's error callback (``fire_error``)."""

    def __init__(self, conf: dict[str, Any]) -> None:
        self.conf = conf
        self.fail_code = -192
        self.max_bytes: int | None = None
        self.size_check_in_produce = False
        self.queue: list[tuple[str, bytes, bytes, Any]] = []
        self.delivered: list[tuple[str, bytes, bytes]] = []
        self.capacity = 1000
        self.fail_next = 0
        self.stuck = False
        self.full_forever = False
        self.polls: list[float] = []

    def produce(self, topic: str, key: bytes, value: bytes, on_delivery: Any) -> None:
        if self.full_forever or len(self.queue) >= self.capacity:
            raise BufferError("Local: Queue full")
        too_large = self.max_bytes is not None and len(value) > self.max_bytes
        if too_large and self.size_check_in_produce:
            raise FakeKafkaException(FakeError(10, "MSG_SIZE_TOO_LARGE"))
        self.queue.append((topic, key, value, on_delivery))

    def fire_error(self, err: FakeError) -> None:
        self.conf["error_cb"](err)

    def _serve(self) -> None:
        while self.queue:  # callbacks may produce again (flush waits for those too)
            queue, self.queue = self.queue, []
            for item in queue:
                self._deliver(*item)

    def _deliver(self, topic: str, key: bytes, value: bytes, cb: Any) -> None:
        if self.max_bytes is not None and len(value) > self.max_bytes:
            cb(FakeError(10, "MSG_SIZE_TOO_LARGE"), None)
        elif self.fail_next:
            self.fail_next -= 1
            cb(FakeError(self.fail_code, "DELIVERY_FAILED"), None)
        else:
            self.delivered.append((topic, key, value))
            cb(None, FakeMessage(topic, 0, len(self.delivered) - 1, key, value))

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


# ------------------------------------------------------------------------------ helpers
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


def _source(
    cluster: FakeCluster, group: str = "g", topics: tuple[str, ...] = ("t",), **kw: Any
) -> tuple[KafkaSource, FakeConsumer]:
    consumers: list[FakeConsumer] = []

    def factory(conf: dict[str, Any]) -> FakeConsumer:
        consumers.append(FakeConsumer(conf, cluster))
        return consumers[-1]

    src = KafkaSource("broker:9092", group, topics, consumer_factory=factory, **kw)
    return src, consumers[0]


def _feed(cluster: FakeCluster, **kw: Any) -> tuple[KafkaRuleFeed, FakeConsumer]:
    consumers: list[FakeConsumer] = []

    def factory(conf: dict[str, Any]) -> FakeConsumer:
        consumers.append(FakeConsumer(conf, cluster))
        return consumers[-1]

    feed = KafkaRuleFeed("broker:9092", "rules", consumer_factory=factory, **kw)
    return feed, consumers[0]


def _sink(**kw: Any) -> tuple[KafkaSink, FakeProducer]:
    producers: list[FakeProducer] = []

    def factory(conf: dict[str, Any]) -> FakeProducer:
        producers.append(FakeProducer(conf))
        return producers[-1]

    return KafkaSink("broker:9092", "alerts", producer_factory=factory, **kw), producers[0]


class _Recorder:
    def __init__(self, source: KafkaSource) -> None:
        self.source = source
        self.calls: list[tuple[str, set[tuple[str, int]], set[tuple[str, int]]]] = []
        source.on_rebalance(self.revoked, self.assigned)

    def revoked(self, tps: set[tuple[str, int]]) -> None:
        self.calls.append(("revoked", tps, self.source.assign()))

    def assigned(self, tps: set[tuple[str, int]]) -> None:
        self.calls.append(("assigned", tps, self.source.assign()))


def _match(**details: Any) -> Match:
    return Match(
        rule_id="r1",
        rule_name="Rule 1",
        severity="high",
        ts_ms=1234,
        partition_key=("s1", 2.0),
        events={"a": [{"t": "A", "s": "é"}]},
        details=details,
        event_ts={"a": [1000]},
        event_ids=("t:0:5",),
    )


# ------------------------------------------------------------------------------ import
def test_import_without_confluent_kafka_works() -> None:
    code = (
        "import sys\n"
        "sys.modules['confluent_kafka'] = None  # make the import fail like a missing extra\n"
        "import patternstudio.runtime, patternstudio.runtime.kafka as k\n"
        "try:\n"
        "    k.KafkaSink('localhost:9092')\n"
        "except k.KafkaUnavailableError as exc:\n"
        "    assert 'pip install patternstudio[kafka]' in str(exc), exc\n"
        "    print('ok')\n"
        "else:\n"
        "    raise SystemExit('constructor did not fail')\n"
    )
    out = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=False, timeout=60
    )
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == "ok"


def test_core_runtime_modules_do_not_import_kafka() -> None:
    code = (
        "import sys, patternstudio.runtime, patternstudio.runtime.worker\n"
        "bad = [m for m in sys.modules if m.startswith(('confluent_kafka', 'fastapi', "
        "'requests')) or m == 'patternstudio.runtime.kafka']\n"
        "print(bad)\n"
    )
    out = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=False, timeout=60
    )
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == "[]"


def test_missing_extra_raises_kafka_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "confluent_kafka", None)
    for build in (
        lambda: KafkaSource("b", "g", ["t"]),
        lambda: KafkaRuleFeed("b"),
        lambda: KafkaSink("b"),
    ):
        with pytest.raises(KafkaUnavailableError, match=r"patternstudio\[kafka\]"):
            build()


# ------------------------------------------------------------------------------ source
def test_source_config_is_manual_commit_and_eager() -> None:
    _src, consumer = _source(FakeCluster())
    assert consumer.conf["enable.auto.commit"] is False
    assert consumer.conf["enable.auto.offset.store"] is False
    assert consumer.conf["partition.assignment.strategy"] == "range"
    assert consumer.conf["group.id"] == "g"
    assert consumer.subscribed == ["t"]
    with pytest.raises(ValueError, match="enable.auto.commit"):
        _source(FakeCluster(), config={"enable.auto.commit": True})
    with pytest.raises(ValueError, match="eager"):
        _source(FakeCluster(), config={"partition.assignment.strategy": "cooperative-sticky"})


def test_manual_commit_only_via_commit() -> None:
    cluster = FakeCluster()
    for i in range(3):
        cluster.produce("t", 0, None, _ev(n=i))
    src, consumer = _source(cluster)
    consumer.rebalance("assign", [("t", 0)])
    recs = src.poll(10)
    assert [r.offset for r in recs] == [0, 1, 2]
    assert consumer.commits == []  # polling never commits
    assert cluster.committed.get("g", {}) == {}
    src.commit({("t", 0): 2})  # the NEXT offset to read, as given
    assert consumer.commits == [[("t", 0, 2)]]
    assert src.committed("t", 0) == 2
    assert src.committed("t", 1) is None  # -1001: nothing committed
    with pytest.raises(CommitFailedError):
        src.commit({("t", 1): 0})  # not owned
    with pytest.raises(ValueError):
        src.commit({("t", 0): -1})


def test_commit_errors_become_commit_failed() -> None:
    src, consumer = _source(FakeCluster({("t", 0): []}))
    consumer.rebalance("assign", [("t", 0)])
    src.poll()

    def _boom(offsets: Any, asynchronous: bool = True) -> Any:
        raise FakeKafkaException("REBALANCE_IN_PROGRESS")

    consumer.commit = _boom  # type: ignore[method-assign]
    with pytest.raises(CommitFailedError, match="REBALANCE_IN_PROGRESS"):
        src.commit({("t", 0): 1})

    def _partial(offsets: list[Any], asynchronous: bool = True) -> list[Any]:
        return [_TopicPartition(p.topic, p.partition, p.offset, error="ILLEGAL_GENERATION") for p in offsets]  # fmt: skip

    consumer.commit = _partial  # type: ignore[method-assign]
    with pytest.raises(CommitFailedError, match="ILLEGAL_GENERATION"):
        src.commit({("t", 0): 1})


def test_rebalance_callbacks_translate_partitions() -> None:
    cluster = FakeCluster({("t", 0): [], ("t", 1): [], ("t", 2): []})
    src, consumer = _source(cluster)
    rec = _Recorder(src)
    consumer.rebalance("assign", [("t", 0), ("t", 1)])
    src.poll()
    assert rec.calls == [("assigned", {("t", 0), ("t", 1)}, {("t", 0), ("t", 1)})]
    assert src.assign() == {("t", 0), ("t", 1)}
    consumer.rebalance("revoke", [("t", 0), ("t", 1)])
    consumer.rebalance("assign", [("t", 1), ("t", 2)])
    src.poll()
    src.poll()
    # revoked partitions are still listed DURING the revoke callback, gone right after
    assert rec.calls[1] == ("revoked", {("t", 0), ("t", 1)}, {("t", 0), ("t", 1)})
    assert rec.calls[2] == ("assigned", {("t", 1), ("t", 2)}, {("t", 1), ("t", 2)})
    consumer.rebalance("lost", [("t", 2)])
    src.poll()
    # lost partitions are gone BEFORE the callback: the worker cannot commit them
    assert rec.calls[3] == ("revoked", {("t", 2)}, {("t", 1)})
    assert src.lost_partitions == 1
    with pytest.raises(CommitFailedError):
        src.commit({("t", 2): 0})


def test_seek_inside_assign_callback_installs_start_offsets() -> None:
    cluster = FakeCluster()
    for i in range(6):
        cluster.produce("t", 0, None, _ev(n=i))
        cluster.produce("t", 1, None, _ev(n=i))
    cluster.committed["g"] = {("t", 1): 4}
    src, consumer = _source(cluster)
    src.on_rebalance(lambda tps: None, lambda tps: src.seek("t", 0, 3))
    consumer.rebalance("assign", [("t", 0), ("t", 1)])
    recs = src.poll(100)
    assert consumer.seeks == []  # Consumer.seek is never called inside the callback
    assert consumer.assign_calls == [[("t", 0, 3), ("t", 1, OFFSET_STORED)]]
    assert sorted((r.partition, r.offset) for r in recs) == [(0, 3), (0, 4), (0, 5), (1, 4), (1, 5)]
    assert consumer.resumed == [[("t", 0), ("t", 1)]]  # a stale pause never survives


def test_assignment_without_seek_is_installed_at_committed_offsets_and_resumed() -> None:
    cluster = FakeCluster()
    for i in range(3):
        cluster.produce("t", 0, None, _ev(n=i))
    cluster.committed["g"] = {("t", 0): 1}
    src, consumer = _source(cluster)
    consumer.rebalance("assign", [("t", 0)])
    assert [r.offset for r in src.poll(10)] == [1, 2]
    assert consumer.assign_calls == [[("t", 0, OFFSET_STORED)]]
    assert consumer.resumed == [[("t", 0)]]


def test_seek_outside_callback_uses_consumer_seek_and_defers_on_failure() -> None:
    cluster = FakeCluster()
    for i in range(5):
        cluster.produce("t", 0, None, _ev(n=i))
    src, consumer = _source(cluster)
    consumer.rebalance("assign", [("t", 0)])
    assert len(src.poll(100)) == 5
    src.seek("t", 0, 1)
    assert consumer.seeks == [("t", 0, 1)]
    assert [r.offset for r in src.poll(100)] == [1, 2, 3, 4]
    consumer.fail_seek = 1
    src.seek("t", 0, 2)  # fails now, applied at the next poll
    assert consumer.seeks == [("t", 0, 1)]
    assert [r.offset for r in src.poll(100)] == [2, 3, 4]
    assert consumer.seeks == [("t", 0, 1), ("t", 0, 2)]
    with pytest.raises(ValueError):
        src.seek("t", 9, 0)  # not owned
    with pytest.raises(ValueError):
        src.seek("t", 0, -1)


def test_poll_values_timestamps_and_tombstones() -> None:
    cluster = FakeCluster()
    cluster.produce("t", 0, b"k", _ev(n=1))
    cluster.produce("t", 0, b"k", None)  # tombstone
    src, consumer = _source(cluster)
    consumer.rebalance("assign", [("t", 0)])
    recs = src.poll(10)
    assert [(r.key, r.value, r.ts_ms) for r in recs] == [
        (b"k", _ev(n=1), 1000),
        (b"k", b"", 1001),
    ]


TOLERATED_NAMES = (
    "_TRANSPORT",
    "_RESOLVE",
    "_ALL_BROKERS_DOWN",
    "_TIMED_OUT",
    "_MAX_POLL_EXCEEDED",
    "UNKNOWN_TOPIC_OR_PART",
    "LEADER_NOT_AVAILABLE",
    "NOT_LEADER_FOR_PARTITION",
    "REQUEST_TIMED_OUT",
    "NETWORK_EXCEPTION",
)


def test_error_code_table_matches_confluent_kafka_when_installed() -> None:
    try:
        import confluent_kafka
    except ImportError:
        pytest.skip("confluent_kafka not installed")
    for name, code in KAFKA_ERROR_CODES.items():
        assert getattr(confluent_kafka.KafkaError, name) == code, name


@pytest.mark.parametrize("name", TOLERATED_NAMES)
def test_each_tolerated_consumer_error_is_counted_not_raised(name: str) -> None:
    code = KAFKA_ERROR_CODES[name]
    assert code in CONSUMER_TOLERATED
    cluster = FakeCluster({("t", 0): []})
    src, consumer = _source(cluster)
    consumer.rebalance("assign", [("t", 0)])
    for _ in range(3):  # confluent sets retriable()/fatal() false on consumer errors
        consumer.errors.append(FakeMessage("t", 0, 0, _error=FakeError(code, name)))
    assert src.poll(10) == []
    assert src.error_counts == {code: 3}
    assert src.transient_errors == 3
    assert src.metrics()["consumer_errors"] == 3


def test_poll_errors_eof_ignored_fatal_and_unknown_codes_raise() -> None:
    cluster = FakeCluster({("t", 0): []})
    src, consumer = _source(cluster)
    consumer.rebalance("assign", [("t", 0)])
    consumer.errors.append(FakeMessage("t", 0, 0, _error=FakeError(-191, "_PARTITION_EOF")))
    assert src.poll(10) == []
    assert src.transient_errors == 0
    for err in (
        FakeError(29, "TOPIC_AUTHORIZATION_FAILED"),
        FakeError(999, "SOMETHING_NEW", _retriable=True),  # retriable() is not trusted
        FakeError(-195, "_TRANSPORT", _fatal=True),  # fatal() wins over the table
        FakeError(-150, "_FATAL"),
    ):
        consumer.errors.append(FakeMessage("t", 0, 0, _error=err))
        with pytest.raises(SourceError, match=err.name()):
            src.poll(10)


def test_records_of_partitions_revoked_inside_the_poll_are_dropped() -> None:
    cluster = FakeCluster()
    for i in range(3):
        cluster.produce("t", 0, None, _ev(n=i))
    src, consumer = _source(cluster)
    consumer.rebalance("assign", [("t", 0)])
    src.poll(1)
    real_poll = consumer.poll
    calls = 0

    def _poll(timeout: float | None = None) -> FakeMessage | None:
        nonlocal calls
        calls += 1
        if calls == 2:
            consumer.rebalance("revoke", [("t", 0)])
        return real_poll(timeout)

    consumer.poll = _poll  # type: ignore[method-assign]
    assert src.poll(10) == []  # offset 1 was fetched before the revoke inside this poll


def test_end_offset_queries_broker_and_unknown_is_none() -> None:
    cluster = FakeCluster()
    for i in range(4):
        cluster.produce("t", 0, None, _ev(n=i))
    src, consumer = _source(cluster)
    assert src.end_offset("t", 0) == 4
    assert src.end_offset("t", 5) is None  # -1001
    assert consumer.watermark_calls == [False, False]
    assert src.cached_end_offset("t", 0) == 4
    assert consumer.watermark_calls == [False, False, True]

    def _boom(*a: Any, **k: Any) -> Any:
        raise FakeKafkaException("timeout")

    consumer.get_watermark_offsets = _boom  # type: ignore[method-assign]
    assert src.end_offset("t", 0) is None


def test_pause_and_resume() -> None:
    cluster = FakeCluster()
    for i in range(3):
        cluster.produce("t", 0, None, _ev(n=i))
        cluster.produce("t", 1, None, _ev(n=i))
    src, consumer = _source(cluster)
    consumer.rebalance("assign", [("t", 0), ("t", 1)])
    src.poll(1)
    src.pause("t", 0)
    assert src.paused() == {("t", 0)}
    assert {r.partition for r in src.poll(100)} == {1}
    src.resume("t", 0)
    assert {r.partition for r in src.poll(100)} == {0}
    src.resume("t", 0)  # not paused: no-op
    src.resume("x", 3)  # not owned: no-op
    with pytest.raises(ValueError):
        src.pause("x", 3)
    src.pause("t", 1)
    consumer.rebalance("revoke", [("t", 0), ("t", 1)])
    consumer.rebalance("assign", [("t", 1)])
    src.poll()
    src.poll()
    assert src.paused() == set()  # a new assignment starts unpaused


def test_close_is_idempotent() -> None:
    src, consumer = _source(FakeCluster())
    src.close()
    src.close()
    assert consumer.closed


# ------------------------------------------------------------------------------ worker over the fakes
def _kafka_worker(src: KafkaSource, feed: Any, sink: Any, store: Any, **cfg: Any) -> Worker:
    cfg.setdefault("watermark", None)
    return Worker(
        src,
        feed,
        sink,
        store,
        ManualClock(0),
        WorkerConfig(topics={"t": "default"}, **cfg),
        dead_letter=MemoryDeadLetter(),
    )


class _ListSink:
    def __init__(self) -> None:
        self.matches: list[Match] = []

    def emit(self, match: Match) -> None:
        self.matches.append(match)


def test_worker_over_kafka_fakes_restores_seeks_commits_and_hands_over() -> None:
    cluster = FakeCluster()
    feed_cluster = FakeCluster()
    feed_cluster.produce("rules", 0, b"a", _rule_json("a"))
    for i in range(6):
        cluster.produce("t", 0, b"k", _ev(t="A", n=i))
    cluster.produce("t", 0, b"k", None)  # tombstone in the event topic: dead-lettered
    store = MemorySnapshotStore()
    src1, c1 = _source(cluster)
    sink1 = _ListSink()
    feed1, _ = _feed(feed_cluster)
    w1 = _kafka_worker(src1, feed1, sink1, store, snapshot_every_events=3, poll_max=3)
    c1.rebalance("assign", [("t", 0)])
    for _ in range(5):
        w1.step()
    assert len(sink1.matches) == 6
    assert w1.metrics["dead_lettered"] == 1
    assert cluster.committed["g"] == {("t", 0): 6}  # checkpoints at 3 and 6
    # w1 is revoked: it checkpoints (still owner during the callback) and commits 7
    c1.rebalance("revoke", [("t", 0)])
    w1.step()
    assert cluster.committed["g"] == {("t", 0): 7}
    assert src1.assign() == set()
    for i in range(6, 9):
        cluster.produce("t", 0, b"k", _ev(t="A", n=i))
    src2, c2 = _source(cluster)
    sink2 = _ListSink()
    feed2, _ = _feed(feed_cluster)
    w2 = _kafka_worker(src2, feed2, sink2, store)
    c2.rebalance("assign", [("t", 0)])
    for _ in range(5):
        w2.step()
    # the snapshot (next_offset 7) was installed through assign() inside the callback
    assert c2.assign_calls == [[("t", 0, 7)]]
    assert [m.event_ids for m in sink2.matches] == [("t:0:7",), ("t:0:8",), ("t:0:9",)]
    assert w2.metrics["seek_gaps"] == 0


def test_worker_lost_partition_is_never_committed() -> None:
    cluster = FakeCluster()
    feed_cluster = FakeCluster()
    feed_cluster.produce("rules", 0, b"a", _rule_json("a"))
    for i in range(4):
        cluster.produce("t", 0, b"k", _ev(t="A", n=i))
    store = MemorySnapshotStore()
    src, consumer = _source(cluster)
    feed, _ = _feed(feed_cluster)
    worker = _kafka_worker(src, feed, _ListSink(), store, snapshot_every_events=1000)
    consumer.rebalance("assign", [("t", 0)])
    for _ in range(3):
        worker.step()
    consumer.rebalance("lost", [("t", 0)])
    worker.step()
    assert consumer.commits == []
    assert store.load("t", 0) is None
    assert worker.metrics["checkpoint_skipped"] == 1
    assert worker.partition_runtimes == {}


def test_worker_pauses_kafka_partition_while_backing_off() -> None:
    class _DownSink:
        def __init__(self) -> None:
            self.down = True
            self.matches: list[Match] = []

        def emit(self, match: Match) -> None:
            if self.down:
                raise TransientSinkError("down")
            self.matches.append(match)

    cluster = FakeCluster()
    feed_cluster = FakeCluster()
    feed_cluster.produce("rules", 0, b"a", _rule_json("a"))
    cluster.produce("t", 0, b"k", _ev(t="A"))
    src, consumer = _source(cluster)
    feed, _ = _feed(feed_cluster)
    sink = _DownSink()
    worker = _kafka_worker(src, feed, sink, MemorySnapshotStore())
    consumer.rebalance("assign", [("t", 0)])
    for _ in range(4):
        worker.step()
    assert worker.backing_off()
    assert consumer.paused == {("t", 0)}
    sink.down = False
    assert isinstance(worker.clock, ManualClock)
    worker.clock.advance(60_000)
    for _ in range(3):
        worker.step()
    assert consumer.paused == set()
    assert len(sink.matches) == 1
    assert worker.metrics["records_quarantined"] == 0  # a sink outage is never poison


def test_worker_detects_a_seek_the_consumer_did_not_apply() -> None:
    """The restore seek is installed via assign(); if the client still starts at the
    committed offset, the first record reveals it and the worker seeks again."""
    cluster = FakeCluster()
    feed_cluster = FakeCluster()
    feed_cluster.produce("rules", 0, b"a", _rule_json("a"))
    for i in range(6):
        cluster.produce("t", 0, b"k", _ev(t="A", n=i))
    cluster.committed["g"] = {("t", 0): 4}
    store = MemorySnapshotStore()
    store.save("t", 0, _snapshot_at(2))
    src, consumer = _source(cluster)
    real_assign = consumer.assign

    def _ignoring_assign(partitions: list[Any]) -> None:  # drops the start offsets
        real_assign([_TopicPartition(p.topic, p.partition, OFFSET_STORED) for p in partitions])

    consumer.assign = _ignoring_assign  # type: ignore[method-assign]
    feed, _ = _feed(feed_cluster)
    sink = _ListSink()
    worker = _kafka_worker(src, feed, sink, store)
    consumer.rebalance("assign", [("t", 0)])
    for _ in range(5):
        worker.step()
    assert worker.metrics["seek_gaps"] == 1
    assert consumer.seeks == [("t", 0, 2)]
    assert sorted(m.event_ids[0] for m in sink.matches) == [f"t:0:{i}" for i in range(2, 6)]


def test_deferred_seek_drops_records_of_the_partition_until_applied() -> None:
    cluster = FakeCluster()
    for i in range(3):
        cluster.produce("t", 0, None, _ev(n=i))
    src, consumer = _source(cluster)
    consumer.rebalance("assign", [("t", 0)])
    assert len(src.poll(100)) == 3
    for i in range(3, 6):
        cluster.produce("t", 0, None, _ev(n=i))
    consumer.fail_seek = 3  # the seek and its first two retries fail
    src.seek("t", 0, 1)
    assert src.seek_pending("t", 0)
    assert src.metrics()["pending_seeks"] == 1
    assert src.poll(100) == []  # offsets 3..5 fetched at the old position: dropped
    assert src.seek_pending("t", 0)
    assert src.poll(100) == []
    assert [r.offset for r in src.poll(100)] == [1, 2, 3, 4, 5]  # applied: nothing lost
    assert not src.seek_pending("t", 0)
    assert not src.seek_pending("t", 9)


@pytest.mark.parametrize("fail_seeks", [1, 2, 4, 8])
def test_worker_never_accepts_a_gap_while_a_seek_is_deferred(fail_seeks: int) -> None:
    """Final review I1: a sink failure resets the partition, its seek keeps failing; the
    records fetched meanwhile must never be taken as a real hole."""
    cluster = FakeCluster()
    for i in range(12):
        cluster.produce("t", 0, None, _ev(t="A", n=i, timestamp=1000 + i))
    src, consumer = _source(cluster)

    class _FlakySink(_ListSink):
        failed = False

        def emit(self, match: Match) -> None:
            if not self.failed and next(iter(match.events.values()))[0]["n"] == 5:
                self.failed = True
                consumer.fail_seek = fail_seeks
                raise ConnectionError("sink down once")
            super().emit(match)

    feed_cluster = FakeCluster()
    feed_cluster.produce("rules", 0, b"r", _rule_json("r"))
    feed, _ = _feed(feed_cluster)
    sink = _FlakySink()
    worker = _kafka_worker(
        src, feed, sink, MemorySnapshotStore(), snapshot_every_events=3, poll_max=2
    )
    consumer.rebalance("assign", [("t", 0)])
    for _ in range(80):
        worker.step()
    worker.stop()
    seen = {next(iter(m.events.values()))[0]["n"] for m in sink.matches}
    assert seen == set(range(12))
    assert worker.metrics["seek_gaps_accepted"] == 0
    assert worker.metrics["partition_resets"] == 1
    assert cluster.committed["g"] == {("t", 0): 12}


def _snapshot_at(next_offset: int) -> dict[str, Any]:
    from patternstudio.runtime import PartitionRuntime

    rt = PartitionRuntime("t", 0, {"a": _rule("a")}, None, versions={"a": 0}, next_offset=next_offset)  # fmt: skip
    return rt.snapshot()


# ------------------------------------------------------------------------------ rule feed
def test_rule_feed_reads_from_beginning_with_ephemeral_group_and_never_commits() -> None:
    cluster = FakeCluster()
    cluster.produce("rules", 0, b"a", _rule_json("a"))
    cluster.produce("rules", 0, b"b", _rule_json("b", "B"))
    feed, consumer = _feed(cluster)
    assert consumer.conf["enable.auto.commit"] is False
    assert consumer.conf["group.id"].startswith("patternstudio-rules-")
    _other, other_consumer = _feed(cluster)
    assert other_consumer.conf["group.id"] != consumer.conf["group.id"]
    assert not feed.caught_up()
    updates = feed.poll()
    assert [(u.rule_id, u.version) for u in updates] == [("a", 0), ("b", 1)]
    assert consumer.assign_calls == [[("rules", 0, OFFSET_BEGINNING)]]
    assert consumer.subscribed == []  # no group membership: no rebalance, no poll interval
    assert consumer.commits == []
    assert feed.caught_up()


def test_tombstone_empty_value_deletes_rule() -> None:
    cluster = FakeCluster()
    cluster.produce("rules", 0, b"a", _rule_json("a"))
    cluster.produce("rules", 0, b"a", None)
    cluster.produce("rules", 0, b"b", b"")
    feed, _ = _feed(cluster)
    updates = feed.poll()
    assert [(u.rule_id, u.rule is None, u.version) for u in updates] == [
        ("a", False, 0),
        ("a", True, 1),
        ("b", True, 2),
    ]


def test_v1_rule_payload_compiled() -> None:
    v1 = {
        "id": "v1rule",
        "name": "Hot",
        "severity": "critical",
        "window_type": "simple",
        "logic": {"field": "temperature", "operator": ">", "value": 30},
    }
    cluster = FakeCluster()
    cluster.produce("rules", 0, b"v1rule", json.dumps(v1).encode())
    feed, _ = _feed(cluster, v1_key_field="device")
    (update,) = feed.poll()
    assert update.rule is not None
    assert update.rule.id == "v1rule"
    assert update.rule.partition_by == ["device"]
    assert update.rule.ir_version == 2
    assert parse_rule_document({**v1, "ir_version": 1}).id == "v1rule"
    with pytest.raises(ValueError, match="ir_version"):
        parse_rule_document({**v1, "ir_version": 3})


def test_v2_rule_with_explicit_ir_version() -> None:
    doc = json.loads(_rule_json("x"))
    assert doc["ir_version"] == 2
    assert parse_rule_document(doc) == _rule("x")
    del doc["ir_version"]
    assert parse_rule_document(doc) == _rule("x")


def test_invalid_rule_messages_are_skipped_and_counted() -> None:
    cluster = FakeCluster()
    cluster.produce("rules", 0, None, _rule_json("a"))  # no key
    cluster.produce("rules", 0, b"\xff", _rule_json("a"))  # bad key
    cluster.produce("rules", 0, b"a", b"{not json")
    cluster.produce("rules", 0, b"a", b"[1]")
    cluster.produce("rules", 0, b"a", b'{"ir_version": 2, "id": "a", "v": NaN}')
    cluster.produce("rules", 0, b"a", b'{"ir_version": 2, "id": "a"}')  # invalid rule
    cluster.produce("rules", 0, b"other", _rule_json("a"))  # key != rule id
    cluster.produce("rules", 0, b"a", _rule_json("a"))
    feed, _ = _feed(cluster)
    updates = feed.poll()
    assert [(u.rule_id, u.version) for u in updates] == [("a", 7)]
    assert feed.invalid == 7
    assert feed.caught_up()


def test_rule_feed_caught_up_tracks_start_high_watermark_and_latches() -> None:
    cluster = FakeCluster()
    for i in range(5):
        cluster.produce("rules", 0, f"r{i}".encode(), _rule_json(f"r{i}"))
    feed, _ = _feed(cluster, max_messages=2)
    assert len(feed.poll()) == 2
    assert not feed.caught_up()
    assert len(feed.poll()) == 2
    assert not feed.caught_up()
    assert len(feed.poll()) == 1
    assert feed.caught_up()
    cluster.produce("rules", 0, b"late", _rule_json("late"))
    assert feed.caught_up()  # latched: later updates are just returned by later polls
    assert [u.rule_id for u in feed.poll()] == ["late"]


def test_rule_feed_caught_up_via_eof_when_the_tail_is_compacted() -> None:
    cluster = FakeCluster()
    cluster.produce("rules", 0, b"a", _rule_json("a"))
    cluster.produce("rules", 0, b"x", _rule_json("x"))
    cluster.logs[("rules", 0)][1] = None  # tail offset compacted / a control record
    feed, _ = _feed(cluster)
    assert [u.rule_id for u in feed.poll()] == ["a"]
    assert feed.caught_up()


def test_rule_feed_empty_topic_is_caught_up_and_authoritative() -> None:
    cluster = FakeCluster({("rules", 0): []})
    feed, _ = _feed(cluster)
    assert feed.poll() == []
    assert feed.caught_up()
    assert feed.authoritative()
    assert not feed.topic_missing


def test_rule_feed_missing_topic_is_never_caught_up_then_raises() -> None:
    now = [0.0]
    missing, consumer = _feed(FakeCluster(), monotonic=lambda: now[0], retry_s=5.0)
    assert missing.poll() == []
    assert not missing.caught_up()  # never an empty rule set on a missing topic
    assert missing.topic_missing
    assert not missing.authoritative()
    assert missing.metrics()["topic_missing"] == 1
    consumer.cluster.produce("rules", 0, b"a", _rule_json("a"))
    now[0] = 6.0
    assert [u.rule_id for u in missing.poll()] == ["a"]  # topic created in time: assigned
    assert missing.caught_up()
    assert missing.authoritative()
    assert not missing.topic_missing
    late, _ = _feed(FakeCluster(), monotonic=lambda: now[0], retry_s=5.0, fail_after_s=60.0)
    now[0] = 100.0
    late.poll()
    for t in (130.0, 159.0):
        now[0] = t
        assert late.poll() == []
    now[0] = 165.0  # next retry after 60 s of failures
    with pytest.raises(SourceError, match="does not exist"):
        late.poll()


def test_worker_never_processes_events_while_the_rules_topic_is_missing() -> None:
    cluster = FakeCluster()
    for i in range(3):
        cluster.produce("t", 0, b"k", _ev(t="A", n=i))
    store = MemorySnapshotStore()
    store.save("t", 0, _snapshot_at(0))  # restored rule "a" must survive
    src, consumer = _source(cluster)
    feed, _ = _feed(FakeCluster(), retry_s=0.0)
    sink = _ListSink()
    worker = _kafka_worker(src, feed, sink, store)
    consumer.rebalance("assign", [("t", 0)])
    for _ in range(5):
        worker.step()
    assert sink.matches == []
    assert worker.metrics["records"] == 0
    assert worker.metrics["rules_reconciled"] == 0
    rt = worker.partition_runtimes.get(("t", 0))
    assert rt is None or [r["id"] for r in rt.engine.snapshot()["rules"]] == ["a"]


@pytest.mark.parametrize(
    "error",
    [FakeError(29, "TOPIC_AUTHORIZATION_FAILED"), FakeError(5, "LEADER_NOT_AVAILABLE"), None],
)
def test_rule_feed_other_metadata_failures_retry_then_raise(error: FakeError | None) -> None:
    cluster = FakeCluster()
    cluster.produce("rules", 0, b"a", _rule_json("a"))
    now = [0.0]
    feed, consumer = _feed(cluster, monotonic=lambda: now[0], retry_s=5.0, fail_after_s=60.0)
    if error is not None:
        consumer.metadata_error = error
    else:

        def _timeout(topic: str | None = None, timeout: float = -1) -> Any:
            raise FakeKafkaException(FakeError(-185, "_TIMED_OUT"))

        consumer.list_topics = _timeout  # type: ignore[method-assign]
    for t in (0.0, 5.0, 30.0, 55.0):
        now[0] = t
        assert feed.poll() == []
        assert not feed.caught_up()  # never latched with no rules
        assert not feed.topic_missing
    now[0] = 61.0
    with pytest.raises(SourceError, match="unavailable"):
        feed.poll()
    assert feed.errors == 5


def test_rule_feed_failure_clock_resets_after_a_success() -> None:
    cluster = FakeCluster()
    cluster.produce("rules", 0, b"a", _rule_json("a"))
    now = [0.0]
    feed, consumer = _feed(cluster, monotonic=lambda: now[0], retry_s=5.0, fail_after_s=10.0)
    consumer.metadata_error = FakeError(5, "LEADER_NOT_AVAILABLE")
    assert feed.poll() == []
    consumer.metadata_error = None
    now[0] = 9.0
    assert [u.rule_id for u in feed.poll()] == ["a"]
    assert feed.caught_up()


def test_rule_feed_errors_never_raise() -> None:
    cluster = FakeCluster()
    cluster.produce("rules", 0, b"a", _rule_json("a"))
    feed, consumer = _feed(cluster)
    consumer.errors.append(FakeMessage("rules", 0, 0, _error=FakeError(-195, "_TRANSPORT")))
    assert [u.rule_id for u in feed.poll()] == ["a"]
    assert feed.errors == 1

    def _boom(timeout: float | None = None) -> Any:
        raise FakeKafkaException("closed")

    consumer.poll = _boom  # type: ignore[method-assign]
    assert feed.poll() == []
    assert feed.errors == 2


def test_rule_feed_with_several_partitions_versions_are_per_partition_offsets() -> None:
    cluster = FakeCluster()
    cluster.produce("rules", 0, b"a", _rule_json("a"))
    cluster.produce("rules", 1, b"b", _rule_json("b"))
    cluster.produce("rules", 1, b"b", None)
    feed, _ = _feed(cluster)
    updates = feed.poll()
    assert sorted((u.rule_id, u.version, u.rule is None) for u in updates) == [
        ("a", 0, False),
        ("b", 0, False),
        ("b", 1, True),
    ]
    assert feed.caught_up()


# ------------------------------------------------------------------------------ sink
def test_match_to_dict_schema() -> None:
    m = _match(avg=float("nan"), hi=float("inf"), tags={"b", "a"}, pair=(1, 2), obj=object)
    doc = match_to_dict(m)
    assert set(doc) == {
        "match_id",
        "rule_id",
        "rule_name",
        "severity",
        "ts_ms",
        "partition_key",
        "events",
        "event_ts",
        "event_ids",
        "details",
    }
    assert doc["match_id"] == m.match_id
    assert doc["rule_id"] == "r1"
    assert doc["partition_key"] == ["s1", 2.0]
    assert doc["events"] == {"a": [{"t": "A", "s": "é"}]}
    assert doc["event_ts"] == {"a": [1000]}
    assert doc["event_ids"] == ["t:0:5"]
    assert doc["ts_ms"] == 1234
    assert doc["details"]["avg"] == "NaN"
    assert doc["details"]["hi"] == "Infinity"
    assert doc["details"]["tags"] == ["a", "b"]
    assert doc["details"]["pair"] == [1, 2]
    assert doc["details"]["obj"] == repr(object)
    json.dumps(doc, allow_nan=False)  # always strict JSON


def test_sink_produces_json_keyed_by_match_id() -> None:
    sink, producer = _sink()
    assert producer.conf["acks"] == "all"
    assert producer.conf["enable.idempotence"] is True
    m = _match(n=1)
    sink.emit(m)
    assert producer.polls == [0]
    sink.flush()
    ((topic, key, value),) = producer.delivered
    assert topic == "alerts"
    assert key == m.match_id.encode()
    assert value.isascii()  # ensure_ascii
    assert b"\\u00e9" in value
    assert json.loads(value) == match_to_dict(m)


def test_sink_buffer_error_retries_then_raises_transient() -> None:
    sink, producer = _sink(buffer_retries=2, buffer_wait_s=0.01)
    producer.capacity = 1
    sink.emit(_match(n=1))
    sink.emit(_match(n=2))  # queue full: poll(0.01) serves reports, then retried
    assert len(producer.delivered) == 1
    producer.full_forever = True
    with pytest.raises(TransientSinkError, match="queue"):
        sink.emit(_match(n=3))


def test_sink_flush_raises_on_remaining_and_on_failed_delivery() -> None:
    sink, producer = _sink()
    producer.stuck = True
    sink.emit(_match(n=1))
    with pytest.raises(TransientSinkError, match="not delivered"):
        sink.flush()
    producer.stuck = False
    producer.fail_next = 1
    sink.emit(_match(n=2))
    with pytest.raises(TransientSinkError, match="failed delivery"):
        sink.flush()  # n=1 failed; n=2 delivered
    with pytest.raises(TransientSinkError):
        sink.flush()  # still failing until the worker acknowledges the replay
    sink.on_flush_failed()
    sink.flush()
    assert sink.delivery_failures == 0


def test_dedup_sink_over_kafka_sink_replays_after_a_failed_delivery() -> None:
    kafka, producer = _sink()
    sink = DedupSink(kafka)
    producer.fail_next = 1
    m = _match(n=1)
    sink.emit(m)
    with pytest.raises(TransientSinkError):
        sink.flush()
    sink.on_flush_failed()  # what the worker does after a failed flush
    sink.emit(m)  # the replay is forwarded again (not suppressed)
    sink.flush()
    assert [k for _, k, _ in producer.delivered] == [m.match_id.encode()]


def test_sink_produce_error_is_transient() -> None:
    sink, producer = _sink()

    def _boom(*a: Any, **k: Any) -> None:
        raise FakeKafkaException("MSG_SIZE_TOO_LARGE")

    producer.produce = _boom  # type: ignore[method-assign]
    with pytest.raises(TransientSinkError, match="MSG_SIZE_TOO_LARGE"):
        sink.emit(_match())


# ------------------------------------------------------------------------------ sink: fatal / permanent / size
def test_sink_registers_error_cb_and_fatal_error_blocks_emit_and_flush() -> None:
    sink, producer = _sink()
    assert callable(producer.conf["error_cb"])
    producer.fire_error(FakeError(-195, "_TRANSPORT"))  # informational: nothing changes
    sink.emit(_match(n=1))
    sink.flush()
    producer.fire_error(FakeError(-150, "_FATAL", _fatal=True))
    with pytest.raises(FatalSinkError, match="_FATAL"):
        sink.emit(_match(n=2))
    with pytest.raises(FatalSinkError):
        sink.flush()
    sink.on_flush_failed()  # a fatal error is not cleared by a replay
    with pytest.raises(FatalSinkError):
        sink.flush()
    assert sink.metrics()["fatal"] == 1


def test_sink_fatal_delivery_report_is_fatal() -> None:
    sink, producer = _sink()
    producer.fail_next = 1
    producer.fail_code = -150  # _FATAL
    sink.emit(_match(n=1))
    with pytest.raises(FatalSinkError):
        sink.flush()


def test_sink_message_too_large_on_delivery_is_replaced_by_truncated_alert() -> None:
    sink, producer = _sink()
    big = _match(blob="x" * 5000)
    producer.max_bytes = 2000
    sink.emit(big)
    sink.flush()  # the truncated alert produced inside the delivery callback is flushed too
    ((_, key, value),) = producer.delivered
    assert key == big.match_id.encode()
    doc = json.loads(value)
    assert doc["truncated"] is True
    assert doc["match_id"] == big.match_id
    assert doc["event_ids"] == ["t:0:5"]
    assert "events" not in doc and "details" not in doc
    assert sink.metrics()["truncated"] == 1
    assert sink.delivery_failures == 0


def test_sink_message_too_large_raised_by_produce_is_replaced_once() -> None:
    sink, producer = _sink()
    producer.max_bytes = 2000
    producer.size_check_in_produce = True
    big = _match(blob="x" * 5000)
    sink.emit(big)
    sink.flush()
    assert json.loads(producer.delivered[0][2])["truncated"] is True
    producer.max_bytes = 10  # even the truncated alert is too large: an ordinary failure
    with pytest.raises(TransientSinkError, match="produce failed"):
        sink.emit(big)


def test_sink_truncated_alert_failing_too_is_a_delivery_failure() -> None:
    sink, producer = _sink()
    producer.max_bytes = 10
    sink.emit(_match(n=1))
    with pytest.raises(TransientSinkError, match="failed delivery"):
        sink.flush()
    assert sink.metrics()["truncated"] == 1


@pytest.mark.parametrize("code", [3, -188, 29, 31])
def test_sink_unknown_topic_or_authorization_counts_permanent_errors(
    code: int, caplog: pytest.LogCaptureFixture
) -> None:
    sink, producer = _sink()
    producer.fail_next = 2
    producer.fail_code = code
    sink.emit(_match(n=1))
    sink.emit(_match(n=2))
    with pytest.raises(TransientSinkError):
        sink.flush()
    assert sink.permanent_errors == 2
    assert sink.metrics()["permanent_errors"] == 2
    errors = [r for r in caplog.records if r.levelname == "ERROR"]
    assert len(errors) == 1  # logged at ERROR once


def test_dedup_sink_exposes_inner_metrics() -> None:
    kafka, _ = _sink()
    sink = DedupSink(kafka)
    m = _match(n=1)
    sink.emit(m)
    sink.emit(m)
    metrics = sink.metrics()
    assert metrics["dedup_suppressed"] == 1
    assert metrics["delivered"] == 0  # not flushed yet
    sink.flush()
    assert sink.metrics()["delivered"] == 1


def test_worker_propagates_fatal_sink_error_without_checkpoint() -> None:
    cluster = FakeCluster()
    feed_cluster = FakeCluster()
    feed_cluster.produce("rules", 0, b"a", _rule_json("a"))
    for i in range(3):
        cluster.produce("t", 0, b"k", _ev(t="A", n=i))
    src, consumer = _source(cluster)
    feed, _ = _feed(feed_cluster)
    kafka, producer = _sink()
    store = MemorySnapshotStore()
    worker = _kafka_worker(src, feed, DedupSink(kafka), store, snapshot_every_events=2)
    consumer.rebalance("assign", [("t", 0)])
    producer.fire_error(FakeError(-150, "_FATAL", _fatal=True))
    with pytest.raises(FatalSinkError):
        for _ in range(5):
            worker.step()
    assert consumer.commits == []
    assert store.load("t", 0) is None
    steps = iter(range(10))
    with pytest.raises(FatalSinkError):  # run's final checkpoint flush raises too
        worker.run(lambda: next(steps) >= 3, idle_sleep=lambda s: None)
    assert consumer.commits == []
    assert store.load("t", 0) is None

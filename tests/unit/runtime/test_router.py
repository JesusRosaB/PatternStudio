"""The router (R28): transactional copies of the events of the route sources into routed topics.

The clients are fakes shaped like those of confluent-kafka: a producer whose copies and offsets reach
the "cluster" only when its transaction commits, and a consumer whose positions go back to the
committed offsets of the group when it seeks there. No broker is needed; the real copy is tested in
``tests/integration/test_router_transactions.py`` (V4) and in Task 31.
"""

from __future__ import annotations

import json
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from patternstudio.api.config_records import Meta, Route, encode_key, encode_value, routed_topic
from patternstudio.runtime.__main__ import EXIT_USAGE, build_parser, run_router
from patternstudio.runtime.deadletter import MemoryDeadLetter
from patternstudio.runtime.kafka import OFFSET_BEGINNING, _TopicPartition
from patternstudio.runtime.metrics import Metrics
from patternstudio.runtime.routed_order import PROGRESS_HEADER, SOURCE_HEADER
from patternstudio.runtime.router import (
    ROUTE_COPY_FAILED,
    ROUTE_KEY_MISSING,
    ROUTE_NOT_APPEND_TIME,
    Router,
)
from patternstudio.runtime.rule_signing import RuleSigner

CONFIG = "patternstudio.config"
EVENTS = "patternstudio.events"
NO_OFFSET = -1001


# -- fakes ------------------------------------------------------------------------------------


class Err:
    def __init__(
        self,
        name: str,
        *,
        code: int = -1,
        abort: bool = False,
        fatal: bool = False,
        retriable: bool = False,
    ) -> None:
        self._name, self._code = name, code
        self._abort, self._fatal, self._retriable = abort, fatal, retriable

    def name(self) -> str:
        return self._name

    def code(self) -> int:
        return self._code

    def str(self) -> str:
        return self._name

    def txn_requires_abort(self) -> bool:
        return self._abort

    def fatal(self) -> bool:
        return self._fatal

    def retriable(self) -> bool:
        return self._retriable


class KafkaExc(Exception):
    pass


@dataclass
class Msg:
    _topic: str
    _partition: int
    _offset: int
    _value: bytes | None
    _headers: list[tuple[str, bytes | None]] | None = None
    _key: bytes | None = None
    _ts: int | None = None
    _kind: int = 2  # LogAppendTime; 1: CreateTime

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def value(self) -> bytes | None:
        return self._value

    def key(self) -> bytes | None:
        return self._key

    def headers(self) -> list[tuple[str, bytes | None]] | None:
        return self._headers

    def timestamp(self) -> tuple[int, int]:
        return (self._kind, 1000 + self._offset if self._ts is None else self._ts)

    def error(self) -> None:
        return None


@dataclass
class Out:
    topic: str
    key: bytes
    value: bytes
    headers: dict[str, bytes | None]
    partition: int | None = None


@dataclass
class Cluster:
    logs: dict[tuple[str, int], list[Msg]] = field(default_factory=dict)
    committed: dict[tuple[str, int], int] = field(default_factory=dict)
    out: list[Out] = field(default_factory=list)
    calls: list[str] = field(default_factory=list)
    fail: dict[str, list[Err]] = field(default_factory=dict)
    on_fail: dict[str, Callable[[], None]] = field(default_factory=dict)
    on_consume: Callable[[], None] | None = None
    """Called once at the end of the next poll: a rebalance in it."""
    low: dict[tuple[str, int], int] = field(default_factory=dict)
    """The first offset of a partition, where it is not 0 (records deleted)."""
    refused_values: set[bytes] = field(default_factory=set)
    """Values that the broker refuses at delivery (MSG_SIZE_TOO_LARGE)."""
    producers: list[FakeProducer] = field(default_factory=list)
    consumers: list[FakeConsumer] = field(default_factory=list)

    def topic(self, name: str, partitions: int = 1) -> None:
        for p in range(partitions):
            self.logs.setdefault((name, p), [])

    def write(
        self,
        topic: str,
        value: dict[str, Any] | bytes | None,
        *,
        partition: int = 0,
        headers: list[tuple[str, bytes | None]] | None = None,
        ts: int | None = None,
        kind: int = 2,
    ) -> int:
        log = self.logs.setdefault((topic, partition), [])
        raw = json.dumps(value).encode() if isinstance(value, dict) else value
        log.append(Msg(topic, partition, len(log), raw, headers, None, ts, kind))
        return len(log) - 1

    def raise_if(self, step: str) -> None:
        errors = self.fail.get(step)
        if errors:
            error = errors.pop(0)
            hook = self.on_fail.pop(step, None)
            if hook is not None:
                hook()
            raise KafkaExc(error)

    def copies(self, topic: str | None = None) -> list[Out]:
        return [
            o
            for o in self.out
            if (topic is None or o.topic == topic) and PROGRESS_HEADER not in o.headers
        ]

    def progress(self, topic: str | None = None) -> list[tuple[int | None, dict[str, Any]]]:
        """The progress records committed: (partition, the JSON of the header)."""
        return [
            (o.partition, json.loads(o.headers[PROGRESS_HEADER] or b""))
            for o in self.out
            if (topic is None or o.topic == topic) and PROGRESS_HEADER in o.headers
        ]


class FakeProducer:
    def __init__(self, conf: dict[str, Any], cluster: Cluster) -> None:
        self.conf = conf
        self.cluster = cluster
        self.pending: list[tuple[Out, Any]] = []
        self.offsets: list[Any] = []
        cluster.producers.append(self)

    def init_transactions(self, timeout: float) -> None:
        self.cluster.calls.append("init")
        self.cluster.raise_if("init")

    def begin_transaction(self) -> None:
        self.cluster.calls.append("begin")
        self.cluster.raise_if("begin")
        self.pending, self.offsets = [], []

    def produce(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        headers: list[tuple[str, bytes | None]] | None = None,
        on_delivery: Any = None,
        partition: int | None = None,
    ) -> None:
        self.cluster.calls.append("produce")
        self.cluster.raise_if("produce")
        out = Out(topic, key or b"", value or b"", dict(headers or []), partition)
        assert len(out.headers) == len(headers or []), "a header is repeated"
        self.pending.append((out, on_delivery))

    def poll(self, timeout: float = 0) -> int:
        return 0

    def flush(self, timeout: float = -1) -> int:
        return 0

    def send_offsets_to_transaction(self, offsets: list[Any], meta: Any, timeout: float) -> None:
        self.cluster.calls.append("send_offsets")
        assert meta == "group-meta"
        self.cluster.raise_if("send_offsets")
        self.offsets = [(p.topic, p.partition, p.offset) for p in offsets]

    def commit_transaction(self, timeout: float) -> None:
        self.cluster.calls.append("commit")
        refused = False
        for out, on_delivery in self.pending:
            err = (
                Err("MSG_SIZE_TOO_LARGE", code=10)
                if out.value in self.cluster.refused_values
                else None
            )
            refused = refused or err is not None
            if on_delivery is not None:
                on_delivery(err, None)
        if refused:
            raise KafkaExc(Err("_INCONSISTENT", abort=True))
        self.cluster.raise_if("commit")
        self.cluster.out.extend(out for out, _ in self.pending)
        for topic, partition, offset in self.offsets:
            self.cluster.committed[(topic, partition)] = offset
        self.pending, self.offsets = [], []

    def abort_transaction(self, timeout: float) -> None:
        self.cluster.calls.append("abort")
        self.cluster.raise_if("abort")
        self.pending, self.offsets = [], []


@dataclass
class _Meta:
    """A topic of the metadata (``partitions``, ``error``), or the metadata (``topics``)."""

    partitions: dict[int, None]
    error: Any
    topics: dict[str, Any] = field(default_factory=dict)


class FakeConsumer:
    def __init__(self, conf: dict[str, Any], cluster: Cluster) -> None:
        self.conf = conf
        self.cluster = cluster
        self.topics: list[str] = []
        self.positions: dict[tuple[str, int], int] = {}
        self.closed = False
        self.subscriptions: list[list[str]] = []
        cluster.consumers.append(self)

    def subscribe(self, topics: list[str], **callbacks: Any) -> None:
        self.topics = list(topics)
        self.subscriptions.append(list(topics))
        self.assign_all()

    def unsubscribe(self) -> None:
        self.topics = []
        self.subscriptions.append([])
        self.positions = {}

    def assign_all(self) -> None:
        """A rebalance: every partition of the topics, from the committed offsets."""
        self.positions = {
            tp: self.cluster.committed.get(tp, 0)
            for tp in sorted(self.cluster.logs)
            if tp[0] in self.topics
        }

    def revoke(self, tp: tuple[str, int]) -> None:
        self.positions.pop(tp, None)

    def consume(self, num_messages: int = 1, timeout: float = -1) -> list[Msg]:
        out: list[Msg] = []
        for tp, position in self.positions.items():
            log = self.cluster.logs.get(tp, [])
            taken = log[position : position + num_messages - len(out)]
            out += taken
            self.positions[tp] = position + len(taken)
        hook, self.cluster.on_consume = self.cluster.on_consume, None
        if hook is not None:
            hook()
        return out

    def assignment(self) -> list[Any]:
        return [_TopicPartition(t, p) for t, p in self.positions]

    def position(self, partitions: list[Any]) -> list[Any]:
        return [
            _TopicPartition(p.topic, p.partition, self.positions[(p.topic, p.partition)])
            for p in partitions
        ]

    def committed(self, partitions: list[Any], timeout: float = -1) -> list[Any]:
        self.cluster.raise_if("committed")
        return [
            _TopicPartition(
                p.topic, p.partition, self.cluster.committed.get((p.topic, p.partition), NO_OFFSET)
            )
            for p in partitions
        ]

    def seek(self, part: Any) -> None:
        self.cluster.calls.append("seek")
        self.positions[(part.topic, part.partition)] = (
            0 if part.offset == OFFSET_BEGINNING else part.offset
        )

    def commit(self, offsets: Any = None, asynchronous: bool = True, **kw: Any) -> None:
        self.cluster.calls.append("consumer_commit")
        for p in offsets or self.position(self.assignment()):
            self.cluster.committed[(p.topic, p.partition)] = p.offset

    def consumer_group_metadata(self) -> str:
        return "group-meta"

    def get_watermark_offsets(
        self, partition: Any, timeout: float | None = None, cached: bool = False
    ) -> tuple[int, int]:
        where = (partition.topic, partition.partition)
        if cached and self.positions.get(where, 0) < 0:
            return NO_OFFSET, NO_OFFSET  # as librdkafka before a fetch
        log = self.cluster.logs.get(where, [])
        return self.cluster.low.get(where, 0), len(log)

    def list_topics(self, topic: str, timeout: float = -1) -> Any:
        self.cluster.calls.append("list_topics")
        self.cluster.raise_if("list_topics")
        n = sum(1 for t, _ in self.cluster.logs if t == topic)
        found = {topic: _Meta(dict.fromkeys(range(n)), None)} if n else {}
        return _Meta(found, None, topics=found)

    def close(self) -> None:
        self.closed = True


class StubFollower:
    """The config topic is fed by the test through ``router.table``."""

    def __init__(self) -> None:
        self.started = self.stopped = False
        self.why: str | None = None

    def start(self) -> None:
        self.started = True

    def wait_loaded(self, timeout_s: float) -> bool:
        return True

    def problem(self) -> str | None:
        return self.why

    def stop(self) -> None:
        self.stopped = True


# -- helpers ----------------------------------------------------------------------------------

KEY = Ed25519PrivateKey.generate()
SIGNER = RuleSigner(KEY)
OTHER = RuleSigner(Ed25519PrivateKey.generate())


class Config:
    """Writes records of the config topic into a router's table, signed by ``signer``."""

    def __init__(self, router: Router, signer: RuleSigner | None = SIGNER) -> None:
        self.router, self.signer, self.offset = router, signer, 0

    def put(
        self,
        key: tuple[Any, ...],
        value: Any,
        signer: RuleSigner | None | str = "own",
        ts: int = 0,
    ) -> None:
        key_bytes, value_bytes = encode_key(key), encode_value(value)
        sign = self.signer if signer == "own" else signer
        headers = () if sign is None else tuple(sign.headers(CONFIG, key_bytes, value_bytes))  # type: ignore[union-attr]
        self.router.table.note_time(self.offset, ts)
        self.router.table.apply(self.offset, key_bytes, value_bytes, headers)
        self.offset += 1

    def meta(self, *, shared: bool = False, default: str = "default") -> None:
        meta = Meta(2, ("user",), EVENTS, "patternstudio.rules", default, shared, None, None, "k1")
        self.put(("meta",), meta, signer=None)  # never signed

    def route(
        self,
        sources: tuple[str, ...],
        key_fields: tuple[str, ...],
        rules: tuple[str, ...] = ("r1",),
        signer: RuleSigner | None | str = "own",
        ts: int = 0,
    ) -> str:
        topic = routed_topic(key_fields)
        self.put(("route", topic), Route(sources, key_fields, topic, rules), signer, ts)
        return topic

    def remove(self, topic: str, signer: RuleSigner | None | str = "own", ts: int = 0) -> None:
        self.put(("route", topic), None, signer, ts)


def _router(
    cluster: Cluster,
    *,
    keys: tuple[Any, ...] = (KEY.public_key(),),
    dead: Any = None,
    **kw: Any,
) -> Router:
    kw.setdefault("progress_every_s", None)  # the tests of progress give it
    return Router(
        {"bootstrap.servers": "fake:9092"},
        CONFIG,
        "patternstudio-router",
        instance="i1",
        public_keys=keys,
        dead_letter=dead,
        consumer_factory=lambda conf: FakeConsumer(conf, cluster),
        producer_factory=lambda conf: FakeProducer(conf, cluster),
        follower=StubFollower(),
        **kw,
    )


def _opened(cluster: Cluster, **kw: Any) -> tuple[Router, Config]:
    router = _router(cluster, **kw)
    config = Config(router)
    config.meta()
    router.open()
    return router, config


def _steps(router: Router, n: int = 3) -> None:
    for _ in range(n):
        router.step()


def _txn_calls(cluster: Cluster) -> list[str]:
    return [c for c in cluster.calls if c != "init"]


# -- the tests of the brief -------------------------------------------------------------------


def test_copy_is_keyed_and_carries_the_stream() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    topic = config.route(("payments",), ("user",))
    cluster.write("payments", {"user": "u1", "amount": 5})
    _steps(router)
    [out] = cluster.copies()
    assert out.topic == topic == "patternstudio.routed.user"
    assert (out.key, out.headers["patternstudio-stream"]) == (b'["u1"]', b"payments")
    assert json.loads(out.value) == {"user": "u1", "amount": 5}


def test_offsets_are_sent_inside_the_transaction() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.route(("payments",), ("user",))
    cluster.write("payments", {"user": "u1"})
    router.step()
    calls = _txn_calls(cluster)
    assert calls == ["begin", "produce", "send_offsets", "commit"]
    assert cluster.committed == {("payments", 0): 1}
    _steps(router)
    assert _txn_calls(cluster) == calls  # nothing new: no transaction, no commit


def test_abort_reads_again_from_the_committed_offsets() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.route(("payments",), ("user",))
    cluster.write("payments", {"user": "u1"})
    router.step()
    cluster.write("payments", {"user": "u2"})
    cluster.write("payments", {"user": "u3"})
    cluster.fail["commit"] = [Err("INVALID_TXN_STATE", abort=True)]
    router.step()
    assert _txn_calls(cluster)[-2:] == ["abort", "seek"]
    assert cluster.consumers[0].positions == {("payments", 0): 1}
    _steps(router)
    assert [json.loads(o.value)["user"] for o in cluster.copies()] == ["u1", "u2", "u3"]
    assert cluster.committed == {("payments", 0): 3}
    assert router.metrics["router_aborts"] == 1


def test_event_without_key_goes_to_the_dead_letter() -> None:
    cluster = Cluster()
    dead = MemoryDeadLetter()
    router, config = _opened(cluster, dead=dead)
    config.route(("payments",), ("user",))
    cluster.write("payments", {"amount": 5})
    cluster.write("payments", {"user": "u1"})
    _steps(router)
    [(record, reason)] = dead.records
    assert (record.topic, record.offset, reason) == ("payments", 0, ROUTE_KEY_MISSING)
    assert [o.key for o in cluster.copies()] == [b'["u1"]']
    assert cluster.committed == {("payments", 0): 2}  # consumed all the same
    assert router.metrics["router_dead_lettered"] == 1


def test_a_source_record_without_an_append_time_is_dead_lettered_not_copied(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The routed rules run in the order of the append times: a time that the producer chose (a
    topic with CreateTime) proves nothing of it, so such a record is never copied."""
    cluster = Cluster()
    dead = MemoryDeadLetter()
    router, config = _opened(cluster, dead=dead)
    config.route(("payments",), ("user",))
    cluster.write("payments", {"user": "u1"}, ts=5, kind=1)  # CreateTime
    cluster.write("payments", {"user": "u2"}, ts=6, kind=1)
    cluster.write("payments", {"user": "u3"}, ts=7, kind=0)  # no time at all
    cluster.write("payments", {"user": "u4"})
    with caplog.at_level("WARNING"):
        _steps(router)
    assert [(r.offset, reason) for r, reason in dead.records] == [
        (0, ROUTE_NOT_APPEND_TIME), (1, ROUTE_NOT_APPEND_TIME), (2, ROUTE_NOT_APPEND_TIME),
    ]  # fmt: skip
    assert [o.key for o in cluster.copies()] == [b'["u4"]']
    assert router.metrics["router_not_append_time"] == 3
    assert cluster.committed == {("payments", 0): 4}
    assert sum("without an append time" in r.message for r in caplog.records) == 1


def test_a_record_without_an_append_time_moves_the_offset_of_a_bound_not_its_time() -> None:
    cluster = Cluster()
    router, _, clock, topic = _progressing(cluster, wall=0.5)
    cluster.write("payments", {"user": "u1"}, ts=5000)
    _steps(router)
    cluster.write("payments", {"user": "u2"}, ts=9_999_999, kind=1)
    _steps(router)
    clock.now = 0.3
    router.step()
    [(_, got), _] = cluster.progress(topic)[-2:]
    assert got["s"] == {"payments:0": [5000, 2]}


def test_route_added_while_running_is_followed() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    cluster.write("payments", {"user": "u1"})
    _steps(router)
    assert cluster.copies() == [] and cluster.consumers[0].topics == []
    config.route(("payments",), ("user",))
    _steps(router)
    assert cluster.consumers[0].topics == ["payments"]
    assert [o.key for o in cluster.copies()] == [b'["u1"]']


def test_existing_event_id_is_kept() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.route(("payments",), ("user",))
    cluster.write("payments", {"user": "u1"}, headers=[("patternstudio-event-id", b"k/0")])
    cluster.write("payments", {"user": "u2"}, partition=0)
    _steps(router)
    first, second = cluster.copies()
    assert first.headers["patternstudio-event-id"] == b"k/0"
    assert second.headers["patternstudio-event-id"] == b"route:payments:0:1"


# -- more edges -------------------------------------------------------------------------------


def test_route_removed_while_running_stops_copying() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    topic = config.route(("payments",), ("user",))
    cluster.write("payments", {"user": "u1"})
    _steps(router)
    config.remove(topic)
    cluster.write("payments", {"user": "u2"})
    _steps(router)
    assert [o.key for o in cluster.copies()] == [b'["u1"]']
    assert cluster.consumers[0].subscriptions[-1] == []
    assert router.table.routes() == {}


def test_two_routes_from_the_same_source_each_get_a_copy() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    by_user = config.route(("payments",), ("user",))
    by_card = config.route(("payments", "orders"), ("card",), rules=("r2",))
    cluster.write("payments", {"user": "u1", "card": 7})
    cluster.write("orders", {"card": 7})
    _steps(router)
    assert [(o.topic, o.key) for o in cluster.copies(by_user)] == [(by_user, b'["u1"]')]
    assert sorted((o.key, o.headers["patternstudio-stream"]) for o in cluster.copies(by_card)) == [
        (b"[7]", b"orders"),
        (b"[7]", b"payments"),
    ]
    assert cluster.consumers[0].topics == ["orders", "payments"]


@pytest.mark.parametrize(
    "event, key",
    [
        ({"user": "u1"}, b'["u1"]'),
        ({"user": None}, b"[null]"),
        ({"user": 1}, b"[1]"),
        ({"user": 1.0}, b"[1]"),  # the engine puts 1 and 1.0 in one partition
        ({"user": True}, b"[1]"),
        ({"user": {"b": 1, "a": 2}}, b'["{\\"a\\":2,\\"b\\":1}"]'),
        ({"user": "ñ"}, '["ñ"]'.encode()),
    ],
)
def test_key_is_the_json_of_the_key_values(event: dict[str, Any], key: bytes) -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.route(("payments",), ("user",))
    cluster.write("payments", event)
    _steps(router)
    assert [o.key for o in cluster.copies()] == [key]


def test_key_of_two_fields_keeps_their_order() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.route(("payments",), ("user", "card"))
    cluster.write("payments", {"card": 7, "user": "u1"})
    _steps(router)
    assert [o.key for o in cluster.copies()] == [b'["u1",7]']


@pytest.mark.parametrize(
    "value",
    [
        {"a": {"user": "u1"}},  # a key field is a top-level field, as the engine reads it
        {"User": "u1"},
        b"not json",
        b"[1, 2]",
        b"",
        None,
    ],
)
def test_record_without_the_key_fields_goes_to_the_dead_letter(value: Any) -> None:
    cluster = Cluster()
    dead = MemoryDeadLetter()
    router, config = _opened(cluster, dead=dead)
    config.route(("payments",), ("user",))
    cluster.write("payments", value)
    _steps(router)
    assert cluster.copies() == []
    [(_, reason)] = dead.records
    assert reason.startswith(ROUTE_KEY_MISSING)
    assert cluster.committed == {("payments", 0): 1}


def test_a_nested_key_field_name_is_read_as_one_top_level_name() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.route(("payments",), ("a.b",))
    cluster.write("payments", {"a.b": "x", "a": {"b": "y"}})
    _steps(router)
    assert [o.key for o in cluster.copies()] == [b'["x"]']


def test_time_markers_of_a_source_are_not_copied_nor_dead_lettered() -> None:
    cluster = Cluster()
    dead = MemoryDeadLetter()
    router, config = _opened(cluster, dead=dead)
    config.route(("payments",), ("user",))
    cluster.write("payments", b"", headers=[("patternstudio-time", b"1")])
    _steps(router)
    assert cluster.copies() == [] and dead.records == []
    assert cluster.committed == {("payments", 0): 1}


def test_stream_of_the_events_topic_is_the_default_stream() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.meta(default="clicks")  # not shared: the events topic holds the default stream
    config.route((EVENTS,), ("user",))
    cluster.write(EVENTS, {"user": "u1"}, headers=[("patternstudio-stream", b"other")])
    _steps(router)
    [out] = cluster.copies()
    assert out.headers["patternstudio-stream"] == b"clicks"


def test_stream_of_a_shared_events_topic_is_kept_or_the_default() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.meta(shared=True)
    config.route((EVENTS,), ("user",))
    cluster.write(EVENTS, {"user": "u1"}, headers=[("patternstudio-stream", b"orders")])
    cluster.write(EVENTS, {"user": "u2"})
    _steps(router)
    assert [o.headers["patternstudio-stream"] for o in cluster.copies()] == [b"orders", b"default"]


def test_no_copy_before_the_meta_record() -> None:
    cluster = Cluster()
    router = _router(cluster)
    config = Config(router)
    router.open()
    config.route(("payments",), ("user",))
    cluster.write("payments", {"user": "u1"})
    _steps(router)
    assert cluster.copies() == [] and cluster.consumers[0].topics == []
    config.meta()
    _steps(router)
    assert len(cluster.copies()) == 1


# -- signed routes ----------------------------------------------------------------------------


def test_unsigned_route_is_refused_when_a_key_is_given() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.route(("payments",), ("user",), signer=None)
    config.route(("orders",), ("card",), signer=OTHER)
    assert router.table.routes() == {}
    assert router.table.invalid_reasons == {"signature": 2}
    cluster.write("payments", {"user": "u1"})
    _steps(router)
    assert cluster.copies() == []
    text = Metrics.from_router(router).render_prometheus()
    assert 'patternstudio_router_route_records_invalid_total{reason="signature"} 2' in text
    assert router.warnings() == ["route_records_invalid"]


def test_an_unsigned_change_keeps_the_previous_route() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    topic = config.route(("payments",), ("user",))
    config.route(("payments", "orders"), ("user",), signer=None)
    config.remove(topic, signer=None)
    assert router.table.routes()[topic].sources == ("payments",)
    assert router.table.invalid_reasons == {"signature": 2}
    config.remove(topic)
    assert router.table.routes() == {}


def test_without_a_key_every_route_is_taken() -> None:
    cluster = Cluster()
    router = _router(cluster, keys=())
    config = Config(router, signer=None)
    config.meta()
    topic = config.route(("payments",), ("user",))
    assert list(router.table.routes()) == [topic]
    assert router.warnings() == []


def test_a_signature_of_another_record_is_refused() -> None:
    cluster = Cluster()
    router, _ = _opened(cluster)
    topic = routed_topic(("user",))
    value = encode_value(Route(("payments",), ("user",), topic, ("r1",)))
    signed_elsewhere = SIGNER.headers("other.config", encode_key(("route", topic)), value)
    router.table.apply(5, encode_key(("route", topic)), value, tuple(signed_elsewhere))
    assert router.table.routes() == {}
    assert router.table.position == 6


def test_more_than_two_public_keys_are_refused() -> None:
    keys = tuple(Ed25519PrivateKey.generate().public_key() for _ in range(3))
    with pytest.raises(ValueError, match="at most 2"):
        _router(Cluster(), keys=keys)


# -- failures ---------------------------------------------------------------------------------


def test_rebalance_in_a_transaction_aborts_and_reads_the_new_assignment_again() -> None:
    cluster = Cluster()
    cluster.topic("payments", 2)
    router, config = _opened(cluster)
    config.route(("payments",), ("user",))
    router.step()
    consumer = cluster.consumers[0]
    cluster.write("payments", {"user": "a"}, partition=0)
    cluster.write("payments", {"user": "b"}, partition=1)
    cluster.fail["send_offsets"] = [Err("UNKNOWN_MEMBER_ID", abort=True)]
    cluster.on_fail["send_offsets"] = lambda: consumer.revoke(("payments", 1))
    router.step()
    assert "abort" in cluster.calls and cluster.copies() == []
    assert consumer.positions == {("payments", 0): 0}
    _steps(router)
    consumer.assign_all()  # partition 1 comes back, from its committed offset
    _steps(router)
    assert sorted(json.loads(o.value)["user"] for o in cluster.copies()) == ["a", "b"]
    assert cluster.committed == {("payments", 0): 1, ("payments", 1): 1}


def test_records_of_a_partition_revoked_in_the_poll_are_left_to_its_next_owner() -> None:
    cluster = Cluster()
    cluster.topic("payments", 2)
    router, config = _opened(cluster)
    config.route(("payments",), ("user",))
    router.step()
    consumer = cluster.consumers[0]
    cluster.write("payments", {"user": "a"}, partition=0)
    cluster.write("payments", {"user": "b"}, partition=1)
    cluster.on_consume = lambda: consumer.revoke(("payments", 1))
    router.step()
    assert [json.loads(o.value)["user"] for o in cluster.copies()] == ["a"]
    assert cluster.committed == {("payments", 0): 1}  # partition 1 is read again by its owner
    consumer.assign_all()
    _steps(router)
    assert sorted(json.loads(o.value)["user"] for o in cluster.copies()) == ["a", "b"]


def test_a_fenced_producer_is_replaced_and_nothing_is_doubled() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.route(("payments",), ("user",))
    cluster.write("payments", {"user": "u1"})
    cluster.fail["commit"] = [Err("PRODUCER_FENCED", fatal=True)]
    router.step()
    assert len(cluster.producers) == 2
    assert (
        cluster.producers[1].conf["transactional.id"]
        == cluster.producers[0].conf["transactional.id"]
        == "patternstudio-router.i1"
    )
    _steps(router)
    assert [o.key for o in cluster.copies()] == [b'["u1"]']
    assert router.metrics["router_producers_replaced"] == 1


def test_a_failed_abort_replaces_the_producer() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.route(("payments",), ("user",))
    cluster.write("payments", {"user": "u1"})
    cluster.fail["send_offsets"] = [Err("COORDINATOR_LOAD", abort=True)]
    cluster.fail["abort"] = [Err("_TIMED_OUT", retriable=True)]
    _steps(router)
    assert len(cluster.producers) == 2
    assert [o.key for o in cluster.copies()] == [b'["u1"]']


def test_a_retriable_commit_is_tried_again() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.route(("payments",), ("user",))
    cluster.write("payments", {"user": "u1"})
    cluster.fail["commit"] = [Err("_TIMED_OUT", retriable=True)]
    router.step()
    assert _txn_calls(cluster) == ["begin", "produce", "send_offsets", "commit", "commit"]
    assert len(cluster.copies()) == 1


def test_a_failed_rewind_is_tried_again_before_reading_on() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.route(("payments",), ("user",))
    cluster.write("payments", {"user": "u1"})
    cluster.fail["commit"] = [Err("INVALID_TXN_STATE", abort=True)]
    cluster.fail["committed"] = [Err("_TRANSPORT"), Err("_TRANSPORT")]
    router.step()  # aborted, the rewind failed
    router.step()  # the rewind failed again: nothing read
    assert cluster.copies() == []
    _steps(router)
    assert [o.key for o in cluster.copies()] == [b'["u1"]']


def test_a_record_that_the_broker_refuses_goes_to_the_dead_letter_once_aborted() -> None:
    cluster = Cluster()
    dead = MemoryDeadLetter()
    router, config = _opened(cluster, dead=dead)
    config.route(("payments",), ("user",))
    cluster.write("payments", {"user": "u1"})
    big = cluster.write("payments", {"user": "u2", "big": "x"})
    cluster.write("payments", {"user": "u3"})
    cluster.refused_values.add(json.dumps({"user": "u2", "big": "x"}).encode())
    _steps(router, 5)
    assert [json.loads(o.value)["user"] for o in cluster.copies()] == ["u1", "u3"]
    [(record, reason)] = dead.records
    assert (record.offset, reason) == (big, f"{ROUTE_COPY_FAILED}: MSG_SIZE_TOO_LARGE")
    assert cluster.calls.count("abort") == 1  # no loop on the poison record


def test_a_failed_dead_letter_is_counted_and_the_record_consumed() -> None:
    class Broken:
        def put(self, record: Any, reason: str) -> None:
            raise RuntimeError("down")

    cluster = Cluster()
    router, config = _opened(cluster, dead=Broken())
    config.route(("payments",), ("user",))
    cluster.write("payments", {"amount": 1})
    _steps(router)
    assert router.metrics["router_dead_letter_failures"] == 1
    assert cluster.committed == {("payments", 0): 1}


def test_without_a_dead_letter_topic_a_refused_record_is_only_counted() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.route(("payments",), ("user",))
    cluster.write("payments", {"amount": 1})
    _steps(router)
    assert router.metrics["router_dead_lettered"] == 1
    assert cluster.committed == {("payments", 0): 1}


def test_graceful_stop_finishes_the_transaction_and_leaves_the_group() -> None:
    cluster = Cluster()
    router = _router(cluster)
    config = Config(router)
    config.meta()
    config.route(("payments",), ("user",))
    for n in range(20):
        cluster.write("payments", {"user": f"u{n}"})
    thread = threading.Thread(target=router.run)
    thread.start()
    try:
        assert router.stop(5.0)
    finally:
        thread.join(5)
    assert not thread.is_alive()
    assert cluster.consumers[0].closed
    assert "abort" not in cluster.calls
    assert cluster.calls[-1] in ("init", "commit")
    assert len(cluster.copies()) == cluster.committed.get(("payments", 0), 0)


def test_consumer_settings_and_transactional_id() -> None:
    cluster = Cluster()
    router, _ = _opened(cluster)
    conf = cluster.consumers[0].conf
    assert conf["group.id"] == "patternstudio-router"
    assert conf["isolation.level"] == "read_committed"
    assert conf["enable.auto.commit"] is False
    assert cluster.producers[0].conf["transactional.id"] == "patternstudio-router.i1"
    assert "transaction.timeout.ms" not in cluster.producers[0].conf  # that of librdkafka
    assert router.follower.started  # type: ignore[attr-defined]


def test_a_shorter_transaction_timeout() -> None:
    """A router that stands still holds back the readers of the routed partitions only that long."""
    cluster = Cluster()
    _opened(cluster, transaction_timeout_ms=10_000)
    assert cluster.producers[0].conf["transaction.timeout.ms"] == 10_000


def test_consumer_config_is_given_to_the_consumer_only() -> None:
    """The HA stack sets a 10 s session so that another router takes over as fast as a worker."""
    cluster = Cluster()
    _opened(cluster, consumer_config={"session.timeout.ms": "10000"})
    assert cluster.consumers[0].conf["session.timeout.ms"] == "10000"
    assert "session.timeout.ms" not in cluster.producers[0].conf


# -- source and progress (the order of routed copies) -----------------------------------------


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def _progressing(cluster: Cluster, wall: float, **kw: Any) -> tuple[Router, Config, Clock, str]:
    clock = Clock()
    router, config = _opened(
        cluster, monotonic=clock, wall=lambda: wall, progress_every_s=0.2, **kw
    )
    topic = config.route(("payments",), ("user",))
    cluster.topic(topic, 2)
    return router, config, clock, topic


def test_a_copy_carries_its_source_partition_offset_and_time() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.route(("payments",), ("user",))
    cluster.write("payments", {"user": "u1"})
    cluster.write("payments", {"user": "u2"}, ts=777)
    _steps(router)
    assert [o.headers[SOURCE_HEADER] for o in cluster.copies()] == [
        b"payments:0:0:1000",
        b"payments:0:1:777",
    ]


def test_a_forged_source_header_is_replaced() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.route(("payments",), ("user",))
    cluster.write("payments", {"user": "u1"}, headers=[(SOURCE_HEADER, b"x:0:0:1")])
    _steps(router)
    [out] = cluster.copies()
    assert out.headers[SOURCE_HEADER] == b"payments:0:0:1000"


def test_progress_goes_to_every_routed_partition_with_the_bounds_of_the_sources() -> None:
    cluster = Cluster()
    cluster.topic("payments", 2)
    router, _, clock, topic = _progressing(cluster, wall=0.5)  # heartbeats below the copies
    cluster.write("payments", {"user": "u1"})
    cluster.write("payments", {"user": "u2"})
    _steps(router)
    assert cluster.progress() == []  # not due yet
    clock.now = 0.3
    router.step()
    want = {"s": {"payments:0": [1001, 2], "payments:1": [-500, 0]}, "n": {"payments": 2}}
    assert cluster.progress(topic) == [(0, want), (1, want)]
    assert router.metrics["router_progress_records"] == 2
    [copy] = cluster.copies()[:1]
    assert copy.partition is None  # copies go by key


def test_a_caught_up_source_partition_is_bounded_by_the_wall_time_less_the_margin() -> None:
    cluster = Cluster()
    router, _, clock, topic = _progressing(cluster, wall=100.0, progress_margin_ms=2500)
    cluster.write("payments", {"user": "u1"})
    _steps(router)
    clock.now = 0.3
    router.step()
    [(_, got), _] = cluster.progress(topic)
    assert got["s"] == {"payments:0": [97_500, 1]}


def test_a_source_partition_with_records_still_to_copy_has_no_heartbeat() -> None:
    cluster = Cluster()
    cluster.topic("payments", 2)
    router, _, clock, topic = _progressing(cluster, wall=100.0, batch=1)
    for n in range(10):
        cluster.write("payments", {"user": f"u{n}"})
    cluster.write("payments", {"user": "v"}, partition=1)
    router.step()
    clock.now = 0.3
    router.step()
    got = cluster.progress(topic)[-1][1]["s"]
    assert "payments:1" not in got  # never copied, not caught up
    ts, nxt = got["payments:0"]
    assert (ts, nxt) == (1000 + nxt - 1, nxt) and nxt < 10  # its copies, not a heartbeat


def test_a_source_partition_not_fetched_yet_is_bounded_from_its_committed_offset_or_start() -> None:
    """Before its first fetch librdkafka knows neither the position of a partition (-1001) nor
    its end: the router asks the committed offset and the end. An empty partition is never
    fetched with anything, and must not hold back the routed rules for ever."""
    cluster = Cluster()
    cluster.topic("payments", 3)
    router, _, clock, topic = _progressing(cluster, wall=100.0)
    cluster.write("payments", {"user": "u1"})
    cluster.write("payments", {"user": "u2"}, partition=1)
    cluster.write("payments", {"user": "u3"}, partition=2)
    cluster.committed[("payments", 1)] = 1
    cluster.low[("payments", 2)] = 1  # deleted: it starts after it
    _steps(router)
    consumer = cluster.consumers[0]
    for p in (1, 2):
        consumer.positions[("payments", p)] = NO_OFFSET
    clock.now = 0.3
    router.step()
    got = cluster.progress(topic)[-1][1]["s"]
    assert got == {
        "payments:0": [99_000, 1],
        "payments:1": [99_000, 1],
        "payments:2": [99_000, 1],
    }
    cluster.write("payments", {"user": "u4"}, partition=1)  # not copied yet
    clock.now = 0.6
    consumer.positions[("payments", 1)] = NO_OFFSET
    cluster.calls.clear()
    router._progress(router.table.routes())  # as a step would, without reading first
    got = cluster.progress(topic)[-1][1]["s"]
    assert "payments:1" not in got


def test_the_ends_are_asked_by_a_client_of_their_own_that_reads_uncommitted() -> None:
    """The consumer would ask after its fetch, which waits at each broker; an open transaction of
    a source holds records older than the clock of the router, so its end counts."""
    cluster = Cluster()
    router, _, clock, _ = _progressing(cluster, wall=100.0)
    cluster.write("payments", {"user": "u1"})
    _steps(router)
    clock.now = 0.3
    router.step()
    main, ends = cluster.consumers
    assert (ends.conf["group.id"], ends.conf["isolation.level"]) == (
        main.conf["group.id"],
        "read_uncommitted",
    )
    assert ends.subscriptions == []  # never joins
    router.close()
    assert ends.closed and main.closed


def test_an_aborted_batch_gives_no_bound() -> None:
    cluster = Cluster()
    router, _, clock, topic = _progressing(cluster, wall=0.5)
    cluster.write("payments", {"user": "u1"}, ts=5000)
    cluster.fail["commit"] = [Err("_FENCED", abort=True)]
    router.step()
    assert cluster.copies() == [] and "abort" in cluster.calls
    assert router._copied == {}
    _steps(router)
    clock.now = 0.3
    router.step()
    [(_, got), _] = cluster.progress(topic)
    assert got["s"] == {"payments:0": [5000, 1]}


def test_no_progress_while_the_partitions_of_a_source_are_unknown() -> None:
    cluster = Cluster()
    router, _, clock, _ = _progressing(cluster, wall=0.5)
    cluster.write("payments", {"user": "u1"})
    _steps(router)
    cluster.fail["list_topics"] = [Err("_TRANSPORT")] * 4
    clock.now = 0.3
    router.step()
    assert cluster.progress() == []


def test_a_failed_progress_transaction_is_aborted_and_counted_nowhere() -> None:
    cluster = Cluster()
    router, _, clock, _ = _progressing(cluster, wall=0.5)
    cluster.write("payments", {"user": "u1"})
    _steps(router)
    clock.now = 0.3
    cluster.fail["commit"] = [Err("_TIMED_OUT", abort=True)]
    router.step()
    assert cluster.progress() == [] and router.metrics["router_progress_records"] == 0
    assert "abort" in cluster.calls


# -- metrics and health -----------------------------------------------------------------------


def test_metrics_of_the_router() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.route(("payments",), ("user",))
    cluster.write("payments", {"user": "u1"})
    _steps(router)
    cluster.write("payments", {"user": "u2"})
    router.update_lag(force=True)
    text = Metrics.from_router(router).render_prometheus()
    assert "patternstudio_router_copied_total 1" in text
    assert 'patternstudio_router_lag{topic="payments",partition="0"} 1' in text
    assert "patternstudio_router_routes 1" in text
    assert "# HELP patternstudio_router_copied_total Copies" in text


def test_health_says_when_no_copy_is_committed_for_a_minute() -> None:
    now = [0.0]
    cluster = Cluster()
    router, config = _opened(cluster, monotonic=lambda: now[0])
    assert router.health() == "ok"
    config.route(("payments",), ("user",))
    cluster.write("payments", {"user": "u1"})
    cluster.fail["begin"] = [Err("_FENCED", fatal=True)] * 50
    router.step()
    router.update_lag(force=True)
    now[0] = 59.0
    assert router.health() == "ok"
    now[0] = 61.0
    assert router.health() == (
        "routes: no transaction committed for 61 s; last error: begin_transaction: _FENCED"
    )
    router.follower.why = "config topic: gone"  # type: ignore[attr-defined]
    assert router.health() == "config topic: gone"


def test_health_says_when_records_wait_and_nothing_is_read_for_a_minute() -> None:
    now = [0.0]
    cluster = Cluster()
    cluster.topic("payments")
    router, config = _opened(cluster, monotonic=lambda: now[0])
    config.route(("payments",), ("user",))
    router.step()
    cluster.write("payments", {"user": "u1"})
    cluster.consumers[0].consume = lambda *a, **kw: []  # type: ignore[method-assign]
    now[0] = 30.0
    router.step()
    assert router.lag == {("payments", 0): 1}
    now[0] = 90.0
    assert router.health() == "routes: no transaction committed for 90 s, 1 records waiting"


def test_health_before_open_is_starting() -> None:
    assert _router(Cluster()).health() == "starting"


# -- fix round 1: no backfill, dead letters after the commit, limits ----------------------------


def _users(cluster: Cluster, topic: str | None = None) -> list[str]:
    return [json.loads(o.value)["user"] for o in cluster.copies(topic)]


def test_a_route_copies_none_of_the_events_before_it() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    cluster.write("payments", {"user": "old1"}, ts=100)
    cluster.write("payments", {"user": "old2"}, ts=200)
    config.route(("payments",), ("user",), ts=500)
    cluster.write("payments", {"user": "new"}, ts=600)
    _steps(router)
    assert _users(cluster) == ["new"]
    assert cluster.committed == {("payments", 0): 3}  # the old ones are consumed
    assert router.metrics["router_older_than_route"] == 2


def test_a_route_removed_and_added_again_starts_at_its_new_record() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    topic = config.route(("payments",), ("user",), ts=100)
    cluster.write("payments", {"user": "a"}, ts=200)
    _steps(router)
    config.remove(topic, ts=300)
    _steps(router)
    cluster.write("payments", {"user": "between"}, ts=400)
    config.route(("payments",), ("user",), ts=500)
    cluster.write("payments", {"user": "b"}, ts=600)
    _steps(router)
    assert _users(cluster) == ["a", "b"]


def test_a_changed_route_keeps_the_start_of_its_sources() -> None:
    cluster = Cluster()
    cluster.topic("payments")
    router, config = _opened(cluster)
    config.route(("payments",), ("user",), ts=100)
    router.step()
    cluster.write("payments", {"user": "a"}, ts=200)  # not read yet when the route changes
    cluster.write("orders", {"user": "old"}, ts=250)
    config.route(("orders", "payments"), ("user",), rules=("r1", "r2"), ts=300)
    cluster.write("orders", {"user": "o"}, ts=400)
    _steps(router)
    assert sorted(_users(cluster)) == ["a", "o"]


def test_two_routes_of_one_source_with_other_starts() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    by_user = config.route(("payments",), ("user",), ts=100)
    by_card = config.route(("payments",), ("card",), ts=500)
    cluster.write("payments", {"user": "u1", "card": 1}, ts=300)
    cluster.write("payments", {"user": "u2", "card": 2}, ts=600)
    _steps(router)
    assert _users(cluster, by_user) == ["u1", "u2"]
    assert _users(cluster, by_card) == ["u2"]


def test_a_restarted_router_neither_copies_again_nor_skips() -> None:
    cluster = Cluster()

    def started() -> Router:
        router = _router(cluster)
        config = Config(router)
        config.meta()
        config.route(("payments",), ("user",), ts=200)
        router.open()
        return router

    first = started()
    cluster.write("payments", {"user": "old"}, ts=100)
    cluster.write("payments", {"user": "a"}, ts=300)
    _steps(first)
    first.close()
    cluster.write("payments", {"user": "b"}, ts=400)
    second = started()
    _steps(second)
    assert _users(cluster) == ["a", "b"]
    assert cluster.committed == {("payments", 0): 3}


def test_a_route_record_without_a_time_has_no_start() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.route(("payments",), ("user",), ts=-1)
    cluster.write("payments", {"user": "a"}, ts=5)
    _steps(router)
    assert _users(cluster) == ["a"]


class CountingDeadLetter(MemoryDeadLetter):
    def __init__(self) -> None:
        super().__init__()
        self.flushes = 0

    def flush(self) -> None:
        self.flushes += 1

    def metrics(self) -> dict[str, int]:
        return {"delivered": len(self), "undelivered": 3}


def test_dead_letters_are_put_after_the_commit_and_flushed() -> None:
    cluster = Cluster()
    dead = CountingDeadLetter()
    router, config = _opened(cluster, dead=dead)
    config.route(("payments",), ("user",))
    cluster.write("payments", {"amount": 1})
    cluster.fail["commit"] = [Err("INVALID_TXN_STATE", abort=True)]
    router.step()
    assert (dead.records, dead.flushes, router.metrics["router_dead_lettered"]) == ([], 0, 0)
    router.step()
    assert [reason for _, reason in dead.records] == [ROUTE_KEY_MISSING]  # once, not twice
    assert dead.flushes == 1
    text = Metrics.from_router(router).render_prometheus()
    assert "patternstudio_router_dead_letter_undelivered 3" in text
    assert "patternstudio_router_dead_letter_delivered 1" in text


def test_a_failed_dead_letter_flush_is_counted() -> None:
    class Failing(MemoryDeadLetter):
        def flush(self) -> None:
            raise RuntimeError("down")

    cluster = Cluster()
    router, config = _opened(cluster, dead=Failing())
    config.route(("payments",), ("user",))
    cluster.write("payments", {"amount": 1})
    _steps(router)
    assert router.metrics["router_dead_letter_failures"] == 1
    assert cluster.committed == {("payments", 0): 1}


def test_a_commit_is_tried_ten_times_then_a_new_producer_settles_it() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.route(("payments",), ("user",))
    cluster.write("payments", {"user": "u1"})
    cluster.fail["commit"] = [Err("_TIMED_OUT", retriable=True)] * 12
    router.step()
    assert cluster.calls.count("commit") == 10
    assert len(cluster.producers) == 2
    _steps(router)
    assert _users(cluster) == ["u1"]


def test_a_retried_commit_ends_when_the_router_stops() -> None:
    cluster = Cluster()
    router, config = _opened(cluster)
    config.route(("payments",), ("user",))
    cluster.write("payments", {"user": "u1"})
    cluster.fail["commit"] = [Err("_TIMED_OUT", retriable=True)] * 12
    router.stop(0)
    router.step()
    assert cluster.calls.count("commit") == 1
    assert cluster.copies() == []


def test_refused_copies_of_a_revoked_partition_are_forgotten() -> None:
    cluster = Cluster()
    cluster.topic("payments", 2)
    router, config = _opened(cluster)
    config.route(("payments",), ("user",))
    router.step()
    consumer = cluster.consumers[0]
    big = {"user": "b", "big": 1}
    cluster.write("payments", big, partition=1)
    cluster.refused_values.add(json.dumps(big).encode())
    router.step()  # aborted: the copy is known to be refused
    assert len(router._poison) == 1
    consumer.revoke(("payments", 1))
    cluster.write("payments", {"user": "a"}, partition=0)
    router.step()
    assert router._poison == {}


# -- command line -----------------------------------------------------------------------------


def test_route_command_defaults() -> None:
    args = build_parser().parse_args(
        ["route", "--bootstrap", "b:9092", "--config-topic", "patternstudio.config"]
    )
    assert (args.command, args.group, args.rules_public_key) == (
        "route",
        "patternstudio-router",
        [],
    )


def _public_key(tmp_path: Path, n: int) -> Path:
    path = tmp_path / f"k{n}.pub"
    key = Ed25519PrivateKey.generate().public_key()
    path.write_bytes(
        key.public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )
    )
    return path


def test_route_command_refuses_three_keys(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    argv = ["route", "--bootstrap", "b:9092", "--config-topic", "c"]
    for n in range(3):
        argv += ["--rules-public-key", str(_public_key(tmp_path, n))]
    assert run_router(build_parser().parse_args(argv), router_factory=_no_router) == EXIT_USAGE
    assert "at most 2" in capsys.readouterr().err


def test_route_command_refuses_open_metrics_without_token(
    capsys: pytest.CaptureFixture[str],
) -> None:
    argv = ["route", "--bootstrap", "b:9092", "--config-topic", "c"]
    argv += ["--metrics-port", "0", "--metrics-host", "0.0.0.0"]
    assert run_router(build_parser().parse_args(argv), router_factory=_no_router) == EXIT_USAGE
    assert "--metrics-token-file" in capsys.readouterr().err


def test_route_command_builds_the_router(tmp_path: Path) -> None:
    made: dict[str, Any] = {}

    class Made:
        def run(self) -> None:
            made["ran"] = True

        def stop(self, timeout_s: float = 0) -> bool:
            return True

    def factory(client_config: dict[str, Any], config_topic: str, group: str, **kw: Any) -> Made:
        made.update(client_config=client_config, topic=config_topic, group=group, **kw)
        return Made()

    argv = ["route", "--bootstrap", "b:9092", "--config-topic", "c", "--group", "g"]
    argv += ["--rules-public-key", str(_public_key(tmp_path, 0)), "--watchdog-s", "0"]
    argv += ["--instance-id", "node1", "--transaction-timeout-ms", "10000"]
    argv += ["--consumer-config", "session.timeout.ms=10000", "--progress-margin-ms", "2500"]
    assert run_router(build_parser().parse_args(argv), router_factory=factory) == 0
    assert made["ran"] and (made["topic"], made["group"]) == ("c", "g")
    assert made["client_config"]["bootstrap.servers"] == "b:9092"
    assert "session.timeout.ms" not in made["client_config"]  # only the consumer's
    assert len(made["public_keys"]) == 1
    assert (made["instance"], made["transaction_timeout_ms"]) == ("node1", 10_000)
    assert made["consumer_config"] == {"session.timeout.ms": "10000"}
    assert made["progress_margin_ms"] == 2500


@pytest.mark.parametrize(
    "setting",
    [
        "isolation.level=read_uncommitted",
        "enable.auto.commit=true",
        "auto.offset.reset=latest",
        "group.id=other",
    ],
)
def test_route_command_refuses_a_consumer_setting_that_exactly_once_needs(
    setting: str, capsys: pytest.CaptureFixture[str]
) -> None:
    argv = ["route", "--bootstrap", "b:9092", "--config-topic", "c", "--watchdog-s", "0"]
    argv += ["--consumer-config", setting]
    assert run_router(build_parser().parse_args(argv)) == EXIT_USAGE
    err = capsys.readouterr().err
    assert f"--consumer-config may not set {setting.split('=')[0]}" in err


def test_route_command_progress_margin_defaults_to_a_second() -> None:
    args = build_parser().parse_args(["route", "--bootstrap", "b", "--config-topic", "c"])
    assert (args.progress_margin_ms, args.consumer_config) == (1000, None)


def _no_router(*args: Any, **kw: Any) -> Any:
    raise AssertionError("no router is made")


def test_route_command_closes_the_dead_letter_when_no_router_is_made(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from patternstudio.runtime import kafka

    closed: list[str] = []

    class FakeDeadLetter:
        def __init__(self, bootstrap: str, topic: str, **kw: Any) -> None:
            self.topic = topic

        def close(self) -> None:
            closed.append(self.topic)

    def refused(*args: Any, **kw: Any) -> Any:
        raise ValueError("no router")

    monkeypatch.setattr(kafka, "KafkaDeadLetter", FakeDeadLetter)
    argv = ["route", "--bootstrap", "b:9092", "--config-topic", "c", "--dead-letter-topic", "dl"]
    assert run_router(build_parser().parse_args(argv), router_factory=refused) == EXIT_USAGE
    assert closed == ["dl"]
    assert "no router" in capsys.readouterr().err

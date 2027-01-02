"""The API counts the incidents of the workers from the dead-letter topic (P13)."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Any

from patternstudio.api.incidents import IncidentReader
from patternstudio.runtime.deadletter import (
    INCIDENT_HEADER,
    encode_incident,
    incident_record,
    read_incident,
)

TOPIC = "dl"


def _incident(rule_id: str = "r1", key: str = "k", ts_ms: int = 5, kind: str = "overflow") -> Any:
    return encode_incident(incident_record(kind, rule_id, key, ts_ms))


@dataclass
class _Msg:
    partition_: int
    offset_: int
    value_: bytes | None
    headers_: list[tuple[str, bytes]] | None
    error_: Any = None

    def error(self) -> Any:
        return self.error_

    def partition(self) -> int:
        return self.partition_

    def offset(self) -> int:
        return self.offset_

    def value(self) -> bytes | None:
        return self.value_

    def headers(self) -> list[tuple[str, bytes]] | None:
        return self.headers_


@dataclass
class _Topic:
    partitions: dict[int, Any]
    error: Any = None


@dataclass
class _Metadata:
    topics: dict[str, _Topic]


@dataclass
class _Cluster:
    """Partitions of the dead-letter topic (``None``: no topic) and what each consumer did."""

    logs: dict[int, list[tuple[bytes | None, list[tuple[str, bytes]] | None]]] | None = None
    consumers: list[_Consumer] = field(default_factory=list)
    fail_consume: int = 0  # the next calls of consume that raise

    def produce(self, partition: int, record: Any) -> None:
        assert self.logs is not None
        self.logs.setdefault(partition, []).append(record)

    def factory(self, conf: dict[str, Any]) -> _Consumer:
        consumer = _Consumer(self, conf)
        self.consumers.append(consumer)
        return consumer


class _Consumer:
    def __init__(self, cluster: _Cluster, conf: dict[str, Any]) -> None:
        self.cluster = cluster
        self.conf = conf
        self.positions: dict[int, int] = {}
        self.closed = False

    def list_topics(self, topic: str, timeout: float) -> _Metadata:
        logs = self.cluster.logs
        if logs is None:
            return _Metadata({topic: _Topic({}, error="UNKNOWN_TOPIC_OR_PART")})
        return _Metadata({topic: _Topic(dict.fromkeys(logs))})

    def assign(self, parts: list[Any]) -> None:
        for tp in parts:
            self.positions[tp.partition] = max(tp.offset, 0)

    def consume(self, num_messages: int, timeout: float) -> list[_Msg]:
        if self.cluster.fail_consume:
            self.cluster.fail_consume -= 1
            raise RuntimeError("broken")
        out: list[_Msg] = []
        for p, at in sorted(self.positions.items()):
            log = (self.cluster.logs or {}).get(p, [])
            for offset in range(at, len(log)):
                value, headers = log[offset]
                out.append(_Msg(p, offset, value, headers))
            self.positions[p] = len(log)
        if not out:
            time.sleep(0.001)
        return out

    def close(self) -> None:
        self.closed = True


def _reader(cluster: _Cluster, **kw: Any) -> IncidentReader:
    return IncidentReader(
        "b:9092",
        TOPIC,
        consumer_factory=cluster.factory,
        poll_s=0.001,
        retry_s=0.005,
        refresh_s=0.005,
        **kw,
    )


def _until(check: Any, timeout_s: float = 5.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not check():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.005)


def test_counts_by_rule_with_the_newest_time() -> None:
    reader = _reader(_Cluster())
    for rec in (_incident(ts_ms=5), _incident(key="j", ts_ms=9), _incident("r2", ts_ms=3)):
        assert reader.take(*rec)
    assert reader.counts("r1") == (2, 9)
    assert reader.counts("r2") == (1, 3)
    assert reader.counts("r3") == (0, None)


def test_a_repeat_after_a_takeover_counts_once() -> None:
    reader = _reader(_Cluster())
    assert reader.take(*_incident())
    assert not reader.take(*_incident())  # the same event overflowed again on the new owner
    assert reader.take(*_incident(ts_ms=6))
    assert reader.counts("r1") == (2, 6)


def test_the_memory_of_repeats_is_bounded() -> None:
    reader = _reader(_Cluster(), max_seen=2)
    for ts in (1, 2, 3):
        reader.take(*_incident(ts_ms=ts))
    assert reader.take(*_incident(ts_ms=1))  # forgotten: counted again
    assert reader.counts("r1") == (4, 3)


def test_refused_events_other_kinds_and_unreadable_records_are_passed_over() -> None:
    reader = _reader(_Cluster())
    value, headers = _incident()
    assert not reader.take(value, [("reason", b"not JSON")])  # a refused event that looks alike
    assert not reader.take(value, None)
    assert not reader.take(*_incident(kind="later_kind"))  # not a kind of this reader
    for bad in (b"{", b"[]", b'{"kind":"overflow"}', b'{"kind":"other","rule_id":"r1"}', b""):
        assert not reader.take(bad, headers)
    bad_ts = b'{"kind":"overflow","rule_id":"r1","key":"k","ts_ms":"5"}'
    assert not reader.take(bad_ts, headers)
    assert reader.counts("r1") == (0, None)
    assert reader.unreadable == 6


def test_an_incident_too_deep_to_read_is_none() -> None:
    assert read_incident(b"[" * 200_000, [(INCIDENT_HEADER, b"overflow")]) is None


def test_the_reader_is_generic_over_kinds() -> None:
    reader = _reader(_Cluster(), kinds=("overflow", "state_shed"))
    reader.take(*_incident(kind="state_shed", ts_ms=4))
    assert reader.counts("r1", "state_shed") == (1, 4)
    assert reader.counts("r1") == (0, None)


def test_reads_the_topic_from_its_start_once_it_exists() -> None:
    cluster = _Cluster()
    reader = _reader(cluster)
    reader.start()
    try:
        _until(lambda: len(cluster.consumers) == 1)
        time.sleep(0.05)
        assert reader.counts("r1") == (0, None)  # no topic yet
        cluster.logs = {}
        cluster.produce(0, _incident(ts_ms=1))
        cluster.produce(0, (b"an event", [("reason", b"bad")]))
        _until(lambda: reader.counts("r1") == (1, 1))
        cluster.produce(1, _incident(ts_ms=2))  # a new partition
        _until(lambda: reader.counts("r1") == (2, 2))
        conf = cluster.consumers[0].conf
        assert conf["auto.offset.reset"] == "earliest" and conf["enable.auto.commit"] is False
    finally:
        reader.stop()
    assert cluster.consumers[-1].closed


def test_a_failing_client_is_replaced_and_goes_on_where_it_was() -> None:
    cluster = _Cluster(logs={0: [_incident(ts_ms=1)]})
    reader = _reader(cluster)
    reader.start()
    try:
        _until(lambda: reader.counts("r1") == (1, 1))
        cluster.fail_consume = 1
        cluster.produce(0, _incident(ts_ms=2))
        _until(lambda: reader.counts("r1") == (2, 2))
        _until(lambda: len(cluster.consumers) == 2)
        assert cluster.consumers[0].closed
        assert cluster.consumers[1].positions[0] == 2
    finally:
        reader.stop()
    assert not any(t.name == "patternstudio-incidents" for t in threading.enumerate())

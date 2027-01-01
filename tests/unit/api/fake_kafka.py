"""Fake ``confluent_kafka`` clients: no broker, no network."""

from __future__ import annotations

import json
import threading
import time
import zlib
from collections import deque
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

from patternstudio.runtime.contracts import Headers

MSG_TIMED_OUT = -192
TOO_LARGE = 10
FATAL = -150


@dataclass
class Err:
    number: int
    is_fatal: bool = False

    def code(self) -> int:
        return self.number

    def name(self) -> str:
        return f"E{self.number}"

    def str(self) -> str:
        return "broker-7.internal:9092 refused sasl.password=hunter2"

    def fatal(self) -> bool:
        return self.is_fatal


class Producer:
    """``poll`` serves the queued delivery reports. ``fail(topic, key, value)`` returns the error
    code of a message or ``None``; ``stuck`` keeps every message queued."""

    def __init__(self, conf: dict[str, Any], cluster: Cluster) -> None:
        self.conf = conf
        self.cluster = cluster
        self.queue: deque[tuple[str, bytes, bytes | None, Any, Headers]] = deque()
        self.lock = threading.Lock()

    def produce(
        self,
        topic: str,
        key: bytes,
        value: bytes | None,
        on_delivery: Any,
        headers: list[tuple[str, bytes | None]],
    ) -> None:
        if self.cluster.produce_error is not None:
            raise self.cluster.produce_error
        with self.lock:
            if len(self.queue) >= self.cluster.capacity:
                raise BufferError("Local: Queue full")
            self.queue.append((topic, key, value, on_delivery, tuple(headers)))

    def poll(self, timeout: float = 0) -> int:
        if self.cluster.stuck:
            time.sleep(min(timeout, 0.01))
            return 0
        with self.lock:
            batch = [m for m in self.queue if not self.cluster.silent_for(m[0], m[1])]
            self.queue = deque(m for m in self.queue if self.cluster.silent_for(m[0], m[1]))
        if not batch and self.queue:
            time.sleep(min(timeout, 0.01))
        for topic, key, value, report, headers in batch:
            code = self.cluster.fail(topic, key, value)
            if code is None:
                self.cluster.sent.append((topic, key, value))
                self.cluster.headers.append(headers)
                report(None, Msg(value, len(self.cluster.topic(topic)) - 1))
            else:
                report(Err(code, code == FATAL), None)
        return len(batch)

    def __len__(self) -> int:
        return len(self.queue)

    def list_topics(self, topic: str, timeout: float) -> Any:
        self.cluster.looks += 1
        count = self.cluster.partitions
        if count is None:
            raise RuntimeError("broker-7 hunter2")
        meta = SimpleNamespace(error=None, partitions=dict.fromkeys(range(count)))
        return SimpleNamespace(topics={topic: meta})

    def flush(self, timeout: float = -1) -> int:
        self.poll(0)
        return len(self.queue)


@dataclass
class Part:
    topic: str
    partition: int
    offset: int = -1001
    error: Any = None


def _ts_of(body: bytes | None) -> int:
    try:
        ts = json.loads(body or b"").get("ts_ms", 0)
    except (ValueError, AttributeError):
        return 0
    return ts if type(ts) is int else 0


@dataclass
class Msg:
    body: bytes | None
    at: int = 0
    err: Err | None = None

    def error(self) -> Err | None:
        return self.err

    def value(self) -> bytes | None:
        return self.body

    def partition(self) -> int:
        return 0

    def offset(self) -> int:
        return self.at


class Consumer:
    """Reads one partition of alerts from the cluster; the first ``poll`` assigns it."""

    def __init__(self, conf: dict[str, Any], cluster: Cluster) -> None:
        self.conf = conf
        self.cluster = cluster
        self.position: int | None = None
        self.closed = False
        self.on_assign: Any = None
        self.empty = cluster.empty_assignments > 0  # the group gives it nothing
        cluster.empty_assignments -= self.empty
        self.told_empty = False

    def subscribe(self, topics: list[str], on_assign: Any) -> None:
        self.topics, self.on_assign = topics, on_assign

    def get_watermark_offsets(
        self, part: Part, timeout: float, cached: bool = False
    ) -> tuple[int, int]:
        if part.topic == "ru":
            if self.cluster.rules_end is None:
                raise RuntimeError("unknown topic")
            return 0, self.cluster.rules_end
        return 0, len(self.cluster.alerts)

    def assign(self, parts: list[Part]) -> None:
        if parts:
            self.position = parts[0].offset

    def offsets_for_times(self, parts: list[Part], timeout: float) -> list[Part]:
        """For a readback (R24): the first alert whose ``ts_ms`` is at least the time asked for."""
        self.cluster.time_searches += 1
        out = []
        for part in parts:
            times = [_ts_of(body) for body in self.cluster.alerts]
            found = next((i for i, ts in enumerate(times) if ts >= part.offset), -1)
            out.append(Part(part.topic, part.partition, found))
        return out

    def poll(self, timeout: float) -> Msg | None:
        if not self.cluster.assignable:
            time.sleep(0.005)
            return None
        if self.empty:
            if not self.told_empty:
                self.told_empty = True
                self.on_assign(self, [])
            time.sleep(0.005)
            return None
        if self.position is None:
            if self.on_assign is None:  # a readback that has nothing to read
                return None
            self.on_assign(self, [Part(self.topics[0], 0)])
        if self.cluster.poll_script:
            step = self.cluster.poll_script.popleft()
            if isinstance(step, Exception):
                raise step
            return Msg(None, err=step)
        assert self.position is not None
        if self.position < len(self.cluster.alerts):
            self.position += 1
            return Msg(self.cluster.alerts[self.position - 1], self.position - 1)
        time.sleep(0.005)
        return None

    def list_topics(self, topic: str, timeout: float) -> Any:
        count = self.cluster.partitions
        if count is None:
            raise RuntimeError("broker-7 hunter2")
        meta = SimpleNamespace(error=None, partitions=dict.fromkeys(range(count)))
        return SimpleNamespace(topics={topic: meta})

    def close(self) -> None:
        self.closed = True


class Cluster:
    """What the fake clients share."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, bytes, bytes | None]] = []
        self.headers: list[Headers] = []  # of each message of ``sent``
        self.alerts: list[bytes] = []
        self.producers: list[Producer] = []
        self.consumers: list[Consumer] = []
        self.poll_script: deque[Exception | Err] = deque()
        self.codes: dict[bytes, int] = {}  # error code by message key
        self.fail_all: int | None = None
        self.produce_error: Exception | None = None
        self.stuck = False
        self.assignable = True
        self.capacity = 1000
        self.rules_end: int | None = 0  # None: the topic does not exist
        self.partitions: int | None = 1  # of every topic; None: the broker does not say
        self.dead: set[int] = set()  # partitions of the events topic without a leader
        self.silent: set[int] = set()  # the same, and their messages have not timed out yet
        self.looks = 0  # how often the partitions were asked for
        self.empty_assignments = 0  # so many new consumers get no partition
        self.time_searches = 0  # calls of offsets_for_times

    def sent_after(self, done: int) -> list[tuple[str, bytes, bytes | None]]:
        """The messages delivered after the first ``done`` (``scripts/console_demo.py`` uses it)."""
        return self.sent[done:]

    def silent_for(self, topic: str, key: bytes) -> bool:
        count = self.partitions
        return topic == "ev" and bool(count) and zlib.crc32(key) % (count or 1) in self.silent

    def fail(self, topic: str, key: bytes, value: bytes | None) -> int | None:
        if topic == "ev" and self.partitions and zlib.crc32(key) % self.partitions in self.dead:
            return MSG_TIMED_OUT
        return self.fail_all if self.fail_all is not None else self.codes.get(key)

    def producer(self, conf: dict[str, Any]) -> Producer:
        self.producers.append(Producer(conf, self))
        return self.producers[-1]

    def consumer(self, conf: dict[str, Any]) -> Consumer:
        self.consumers.append(Consumer(conf, self))
        return self.consumers[-1]

    def topic(self, name: str) -> list[tuple[bytes, Any]]:
        """``(key, decoded value)`` of what was delivered to ``name``."""
        return [
            (key, None if value is None else json.loads(value))
            for topic, key, value in self.sent
            if topic == name
        ]

    def alert(self, match_id: str, **extra: Any) -> None:
        doc = {"match_id": match_id, "rule_id": "r", "ts_ms": 1, **extra}
        self.alerts.append(json.dumps(doc).encode())

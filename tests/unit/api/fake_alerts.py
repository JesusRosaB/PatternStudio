"""An alerts topic with several partitions, behind fake Kafka consumers. No broker, no network."""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Collection
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

from patternstudio.runtime.kafka import _TopicPartition
from patternstudio.runtime.kafka_probe import View

from .fake_kafka import Err

TOPIC = "al"
EOF_CODE = -191
OUT_OF_RANGE = -140  # _AUTO_OFFSET_RESET


@dataclass
class Msg:
    part: int
    at: int
    body: bytes | None = None
    err: Err | None = None

    def error(self) -> Err | None:
        return self.err

    def value(self) -> bytes | None:
        return self.body

    def partition(self) -> int:
        return self.part

    def offset(self) -> int:
        return self.at

    def timestamp(self) -> tuple[int, int]:
        return 2, json.loads(self.body or b"{}").get("written", 0)


class AlertTopic:
    """``None`` in ``logs`` is the marker of a transaction: it has an offset, and no consumer sees
    it."""

    def __init__(self, partitions: int = 3, topic_id: str = "topic-A") -> None:
        self.logs: list[list[bytes | None]] = [[] for _ in range(partitions)]
        self.low = [0] * partitions
        self.topic_id: str | None = topic_id
        self.conclusive = True
        self.count = 0
        self.consumers: list[Consumer] = []
        self.hold_replays = False
        self.hold_reader = False
        self.fail_replays = 0  # so many polls of a replay fail
        self.empty_assignments = 0  # so many new readers of the group get no partition
        self.time_searches = 0  # calls of offsets_for_times
        self.asked: list[int] = []  # the time of each of them
        self.lock = threading.RLock()

    def add(self, p: int = 0, rule_id: str = "r", **extra: Any) -> str:
        """The ``match_id`` of a new alert."""
        with self.lock:
            self.count += 1
            name = f"m{self.count}"
            # the record time is ``ts_ms``, as a worker of 3.0 writes it (V6)
            doc = {"match_id": name, "rule_id": rule_id, "ts_ms": self.count, "written": self.count}
            self.logs[p].append(json.dumps(doc | extra).encode())
            return name

    def copy(self, match_id: str, p: int | None = None) -> None:
        """A copy of the alert ``match_id`` at the end of partition ``p`` (its own by default), as
        a worker writes it again after a crash: the same record, with the same times."""
        with self.lock:
            for q, log in enumerate(self.logs):
                for body in log:
                    if body is not None and json.loads(body)["match_id"] == match_id:
                        self.logs[q if p is None else p].append(body)
                        return
        raise KeyError(match_id)

    def write(self, doc: dict[str, Any]) -> int:
        """An alert as it is, on the partitions in turn (``scripts/console_demo.py`` uses it); its
        partition."""
        with self.lock:
            self.count += 1
            p = self.count % len(self.logs)
            self.logs[p].append(json.dumps(doc).encode())
            return p

    def fill(self, n: int) -> list[str]:
        """``n`` alerts, one partition after the other."""
        return [self.add(i % len(self.logs)) for i in range(n)]

    def marker(self, p: int = 0) -> None:
        with self.lock:
            self.logs[p].append(None)

    def forget(self, *low: int) -> None:
        """What retention does."""
        with self.lock:
            self.low = list(low)

    def add_partition(self) -> None:
        with self.lock:
            self.low.append(0)
            self.logs.append([])

    def create_again(self, topic_id: str, partitions: int = 3) -> None:
        with self.lock:
            self.logs = [[] for _ in range(partitions)]
            self.low = [0] * partitions
            self.topic_id = topic_id

    def consumer(self, conf: dict[str, Any]) -> Consumer:
        made = Consumer(conf, self)
        self.consumers.append(made)
        return made

    def replay_clients(self, since: int = 0) -> list[Consumer]:
        """The temporary consumers made after the first ``since`` consumers, readbacks left out."""
        return [c for c in self.consumers[since:] if c.on_assign is None and not c.read_back]

    @property
    def replays(self) -> list[Consumer]:
        """The temporary consumers that are open, readbacks (R24) left out."""
        return [
            c
            for c in list(self.consumers)
            if c.on_assign is None and not c.closed and not c.read_back
        ]

    def look(self, parts: Collection[tuple[str, int]]) -> View:
        with self.lock:
            ends = {(t, p): len(self.logs[p]) for t, p in parts if p < len(self.logs)}
            started = time.monotonic()
            return View(started, self.conclusive, ends, {}, self.topic_id, {}, frozenset(ends))


class Consumer:
    def __init__(self, conf: dict[str, Any], topic: AlertTopic) -> None:
        self.conf, self.topic = conf, topic
        self.on_assign: Any = None
        self.closed = False
        self.at: dict[int, int] = {}
        self.told: dict[int, int] = {}  # the end that was reported
        self.assigned = 0
        self.turn = 0
        self.empty = False  # the group gives it nothing
        self.read_back = False  # it was asked for offsets by time: it reads back (R24)

    def subscribe(self, topics: list[str], on_assign: Any) -> None:
        self.on_assign = on_assign
        with self.topic.lock:
            self.empty = self.topic.empty_assignments > 0
            self.topic.empty_assignments -= self.empty

    def list_topics(self, topic: str, timeout: float) -> Any:
        with self.topic.lock:
            found = SimpleNamespace(
                partitions=dict.fromkeys(range(len(self.topic.logs))), error=None
            )
        return SimpleNamespace(topics={topic: found})

    def get_watermark_offsets(self, part: Any, timeout: float, cached: bool) -> tuple[int, int]:
        with self.topic.lock:
            return self.topic.low[part.partition], len(self.topic.logs[part.partition])

    def offsets_for_times(self, parts: list[Any], timeout: float) -> list[Any]:
        """The first offset whose record time (``written``) is at least the one asked for; -1 if
        none is."""
        out = []
        self.read_back = True
        with self.topic.lock:
            self.topic.time_searches += 1
            self.topic.asked.append(parts[0].offset if parts else -1)
            for part in parts:
                log, low = self.topic.logs[part.partition], self.topic.low[part.partition]
                times = [
                    (i, json.loads(log[i]).get("written", 0))
                    for i in range(low, len(log))
                    if log[i]
                ]
                found = next((i for i, written in times if written >= part.offset), -1)
                out.append(_TopicPartition(TOPIC, part.partition, found))
        return out

    def assign(self, parts: list[Any]) -> None:
        self.at = {part.partition: part.offset for part in parts}
        self.told = {}

    def poll(self, timeout: float) -> Msg | None:
        assert not self.closed
        msg = self._next()
        if msg is None:
            time.sleep(min(timeout, 0.005))
        return msg

    def _next(self) -> Msg | None:
        with self.topic.lock:
            count = len(self.topic.logs)
            if self.on_assign is not None and self.assigned != count:
                self.assigned = count
                parts = [] if self.empty else [_TopicPartition(TOPIC, p) for p in range(count)]
                self.on_assign(self, parts)
            if self.on_assign is None:
                if self.topic.fail_replays:
                    self.topic.fail_replays -= 1
                    raise RuntimeError("broker-7.internal hunter2")
                if self.topic.hold_replays and not self.read_back:  # not a readback (R24)
                    return None
            elif self.topic.hold_reader:
                return None
            for _ in range(count):
                self.turn = (self.turn + 1) % count
                if self.turn in self.at and (msg := self._of(self.turn)) is not None:
                    return msg
            return None

    def _of(self, p: int) -> Msg | None:
        log = self.topic.logs[p]
        if not self.topic.low[p] <= self.at[p] <= len(log):
            del self.at[p]
            return Msg(p, 0, err=Err(OUT_OF_RANGE))
        while self.at[p] < len(log):
            self.at[p] += 1
            body = log[self.at[p] - 1]
            if body is not None:
                return Msg(p, self.at[p] - 1, body)
        if self.conf.get("enable.partition.eof") and self.told.get(p) != len(log):
            self.told[p] = len(log)
            return Msg(p, len(log), err=Err(EOF_CODE))
        return None

    def close(self) -> None:
        self.closed = True

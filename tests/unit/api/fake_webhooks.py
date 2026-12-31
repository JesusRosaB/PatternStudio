"""The webhooks topic and its consumer group, behind fake Kafka clients. No broker, no network.

The group rebalances like Kafka's eager protocol: all members give up what they have before any gets
something new, and a member that does not answer is left out.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

from patternstudio.api.webhook_progress import Progress, partition_of
from patternstudio.runtime.kafka import _TopicPartition

from .fake_alerts import EOF_CODE, Msg
from .fake_kafka import Err

TOPIC = "wh"
UNKNOWN_MEMBER = 25
DENIED = 29  # TOPIC_AUTHORIZATION_FAILED
FATAL = -150
DEPLOYMENT = "cfg"
"""The config topic whose name the records have."""


def key_of(webhook_id: str, deployment: str = DEPLOYMENT) -> bytes:
    return f"{deployment}/{webhook_id}".encode()


class Record(Msg):
    name: bytes = b""

    def key(self) -> bytes:
        return self.name


class WebhookTopic:
    def __init__(self, partitions: int = 4) -> None:
        self.logs: list[list[tuple[bytes, bytes | None]]] = [[] for _ in range(partitions)]
        self.written_at: list[tuple[float, str]] = []  # by producers, not by a test
        self.members: list[Member] = []  # of the group
        self.consumers: list[Member] = []
        self.producers: list[Producer] = []
        self.denied = False  # nobody may write
        self.blind = 0  # so many new members are never given a partition
        self.calls_in_callbacks: list[str] = []  # that the real client does not survive
        self.lock = threading.RLock()

    def write(
        self, webhook_id: str, progress: Progress | None, deployment: str = DEPLOYMENT
    ) -> None:
        """What a test, or an owner that was replaced, writes."""
        value = None if progress is None else progress.encode()
        with self.lock:
            log = self.logs[partition_of(webhook_id, len(self.logs))]
            log.append((key_of(webhook_id, deployment), value))

    def records(self, webhook_id: str, deployment: str = DEPLOYMENT) -> list[Progress | None]:
        with self.lock:
            log = list(self.logs[partition_of(webhook_id, len(self.logs))])
        return [
            None if value is None else Progress.decode(value)
            for key, value in log
            if key == key_of(webhook_id, deployment)
        ]

    def consumer(self, conf: dict[str, Any]) -> Member:
        made = Member(conf, self)
        self.consumers.append(made)
        return made

    def producer(self, conf: dict[str, Any]) -> Producer:
        made = Producer(self)
        self.producers.append(made)
        return made

    def rebalance(self) -> None:
        with self.lock:
            for member in self.members:
                member.ready = False

    def evict(self, member: Member) -> None:
        """Its session timed out."""
        with self.lock:
            if member in self.members:
                self.members.remove(member)
                member.lost = True
                self.rebalance()

    def share_out(self) -> None:
        """Once every member is ready. A blind member gets nothing, and what it would get has no
        owner if no other member can take it."""
        with self.lock:
            if self.members and all(m.ready for m in self.members):
                seeing = [m for m in self.members if not m.blind]
                for member in self.members:
                    member.offered = []
                for i, member in enumerate(seeing):
                    member.offered = list(range(i, len(self.logs), len(seeing)))

    def group(self) -> tuple[int, int] | None:
        """What the brokers say about the group: partitions, and how many have an owner."""
        with self.lock:
            if any(not m.ready or m.offered is not None for m in self.members):
                return None  # a rebalance
            owned = {p for m in self.members for p in m.owned or ()}
            return len(self.logs), len(owned)


class Member:
    def __init__(self, conf: dict[str, Any], topic: WebhookTopic) -> None:
        self.conf, self.topic = conf, topic
        self.callbacks: dict[str, Callable[[Any, list[Any]], None]] = {}
        self.at: dict[int, int] = {}
        self.told: dict[int, int] = {}
        self.ready = False  # gave up its partitions, waits for new ones
        self.offered: list[int] | None = None
        self.owned: list[int] | None = None
        self.lost = False
        self.cut_off = False  # no answer reaches it, and none of its requests gets out
        self.answers: deque[tuple[Any, list[Any]]] = deque()
        self.unanswered: list[list[Any]] = []
        self.closed = False
        self.in_callback = False
        self.blind = topic.blind > 0
        topic.blind -= self.blind

    def list_topics(self, topic: str, timeout: float) -> Any:
        # confluent-kafka forgets the poll that runs the callback: its next callback in that poll
        # (a log line, an error, a commit) finds no call state, and the process aborts
        if self.in_callback:
            self.topic.calls_in_callbacks.append("list_topics")
            raise RuntimeError("list_topics in a callback of the same client")
        found = SimpleNamespace(partitions=dict.fromkeys(range(len(self.topic.logs))), error=None)
        return SimpleNamespace(topics={topic: found} if self.topic.logs else {})

    def subscribe(self, topics: list[str], **callbacks: Any) -> None:
        self.callbacks = callbacks
        with self.topic.lock:
            self.topic.members.append(self)
            self.topic.rebalance()

    def commit(self, offsets: list[Any], asynchronous: bool) -> None:
        assert asynchronous, "a commit that waits would hold up the group"
        with self.topic.lock:
            if self.cut_off:
                self.unanswered.append(offsets)
            else:
                self._answer(offsets)

    def _answer(self, offsets: list[Any]) -> None:
        known = self in self.topic.members
        self.answers.append((None if known else Err(UNKNOWN_MEMBER), offsets))

    def reconnect(self) -> None:
        with self.topic.lock:
            self.cut_off = False
            for offsets in self.unanswered:
                self._answer(offsets)
            self.unanswered = []

    def assign(self, parts: list[Any]) -> None:
        self.at = {part.partition: max(0, part.offset) for part in parts}
        self.told = {}

    def unassign(self) -> None:
        self.at = {}

    def poll(self, timeout: float) -> Any:
        assert not self.closed
        msg = None if self.cut_off else self._next()
        if msg is None:
            time.sleep(min(timeout, 0.005))
        return msg

    def _call(self, callback: Callable[..., None], *args: Any) -> None:
        self.in_callback = True
        try:
            callback(*args)
        finally:
            self.in_callback = False

    def _give_up(self, how: str) -> None:
        if self.owned is not None:
            parts = [_TopicPartition(TOPIC, p) for p in self.owned]
            self.owned = None
            self._call(self.callbacks[how], self, parts)
        self.at = {}

    def _next(self) -> Any:
        if self.answers:
            self._call(self.conf["on_commit"], *self.answers.popleft())
        if self.lost:
            self._give_up("on_lost")
            self.lost = False
            with self.topic.lock:
                self.topic.members.append(self)
                self.topic.rebalance()
        if self in self.topic.members and not self.ready and self.offered is None:
            self._give_up("on_revoke")
            self.ready = True
            self.topic.share_out()
        if self.offered is not None:
            parts, self.offered, self.owned = self.offered, None, list(self.offered)
            self._call(
                self.callbacks["on_assign"], self, [_TopicPartition(TOPIC, p) for p in parts]
            )
        with self.topic.lock:
            for p in sorted(self.at):
                log = self.topic.logs[p]
                if self.at[p] < len(log):
                    key, value = log[self.at[p]]
                    self.at[p] += 1
                    msg = Record(p, self.at[p] - 1, value)
                    msg.name = key
                    return msg
                if self.told.get(p) != len(log):
                    self.told[p] = len(log)
                    return Msg(p, len(log), err=Err(EOF_CODE))
        return None

    def close(self) -> None:
        if self.closed:
            return
        self._give_up("on_revoke")
        self.closed = True
        with self.topic.lock:
            if self in self.topic.members:
                self.topic.members.remove(self)
                self.topic.rebalance()


class Producer:
    def __init__(self, topic: WebhookTopic) -> None:
        self.topic = topic
        self.reports: deque[Any] = deque()
        self.failing = 0  # so many messages are not delivered
        self.broken = False  # as the idempotent producer after such an error

    def produce(
        self, topic: str, *, key: bytes, value: bytes | None, partition: int, on_delivery: Any
    ) -> None:
        with self.topic.lock:
            if self.topic.denied:
                self.reports.append(lambda: on_delivery(Err(DENIED), None))
                self.broken = True
                return
            if self.failing:
                self.failing -= 1
                self.reports.append(lambda: on_delivery(Err(-192), None))
                return
            self.topic.logs[partition].append((key, value))
            self.topic.written_at.append((time.monotonic(), key.decode()))
            self.reports.append(lambda: on_delivery(None, None))

    def poll(self, timeout: float) -> int:
        while self.reports:
            self.reports.popleft()()
        if self.broken:
            raise RuntimeError(Err(DENIED if self.topic.denied else FATAL))
        return 0

    def flush(self, timeout: float) -> int:
        self.poll(0)
        return 0

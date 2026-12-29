"""Webhooks of several instances: each one is delivered by one instance at a time (design 6.5).

**Who delivers.** The instances read the webhooks topic as one consumer group. A webhook belongs to
the partition :func:`~patternstudio.api.webhook_progress.partition_of`, and the owner of that
partition delivers it. If an instance dies, Kafka gives its partitions to the others.

**From where.** The same partition holds how far each webhook got. A new owner reads it first and
goes on from there; a webhook without a record begins at the ``start`` in its definition. Progress
is written after a delivery, at most once per second and webhook, and when the partition is given
away. So an alert can be sent twice, always with the same ``Idempotency-Key`` (its ``match_id``),
but none is left out.

**An owner that was replaced and does not know it** can only repeat deliveries. To keep that short,
nothing is sent unless the group has confirmed the membership within the session timeout. The proof
is an answered commit: the broker refuses it from a member that is no longer in the group. The
offset that is committed means nothing and is never read.

**Threads.** One thread serves the group and writes the progress. It never waits for a receiver, so
the limits of Kafka for the time between two polls do not depend on receivers. Each webhook has a
thread of its own that reads the alerts from :class:`~patternstudio.api.alert_log.AlertLog`. If they
are no longer in memory they come through a temporary consumer; at most ``MAX_REPLAYS`` webhooks
have one, the others wait for their turn. One whose receiver fails gives its consumer back.

**Failures.** An attempt that may succeed later (no answer, 5xx, 408, 425, 429) is repeated after 1
s, 2 s and so on up to 5 min, for an hour (:class:`Retry`). Then the alert is dropped and counted,
and the next one follows. Any other answer than 2xx drops it at once. After a change of owner the
hour begins again.

Logs name the webhook by its id, never its address, headers or what a receiver answered.
"""

from __future__ import annotations

import json
import logging
import re
import socket
import threading
import time
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from functools import partial
from typing import Any
from urllib.parse import quote

from patternstudio.api.alert_log import AlertLog, LogStream, bounded
from patternstudio.api.backend import AlertsNotRead, StreamStep
from patternstudio.api.config_records import ConfigState, WebhookDefinition
from patternstudio.api.cursor import Cursor
from patternstudio.api.metrics import WEBHOOK_OUTCOMES
from patternstudio.api.ssrf import Resolver, resolve_webhook_url
from patternstudio.api.webhook_progress import Progress, partition_of
from patternstudio.runtime.contracts import SourceError
from patternstudio.runtime.kafka import (
    AUTHORIZATION_CODES,
    CONSUMER_TOLERATED,
    ERR_FATAL,
    ERR_PARTITION_EOF,
    OFFSET_BEGINNING,
    ClientFactory,
    ConfigReader,
    TopicPartitionFactory,
    _clients,
    _close_quietly,
    _code,
    _config_reader,
    _error_text,
    _exc_code,
    _is_fatal,
    check_topic_keeps_everything,
)
from patternstudio.runtime.kafka_calls import BoundedCalls, ClientHungError
from patternstudio.runtime.kafka_config import principal
from patternstudio.runtime.kafka_logs import LogLimit, left_out
from patternstudio.runtime.webhook import Blocked, Endpoint, Sender

log = logging.getLogger("patternstudio.api")

__all__ = ["GROUP", "MAX_REPLAYS", "Retry", "WebhookDelivery", "WebhookStats"]

GROUP = "patternstudio-api-webhooks"
MAX_REPLAYS = 4
"""Webhooks of one instance that read old alerts from the topic at the same time."""
TURN_S = 60.0
"""After so long a webhook gives its temporary consumer to one that waits."""
SESSION_S = 10.0
MAX_POLL_S = 30.0
"""A client that hangs keeps its partitions for so long. The thread of the group polls far more
often."""
_CALL_S = 5.0
_FLUSH_S = 2.0
_GRACE_S = 10.0
_NO_ANSWER_S = 60.0  # to a commit: then the client is replaced
_READ_S = 0.25
_BATCH = 500
_RETRY_4XX = frozenset((408, 425, 429))
_PLAIN = re.compile(r"[!-~]+")


@dataclass(frozen=True)
class Retry:
    """Waits between the attempts for one alert: ``first_s``, then twice as long each time, at most
    ``max_s``. The last attempt is ``give_up_s`` after the first one."""

    first_s: float = 1.0
    max_s: float = 300.0
    give_up_s: float = 3600.0

    def wait_s(self, failures: int, elapsed_s: float) -> float | None:
        """After so many failed attempts; ``None``: give up."""
        left = self.give_up_s - elapsed_s
        if left <= 0:
            return None
        return min(self.first_s * 2.0 ** min(failures - 1, 60), self.max_s, left)


@dataclass(frozen=True)
class WebhookStats:
    """Of one webhook, since this instance started. ``queue_depth``: the alerts after its position,
    also those of rules that it does not want."""

    outcomes: Mapping[str, int]
    lost: int
    """Removed from the topic before they were delivered; at most so many were for this webhook."""
    queue_depth: int
    oldest_undelivered_s: float

    @property
    def dropped(self) -> int:
        return sum(n for outcome, n in self.outcomes.items() if outcome != "sent")

    def counters(self) -> dict[str, int]:
        return {**self.outcomes, "lost": self.lost, "queue_depth": self.queue_depth}


class _Counts:
    """Kept while another instance delivers, so that a counter never goes back."""

    def __init__(self) -> None:
        self.outcomes = dict.fromkeys(WEBHOOK_OUTCOMES, 0)
        self.lost = 0


class _Turns:
    """Who may read old alerts from the topic: first come, first served."""

    def __init__(self, places: int, turn_s: float, clock: Callable[[], float]) -> None:
        self._places = places
        self._turn_s = turn_s
        self._clock = clock
        self._lock = threading.Lock()
        self._since: dict[object, float] = {}
        self._queue: list[object] = []

    def _first(self, who: object) -> bool:
        return who in self._queue[: self._places - len(self._since)]

    def must_wait(self, who: object) -> bool:
        with self._lock:
            return who in self._queue and not self._first(who)

    def take(self, who: object) -> bool:
        """Whether ``who`` has a place now; if not, it is in the queue."""
        with self._lock:
            if who in self._since:
                return True
            if who not in self._queue:
                self._queue.append(who)
            if not self._first(who):
                return False
            self._queue.remove(who)
            self._since[who] = self._clock()
            return True

    def is_over(self, who: object) -> bool:
        with self._lock:
            since = self._since.get(who)
            return bool(self._queue) and since is not None and self._clock() - since >= self._turn_s

    def leave(self, who: object) -> None:
        with self._lock:
            self._since.pop(who, None)
            if who in self._queue:
                self._queue.remove(who)


@dataclass(frozen=True)
class _Tools:
    """What all webhooks of an instance share."""

    alerts: AlertLog
    state: ConfigState
    turns: _Turns
    retry: Retry
    in_contact: Callable[[], bool]
    clock: Callable[[], float]
    wait: Callable[[threading.Event, float], object]


class _Runner:
    """Delivers one webhook in a thread of its own, from ``begin`` on (``None``: from now on)."""

    def __init__(
        self,
        definition: WebhookDefinition,
        endpoint: Endpoint,
        begin: Progress | None,
        counts: _Counts,
        tools: _Tools,
    ) -> None:
        self.id = definition.id
        self.progress = begin
        """Everything before it is settled. Written by the thread of the runner only."""
        self._rule_ids = frozenset(definition.rule_ids)
        self._endpoint = endpoint
        self._counts = counts
        self._tools = tools
        self._errors = LogLimit()
        self._stream: LogStream | None = None
        self._head: dict[str, Any] | None = None  # the alert that is being delivered
        self._level_at = tools.clock()  # when nothing was left to deliver
        self._stopped = threading.Event()
        self._thread = threading.Thread(target=self._run, name=f"webhook-{self.id}", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        """No new request; one that is on its way ends by itself."""
        self._stopped.set()

    def join(self, timeout_s: float) -> None:
        self._thread.join(max(0.0, timeout_s))

    def stats(self) -> WebhookStats:
        progress, head = self.progress, self._head
        depth = 0
        # else nobody knows what is left: the alerts are not read, or the topic is a new one
        known = progress is not None and progress.topic_id == self._tools.alerts.topic_id
        if progress is not None and known:
            ends = enumerate(self._tools.alerts.positions())
            depth = sum(max(0, end - progress.offsets.get(p, 0)) for p, end in ends)
        age = 0.0
        if head is not None:
            at = head.get("emitted_at_ms")
            at = at if type(at) is int else head["ts_ms"]
            age = max(0.0, time.time() - at / 1000)
        elif depth or not known:
            age = max(0.0, self._tools.clock() - self._level_at)
        return WebhookStats(dict(self._counts.outcomes), self._counts.lost, depth, age)

    # -- the thread ---------------------------------------------------------------------------

    def _run(self) -> None:
        while not self._stopped.is_set():
            try:
                self._follow()
            except AlertsNotRead:
                self._stopped.wait(_READ_S)
            except Exception as exc:  # noqa: BLE001 - the thread must outlive any error
                more = self._errors.check(type(exc).__name__)
                if more is not None:
                    log.error(
                        "webhook %s: trying again after an error: %s%s",
                        *(self.id, type(exc).__name__, left_out(more)),
                    )
                self._stopped.wait(1.0)
            finally:
                self._close_stream()
        self._tools.turns.leave(self)

    def _close_stream(self) -> None:
        """It holds alerts in memory and perhaps a consumer: not while a receiver is down."""
        stream, self._stream = self._stream, None
        if stream is not None:
            replaying = stream.replaying
            stream.close()
            if replaying:
                self._tools.turns.leave(self)

    def _follow(self) -> None:
        """Read and deliver until a new stream is needed."""
        turns = self._tools.turns
        if turns.must_wait(self):
            self._stopped.wait(_READ_S)
            return
        before = self.progress
        begin = None if before is None else before.cursor()
        stream = self._stream = self._tools.alerts.subscribe_from(begin, counted=False)
        if stream.replaying and not turns.take(self):
            stream.close()  # first, or it would leave the queue
            self._stream = None
            return
        while self._stream is stream and not self._stopped.is_set():
            if not stream.replaying:
                turns.leave(self)
            elif self.progress != before and turns.is_over(self):
                return  # not before it got anywhere: else a slow start would never end
            step = stream.get(_READ_S)
            place = stream.place()
            if step is not None and place is not None:
                if not self._take(step, place):
                    return
            elif place is not None:
                self._move(place)
                if not stream.replaying:
                    self._level_at = self._tools.clock()
            if step is None and (stream.closed or stream.dropped):
                return

    def _take(self, step: StreamStep, place: Cursor) -> bool:
        """False if the alert is not settled."""
        if step.gap:
            self._skip(place)
        elif step.alert is None or (self._rule_ids and step.alert["rule_id"] not in self._rule_ids):
            self._move(place)
        else:
            self._head = step.alert
            try:
                if not self._deliver(step.alert):
                    return False
            finally:
                self._head = None
            self._move(place)
        return True

    def _move(self, place: Cursor) -> None:
        before = self.progress
        self.progress = Progress.at(place, 0 if before is None else before.resets)

    def _skip(self, place: Cursor) -> None:
        """Alerts between the position and ``place`` are gone."""
        before = self.progress
        if before is None:
            self._move(place)
            return
        if before.topic_id != place.topic_id:
            log.warning("webhook %s: the alerts topic is another one than before", self.id)
            self.progress = Progress.at(place, before.resets + 1)
            return
        moved = [offset - before.offsets.get(p, 0) for p, offset in enumerate(place.offsets)]
        lost = sum(max(0, n) for n in moved)
        if lost:
            self._counts.lost += lost
            log.error(
                "webhook %s: %d alerts are lost, the topic no longer had them when it was their "
                "turn (alerts of other rules count too)",
                *(self.id, lost),
            )
        back = min(moved) < 0
        if back:
            log.warning("webhook %s: the alerts topic lost its end", self.id)
        self.progress = Progress.at(place, before.resets + back)

    # -- one alert ----------------------------------------------------------------------------

    def _deliver(self, alert: Mapping[str, Any]) -> bool:
        """Try until the alert is settled, and count it. False if the runner was stopped."""
        payload = json.dumps(alert, allow_nan=False, separators=(",", ":")).encode("ascii")
        match_id = alert["match_id"]
        key = match_id if _PLAIN.fullmatch(match_id) else quote(match_id, safe="", errors="replace")
        failures = 0
        began: float | None = None
        while self._may_send():
            if began is None:
                began = self._tools.clock()
            outcome, problem = self._attempt(payload, key)
            if outcome is None:
                self._close_stream()
                failures += 1
                wait_s = self._tools.retry.wait_s(failures, self._tools.clock() - began)
                if wait_s is not None:
                    more = self._errors.check("attempt")
                    if more is not None:
                        log.warning(
                            "webhook %s: %s, trying again%s", self.id, problem, left_out(more)
                        )
                    self._tools.wait(self._stopped, wait_s)
                    continue
                outcome = "dropped_failed"
            self._counts.outcomes[outcome] += 1
            if outcome != "sent":
                log.warning("webhook %s: %s, alert dropped", self.id, problem)
            return True
        return False

    def _may_send(self) -> bool:
        """Waits until the group has confirmed that this instance is the owner."""
        while not self._stopped.is_set():
            if not self._tools.state.has_webhook(self.id):
                self.stop()
            elif self._tools.in_contact():
                return True
            else:
                self._stopped.wait(0.1)
        return False

    def _attempt(self, payload: bytes, key: str) -> tuple[str | None, str]:
        """The outcome, or ``None`` if it is worth another try; and the problem."""
        try:
            status = self._endpoint.post(payload, {"Idempotency-Key": key})
        except Blocked:
            return "dropped_blocked", "destination not allowed"
        except Exception as exc:  # noqa: BLE001 - whatever it is, it may pass
            return None, type(exc).__name__
        if 200 <= status < 300:
            return "sent", ""
        if 300 <= status < 500 and status not in _RETRY_4XX:
            return "dropped_client_error", f"HTTP {status}"
        return None, f"HTTP {status}"


@dataclass
class _Entry:
    """What the webhooks topic says of one webhook. Only the thread of the group uses it."""

    stored: Progress | None = None  # all records merged
    newest: Progress | None = None  # the last record; None: none, or it is not sure
    exists: bool = False  # the last record is no tombstone
    seen_at: float = 0.0  # when it was read
    written_at: float = float("-inf")


@dataclass
class _Member:
    """One consumer of the group."""

    consumer: Any = None
    partitions: int = 0  # of the topic
    owned: dict[int, bool] = field(default_factory=dict)  # whether its records are read
    entries: dict[int, dict[str, _Entry]] = field(default_factory=dict)  # by partition
    polled_at: float = 0.0
    contact: float = float("-inf")
    """At this time the group still had this member."""
    asked_at: float | None = None  # when the commit was sent that has no answer yet
    next_ask: float = 0.0


class _GroupError(Exception):
    """The consumer must be replaced. The text is safe to show."""


class WebhookDelivery:
    """See the module doc. For one start.

    ``alerts`` is the log of the alerts topic that the backend of this instance fills, ``state`` the
    config topic. ``confirmed_age_s``: how long ago it was sure that ``state`` holds everything; the
    progress of a webhook that is not in it is deleted only after that. ``session_s`` is the session
    timeout of the group. The factories, ``read_config``, ``resolver``, ``sender``, ``clock`` and
    ``wait`` (between two attempts) are for tests.
    """

    def __init__(
        self,
        bootstrap: str,
        webhooks_topic: str,
        alerts: AlertLog,
        state: ConfigState,
        *,
        confirmed_age_s: Callable[[], float] = lambda: 0.0,
        allow_private: bool = False,
        use_env_proxy: bool = False,
        client_config: Mapping[str, Any] | None = None,
        retry: Retry | None = None,
        session_s: float = SESSION_S,
        poll_s: float = 0.2,
        progress_every_s: float = 1.0,
        retry_s: float = 5.0,
        max_replays: int = MAX_REPLAYS,
        turn_s: float = TURN_S,
        consumer_factory: ClientFactory | None = None,
        producer_factory: ClientFactory | None = None,
        topic_partition: TopicPartitionFactory | None = None,
        read_config: ConfigReader | None = None,
        resolver: Resolver = socket.getaddrinfo,
        sender: Sender | None = None,
        clock: Callable[[], float] = time.monotonic,
        wait: Callable[[threading.Event, float], object] = threading.Event.wait,
    ) -> None:
        self.topic = webhooks_topic
        self.alerts = alerts
        self._state = state
        self._confirmed_age_s = confirmed_age_s
        self._use_env_proxy = use_env_proxy
        self._resolve = partial(resolve_webhook_url, allow_private=allow_private, resolver=resolver)
        self._sender = sender
        self._session_s = session_s
        self._poll_s = poll_s
        self._progress_every_s = progress_every_s
        self._retry_s = retry_s
        self._new_consumer, self._tp = _clients(consumer_factory, topic_partition, "Consumer")
        self._new_producer, _ = _clients(producer_factory, None, "Producer")
        config = dict(client_config or {})
        if read_config is None and consumer_factory is None:
            read_config = _config_reader(bootstrap, config, _CALL_S)
        self._read_config = read_config
        self._principal = principal(config)
        self._consumer_conf: dict[str, Any] = {
            "topic.metadata.refresh.interval.ms": 10_000,
            **bounded(config),
            "bootstrap.servers": bootstrap,
            "group.id": GROUP,
            "partition.assignment.strategy": "range",
            "session.timeout.ms": int(session_s * 1000),
            "heartbeat.interval.ms": max(1, int(session_s * 300)),
            "max.poll.interval.ms": int(max(MAX_POLL_S, session_s) * 1000),
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
            "enable.partition.eof": True,
        }
        self._producer_conf: dict[str, Any] = {
            **config,
            "bootstrap.servers": bootstrap,
            "acks": "all",
            "enable.idempotence": True,
            "message.timeout.ms": 10_000,
        }
        self._tools = _Tools(
            alerts,
            state,
            _Turns(max_replays, turn_s, clock),
            Retry() if retry is None else retry,
            self.in_contact,
            clock,
            wait,
        )
        self._calls = BoundedCalls(_GRACE_S)
        self._errors = LogLimit()
        self._stopping = threading.Event()
        self._closing = False  # nothing new is begun
        self._thread: threading.Thread | None = None
        self._member: _Member | None = None
        self._producer: Any = None
        self._checked = False
        self._lock = threading.Lock()  # guards the two below
        self._runners: dict[str, _Runner] = {}
        self._counts: dict[str, _Counts] = {}

    # -- for the others -----------------------------------------------------------------------

    def start(self) -> None:
        """Never waits for Kafka: rules and events work without the webhooks topic."""
        if self._thread is None:
            self._thread = threading.Thread(target=self._run, name="webhooks", daemon=True)
            self._thread.start()

    def stop(self, timeout_s: float) -> None:
        """Let the requests on their way end, for at most ``timeout_s``; write the progress and
        leave the group, so that another instance goes on at once."""
        until = time.monotonic() + timeout_s
        with self._lock:
            self._closing = True
            runners = list(self._runners.values())
        for runner in runners:
            runner.stop()
        for runner in runners:
            runner.join(until - time.monotonic())
        self._stopping.set()
        if self._thread is not None:
            self._thread.join(max(0.0, until - time.monotonic()) + _FLUSH_S + _CALL_S)
            if self._thread.is_alive():
                log.warning("the delivery of the webhooks did not stop in time")

    def stats(self) -> dict[str, WebhookStats]:
        """Of the webhooks that this instance delivers now."""
        with self._lock:
            runners = dict(self._runners)
        return {name: runner.stats() for name, runner in runners.items()}

    def in_contact(self) -> bool:
        """Whether the group had this member within the session timeout."""
        member = self._member
        return member is not None and time.monotonic() - member.contact < self._session_s

    # -- the thread of the group --------------------------------------------------------------

    def _run(self) -> None:
        while not self._stopping.is_set():
            member = _Member()
            hung = False
            try:
                self._join(member)
                while not self._stopping.is_set():
                    self._step(member)
            except Exception as exc:  # noqa: BLE001 - tried again with a new consumer
                hung = isinstance(exc, ClientHungError)
                self._failed(exc)
            self._leave(member, hung)
            self._stopping.wait(self._retry_s)
        producer, self._producer = self._producer, None
        if producer is not None:
            self._bounded(lambda _: producer.flush(_FLUSH_S))

    def _failed(self, exc: Exception) -> None:
        shown = isinstance(exc, (SourceError, _GroupError, ClientHungError))
        text = str(exc) if shown else type(exc).__name__
        more = self._errors.check(text)
        if more is not None:
            log.error(
                "no webhook is delivered by this instance: %s; trying again%s", text, left_out(more)
            )

    def _bounded(self, call: Callable[[float], object]) -> None:
        """For the end of a client: nothing can be done about an error."""
        try:
            self._calls.run(call, _CALL_S)
        except Exception as exc:  # noqa: BLE001
            log.warning("a client of the webhooks topic did not end well: %s", type(exc).__name__)

    def _join(self, member: _Member) -> None:
        def on_commit(err: Any, _parts: Sequence[Any]) -> None:
            asked, member.asked_at = member.asked_at, None
            if err is None and asked is not None:
                member.contact = max(member.contact, asked)

        member.consumer = self._new_consumer({**self._consumer_conf, "on_commit": on_commit})
        # before it joins: a member that does not know the partitions gets none
        member.partitions = self._calls.run(partial(self._count, member.consumer), _CALL_S)
        if not self._checked:
            check_topic_keeps_everything("webhooks", self.topic, self._read_config)
            self._checked = True
        self._member = member
        member.consumer.subscribe(
            [self.topic],
            on_assign=partial(self._assigned, member),
            on_revoke=lambda _c, _p: self._hand_over(member, write=True),
            on_lost=lambda _c, _p: self._hand_over(member, write=False),
        )

    def _count(self, consumer: Any, timeout_s: float) -> int:
        found = consumer.list_topics(self.topic, timeout=timeout_s).topics.get(self.topic)
        err = None if found is None else found.error
        if err is not None and _code(err) in AUTHORIZATION_CODES:
            raise _GroupError(self._denied(err))
        if found is None or err is not None or not found.partitions:
            raise _GroupError(f"webhooks topic {self.topic!r} does not exist")
        return len(found.partitions)

    def _denied(self, err: Any) -> str:
        return (
            f"no permission: {self._principal} needs Read and Write on topic {self.topic!r} and "
            f"Read on group {GROUP!r} ({_error_text(err)})"
        )

    def _leave(self, member: _Member, hung: bool) -> None:
        if not hung:
            self._bounded(lambda _: self._hand_over(member, write=True))
        self._hand_over(member, write=False)  # if that was not possible
        self._member = None
        if member.consumer is not None and not hung:
            self._bounded(lambda _: _close_quietly(member.consumer))

    def _step(self, member: _Member) -> None:
        for msg in self._calls.run(partial(self._poll, member), self._poll_s):
            self._read(member, msg)
        self._ask(member)
        self._look_after(member)
        if self._producer is not None:
            self._producer.poll(0)

    def _poll(self, member: _Member, timeout_s: float) -> list[Any]:
        batch: list[Any] = []
        # an assignment that arrives now was made for a member that was alive at this time
        member.polled_at = time.monotonic()
        msg = member.consumer.poll(timeout_s)
        while msg is not None and len(batch) < _BATCH:
            batch.append(msg)
            msg = member.consumer.poll(0)
        if msg is not None:
            batch.append(msg)
        return batch

    def _ask(self, member: _Member) -> None:
        """Ask the group, without waiting, whether it still has this member."""
        now = time.monotonic()
        if member.asked_at is not None:
            if now - member.asked_at > _NO_ANSWER_S:
                raise _GroupError(f"the group gave no answer for {_NO_ANSWER_S:.0f} s")
            return
        if not member.owned or now < member.next_ask:
            return
        member.asked_at, member.next_ask = now, now + self._session_s / 5
        try:
            part = self._tp(self.topic, min(member.owned), 0)
            member.consumer.commit(offsets=[part], asynchronous=True)
        except Exception as exc:  # noqa: BLE001 - as good as a refusal
            member.asked_at = None
            log.debug("a commit was not sent: %s", type(exc).__name__)

    # -- partitions ---------------------------------------------------------------------------

    def _assigned(self, member: _Member, consumer: Any, parts: list[Any]) -> None:
        if self._member is not member:
            return  # it hung and was given up
        try:
            member.partitions = self._count(consumer, _CALL_S)
        except Exception as exc:  # noqa: BLE001 - it was known a moment ago
            log.warning("the partitions of the webhooks topic: %s", type(exc).__name__)
        for part in parts:
            part.offset = OFFSET_BEGINNING
        consumer.assign(parts)
        member.owned = {part.partition: False for part in parts}
        member.entries = {part.partition: {} for part in parts}
        member.contact = member.polled_at
        member.next_ask = 0.0
        log.info("webhooks: this instance has %d of %d partitions", len(parts), member.partitions)

    def _hand_over(self, member: _Member, *, write: bool) -> None:
        """Stop what belongs to this member. ``write``: another owner can go on from here."""
        if self._member is not member:
            return
        with self._lock:
            runners, self._runners = self._runners, {}
        for runner in runners.values():
            runner.stop()
        if write and runners:
            now = time.monotonic()
            for name, runner in runners.items():
                p = partition_of(name, member.partitions)
                entry = member.entries.get(p, {}).get(name)
                if entry is not None and self._state.has_webhook(name):
                    self._write_progress(p, name, entry, runner, now)
            if self._producer is not None:
                self._producer.flush(_FLUSH_S)
        member.owned, member.entries = {}, {}

    def _read(self, member: _Member, msg: Any) -> None:
        err = msg.error()
        code = None if err is None else _code(err)
        p = msg.partition()
        if err is None:
            if p in member.entries:
                self._apply(member.entries[p], msg.key() or b"", msg.value())
        elif code == ERR_PARTITION_EOF:
            if p in member.owned:
                member.owned[p] = True
        elif code in AUTHORIZATION_CODES:
            raise _GroupError(self._denied(err))
        elif _is_fatal(err) or code not in CONSUMER_TOLERATED:
            raise _GroupError(_error_text(err))

    def _apply(self, entries: dict[str, _Entry], key: bytes, value: bytes | None) -> None:
        name = key.decode("utf-8", "replace")
        entry = entries.setdefault(name, _Entry())
        entry.seen_at = time.monotonic()
        entry.exists = value is not None
        entry.newest = None
        if value is None:
            return
        try:
            entry.newest = Progress.decode(value)
        except ValueError:
            log.warning("a progress record of webhook %r cannot be read", name[:64])
            return
        entry.stored = entry.newest if entry.stored is None else entry.stored.merge(entry.newest)

    # -- webhooks -----------------------------------------------------------------------------

    def _look_after(self, member: _Member) -> None:
        """Start and stop runners, and write what is due."""
        now = time.monotonic()
        with self._lock:
            runners = dict(self._runners)
        for definition in self._state.webhooks():
            name = definition.id
            p = partition_of(name, member.partitions)
            if name not in runners and member.owned.get(p):
                self._begin(definition, member.entries[p].setdefault(name, _Entry()))
        for name in runners:
            if not self._state.has_webhook(name):
                self._end(name)
        with self._lock:
            runners = dict(self._runners)
        for p, entries in member.entries.items():
            if not member.owned.get(p):
                continue
            for name, entry in list(entries.items()):
                if now - entry.written_at < self._progress_every_s:
                    continue
                if name in runners:
                    self._write_progress(p, name, entry, runners[name], now)
                elif (
                    entry.exists
                    and now - self._confirmed_age_s() > entry.seen_at
                    and not self._state.has_webhook(name)
                ):
                    self._write(p, name, None, entry, now)

    def _begin(self, definition: WebhookDefinition, entry: _Entry) -> None:
        begin = entry.stored
        if begin is None and definition.start is not None:
            begin = Progress.at(definition.start)
        endpoint = Endpoint(
            definition.url,
            definition.headers,
            sender=self._sender,
            resolve=self._resolve,
            use_env_proxy=self._use_env_proxy,
        )
        with self._lock:
            if self._closing:
                return
            counts = self._counts.setdefault(definition.id, _Counts())
            self._runners[definition.id] = _Runner(definition, endpoint, begin, counts, self._tools)

    def _end(self, name: str) -> None:
        """The webhook was deleted."""
        with self._lock:
            runner = self._runners.pop(name, None)
            self._counts.pop(name, None)
        if runner is not None:
            runner.stop()

    def _write_progress(
        self, p: int, name: str, entry: _Entry, runner: _Runner, now: float
    ) -> None:
        """If the topic does not say it already."""
        progress = runner.progress
        if progress is None:
            return
        if entry.stored is not None:
            progress = entry.stored.merge(progress)
        if progress != entry.newest and self._write(p, name, progress, entry, now):
            entry.stored = progress

    def _write(
        self, p: int, name: str, progress: Progress | None, entry: _Entry, now: float
    ) -> bool:
        def on_delivery(err: Any, _msg: Any) -> None:
            if err is None:
                return
            entry.newest, entry.exists = None, True  # it is written again
            more = self._errors.check("progress")
            if more is not None:
                log.warning(
                    "the progress of the webhooks is not stored, trying again: %s%s",
                    *(_error_text(err), left_out(more)),
                )

        entry.written_at = now
        try:
            if self._producer is None:
                self._producer = self._connect_producer()
            self._producer.produce(
                self.topic,
                key=name.encode(),
                value=None if progress is None else progress.encode(),
                partition=p,
                on_delivery=on_delivery,
            )
        except Exception as exc:  # noqa: BLE001 - the queue is full or the client is broken
            if _is_fatal_exception(exc):
                self._producer = None
            on_delivery(_Reason(type(exc).__name__), None)
            return False
        entry.newest, entry.exists = progress, progress is not None
        return True

    def _connect_producer(self) -> Any:
        broken: deque[Any] = deque()

        def on_error(err: Any) -> None:
            if _is_fatal(err) and broken and self._producer is broken[0]:
                self._producer = None  # it is of no use any more

        producer = self._new_producer({**self._producer_conf, "error_cb": on_error})
        broken.append(producer)
        return producer


@dataclass(frozen=True)
class _Reason:
    """Looks like a ``KafkaError`` for a message that never reached the client."""

    text: str

    def name(self) -> str:
        return self.text

    def str(self) -> str:
        return ""


def _is_fatal_exception(exc: Exception) -> bool:
    return any(_is_fatal(arg) for arg in exc.args) or _exc_code(exc) == ERR_FATAL

"""Webhooks of several instances: each one is delivered by one instance at a time (design 6.5).

**Who delivers.** The instances read the webhooks topic as one consumer group. A webhook belongs to
the partition :func:`~patternstudio.api.webhook_progress.partition_of`, and the owner of that
partition delivers it. If an instance dies, Kafka gives its partitions to the others.

**From where.** The same partition holds how far each webhook got. A new owner reads it first and
goes on from there; a webhook without a record begins at the ``start`` in its definition. Progress
is written after a delivery, at most once per second and webhook, and when the partition is given
away. So an alert can be sent twice, always with the same ``Idempotency-Key`` (its ``match_id``),
but none is left out. A repeat in the alerts topic (a worker that wrote an alert again) is never
sent: the :class:`~patternstudio.api.alert_log.AlertLog` drops it before a webhook reads it (R24).

**An owner that was replaced and does not know it** can only repeat deliveries. To keep that short,
nothing is sent unless the group has confirmed the membership within the session timeout. The proof
is an answered commit: the broker refuses it from a member that is no longer in the group. The
offset that is committed means nothing and is never read.

**An instance that is not fit to deliver** leaves the group, so that another one takes over: its
memory of the alerts topic stands still, or nobody confirms that it knows all webhooks. It joins
again when that is over. :meth:`WebhookDelivery.active` tells the metrics.

**One topic for each deployment.** The records have the name of the config topic in their key. Those
of another deployment are never read nor deleted. But the two share the consumer group, so each
delivers only a part of its webhooks: an error in the log says so.

**Threads.** One thread serves the group and writes the progress. It never waits for a receiver, so
the limits of Kafka for the time between two polls do not depend on receivers. Each webhook has a
thread of its own that reads the alerts from :class:`~patternstudio.api.alert_log.AlertLog`. If they
are no longer in memory they come through a temporary consumer; at most ``MAX_REPLAYS`` webhooks
have one, the others wait for their turn. One whose receiver fails gives its consumer back.

**Failures.** An attempt that may succeed later (no answer, 5xx, 408, 425, 429) is repeated after 1
s, 2 s and so on up to 5 min, for an hour (:class:`Retry`). Then the alert is dropped and counted,
and the next one follows. Any other answer than 2xx drops it at once. After a change of owner the
hour begins again.

**Signatures.** Each attempt is signed again, with its own time stamp, by the secrets that the
definition in the config topic has at that moment, so a rotation counts from the next attempt
(:mod:`patternstudio.runtime.webhook_signing`). A webhook without a secret (made by 2.1) is sent
unsigned, and the log says so each time an instance begins to deliver it.

Logs name the webhook by its id, never its address, headers, secret or what a receiver answered.
"""

from __future__ import annotations

import json
import logging
import socket
import threading
import time
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from functools import partial
from typing import Any

from patternstudio.api.alert_log import AlertLog, LogStream, bounded
from patternstudio.api.backend import AlertsNotRead, StreamStep
from patternstudio.api.config_records import ConfigState, WebhookDefinition
from patternstudio.api.cursor import Cursor
from patternstudio.api.metrics import WEBHOOK_OUTCOMES
from patternstudio.api.ssrf import Resolver, resolve_webhook_url
from patternstudio.api.webhook_progress import Progress, partition_of
from patternstudio.runtime.assignment import EMPTY_S, GroupAsk, IdleMember
from patternstudio.runtime.assignment import ask_group as _ask_group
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
from patternstudio.runtime.webhook_signing import NoSecretKnown, delivery_headers, header_key

log = logging.getLogger("patternstudio.api")

__all__ = ["GROUP", "MAX_REPLAYS", "Retry", "WebhookDelivery", "WebhookStats"]

GROUP = "patternstudio-api-webhooks"
MAX_REPLAYS = 4
"""Webhooks of one instance that read old alerts from the topic at the same time."""
TURN_S = 60.0
"""After so long a webhook gives its temporary consumer to one that waits."""
STUCK_TURN_S = 300.0
"""The same for one that gets nowhere, for example because a partition has no leader."""
SESSION_S = 10.0
UNFIT_S = 45.0
"""So long the alerts topic may stand still, or the webhooks be unconfirmed. An open transaction of
a worker that died hides records for up to 25 s, and the brokers are asked every 10 s."""
MAX_POLL_S = 30.0
"""A client that hangs keeps its partitions for so long. The thread of the group polls far more
often."""
_CALL_S = 5.0
GROUP_ASK_S = _CALL_S
"""The longest that the question to the group may hold up the thread of the group: far less than
``MAX_POLL_S``, after which the group drops the member. A later answer is taken at the next look."""
GROUP_CALL_S = 10.0
"""The timeout of each of its calls, in its own thread. The first one opens a connection, with TLS
and SASL on a secured cluster."""
_FLUSH_S = 2.0
_GRACE_S = 10.0
_NO_ANSWER_S = 60.0  # to a commit: then the client is replaced
_DENIED_FACTOR = 12  # a producer without permission is tried again after a minute
_READ_S = 0.25
_BATCH = 500
_RETRY_4XX = frozenset((408, 425, 429))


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

    def __init__(
        self, places: int, turn_s: float, stuck_turn_s: float, clock: Callable[[], float]
    ) -> None:
        self._places = places
        self._turn_s = turn_s
        self._stuck_turn_s = stuck_turn_s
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

    def is_over(self, who: object, *, moved: bool) -> bool:
        """``moved``: it got somewhere in this turn. Else it has more time, because opening the
        consumer can take longer than a turn."""
        limit = self._turn_s if moved else self._stuck_turn_s
        with self._lock:
            since = self._since.get(who)
            return bool(self._queue) and since is not None and self._clock() - since >= limit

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
    wall: Callable[[], float] = time.time
    """Unix seconds, for the time stamps of the signatures."""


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
        self._known = definition
        """The newest definition seen: it signs while the state has none (a record that cannot
        be read, or a deletion that is not yet seen by ``_may_send``)."""
        self._warned_http = False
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
        alerts, progress, oldest = self._tools.alerts, self.progress, self._head
        depth = 0
        # else nobody knows what is left: the alerts are not read, or the topic is a new one
        known = progress is not None and progress.topic_id == alerts.topic_id
        if progress is not None and known:
            # not the position of this instance: its reader can stand still
            ends = enumerate(alerts.ends())
            depth = sum(max(0, end - progress.offsets.get(p, 0)) for p, end in ends)
            if depth and oldest is None:
                # one that is no longer in memory is older still
                oldest = alerts.oldest_after(progress.cursor())
        age = 0.0
        if oldest is not None:
            at = oldest.get("emitted_at_ms")
            at = at if type(at) is int else oldest["ts_ms"]
            age = max(0.0, time.time() - at / 1000)
        elif depth:
            age = max(0.0, alerts.stalled_s())
        elif not known:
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
            elif turns.is_over(self, moved=self.progress != before):
                return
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
            former, ends = self._tools.alerts.former
            if former == before.topic_id:
                left = [end - before.offsets.get(p, 0) for p, end in enumerate(ends)]
                lost = sum(max(0, n) for n in left) + sum(place.offsets)
                count = f"at least {lost} alerts"
            else:  # it happened while this instance was not running
                lost, count = 1 + sum(place.offsets), "an unknown number of alerts"
            self._counts.lost += lost
            log.log(
                logging.ERROR if lost else logging.WARNING,
                "webhook %s: the alerts topic is another one than before; of the old one, %s "
                "were not delivered",
                *(self.id, count if lost else "no alerts"),
            )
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
        key = header_key(alert["match_id"])
        failures = 0
        began: float | None = None
        while self._may_send():
            if began is None:
                began = self._tools.clock()
            outcome, problem = self._attempt(payload, key, failures + 1)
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

    def _headers(self, payload: bytes, key: str, attempt: int) -> dict[str, str]:
        """Signed again for each attempt, by the secrets that the definition has now."""
        now = self._tools.wall()
        found = self._tools.state.webhook(self.id)
        if found is not None:
            self._known = found
        secrets = self._known.signing_secrets(int(now * 1000))
        if self._known.secret is not None and not secrets:
            raise NoSecretKnown  # never unsigned once it had a secret
        return delivery_headers(secrets, payload, key, attempt, int(now))

    def _attempt(self, payload: bytes, key: str, attempt: int) -> tuple[str | None, str]:
        """The outcome, or ``None`` if it is worth another try; and the problem."""
        try:
            status = self._endpoint.post(payload, self._headers(payload, key, attempt))
        except Blocked as exc:
            if exc.plain_http and not self._warned_http:
                self._warned_http = True
                log.warning(
                    "webhook %s sends to http:// beyond loopback, which is refused: its alerts are "
                    "dropped. Use https://, or set PATTERNSTUDIO_API_WEBHOOK_ALLOW_HTTP=true",
                    self.id,
                )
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
    exists: bool = False  # the last record is progress, no tombstone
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
    given: int | None = None  # partitions of an assignment whose topic was not counted yet


class _GroupError(Exception):
    """The consumer must be replaced. The text is safe to show."""


class _NoPartition(Exception):
    """The consumer must be replaced; :class:`IdleMember` has said why."""


class WebhookDelivery:
    """See the module doc. For one start.

    ``alerts`` is the log of the alerts topic that the backend of this instance fills, ``state``
    what ``config_topic`` holds. ``confirmed_age_s``: how long ago it was sure that ``state`` holds
    everything; the progress of a webhook that is not in it is deleted only after that. For
    ``unfit_s`` see ``UNFIT_S``; ``session_s`` is the session timeout of the group. A member that
    has had no partition for ``empty_s`` while some have no owner joins again
    (:mod:`patternstudio.runtime.assignment`). The factories, ``ask_group``, ``read_config``,
    ``resolver``, ``sender``, ``clock``, ``wait`` (between two attempts) and ``wall`` (the time of
    the signatures) are for tests; with
    ``consumer_factory`` and without ``ask_group`` the group is not asked.
    """

    def __init__(
        self,
        bootstrap: str,
        webhooks_topic: str,
        alerts: AlertLog,
        state: ConfigState,
        *,
        config_topic: str,
        confirmed_age_s: Callable[[], float] = lambda: 0.0,
        allow_private: bool = False,
        allow_http: bool = False,
        use_env_proxy: bool = False,
        client_config: Mapping[str, Any] | None = None,
        retry: Retry | None = None,
        session_s: float = SESSION_S,
        unfit_s: float = UNFIT_S,
        poll_s: float = 0.2,
        progress_every_s: float = 1.0,
        retry_s: float = 5.0,
        max_replays: int = MAX_REPLAYS,
        turn_s: float = TURN_S,
        stuck_turn_s: float = STUCK_TURN_S,
        empty_s: float = EMPTY_S,
        consumer_factory: ClientFactory | None = None,
        ask_group: GroupAsk | None = None,
        producer_factory: ClientFactory | None = None,
        topic_partition: TopicPartitionFactory | None = None,
        read_config: ConfigReader | None = None,
        resolver: Resolver = socket.getaddrinfo,
        sender: Sender | None = None,
        clock: Callable[[], float] = time.monotonic,
        wait: Callable[[threading.Event, float], object] = threading.Event.wait,
        wall: Callable[[], float] = time.time,
    ) -> None:
        self.topic = webhooks_topic
        self.config_topic = config_topic
        self.alerts = alerts
        self._state = state
        self._confirmed_age_s = confirmed_age_s
        self._use_env_proxy = use_env_proxy
        self._resolve = partial(
            resolve_webhook_url,
            allow_private=allow_private,
            allow_http=allow_http,
            resolver=resolver,
        )
        self._sender = sender
        self._session_s = session_s
        self._unfit_s = unfit_s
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
        if ask_group is None and consumer_factory is None:
            ask_group = _ask_group(bootstrap, config, GROUP, [webhooks_topic], GROUP_CALL_S)
        self._idle = None
        if ask_group is not None:
            self._idle = IdleMember(
                "webhooks",
                [webhooks_topic],
                GROUP,
                ask_group,
                empty_s=empty_s,
                deadline_s=GROUP_ASK_S,
            )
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
            _Turns(max_replays, turn_s, stuck_turn_s, clock),
            Retry() if retry is None else retry,
            self.in_contact,
            clock,
            wait,
            wall,
        )
        self._calls = BoundedCalls(_GRACE_S)
        self._errors = LogLimit()
        self._stopping = threading.Event()
        self._closing = False  # nothing new is begun
        self._thread: threading.Thread | None = None
        self._member: _Member | None = None
        self._producer: Any = None
        self._producer_after = float("-inf")  # no new one before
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

    def active(self) -> bool:
        """Whether this instance takes part. One that has no partition does too, unless some have
        no owner."""
        member = self._member
        if self._idle is not None and self._idle.why is not None:
            return False
        return member is not None and (not member.owned or self.in_contact())

    def _unfit(self) -> str | None:
        """Why another instance should deliver. The text has no number, so that the log shows it
        only now and then."""
        alerts_s = self.alerts.stalled_s()
        if alerts_s == float("inf"):
            return f"alerts topic {self.alerts.topic!r} was not read yet"
        if alerts_s > self._unfit_s:
            return (
                f"for more than {self._unfit_s:.0f} s this instance does not get what is new in "
                f"alerts topic {self.alerts.topic!r}, or the brokers do not say what is there"
            )
        if self._confirmed_age_s() > self._unfit_s:
            return (
                f"for more than {self._unfit_s:.0f} s it is not sure that this instance knows all "
                f"webhooks of config topic {self.config_topic!r}"
            )
        return None

    # -- the thread of the group --------------------------------------------------------------

    def _run(self) -> None:
        while not self._stopping.is_set():
            why = self._unfit()
            if why is not None:
                self._failed(_GroupError(why))
                self._stopping.wait(self._retry_s)
                continue
            member = _Member()
            hung = False
            try:
                self._join(member)
                while not self._stopping.is_set():
                    self._step(member)
                    why = self._unfit()
                    if why is not None:
                        raise _GroupError(why)
            except _NoPartition:
                pass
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
        if self._idle is not None:
            self._idle.joined()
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
        if member.given is not None:
            self._recount(member)
        self._ask(member)
        if self._idle is not None and self._idle.check(len(member.owned)):
            raise _NoPartition
        self._look_after(member)
        self._with_producer(lambda producer: producer.poll(0))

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
        """In a callback of the consumer, which must not ask the brokers here (see _recount)."""
        if self._member is not member:
            return  # it hung and was given up
        for part in parts:
            part.offset = OFFSET_BEGINNING
        consumer.assign(parts)
        member.owned = {part.partition: False for part in parts}
        member.entries = {part.partition: {} for part in parts}
        member.contact = member.polled_at
        member.next_ask = 0.0
        member.given = len(parts)

    def _recount(self, member: _Member) -> None:
        """The partitions of the topic after an assignment, before any webhook is placed on them.
        Not in the callback of the assignment: confluent-kafka loses there the state of the poll
        that runs the callback, so the next callback of that poll (a log line, an error, the
        answer to a commit) aborts the whole process."""
        given, member.given = member.given, None
        try:
            member.partitions = self._calls.run(partial(self._count, member.consumer), _CALL_S)
        except ClientHungError:
            raise
        except Exception as exc:  # noqa: BLE001 - it was known a moment ago
            log.warning("the partitions of the webhooks topic: %s", type(exc).__name__)
        log.info("webhooks: this instance has %d of %d partitions", given, member.partitions)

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
            self._with_producer(lambda producer: producer.flush(_FLUSH_S))
        member.owned, member.entries, member.given = {}, {}, None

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
        deployment, _, name = key.decode("utf-8", "replace").rpartition("/")
        if deployment != self.config_topic:
            more = self._errors.check(("deployment", deployment))
            if more is not None:
                log.error(
                    "webhooks topic %r has records of config topic %r, but this instance uses %r. "
                    "Two deployments that share it deliver only a part of their webhooks: give "
                    "each its own with --webhooks-topic%s",
                    *(self.topic, deployment[:249], self.config_topic, left_out(more)),
                )
            return
        entry = entries.setdefault(name, _Entry())
        entry.seen_at = time.monotonic()
        entry.exists = False
        entry.newest = None
        if value is None:
            return
        try:
            entry.newest = Progress.decode(value)
        except ValueError:
            log.warning("a progress record of webhook %r cannot be read", name[:64])
            return
        entry.exists = True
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
        if definition.secret is None:
            log.warning(
                "webhook %s has no secret, so its deliveries are not signed: give it one with "
                "POST /v2/webhooks/%s/secret",
                definition.id,
                definition.id,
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
            self._not_stored(_code(err), _error_text(err))

        if self._producer is None and now < self._producer_after:
            return False
        entry.written_at = now
        try:
            if self._producer is None:
                self._producer = self._connect_producer()
            self._producer.produce(
                self.topic,
                key=f"{self.config_topic}/{name}".encode(),
                value=None if progress is None else progress.encode(),
                partition=p,
                on_delivery=on_delivery,
            )
        except Exception as exc:  # noqa: BLE001 - the queue is full or the client is broken
            entry.newest, entry.exists = None, True
            if _is_fatal_exception(exc):
                self._drop_producer(_exc_code(exc))
            self._not_stored(_exc_code(exc), type(exc).__name__)
            return False
        entry.newest, entry.exists = progress, progress is not None
        return True

    def _not_stored(self, code: int | None, text: str) -> None:
        denied = code in AUTHORIZATION_CODES
        more = self._errors.check(("progress", denied))
        if more is None:
            return
        if denied:
            log.error(
                "no permission: %s needs Write on topic %r. The webhooks are delivered, but their "
                "progress is not stored: the next instance that delivers them sends all alerts "
                "since the last stored progress again%s",
                *(self._principal, self.topic, left_out(more)),
            )
        else:
            log.warning(
                "the progress of the webhooks is not stored, trying again: %s%s",
                *(text, left_out(more)),
            )

    def _with_producer(self, call: Callable[[Any], object]) -> None:
        """An error of the producer is no reason to leave the group: only it is replaced."""
        if self._producer is None:
            return
        try:
            call(self._producer)
        except Exception as exc:  # noqa: BLE001 - whatever it is, a new one may work
            self._drop_producer(_exc_code(exc))
            self._not_stored(_exc_code(exc), type(exc).__name__)

    def _drop_producer(self, code: int | None) -> None:
        """It reports nothing any more, so what was given to it may not be stored."""
        self._producer = None
        # each one that is refused writes a line of its own into the log
        wait_s = self._retry_s * (_DENIED_FACTOR if code in AUTHORIZATION_CODES else 1)
        self._producer_after = time.monotonic() + wait_s
        member = self._member
        for entries in ({} if member is None else member.entries).values():
            for entry in entries.values():
                if entry.written_at > float("-inf"):
                    entry.newest, entry.exists = None, True

    def _connect_producer(self) -> Any:
        broken: deque[Any] = deque()

        def on_error(err: Any) -> None:
            if _is_fatal(err) and broken and self._producer is broken[0]:
                self._drop_producer(_code(err))

        producer = self._new_producer({**self._producer_conf, "error_cb": on_error})
        broken.append(producer)
        return producer


def _is_fatal_exception(exc: Exception) -> bool:
    return any(_is_fatal(arg) for arg in exc.args) or _exc_code(exc) == ERR_FATAL

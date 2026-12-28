"""``KafkaBackend``: rules and events go to Kafka, separate workers match, alerts come back.

The workers are ``python -m patternstudio.runtime worker`` processes (``docs/runtime.md``) that
read the same three topics. ``confluent_kafka`` is imported when a backend is built without
injected client factories, never when this module is imported.

**Rules** go to the compacted rules topic: key = rule id, value = IR v2 JSON, no value = removal.
Rule changes and removals wait for the broker's delivery report for at most
``delivery_timeout_s``; no report or a failed one raises :class:`BackendError`. "Deployed" means
the broker has the rule: each worker applies it a moment later, and reports its own rejections.
``info()["rules_position"]`` is the offset after the last confirmed change, or after what the topic
held when the backend started; a worker whose metric
``rule_feed_position`` is as high has read it (with one partition in the rules topic).
After a timeout the outcome is unknown: the producer gives a message up before the call does, but
the broker may have stored it and lost the reply. The API then records ``deploy_status=failed``;
the previous version of the rule usually keeps running. For ``cooldown_s`` after a timeout further
calls fail at once, so that an unreachable broker does not cost one timeout per stored rule at
startup or hold the rule write lock for long. One API instance should own the rules topic: rules
that others write there are not known here (nor are their regex fields).

**Partition keys.** The worker keeps separate state per Kafka partition, so all events of one
partition of a rule must share a message key. The key is made of ``event_key_fields``, hence a
rule is accepted only if its ``partition_by`` contains all of them, or if there are no key fields
and it has no ``partition_by`` (:meth:`KafkaBackend.check_rule`). Without key fields every event
gets the same key: one Kafka partition, no parallelism. A single text field is sent as it is,
anything else as JSON (:func:`event_key`); another producer writing to the same events topic must
use the same keys and the CRC32 partitioner of librdkafka. After changing ``event_key_fields``,
stored rules that no longer fit are marked failed at startup, and their last published version
keeps running, on wrongly split events, until they are fixed, disabled or deleted.

**Streams.** A worker matches each topic separately and a topic holds one stream, so a rule whose
sequence, window or ``all_of`` names several streams is refused too.

**Events** are accepted once the broker confirms them, for which they have ``ingest_timeout_s``; the
others are rejected by index and listed in ``failed``, and if none was confirmed ``ingest`` raises.
An unconfirmed event may still have been stored, so sending it again can duplicate it. The cooldown
of events is one per partition: only events for a partition that did not answer are refused at once.
Until the number of partitions is known it covers the whole topic. An events topic holds one stream,
the one the workers were given for it (``--events TOPIC=STREAM``): events for another stream are
rejected.

**Alerts** published after :meth:`KafkaBackend.start` are read into an in-memory
:class:`AlertBuffer`; older ones stay in the topic only. ``start`` waits for the consumer to have
its position, up to ``start_timeout_s``; if the broker is not there yet the API starts anyway and
the alerts published before the consumer connects are not shown. Delivery is at-least-once: after
a worker restart the same alert may appear twice, with the same ``match_id``.

``client_config`` holds the options every client needs to connect (TLS, SASL), see
:mod:`patternstudio.runtime.kafka_config`. What this module sets itself wins.

Logs name error codes only. The lines of librdkafka about connections, which name broker addresses,
go to the logger ``patternstudio.kafka.client``, limited. The thread that reads the alerts also
polls the producers, so that their lines and errors arrive while nothing is sent.
"""

from __future__ import annotations

import json
import logging
import math
import threading
import time
import uuid
import zlib
from collections.abc import Callable, Mapping, Sequence
from functools import partial
from typing import Any

from patternstudio.api.alerts import MAX_BYTES, AlertBuffer
from patternstudio.api.backend import (
    BackendError,
    IngestResult,
    PartitionKeyMismatch,
    Rejection,
    SplitStreams,
)
from patternstudio.api.limits import (
    MAX_STRING_LEN,
    exceeds_depth,
    regex_field_too_long,
    regex_fields_of,
)
from patternstudio.api.lint import MAX_WARNING_LEN, rule_streams
from patternstudio.engine.engine import normalize_key_part
from patternstudio.ir.models import Rule
from patternstudio.runtime.decode import MAX_DEPTH
from patternstudio.runtime.kafka import (
    AUTHORIZATION_CODES,
    ERR_FATAL,
    ERR_MSG_SIZE_TOO_LARGE,
    ERR_PARTITION_EOF,
    KAFKA_ERROR_CODES,
    ClientFactory,
    _clients,
    _code,
    _exc_code,
    _is_fatal,
)
from patternstudio.runtime.kafka_logs import LogLimit, left_out
from patternstudio.runtime.topics import split_streams

log = logging.getLogger("patternstudio.api")

THREAD_NAME = "patternstudio-alerts"
STOP_TIMEOUT_S = 10.0
CONSTANT_KEY = b"all"
OFFSET_END = -1
MAX_ALERT_DEPTH = MAX_DEPTH + 16
"""Deepest container nesting of an alert. A worker wraps events (up to ``MAX_DEPTH``) in three
levels; the alerts route cannot serialise much more than this (it fails near 100)."""
_POLL_S = 0.05
_ALERT_POLL_S = 0.25
_WATERMARK_TIMEOUT_S = 5.0
_GROUP_PREFIX = "patternstudio-api-"
_REFUSED_RETRY_S = 5.0
"""Pause before the alerts are asked for again after a refusal, and how long nothing may be refused
until the permission counts as granted. The client reports a refusal only once per connection."""
_NO_ANSWER = "not confirmed by the broker in time"
_TOO_LARGE = "too large for the broker"
_NOT_DELIVERED = "not delivered to the broker"
_RESTING = "not sent: its partition did not answer a moment ago"
_COUNT_AGE_S = 60.0  # how long the number of partitions is used before it is asked for again
_COUNT_RETRY_S = 5.0  # the same after no answer
_COUNT_TIMEOUT_S = 5.0
_TIMEOUT_CODES = frozenset(
    KAFKA_ERROR_CODES[n]
    for n in ("_MSG_TIMED_OUT", "_TIMED_OUT", "_TRANSPORT", "_ALL_BROKERS_DOWN", "_RESOLVE")
)

EVENT_TIME_WARNING = (
    "event-time rule: it needs workers started with --event-time; others use a processing-time "
    "watermark and drop late events. Dry-run does not show this"
)


class BackendStopped(BackendError):
    """The backend was stopped and takes no more events."""


def _error_name(err: Any) -> str:
    """The constant of a ``KafkaError`` (``_TRANSPORT``); its text would name brokers."""
    name = getattr(err, "name", None)
    return str(name()) if callable(name) else f"code {_code(err)}"


def event_key(event: dict[str, Any], fields: Sequence[str]) -> bytes:
    """The Kafka message key of ``event``; never empty (librdkafka does not hash empty keys).

    Two events that the engine puts in one partition of a rule with ``partition_by == fields``
    get the same key: values are normalised like the engine's, and ``1``, ``1.0`` and ``True``
    are equal. The reverse does not hold (``1`` and ``"1"`` share a key), which is harmless.
    """
    if not fields:
        return CONSTANT_KEY
    parts = [_key_part(event.get(name)) for name in fields]
    if len(parts) == 1 and isinstance(parts[0], str) and parts[0]:
        text = parts[0]
    elif len(parts) == 1:
        text = json.dumps(parts[0], ensure_ascii=False)
    else:
        text = json.dumps(parts, ensure_ascii=False, separators=(",", ":"))
    return text.encode("utf-8", "surrogatepass")


def _key_part(value: Any) -> Any:
    value = normalize_key_part(value)
    if isinstance(value, bool) or (isinstance(value, float) and value.is_integer()):
        return int(value)
    return value


def _partition(key: bytes, count: int) -> int:
    """Where the partitioner ``consistent`` of librdkafka puts a message."""
    return zlib.crc32(key) % count


class _Batch:
    """Outcome of the messages of one ``send``: ``None`` delivered, else why not."""

    def __init__(self, size: int) -> None:
        self._lock = threading.Lock()
        self._outcome: list[str | None] = [_NO_ANSWER] * size
        self._waiting: set[int] = set()
        self._errors: set[str] = set()  # names, for the log
        self._timeouts: set[int] = set()
        self.timed_out = False
        self.fatal = False
        self.end = 0  # offset after the last message delivered

    def leave_out(self, index: int) -> None:
        """This message is not sent, as its partition rests."""
        with self._lock:
            self._outcome[index] = _RESTING

    def expect(self, index: int) -> None:
        with self._lock:
            self._waiting.add(index)

    def forget(self, index: int) -> None:
        with self._lock:
            self._waiting.discard(index)

    def fail(self, index: int, code: int | None, name: str) -> None:
        with self._lock:
            self._waiting.discard(index)
            self._errors.add(name)
            if code in _TIMEOUT_CODES:
                self.timed_out = True
                self._timeouts.add(index)
            self._outcome[index] = _TOO_LARGE if code == ERR_MSG_SIZE_TOO_LARGE else _NOT_DELIVERED

    def report(self, index: int, err: Any, msg: Any) -> None:
        """Delivery callback; runs on whichever thread polls the producer."""
        if err is None:
            with self._lock:
                self._waiting.discard(index)
                self._outcome[index] = None
                self.end = max(self.end, msg.offset() + 1)
        else:
            self.fatal = self.fatal or _is_fatal(err)
            self.fail(index, _code(err), _error_name(err))

    @property
    def waiting(self) -> bool:
        with self._lock:
            return bool(self._waiting)

    def result(self) -> tuple[list[str | None], list[str]]:
        """The outcomes so far, and the names of the errors seen."""
        with self._lock:
            names = set(self._errors)
            if _NO_ANSWER in self._outcome:
                self.timed_out = True
                names.add("no answer")
            return list(self._outcome), sorted(names)

    def unanswered(self) -> set[int]:
        """The messages that were queued and to which no leader answered."""
        with self._lock:
            return self._timeouts | self._waiting


class _Publisher:
    """Sends messages to one topic and waits, for a bounded time, for their delivery reports.

    After a timeout nothing is sent for ``cooldown_s``: to the topic, or with ``by_partition`` to
    the partitions that did not answer, as soon as their number is known.
    """

    def __init__(
        self,
        topic: str,
        bootstrap: str,
        factory: ClientFactory,
        *,
        timeout_s: float,
        cooldown_s: float,
        by_partition: bool,
        monotonic: Callable[[], float],
        client_config: Mapping[str, Any],
    ) -> None:
        self.topic = topic
        self._error_logs = LogLimit()
        self._factory = factory
        self._timeout_s = timeout_s
        self._cooldown_s = cooldown_s
        self._monotonic = monotonic
        self._conf: dict[str, Any] = {
            **client_config,
            "bootstrap.servers": bootstrap,
            "acks": "all",
            "enable.idempotence": True,
            # librdkafka must give a message up before we stop waiting for it: a change that was
            # reported as failed may not be delivered minutes later
            "message.timeout.ms": max(1, int(timeout_s * 800)),
            # CRC32 of the key like the default, but without its random choice for empty keys
            "partitioner": "consistent",
        }
        self._lock = threading.Lock()
        self._down_until = -math.inf
        self._by_partition = by_partition
        self.partitions: int | None = None  # of the topic; None: not known
        self._resting: dict[int, float] = {}  # until when, by partition
        self._next_count = -math.inf  # when to ask for the number of partitions again
        self._counting: Any = None  # the producer that is being asked
        self.end: int | None = None  # offset after the last message known to be delivered
        self._producer = self._connect()

    def _connect(self) -> Any:
        broken: list[Any] = []

        def on_error(err: Any) -> None:
            more = self._error_logs.check(_code(err))
            if more is not None:
                log.warning("Kafka producer error %s%s", _error_name(err), left_out(more))
            if _is_fatal(err) and broken:
                self._retire(broken[0])

        producer = self._factory({**self._conf, "error_cb": on_error})
        broken.append(producer)
        return producer

    def _retire(self, producer: Any) -> None:
        """A fatal error leaves a producer unusable for good: connect a new one on next use."""
        with self._lock:
            if self._producer is producer:
                self._producer = None

    def _current(self) -> Any:
        with self._lock:
            if self._monotonic() < self._down_until:
                raise BackendError("the broker did not answer a moment ago")
            if self._producer is None:
                self._producer = self._connect()
            return self._producer

    def send(self, messages: Sequence[tuple[bytes, bytes | None]]) -> list[str | None]:
        """Why each message was not delivered (``None``: it was). Raises when none was."""
        self._current().poll(0)  # reports a fatal error that happened since the last call...
        producer = self._current()  # ...which replaced the producer
        self._count_partitions(producer)
        deadline = time.monotonic() + self._timeout_s
        batch = _Batch(len(messages))
        resting = self._at_rest([key for key, _ in messages])
        for index, (key, value) in enumerate(messages):
            if index in resting:
                batch.leave_out(index)
            elif not self._produce(producer, batch, index, key, value, deadline):
                break
        while batch.waiting and time.monotonic() < deadline:
            producer.poll(_POLL_S)
        outcome, errors = batch.result()
        if batch.end:
            with self._lock:
                self.end = max(self.end or 0, batch.end)
        if batch.fatal:
            self._retire(producer)
        if errors:
            failed = sum(reason is not None for reason in outcome)
            log.error("%d of %d Kafka messages failed: %s", failed, len(outcome), ", ".join(errors))
        nothing = bool(outcome) and None not in outcome
        if batch.timed_out:
            self._rest(
                {messages[i][0] for i in batch.unanswered()},
                {messages[i][0] for i, reason in enumerate(outcome) if reason is None},
                nothing,
            )
        if nothing:
            raise BackendError(str(outcome[0]))
        return outcome

    def _at_rest(self, keys: Sequence[bytes]) -> set[int]:
        """Which messages, by the index of their key, go to a partition that rests."""
        with self._lock:
            now, count = self._monotonic(), self.partitions
            self._resting = {p: end for p, end in self._resting.items() if now < end}
            if not count or not self._resting:
                return set()
            return {i for i, key in enumerate(keys) if _partition(key, count) in self._resting}

    def _rest(self, unanswered: set[bytes], delivered: set[bytes], nothing: bool) -> None:
        """Start the cooldown after a timeout; ``nothing``: no message was delivered."""
        with self._lock:
            until, count = self._monotonic() + self._cooldown_s, self.partitions
            if count:
                alive = {_partition(key, count) for key in delivered}
                dead = {_partition(key, count) for key in unanswered} - alive
                self._resting.update(dict.fromkeys(dead, until))
            elif nothing:
                self._down_until = until

    def _count_partitions(self, producer: Any) -> None:
        """Ask for the number of partitions when it is time to. Nobody waits for the answer: the
        thread is the only one, even if the client never returns."""
        with self._lock:
            now = self._monotonic()
            if (
                not self._by_partition
                or self._counting is producer
                or (now < self._next_count and self._counting is None)
            ):
                return
            self._counting = producer
        threading.Thread(
            target=self._ask_count, args=(producer,), name="patternstudio-partitions", daemon=True
        ).start()

    def _ask_count(self, producer: Any) -> None:
        count, why = 0, "no answer about the topic"
        try:
            meta = producer.list_topics(self.topic, timeout=_COUNT_TIMEOUT_S)
            topic = meta.topics.get(self.topic)
            if topic is not None and topic.error is None:
                count = len(topic.partitions)
            elif topic is not None:
                why = _error_name(topic.error)
        except Exception as exc:  # noqa: BLE001 - what was known before is kept
            why = type(exc).__name__
        with self._lock:
            if self._counting is not producer:
                return  # replaced meanwhile, and the new one was asked
            self._counting = None
            if count != self.partitions and count:
                self.partitions = count
                self._resting.clear()  # they were counted in another way
            self._next_count = self._monotonic() + (_COUNT_AGE_S if count else _COUNT_RETRY_S)
        if not count:
            more = self._error_logs.check("partitions")
            if more is not None:
                log.warning("the partitions of the events topic: %s%s", why, left_out(more))

    def _produce(
        self,
        producer: Any,
        batch: _Batch,
        index: int,
        key: bytes,
        value: bytes | None,
        deadline: float,
    ) -> bool:
        """Queue one message; false when the local queue stayed full until ``deadline``."""
        while True:
            batch.expect(index)
            try:
                producer.produce(
                    self.topic, key=key, value=value, on_delivery=partial(batch.report, index)
                )
                return True
            except BufferError:
                batch.forget(index)
                if time.monotonic() >= deadline:
                    return False
                producer.poll(_POLL_S)  # delivery reports free the queue
            except Exception as exc:  # noqa: BLE001 - KafkaException: this message only
                code = _exc_code(exc)
                if code == ERR_FATAL or any(_is_fatal(arg) for arg in exc.args):
                    batch.fatal = True
                batch.fail(index, code, type(exc).__name__)
                return True

    def saw_end(self, end: int) -> None:
        with self._lock:
            self.end = max(self.end or 0, end)

    def serve(self) -> None:
        """Handle what the client has to report; never waits. Any thread may call it."""
        with self._lock:
            producer = self._producer
        if producer is not None:
            self._count_partitions(producer)
            producer.poll(0)

    def drain(self) -> None:
        """Best effort: let calls that are still running get their messages out."""
        with self._lock:
            producer = self._producer
        if producer is not None:
            producer.flush(self._timeout_s)


class KafkaBackend:
    """Implements ``Backend``; see the module doc.

    ``stream`` is the engine stream the workers assign to ``events_topic``. The factories
    (``conf -> client``) replace ``confluent_kafka.Producer`` and ``Consumer`` in tests. Raises
    :class:`patternstudio.runtime.kafka.KafkaUnavailableError` without ``confluent_kafka``.
    """

    def __init__(
        self,
        bootstrap: str,
        *,
        events_topic: str,
        rules_topic: str,
        alerts_topic: str,
        stream: str = "default",
        event_key_fields: tuple[str, ...] = (),
        alert_buffer: int = 10_000,
        alert_buffer_bytes: int = MAX_BYTES,
        max_regex_field_len: int = MAX_STRING_LEN,
        delivery_timeout_s: float = 10.0,
        ingest_timeout_s: float | None = None,  # of events; None: delivery_timeout_s
        cooldown_s: float = 5.0,
        start_timeout_s: float = 10.0,
        retry_s: float = 1.0,
        refused_retry_s: float = _REFUSED_RETRY_S,
        client_config: Mapping[str, Any] | None = None,
        producer_factory: ClientFactory | None = None,
        consumer_factory: ClientFactory | None = None,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        if not math.isfinite(delivery_timeout_s) or delivery_timeout_s <= 0:
            raise ValueError("delivery_timeout_s must be a finite number > 0")
        if ingest_timeout_s is None:
            ingest_timeout_s = delivery_timeout_s
        if not math.isfinite(ingest_timeout_s) or ingest_timeout_s <= 0:
            raise ValueError("ingest_timeout_s must be a finite number > 0")
        new_producer, _ = _clients(producer_factory, None, "Producer")
        self._new_consumer, self._tp = _clients(consumer_factory, None, "Consumer")
        self._stream = stream
        self._key_fields = tuple(event_key_fields)
        self._max_regex_field_len = max_regex_field_len
        self._start_timeout_s = start_timeout_s
        self._retry_s = retry_s
        self._refused_retry_s = refused_retry_s
        self._bootstrap = bootstrap
        self._client_config = dict(client_config or {})
        self._alerts_topic = alerts_topic
        self._alerts = AlertBuffer(alert_buffer, max_bytes=alert_buffer_bytes)
        # two producers, so that a full queue of events cannot delay a rule change
        self._rules, self._events = (
            _Publisher(
                topic,
                bootstrap,
                new_producer,
                timeout_s=timeout_s,
                cooldown_s=cooldown_s,
                by_partition=topic_of_events,
                monotonic=monotonic,
                client_config=self._client_config,
            )
            for topic, timeout_s, topic_of_events in (
                (rules_topic, delivery_timeout_s, False),
                (events_topic, ingest_timeout_s, True),
            )
        )
        self._lock = threading.Lock()  # guards the four below; held for a few operations only
        self._loaded: set[str] = set()  # rules the broker confirmed
        self._rule_regex_fields: dict[str, frozenset[str]] = {}  # rules that may be running
        self._regex_fields: frozenset[str] = frozenset()  # their union
        self._counters = dict.fromkeys(
            (
                "accepted",
                "rejected",
                "alerts",
                "ingest_errors",
                "alerts_invalid",
                "alert_poll_errors",
            ),
            0,
        )
        self._lifecycle = threading.Lock()
        self._reader: tuple[threading.Thread, threading.Event] | None = None
        self._ready = threading.Event()
        self._refused = False  # no permission to read alerts
        self._stopped = False

    # -------------------------------------------------------------- lifecycle
    def start(self) -> None:
        """Start reading alerts; no-op when running."""
        with self._lifecycle:
            if self._reader is not None:
                return
            self._stopped = False
            self._ready = threading.Event()
            stopping = threading.Event()
            thread = threading.Thread(
                target=self._read_alerts,
                args=(stopping, self._ready),
                name=THREAD_NAME,
                daemon=True,
            )
            self._reader = (thread, stopping)
            thread.start()
            if not self._ready.wait(self._start_timeout_s):
                log.warning(
                    "the alert consumer is not ready after %s s: alerts published before it "
                    "connects will not be shown",
                    self._start_timeout_s,
                )

    def stop(self) -> None:
        """Refuse new events and stop reading alerts; no-op when stopped. Can be started again."""
        with self._lifecycle:
            self._stopped = True
            if self._reader is None:
                return
            thread, stopping = self._reader
            self._reader = None
            stopping.set()
            self._events.drain()
            thread.join(STOP_TIMEOUT_S)
            if thread.is_alive():
                log.error("the alert consumer did not stop in %s s", STOP_TIMEOUT_S)

    def _count(self, name: str, n: int = 1) -> None:
        with self._lock:
            self._counters[name] += n

    # ------------------------------------------------------------------ rules
    def check_rule(self, rule: Rule) -> None:
        streams = split_streams(rule)
        if streams:
            raise SplitStreams(streams)
        self._check_key(rule)

    def _check_key(self, rule: Rule) -> None:
        fields, partition_by = self._key_fields, tuple(rule.partition_by)
        if not set(fields) <= set(partition_by) or (partition_by and not fields):
            raise PartitionKeyMismatch(fields, partition_by)

    def rule_warnings(self, rule: Rule) -> list[str]:
        out = [EVENT_TIME_WARNING] if rule.time_semantics == "event" else []
        if split_streams(rule):
            out.append("the workers cannot join streams: a rule may use only one per pattern part")
        try:
            self._check_key(rule)
        except PartitionKeyMismatch:
            keys = ", ".join(self._key_fields) or "none, so partition_by must be empty"
            out.append(f"partition_by does not contain the event key fields ({keys})")
        out += [
            f"stream {name!r} is not fed by this deployment, only {self._stream!r} is"
            for name in sorted(rule_streams(rule) - {self._stream})
        ]
        return [w if len(w) <= MAX_WARNING_LEN else w[: MAX_WARNING_LEN - 3] + "..." for w in out]

    def apply_rule(self, rule: Rule) -> None:
        if not rule.enabled:
            self.remove_rule(rule.id)
            return
        self.check_rule(rule)
        fields = regex_fields_of(rule)
        # until the broker confirms the change either version may be running
        self._set_regex_fields(rule.id, fields | self._rule_regex_fields.get(rule.id, frozenset()))
        self._rules.send([(rule.id.encode(), rule.model_dump_json().encode())])
        self._set_regex_fields(rule.id, fields)
        with self._lock:
            self._loaded.add(rule.id)

    def remove_rule(self, rule_id: str) -> None:
        self._rules.send([(rule_id.encode(), None)])
        self._set_regex_fields(rule_id, None)
        with self._lock:
            self._loaded.discard(rule_id)

    def _set_regex_fields(self, rule_id: str, fields: frozenset[str] | None) -> None:
        with self._lock:
            if fields is None:
                self._rule_regex_fields.pop(rule_id, None)
            else:
                self._rule_regex_fields[rule_id] = fields
            self._regex_fields = frozenset().union(*self._rule_regex_fields.values())

    # ----------------------------------------------------------------- events
    def ingest(self, stream: str, events: Sequence[dict[str, Any]]) -> IngestResult:
        if self._stopped:
            raise BackendStopped("the backend is stopped")
        rejected: list[Rejection] = []
        failed: list[int] = []
        messages: list[tuple[bytes, bytes | None]] = []
        positions: list[int] = []  # index in ``events`` of each message
        regex_fields = self._regex_fields
        for index, event in enumerate(events):
            if stream != self._stream:
                reason = f"only stream {self._stream!r} is ingested by this deployment"
            elif regex_field_too_long(event, regex_fields, self._max_regex_field_len):
                reason = "regex field value too long"
            else:
                positions.append(index)
                messages.append(
                    (
                        event_key(event, self._key_fields),
                        json.dumps(event, allow_nan=False).encode(),
                    )
                )
                continue
            rejected.append({"index": index, "reason": reason})
        if messages:
            try:
                outcome = self._events.send(messages)
            except BackendError as exc:
                self._count("ingest_errors")
                self._count("rejected", len(events))
                exc.failed = tuple(positions)
                raise
            for index, why in zip(positions, outcome, strict=True):
                if why is not None:
                    failed.append(index)
                    rejected.append({"index": index, "reason": f"event {why}"})
            rejected.sort(key=lambda r: r["index"])
        self._count("accepted", len(events) - len(rejected))
        self._count("rejected", len(rejected))
        return IngestResult(len(events) - len(rejected), rejected, failed)

    def note_rejected(self, count: int) -> None:
        self._count("rejected", count)

    # ----------------------------------------------------------------- alerts
    def _read_alerts(self, stopping: threading.Event, ready: threading.Event) -> None:
        """Thread body: one consumer after another until ``stopping`` is set."""
        conf = {
            **self._client_config,
            "bootstrap.servers": self._bootstrap,
            "group.id": f"{_GROUP_PREFIX}{uuid.uuid4().hex}",  # every instance sees all alerts
            "auto.offset.reset": "latest",
            "enable.auto.commit": False,
            # after a broker outage the group waits for the session of the consumer's old member id
            "session.timeout.ms": 10_000,
        }
        positions: dict[int, int] = {}  # next offset by partition; survives a reconnection
        while not stopping.is_set():
            consumer: Any = None
            try:
                consumer = self._new_consumer(conf)
                consumer.subscribe(
                    [self._alerts_topic], on_assign=partial(self._on_assign, positions, ready)
                )
                self._poll_alerts(consumer, positions, stopping)
            except Exception as exc:  # noqa: BLE001 - the thread must outlive any client error
                self._poll_error(type(exc).__name__)
            finally:
                try:
                    if consumer is not None:
                        consumer.close()
                except Exception as exc:  # noqa: BLE001
                    log.warning("closing the alert consumer failed: %s", type(exc).__name__)
            stopping.wait(self._refused_retry_s if self._refused else self._retry_s)

    def _on_assign(
        self,
        positions: dict[int, int],
        ready: threading.Event,
        consumer: Any,
        partitions: list[Any],
    ) -> None:
        """Start each partition where this instance left it, or at its current end.

        The end is asked for here rather than left to ``auto.offset.reset``, which resolves it
        only at the first fetch: alerts published after ``start`` returned could be skipped.
        """
        for part in partitions:
            if part.partition not in positions:
                try:
                    _, end = consumer.get_watermark_offsets(
                        part, timeout=_WATERMARK_TIMEOUT_S, cached=False
                    )
                    positions[part.partition] = end
                except Exception as exc:  # noqa: BLE001
                    self._poll_error(type(exc).__name__)
            part.offset = positions.get(part.partition, OFFSET_END)
        consumer.assign(partitions)
        self._find_rules_end(consumer)
        ready.set()

    def _find_rules_end(self, consumer: Any) -> None:
        """After a restart, what the workers should have read although nothing changed since."""
        try:
            _, end = consumer.get_watermark_offsets(
                self._tp(self._rules.topic, 0), timeout=_WATERMARK_TIMEOUT_S, cached=False
            )
        except Exception as exc:  # noqa: BLE001 - only a metric is missing then
            log.warning("the end of the rules topic is unknown: %s", type(exc).__name__)
            return
        if end >= 0:
            self._rules.saw_end(end)

    def _poll_alerts(
        self, consumer: Any, positions: dict[int, int], stopping: threading.Event
    ) -> None:
        """Read until ``stopping`` is set or the consumer is unusable."""
        since = time.monotonic()
        while not stopping.is_set():
            if self._refused and time.monotonic() - since > self._refused_retry_s:
                self._refused = False
                log.warning("the alerts can be read again")
            self._serve_producers()
            try:
                msg = consumer.poll(_ALERT_POLL_S)
            except Exception as exc:  # noqa: BLE001
                self._poll_error(type(exc).__name__)
                stopping.wait(self._retry_s)
                continue
            if msg is None:
                continue
            err = msg.error()
            if err is None:
                self._receive(msg.value())
                positions[msg.partition()] = msg.offset() + 1
            elif _code(err) != ERR_PARTITION_EOF:
                self._poll_error(_error_name(err))
                if _code(err) in AUTHORIZATION_CODES:
                    self._alerts_refused(err)
                    return
                if _is_fatal(err):
                    return

    def _alerts_refused(self, err: Any) -> None:
        if not self._refused:
            log.error(
                "no permission to read alerts (%s): the user of the API needs Read on topic %r and "
                "on the groups with the prefix %r. No alert is shown until then",
                _error_name(err),
                self._alerts_topic,
                _GROUP_PREFIX,
            )
        self._refused = True

    def _serve_producers(self) -> None:
        for publisher in (self._rules, self._events):
            try:
                publisher.serve()
            except Exception as exc:  # noqa: BLE001 - this thread must outlive any client error
                log.warning("polling a Kafka producer failed: %s", type(exc).__name__)

    def _poll_error(self, what: str) -> None:
        self._count("alert_poll_errors")
        with self._lock:
            total = self._counters["alert_poll_errors"]
        if total == 1 or total % 100 == 0:
            log.warning("alert consumer error (%d so far): %s", total, what)

    def _receive(self, value: bytes | None) -> None:
        try:
            alert = json.loads(value or b"")
            if exceeds_depth(alert, MAX_ALERT_DEPTH):
                raise ValueError("nested too deeply")
            # what cannot be written back as JSON would break every response that holds it
            json.dumps(alert, allow_nan=False, ensure_ascii=False).encode()
            valid = (
                isinstance(alert, dict)
                and isinstance(alert.get("match_id"), str)
                and isinstance(alert.get("rule_id"), str)
                and type(alert.get("ts_ms")) is int
            )
        except (ValueError, RecursionError):
            valid = False
        if not valid:
            self._count("alerts_invalid")
            return
        self._alerts.publish(alert)
        self._count("alerts")

    def alerts(self) -> AlertBuffer:
        return self._alerts

    # ------------------------------------------------------------------- info
    def info(self) -> dict[str, Any]:
        with self._lock:
            counters, loaded = dict(self._counters), len(self._loaded)
            regex_fields = self._regex_fields
        return {
            "mode": "kafka",
            "rules_loaded": loaded,
            "rules_position": self._rules.end,
            "regex_fields": sorted(regex_fields),
            "event_key_fields": list(self._key_fields),
            "alert_consumer_ready": self._ready.is_set(),
            "alerts_refused": self._refused,
            **counters,
            "alert_subscribers": self._alerts.subscriber_count,
            "alert_subscribers_dropped": self._alerts.subscribers_dropped,
        }

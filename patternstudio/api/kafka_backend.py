"""``KafkaBackend``: rules and events go to Kafka, separate workers match, alerts come back.

The workers are ``python -m patternstudio.runtime worker`` processes (``docs/runtime.md``) that
read the same three topics. ``confluent_kafka`` is imported when a backend is built without
injected client factories, never when this module is imported.

**Rules** go to the compacted rules topic: key = rule id, value = IR v3 JSON, no value = removal.
With ``signer`` each record carries its signature (R19, :mod:`patternstudio.runtime.rule_signing`).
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

**Several instances.** With ``rules_from`` the rules are in the config topic
(:mod:`patternstudio.api.config_store`), which is written together with the rules topic. Then this
module never writes a rule, and what it has to know of them comes from that state, so it is the same
on every instance.

**Partition keys.** The worker keeps separate state per Kafka partition, so all events of one
partition of a rule must share a message key. The key is made of ``event_key_fields``, hence a
rule is accepted only if its ``partition_by`` contains all of them, or if there are no key fields
and it has no ``partition_by`` (:meth:`KafkaBackend.check_rule`). Without key fields every event
gets the same key: one Kafka partition, no parallelism. A single text field is sent as it is,
anything else as JSON (:func:`event_key`); another producer writing to the same events topic must
use the same keys and the CRC32 partitioner of librdkafka. After changing ``event_key_fields``,
stored rules that no longer fit are marked failed at startup, and their last published version
keeps running, on wrongly split events, until they are fixed, disabled or deleted.

**Streams.** A worker matches each topic separately, and without ``shared`` a topic holds one
stream, the one the workers were given for it (``--events TOPIC=STREAM``). So a rule whose sequence,
window or ``all_of`` names several streams is refused too, and events for another stream are
rejected.

With ``shared`` the events topic holds many streams, and the workers read it with
``--shared-events``. Events of every stream are taken, each record names its stream in the header
:data:`~patternstudio.runtime.streams.STREAM_HEADER`, also for the default stream, and a rule may
join streams if its ``partition_by`` fits the key. A rule with a stream that no record can name is
refused, as by the workers. A worker without that option, or one of 2.0, takes every event for one
stream.

**Routes** (R28). With ``rules_from`` a rule that joins streams of several topics, or whose
``partition_by`` does not fit the key, is not refused: the config topic records a route for it
(:func:`patternstudio.api.config_records.route_need`), and routers copy its events into a topic
keyed by its ``partition_by`` (:func:`~patternstudio.api.config_records.routed_topic`). Its streams
must then be names that a record can carry, as in a shared topic. Before such a change
:meth:`KafkaBackend.ensure_route_topic` makes that topic if it is missing
(:class:`AdminRouteTopics`).
Without ``rules_from`` nothing records routes, and these rules are refused as in 2.1.

**Events** are accepted once the broker confirms them, for which they have ``ingest_timeout_s``; the
others are rejected by index, and if none was confirmed ``ingest`` raises. ``failed`` lists those to
send again: all but the ones too large for the broker. An unconfirmed event may still have been
stored, so sending it again can duplicate it. With an ``Idempotency-Key`` each record has the
header :data:`~patternstudio.runtime.event_dedup.EVENT_ID_HEADER` (``<key>/<position>``), by which
the workers count a resent event once (R25).

**A partition without a leader** must not stop the others. The cooldown of events is one per
partition: only events for a partition that did not answer are refused at once. After it one request
tries the partition while the others are still refused, and if that fails too the next cooldown is
longer. A partition is late when a message has been queued for ``LATE_S`` and the partition has
delivered nothing for as long. At most ``max_late_requests`` wait for late partitions, and no more
is queued for these once half of the local queue is taken, so that there is room for the events of
the others. Until the number of partitions is known the cooldown covers the whole topic.

**Alerts** published after :meth:`KafkaBackend.start` are read into an in-memory
:class:`AlertBuffer`; older ones stay in the topic only. ``start`` waits for the consumer to have
its position, up to ``start_timeout_s``; if the broker is not there yet the API starts anyway and
the alerts published before the consumer connects are not shown. Delivery is at-least-once: after
a worker restart the same alert may appear twice, with the same ``match_id``. With ``rules_from``
the buffer is an :class:`patternstudio.api.alert_log.AlertLog`, which also has older alerts, and
``start`` waits until it is filled.

``client_config`` holds the options every client needs to connect (TLS, SASL), see
:mod:`patternstudio.runtime.kafka_config`. What this module sets itself wins.

Logs name error codes only. The lines of librdkafka about connections, which name broker addresses,
go to the logger ``patternstudio.kafka.client``, limited. The thread that reads the alerts also
polls the producers, so that their lines and errors arrive while nothing is sent.
"""

from __future__ import annotations

import itertools
import json
import logging
import math
import threading
import time
import uuid
import zlib
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Any, Protocol

from patternstudio.api.alert_log import (
    AlertLog,
    AlertLogReader,
    Topic,
    bounded,
    parse_alert,
    read_back,
)
from patternstudio.api.alerts import MAX_BYTES, AlertBuffer
from patternstudio.api.backend import (
    BackendError,
    IngestResult,
    InvalidStreamName,
    PartitionKeyMismatch,
    Rejection,
    RouteTopicCollides,
    RouteTopicMissing,
    SplitStreams,
)
from patternstudio.api.config_records import ConfigState, readable_rule, route_need, routed_topic
from patternstudio.api.limits import (
    MAX_STRING_LEN,
    regex_field_too_long,
    regex_fields_of,
)
from patternstudio.api.lint import MAX_WARNING_LEN, rule_streams, shortest_within_ms
from patternstudio.api.store import UnreadableRule
from patternstudio.engine.engine import normalize_key_part
from patternstudio.ir.models import Rule
from patternstudio.runtime.assignment import EMPTY_S, IdleMember
from patternstudio.runtime.contracts import Headers, TopicPartition
from patternstudio.runtime.dedup import DEFAULT_WINDOW_MS, AlertDedup, Readback
from patternstudio.runtime.event_dedup import EVENT_ID_HEADER, event_id
from patternstudio.runtime.kafka import (
    AUTHORIZATION_CODES,
    CONSUMER_TOLERATED,
    ERR_FATAL,
    ERR_MSG_SIZE_TOO_LARGE,
    ERR_PARTITION_EOF,
    ERR_UNKNOWN_TOPIC_OR_PART,
    KAFKA_ERROR_CODES,
    ClientFactory,
    _clients,
    _code,
    _exc_code,
    _is_fatal,
    admin_client,
)
from patternstudio.runtime.kafka_logs import LogLimit, left_out
from patternstudio.runtime.kafka_probe import KafkaProbe, View, ask_broker
from patternstudio.runtime.streams import STREAM_HEADER
from patternstudio.runtime.topics import split_streams, unnamable_streams

if TYPE_CHECKING:
    from patternstudio.runtime.rule_signing import RuleSigner

log = logging.getLogger("patternstudio.api")

THREAD_NAME = "patternstudio-alerts"
STOP_TIMEOUT_S = 10.0
CONSTANT_KEY = b"all"
OFFSET_END = -1
_POLL_S = 0.05
_ALERT_POLL_S = 0.25
_WATERMARK_TIMEOUT_S = 5.0
_GROUP_PREFIX = "patternstudio-api-"
_LOOK_TIMEOUT_S = 3.0
_NEW_PARTITIONS_MS = 10_000
"""With several instances: how soon the consumer of the alerts notices partitions that were added.
Until then its cursors do not have them."""
_REFUSED_RETRY_S = 5.0
"""Pause before the alerts are asked for again after a refusal, and how long nothing may be refused
until the permission counts as granted. The client reports a refusal only once per connection."""
_NO_ANSWER = "not confirmed by the broker in time"
_TOO_LARGE = "too large for the broker"
_NOT_DELIVERED = "not delivered to the broker"
_RESTING = "not sent: its partition did not answer a moment ago"
LATE_S = 2.0
"""After how long without a delivery a partition is late. A healthy broker can pause for a second,
and a request that stops waiting then may have its events stored, and send them again. A longer time
lets more requests for a dead partition take the places of the others before they are limited."""
_LOOK_S = 0.25  # how often a request that waits for a late partition counts the others
_MAX_REST_FACTOR = 4  # of the cooldown, after repeated failures
_QUEUE_SIZE = "queue.buffering.max.messages"
_QUEUE_KBYTES = "queue.buffering.max.kbytes"
MAX_INGEST_BYTES = 64 * 1024 * 1024
_COUNT_AGE_S = 60.0  # how long the number of partitions is used before it is asked for again
_COUNT_RETRY_S = 5.0  # the same after no answer
_COUNT_TIMEOUT_S = 5.0
_TIMEOUT_CODES = frozenset(
    KAFKA_ERROR_CODES[n]
    for n in ("_MSG_TIMED_OUT", "_TIMED_OUT", "_TRANSPORT", "_ALL_BROKERS_DOWN", "_RESOLVE")
)

MIN_WITHIN_MS = 60_000
SHORT_WITHIN_WARNING = (
    "within_ms is short: while Kafka changes a leader, events are stored late, and a sequence or "
    "an absence can then be wrong. Use at least 60 s (60000)"
)

EVENT_TIME_WARNING = (
    "event-time rule: it needs workers started with --event-time; others use a processing-time "
    "watermark and drop late events. Dry-run does not show this"
)


ROUTED_WARNING = (
    "routed rule: routers copy its events into one topic keyed by its partition_by, and workers "
    "run it there with --routed-events (one extra hop)"
)
ROUTE_TOPIC_TIMEOUT_S = 5.0
TOPIC_ALREADY_EXISTS = 36  # confluent_kafka.KafkaError.TOPIC_ALREADY_EXISTS (2.15.1)


class BackendStopped(BackendError):
    """The backend was stopped and takes no more events."""


class TopicAdmin(Protocol):
    """What :class:`AdminRouteTopics` asks the brokers. Raises ``KafkaException`` (or another
    exception that carries a ``KafkaError``) and ``TimeoutError``."""

    def shape(self, topic: str) -> tuple[int, int] | None:
        """The partitions and replicas of ``topic``; ``None`` when it does not exist."""
        ...

    def min_insync(self, topic: str) -> str | None:
        """Its ``min.insync.replicas``; ``None`` when it cannot be read."""
        ...

    def names(self) -> Collection[str]:
        """The topics that this user may see."""
        ...

    def create(
        self, topic: str, partitions: int, replicas: int, config: dict[str, str]
    ) -> None: ...


class _ConfluentAdmin:
    """:class:`TopicAdmin` over a ``confluent_kafka.admin.AdminClient``."""

    def __init__(self, bootstrap: str, client_config: Mapping[str, Any], timeout_s: float) -> None:
        self._admin = admin_client(bootstrap, client_config)
        self._timeout_s = timeout_s

    def shape(self, topic: str) -> tuple[int, int] | None:
        found = self._admin.list_topics(topic, timeout=self._timeout_s).topics.get(topic)
        if found is None or _code(found.error) == ERR_UNKNOWN_TOPIC_OR_PART:
            return None
        if found.error is not None:
            from confluent_kafka import KafkaException

            raise KafkaException(found.error)
        parts = sorted(found.partitions.values(), key=lambda p: p.id)
        return len(parts), len(parts[0].replicas) if parts else 0

    def names(self) -> Collection[str]:
        return list(self._admin.list_topics(timeout=self._timeout_s).topics)

    def min_insync(self, topic: str) -> str | None:
        from confluent_kafka import admin as module

        ck: Any = module
        try:
            resource = ck.ConfigResource(ck.ResourceType.TOPIC, topic)
            [answer] = self._admin.describe_configs(
                [resource], request_timeout=self._timeout_s
            ).values()
            entry = answer.result(self._timeout_s + 1).get("min.insync.replicas")
        except Exception:  # noqa: BLE001 - the broker's default then
            return None
        return None if entry is None or entry.value is None else str(entry.value)

    def create(self, topic: str, partitions: int, replicas: int, config: dict[str, str]) -> None:
        from confluent_kafka import admin as module

        ck: Any = module
        new = ck.NewTopic(
            topic, num_partitions=partitions, replication_factor=replicas, config=config
        )
        [answer] = self._admin.create_topics([new], request_timeout=self._timeout_s).values()
        answer.result(self._timeout_s + 1)


class AdminRouteTopics:
    """Makes the routed topics (P15): with the partitions, the replicas and the
    ``min.insync.replicas`` of the events topic, and ``LogAppendTime``. A topic that exists is used
    as it is, whatever its partitions: the routers key every copy, so its partitions need not be
    those of the events topic. Nor does its time setting matter: the workers take no time from a
    routed topic, they run its copies on the append times of their sources, which each copy and the
    progress records of the routers carry (:mod:`patternstudio.runtime.routed_order`); the sources
    are events topics, whose ``LogAppendTime`` the workers check at their start.
    A topic whose name differs only in ``.`` and ``_`` cannot be made (Kafka takes them as one):
    :class:`RouteTopicCollides`. The user of the API needs Create and Describe on the topics with
    the prefix ``patternstudio.routed.``. ``admin`` replaces the client in tests; one client serves
    the process.

    No routed topic is ever deleted here, also when its route is gone. A topic that was found or
    made is not asked for again while the process runs: one deleted by hand meanwhile is made again
    only after a restart."""

    def __init__(
        self,
        bootstrap: str,
        client_config: Mapping[str, Any] | None = None,
        *,
        timeout_s: float = ROUTE_TOPIC_TIMEOUT_S,
        admin: Callable[[], TopicAdmin] | None = None,
    ) -> None:
        config = dict(client_config or {})
        self._new_admin = admin or (lambda: _ConfluentAdmin(bootstrap, config, timeout_s))
        self._admin: TopicAdmin | None = None
        self._known: set[str] = set()  # topics that exist: asked once per process
        self._lock = threading.Lock()

    def ensure(self, topic: str, like: str) -> None:
        """Raises :class:`RouteTopicMissing` when ``topic`` is missing and may not be made, and
        :class:`BackendError` when the brokers do not answer or refuse for another reason."""
        with self._lock:
            if topic in self._known:
                return
        try:
            with self._lock:
                if self._admin is None:
                    self._admin = self._new_admin()
                admin = self._admin
            self._ensure(admin, topic, like)
        except BackendError:
            raise
        except Exception as exc:  # noqa: BLE001 - the client raises what it likes
            code = _exc_code(exc)
            if code in AUTHORIZATION_CODES:
                raise RouteTopicMissing(topic) from None
            why = type(exc).__name__ if code is None else _error_name(exc.args[0])
            raise BackendError(f"routed topic {topic!r} could not be made: {why}") from None
        with self._lock:
            self._known.add(topic)

    def _ensure(self, admin: TopicAdmin, topic: str, like: str) -> None:
        if admin.shape(topic) is not None:
            return
        shape = admin.shape(like)
        if shape is None or not shape[0]:
            raise BackendError(f"events topic {like!r} is missing: a routed topic copies its shape")
        same = topic.replace(".", "_")
        other = next((n for n in admin.names() if n != topic and n.replace(".", "_") == same), None)
        if other is not None:
            raise RouteTopicCollides(topic, other)
        config = {"message.timestamp.type": "LogAppendTime"}
        insync = admin.min_insync(like)
        if insync is not None:
            config["min.insync.replicas"] = insync
        try:
            admin.create(topic, *shape, config)
        except Exception as exc:
            if _exc_code(exc) != TOPIC_ALREADY_EXISTS:  # else another instance was faster
                raise
        else:
            log.info("routed topic %r made with %d partitions and %d replicas", topic, *shape)


class RouteTopics(Protocol):
    """What :meth:`KafkaBackend.ensure_route_topic` uses: :class:`AdminRouteTopics`, or a fake."""

    def ensure(self, topic: str, like: str) -> None: ...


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


def routed_key(event: Mapping[str, Any], fields: Sequence[str]) -> bytes:
    """The Kafka message key of the copy of ``event`` in a routed topic (R28): the compact JSON
    list of the values of ``fields``, normalised as in :func:`event_key` (``["u1"]``, ``[1,"x"]``).
    Only the routers write these topics, so the key is always a list, one field or many."""
    parts = [_key_part(event.get(name)) for name in fields]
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


Message = tuple[bytes, bytes | None, Headers]
"""Key, value (``None``: a tombstone) and headers."""

Part = tuple[int, int]
"""The number of partitions of the topic (0: not known) and the partition of a message."""


def _less(counts: dict[Part, int], part: Part) -> None:
    left = counts.get(part, 0) - 1
    if left > 0:
        counts[part] = left
    else:
        counts.pop(part, None)


class _Batch:
    """Outcome of the messages of one ``send``: ``None`` delivered, else why not."""

    def __init__(self, parts: Sequence[Part], number: int) -> None:
        self.parts = parts  # of each message
        self.number = number  # orders its start among the deliveries
        self.started = time.monotonic()
        self.next_look = 0.0  # when to see again whether it may go on waiting
        self.gave_way = False  # it stopped waiting early, which says nothing of the partition
        self.blocked_since: float | None = None  # no room in the local queue
        self._lock = threading.Lock()
        self._outcome: list[str | None] = [_NO_ANSWER] * len(parts)
        self._waiting: set[int] = set()
        # those of them that the local queue took, and when: oldest first
        self._queued: dict[Part, dict[int, float]] = {}
        self._open: dict[Part, int] = {}  # how many are waiting or not queued yet
        for part in parts:
            self._open[part] = self._open.get(part, 0) + 1
        self._errors: set[str] = set()  # names, for the log
        self._timeouts: set[int] = set()
        self.timed_out = False
        self.fatal = False
        self.end = 0  # offset after the last message delivered

    def leave_out(self, index: int) -> None:
        """This message is not sent, as its partition rests or too many wait for it."""
        with self._lock:
            self._outcome[index] = _RESTING
            _less(self._open, self.parts[index])

    def expect(self, index: int) -> None:
        """Before the message is queued, as the answer may come at any moment after that."""
        with self._lock:
            self._waiting.add(index)

    def queued(self, index: int) -> None:
        """The local queue took the message."""
        with self._lock:
            self.blocked_since = None
            if index in self._waiting:  # else the answer is here already
                self._queued.setdefault(self.parts[index], {})[index] = time.monotonic()

    def forget(self, index: int) -> None:
        """The local queue is full."""
        with self._lock:
            if self.blocked_since is None:
                self.blocked_since = time.monotonic()
            self._waiting.discard(index)

    def _settle(self, index: int, outcome: str | None) -> None:
        self._outcome[index] = outcome
        if index in self._waiting:
            self._waiting.discard(index)
            _less(self._open, self.parts[index])
        queued = self._queued.get(self.parts[index])
        if queued is not None and queued.pop(index, None) is not None and not queued:
            del self._queued[self.parts[index]]

    def fail(self, index: int, code: int | None, name: str) -> None:
        with self._lock:
            self._errors.add(name)
            if code in _TIMEOUT_CODES:
                self.timed_out = True
                self._timeouts.add(index)
            self._settle(index, _TOO_LARGE if code == ERR_MSG_SIZE_TOO_LARGE else _NOT_DELIVERED)

    def report(self, index: int, err: Any, msg: Any) -> None:
        """What the broker said of a message."""
        if err is None:
            with self._lock:
                self._settle(index, None)
                self.end = max(self.end, msg.offset() + 1)
        else:
            self.fatal = self.fatal or _is_fatal(err)
            self.fail(index, _code(err), _error_name(err))

    @property
    def waiting(self) -> bool:
        with self._lock:
            return bool(self._waiting)

    def queued_before(self, moment: float) -> set[Part]:
        """The partitions of the messages that were queued by then and have no answer."""
        with self._lock:
            return {part for part, q in self._queued.items() if next(iter(q.values())) <= moment}

    def waits_for(self, parts: set[Part]) -> bool:
        with self._lock:
            return not parts.isdisjoint(self._open)

    def result(self) -> tuple[list[str | None], list[str]]:
        """The outcomes so far, and the names of the errors seen."""
        with self._lock:
            names = set(self._errors)
            if _NO_ANSWER in self._outcome:
                self.timed_out = True
                names.add("no answer")
            return list(self._outcome), sorted(names)

    def unanswered(self, patience_s: float) -> set[Part]:
        """The partitions of messages to which no leader answered, although they were queued for
        ``patience_s`` or until the client gave them up."""
        waited = self.queued_before(time.monotonic() - patience_s)
        with self._lock:
            return waited | {self.parts[i] for i in self._timeouts}


@dataclass
class _Suspect:
    """A partition that did not answer in time. After its rest one request tries it."""

    until: float
    failures: int = 1
    trial: _Batch | None = None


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
        max_late: int | None,
        monotonic: Callable[[], float],
        client_config: Mapping[str, Any],
        queue_kbytes: int | None = None,
    ) -> None:
        self.topic = topic
        self._error_logs = LogLimit()
        self._factory = factory
        self._timeout_s = timeout_s
        self._cooldown_s = cooldown_s
        self._monotonic = monotonic
        self._conf: dict[str, Any] = {
            _QUEUE_SIZE: 100_000,
            **({} if queue_kbytes is None else {_QUEUE_KBYTES: queue_kbytes}),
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
        self._queue_size = int(self._conf[_QUEUE_SIZE])
        self._max_late = max_late  # requests that may wait for late partitions; None: all
        self._active: list[_Batch] = []  # oldest first
        self._suspects: dict[Part, _Suspect] = {}
        self._ticks = itertools.count()  # orders the starts of batches and the deliveries
        # tick and time of the last delivery of each partition, and time of the last one of all; at
        # first the time from which on they are known
        self._delivered: dict[Part, tuple[int, float]] = {}
        self._known_since = self._last_delivery = time.monotonic()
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

    def send(self, messages: Sequence[Message]) -> list[str | None]:
        """Why each message was not delivered (``None``: it was). Raises when none was."""
        self._current().poll(0)  # reports a fatal error that happened since the last call...
        producer = self._current()  # ...which replaced the producer
        self._count_partitions(producer)
        batch, left_out = self._admit([key for key, _, _ in messages], producer)
        try:
            return self._send(producer, batch, left_out, messages)
        finally:
            self._leave(batch)

    def _send(
        self,
        producer: Any,
        batch: _Batch,
        left_out: set[Part],
        messages: Sequence[Message],
    ) -> list[str | None]:
        for index, message in enumerate(messages):
            if batch.parts[index] in left_out:
                batch.leave_out(index)
            elif not self._produce(producer, batch, index, message):
                break
        while (
            batch.waiting
            and not batch.gave_way
            and time.monotonic() < batch.started + self._timeout_s
        ):
            if self._gives_way(batch):
                batch.gave_way = True
                break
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
        if batch.timed_out and not batch.gave_way:
            self._rest(batch, nothing)
        if nothing:
            error = BackendError(str(outcome[0]))
            error.failed = tuple(i for i, why in enumerate(outcome) if why != _TOO_LARGE)
            raise error
        return outcome

    def _admit(self, keys: Sequence[bytes], producer: Any) -> tuple[_Batch, set[Part]]:
        """The batch of a new request, and the partitions to which it may not send.

        These are the ones that rest, the ones that another request is trying after their rest,
        and the late ones while enough requests wait for late partitions already: requests with
        events for the other partitions need the places and the local queue too.
        """
        with self._lock:
            count = self.partitions if self._by_partition else None
            parts = [(count, _partition(key, count)) if count else (0, 0) for key in keys]
            batch = _Batch(parts, next(self._ticks))
            left_out: set[Part] = set()
            if self._max_late is not None:
                late, waiting = self._late()
                if late and (
                    len(waiting) >= self._max_late or len(producer) >= self._queue_size // 2
                ):
                    left_out = late & set(parts)
            now = self._monotonic()
            for part in set(parts) & self._suspects.keys():
                suspect = self._suspects[part]
                if now < suspect.until or suspect.trial is not None:
                    left_out.add(part)
                elif part not in left_out:
                    suspect.trial = batch
            self._active.append(batch)
            return batch, left_out

    def _leave(self, batch: _Batch) -> None:
        """However a request ended, it no longer waits and no longer tries a partition."""
        with self._lock:
            self._active.remove(batch)
            for suspect in self._suspects.values():
                if suspect.trial is batch:
                    suspect.trial = None

    def _late(self) -> tuple[set[Part], list[_Batch]]:
        """The late partitions, and the requests that wait for one of them or, while no message at
        all gets through or some partition is late, for room in the local queue; oldest first.
        Needs the lock."""
        old = time.monotonic() - LATE_S
        late = set().union(*(self._late_for(b, old) for b in self._active))
        full = bool(late) or self._last_delivery <= old
        return late, [
            b for b in self._active if (full and self._blocked(b, old)) or b.waits_for(late)
        ]

    def _late_for(self, batch: _Batch, old: float) -> set[Part]:
        """The partitions that have not answered a message of ``batch`` that was queued by ``old``,
        and that have delivered nothing since then."""
        if batch.started > old:
            return set()
        return {
            part
            for part in batch.queued_before(old)
            if self._delivered.get(part, (0, self._known_since))[1] <= old
        }

    @staticmethod
    def _blocked(batch: _Batch, old: float) -> bool:
        since = batch.blocked_since
        return since is not None and since <= old

    def _gives_way(self, batch: _Batch) -> bool:
        """Whether too many older requests wait for late partitions."""
        now = time.monotonic()
        old = now - LATE_S
        if self._max_late is None or batch.started > old or now < batch.next_look:
            return False
        batch.next_look = now + min(_LOOK_S, LATE_S / 4)
        with self._lock:
            if not self._blocked(batch, old) and not self._late_for(batch, old):
                return False
            return batch in self._late()[1][self._max_late :]

    def _rest(self, batch: _Batch, nothing: bool) -> None:
        """Start the cooldown after a timeout; ``nothing``: no message was delivered."""
        with self._lock:
            now = self._monotonic()
            if not (self._by_partition and self.partitions):
                if nothing:
                    self._down_until = now + self._cooldown_s
                return
            for part in batch.unanswered(min(LATE_S, self._timeout_s / 2)):
                tick, _ = self._delivered.get(part, (-1, 0.0))
                if part[0] != self.partitions or tick > batch.number:
                    continue  # counted in another way, or it has answered since
                suspect = self._suspects.get(part)
                if suspect is None:
                    self._suspects[part] = _Suspect(now + self._cooldown_s)
                elif suspect.trial is batch:  # else the same failure, seen by another request
                    rest = self._cooldown_s * min(2**suspect.failures, _MAX_REST_FACTOR)
                    suspect.failures = min(suspect.failures + 1, _MAX_REST_FACTOR)
                    suspect.until = now + rest

    def _report(self, batch: _Batch, index: int, err: Any, msg: Any) -> None:
        """Delivery callback; runs on whichever thread polls the producer."""
        batch.report(index, err, msg)
        if err is None and self._by_partition:
            part = batch.parts[index]
            with self._lock:
                self._last_delivery = time.monotonic()
                self._delivered[part] = (next(self._ticks), self._last_delivery)
                self._suspects.pop(part, None)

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
                self._suspects.clear()  # they were counted in another way
                self._delivered.clear()
                self._known_since = time.monotonic()
            self._next_count = self._monotonic() + (_COUNT_AGE_S if count else _COUNT_RETRY_S)
        if not count:
            more = self._error_logs.check("partitions")
            if more is not None:
                log.warning("the partitions of the events topic: %s%s", why, left_out(more))

    def _produce(self, producer: Any, batch: _Batch, index: int, message: Message) -> bool:
        """Queue one message; false when the local queue stayed full for too long."""
        key, value, headers = message
        while True:
            batch.expect(index)
            try:
                producer.produce(
                    self.topic,
                    key=key,
                    value=value,
                    on_delivery=partial(self._report, batch, index),
                    headers=list(headers),
                )
                batch.queued(index)
                return True
            except BufferError:
                batch.forget(index)
                batch.gave_way = self._gives_way(batch)
                if batch.gave_way or time.monotonic() >= batch.started + self._timeout_s:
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


class _RulesOfState:
    """What the backend must know of the rules, taken from the config topic."""

    def __init__(self, state: ConfigState) -> None:
        self._state = state
        self._lock = threading.Lock()
        self._of_rule: dict[str, tuple[str, frozenset[str]]] = {}  # operation, regex fields
        self._known: tuple[int, int, frozenset[str]] = (-1, 0, frozenset())

    def now(self) -> tuple[int, frozenset[str]]:
        """How many rules run, and the fields that their regular expressions read. Only rules that
        have changed since the last call are looked at."""
        version, loaded, fields = self._known
        if version == self._state.rules_changed:
            return loaded, fields
        with self._lock:
            version = self._state.rules_changed  # before the rules: a later change is seen again
            of_rule: dict[str, tuple[str, frozenset[str]]] = {}
            for rule_id, stamp in self._state.rule_stamps().items():
                if not stamp.enabled:
                    continue
                before = self._of_rule.get(rule_id)
                if before is not None and before[0] == stamp.operation:
                    of_rule[rule_id] = before
                    continue
                head = self._state.rule(rule_id)
                if head is None:
                    continue
                try:
                    of_rule[rule_id] = head.operation, regex_fields_of(readable_rule(head).rule)
                except UnreadableRule:  # the workers refuse it too
                    of_rule[rule_id] = head.operation, frozenset()
            self._of_rule = of_rule
            fields = frozenset().union(*(found for _, found in of_rule.values()))
            self._known = (version, len(of_rule), fields)
            return len(of_rule), fields


class KafkaBackend:
    """Implements ``Backend``; see the module doc.

    ``stream`` is the engine stream the workers assign to ``events_topic``, or with ``shared`` to
    those of its records that name none. ``rules_from``: see "Several instances"; :meth:`apply_rule`
    and :meth:`remove_rule` do not work then. The factories (``conf -> client``) replace
    ``confluent_kafka.Producer`` and ``Consumer`` in tests, and ``look`` the
    :class:`patternstudio.runtime.kafka_probe.KafkaProbe` that ``rules_from`` needs. Raises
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
        shared: bool = False,
        event_key_fields: tuple[str, ...] = (),
        alert_buffer: int = 10_000,
        alert_buffer_bytes: int = MAX_BYTES,
        max_regex_field_len: int = MAX_STRING_LEN,
        delivery_timeout_s: float = 10.0,
        ingest_timeout_s: float | None = None,  # of events; None: delivery_timeout_s
        max_late_requests: int = 64,
        max_ingest_bytes: int = MAX_INGEST_BYTES,
        cooldown_s: float = 5.0,
        start_timeout_s: float = 10.0,
        retry_s: float = 1.0,
        refused_retry_s: float = _REFUSED_RETRY_S,
        client_config: Mapping[str, Any] | None = None,
        producer_factory: ClientFactory | None = None,
        consumer_factory: ClientFactory | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        rules_from: ConfigState | None = None,
        look: Callable[[Collection[TopicPartition]], View] | None = None,
        look_every_s: float = 10.0,
        empty_s: float = EMPTY_S,
        signer: RuleSigner | None = None,
        alert_dedup_window_ms: int = DEFAULT_WINDOW_MS,
        route_topics: RouteTopics | None = None,
    ) -> None:
        if not math.isfinite(delivery_timeout_s) or delivery_timeout_s <= 0:
            raise ValueError("delivery_timeout_s must be a finite number > 0")
        if ingest_timeout_s is None:
            ingest_timeout_s = delivery_timeout_s
        if not math.isfinite(ingest_timeout_s) or ingest_timeout_s <= 0:
            raise ValueError("ingest_timeout_s must be a finite number > 0")
        if max_late_requests < 1:
            raise ValueError("max_late_requests must be >= 1")
        new_producer, _ = _clients(producer_factory, None, "Producer")
        self._new_consumer, self._tp = _clients(consumer_factory, None, "Consumer")
        self._stream = stream
        self._shared = shared
        self._key_fields = tuple(event_key_fields)
        self._events_topic = events_topic
        if route_topics is None and rules_from is not None:  # routes are in the config topic
            route_topics = AdminRouteTopics(bootstrap, client_config)
        self._route_topics = route_topics
        self._max_regex_field_len = max_regex_field_len
        self._start_timeout_s = start_timeout_s
        self._retry_s = retry_s
        self._refused_retry_s = refused_retry_s
        self._bootstrap = bootstrap
        self._client_config = dict(client_config or {})
        self._alerts_topic = alerts_topic
        self._look_every_s = look_every_s
        self._empty_s = empty_s
        self._parts = 0  # of the alerts topic that the consumer has now
        self._alerts: AlertBuffer
        self._log_reader: AlertLogReader | None = None  # with several instances
        if rules_from is None:
            self._alerts = AlertBuffer(alert_buffer, max_bytes=alert_buffer_bytes)
        else:
            if look is None:
                if consumer_factory is not None:
                    raise ValueError("consumer_factory needs look")
                # the ends as the alert consumers read: they never get an open transaction
                isolation = str(
                    self._client_config.get("isolation.level", "read_committed")
                ).lower()
                committed = isolation != "read_uncommitted"
                ask = ask_broker(
                    self._client_config, alerts_topic, _LOOK_TIMEOUT_S, committed=committed
                )
                look = KafkaProbe(bootstrap, ask).look
            self._alerts = AlertLog(
                alerts_topic,
                alert_buffer,
                connect=lambda: self._new_consumer(bounded(self._consumer_options())),
                topic_partition=self._tp,
                max_bytes=alert_buffer_bytes,
                retry_s=retry_s,
                dedup_window_ms=alert_dedup_window_ms,
            )
            self._log_reader = AlertLogReader(self._alerts, look)
        self._dedup_window_ms = alert_dedup_window_ms
        AlertDedup(alert_dedup_window_ms)  # checks the window
        # without ``rules_from``: the repeats among the alerts from the start on (R24)
        self._readback: Readback | None = None
        self._repeats = 0

        def publisher(topic: str, timeout_s: float, of_events: bool) -> _Publisher:
            return _Publisher(
                topic,
                bootstrap,
                new_producer,
                timeout_s=timeout_s,
                cooldown_s=cooldown_s,
                by_partition=of_events,
                max_late=max_late_requests if of_events else None,
                monotonic=monotonic,
                client_config=self._client_config,
                # the records of the requests that wait, which hold at most ``max_ingest_bytes``,
                # with room for their keys and headers; not the 1 GiB of librdkafka
                queue_kbytes=max(1, 2 * max_ingest_bytes // 1024) if of_events else None,
            )

        self._signer = signer
        self._rules_topic = rules_topic
        self._of_state = None if rules_from is None else _RulesOfState(rules_from)
        self._config = rules_from
        # two producers, so that a full queue of events cannot delay a rule change
        self._rules = (
            publisher(rules_topic, delivery_timeout_s, False) if rules_from is None else None
        )
        self._events = publisher(events_topic, ingest_timeout_s, True)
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
            if self._log_reader is not None:
                threading.Thread(
                    target=self._log_reader.watch,
                    args=(stopping, self._look_every_s),
                    name="patternstudio-alerts-watch",
                    daemon=True,
                ).start()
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
    def route_of(self, rule: Rule) -> tuple[str, tuple[str, ...], tuple[str, ...]] | None:
        """The routed topic, source topics and key fields of the route that ``rule`` needs here;
        ``None`` without one, or when this backend records no routes (see "Routes"). Decided as the
        change decides it: by ``["meta"]`` of the config topic, which may say that the events topic
        became a shared one while this instance does not know it yet."""
        if self._config is None:
            return None
        meta = self._config.meta
        need = route_need(
            rule,
            events_topic=self._events_topic if meta is None else meta.events_topic,
            default_stream=self._stream if meta is None else meta.default_stream,
            shared=self._shared if meta is None else meta.shared,
            key_fields=self._key_fields if meta is None else meta.event_key_fields,
        )
        return None if need is None else (routed_topic(need[1]), *need)

    def ensure_route_topic(self, rule: Rule) -> str | None:
        """See :class:`patternstudio.api.backend.Routes`."""
        route = self.route_of(rule)
        if route is None or self._route_topics is None:
            return None
        self._route_topics.ensure(route[0], self._events_topic)
        return route[0]

    def check_rule(self, rule: Rule) -> None:
        if self.route_of(rule) is not None:
            # the routers name the stream of each copy, and a stream without a topic of the
            # events is read from the topic of its name
            unnamable = unnamable_streams(rule) + [
                s for s in rule_streams(rule) if s in (".", "..")
            ]
            if unnamable:
                raise InvalidStreamName(sorted(unnamable))
            return
        streams = split_streams(rule, shared=self._shared)
        if streams:
            raise SplitStreams(streams)
        unnamable = self._unnamable(rule)
        if unnamable:
            raise InvalidStreamName(unnamable)
        self._check_key(rule)

    def _unnamable(self, rule: Rule) -> list[str]:
        """On a topic of one stream the names in a rule are free, as no record holds them."""
        return unnamable_streams(rule) if self._shared else []

    def _check_key(self, rule: Rule) -> None:
        fields, partition_by = self._key_fields, tuple(rule.partition_by)
        if not set(fields) <= set(partition_by) or (partition_by and not fields):
            raise PartitionKeyMismatch(fields, partition_by)

    def rule_warnings(self, rule: Rule) -> list[str]:
        out = []
        if rule.time_semantics == "event":
            out.append(EVENT_TIME_WARNING)
        elif (shortest_within_ms(rule) or MIN_WITHIN_MS) < MIN_WITHIN_MS:
            out.append(SHORT_WITHIN_WARNING)
        if self.route_of(rule) is not None:
            out.append(ROUTED_WARNING)
        else:
            if split_streams(rule, shared=self._shared):
                out.append(
                    "the workers cannot join streams: a rule may use only one per pattern part"
                )
            try:
                self._check_key(rule)
            except PartitionKeyMismatch:
                keys = ", ".join(self._key_fields) or "none, so partition_by must be empty"
                out.append(f"partition_by does not contain the event key fields ({keys})")
        for name in self._unnamable(rule):
            out.append(f"no event can name stream {name!r}, so the rule never sees one of it")
        if not self._shared:
            out += [
                f"stream {name!r} is not fed by this deployment, only {self._stream!r} is"
                for name in sorted(rule_streams(rule) - {self._stream})
            ]
        return [w if len(w) <= MAX_WARNING_LEN else w[: MAX_WARNING_LEN - 3] + "..." for w in out]

    def apply_rule(self, rule: Rule) -> None:
        if not rule.enabled:
            self.remove_rule(rule.id)
            return
        publisher = self._rules_publisher()
        self.check_rule(rule)
        fields = regex_fields_of(rule)
        # until the broker confirms the change either version may be running
        self._set_regex_fields(rule.id, fields | self._rule_regex_fields.get(rule.id, frozenset()))
        publisher.send([self._rule_record(rule.id, rule.model_dump_json().encode())])
        self._set_regex_fields(rule.id, fields)
        with self._lock:
            self._loaded.add(rule.id)

    def remove_rule(self, rule_id: str) -> None:
        self._rules_publisher().send([self._rule_record(rule_id, None)])
        self._set_regex_fields(rule_id, None)
        with self._lock:
            self._loaded.discard(rule_id)

    def _rule_record(self, rule_id: str, value: bytes | None) -> Message:
        key = rule_id.encode()
        if self._signer is None:
            return key, value, ()
        return key, value, tuple(self._signer.headers(self._rules_topic, key, value))

    def _rules_publisher(self) -> _Publisher:
        if self._rules is None:
            raise RuntimeError("the rules are written through the config topic")
        return self._rules

    def _rules_now(self) -> tuple[int, frozenset[str]]:
        """How many rules are loaded, and the fields that their regular expressions read."""
        if self._of_state is not None:
            return self._of_state.now()
        with self._lock:
            return len(self._loaded), self._regex_fields

    def _set_regex_fields(self, rule_id: str, fields: frozenset[str] | None) -> None:
        with self._lock:
            if fields is None:
                self._rule_regex_fields.pop(rule_id, None)
            else:
                self._rule_regex_fields[rule_id] = fields
            self._regex_fields = frozenset().union(*self._rule_regex_fields.values())

    # ----------------------------------------------------------------- events
    def ingest(
        self,
        stream: str,
        events: Sequence[dict[str, Any]],
        event_ids: Sequence[tuple[str, int]] | None = None,
    ) -> IngestResult:
        """With ``event_ids`` each record gets the header ``patternstudio-event-id``
        (``<key>/<position>``), by which the workers drop a resent event."""
        if self._stopped:
            raise BackendStopped("the backend is stopped")
        rejected: list[Rejection] = []
        failed: list[int] = []
        messages: list[Message] = []
        positions: list[int] = []  # index in ``events`` of each message
        _, regex_fields = self._rules_now()
        headers: Headers = ((STREAM_HEADER, stream.encode()),) if self._shared else ()
        for index, event in enumerate(events):
            if stream != self._stream and not self._shared:
                reason = f"only stream {self._stream!r} is ingested by this deployment"
            elif regex_field_too_long(event, regex_fields, self._max_regex_field_len):
                reason = "regex field value too long"
            else:
                positions.append(index)
                own = headers
                if event_ids is not None:
                    own = (*headers, (EVENT_ID_HEADER, event_id(*event_ids[index])))
                messages.append(
                    (
                        event_key(event, self._key_fields),
                        json.dumps(event, allow_nan=False).encode(),
                        own,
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
                if exc.failed is None:
                    exc.failed = tuple(positions)
                else:
                    exc.failed = tuple(positions[i] for i in exc.failed)
                raise
            for index, why in zip(positions, outcome, strict=True):
                if why is not None:
                    if why != _TOO_LARGE:
                        failed.append(index)
                    rejected.append({"index": index, "reason": f"event {why}"})
            rejected.sort(key=lambda r: r["index"])
        self._count("accepted", len(events) - len(rejected))
        self._count("rejected", len(rejected))
        return IngestResult(len(events) - len(rejected), rejected, failed)

    def note_rejected(self, count: int) -> None:
        self._count("rejected", count)

    # ----------------------------------------------------------------- alerts
    def _consumer_options(self) -> dict[str, Any]:
        conf = {
            **self._client_config,
            "bootstrap.servers": self._bootstrap,
            "group.id": f"{_GROUP_PREFIX}{uuid.uuid4().hex}",  # every instance sees all alerts
            "auto.offset.reset": "latest",
            "enable.auto.commit": False,
            # after a broker outage the group waits for the session of the consumer's old member id
            "session.timeout.ms": 10_000,
        }
        if self._log_reader is not None:
            # never go on somewhere else in silence
            conf |= {"auto.offset.reset": "error", "enable.partition.eof": True}
        return conf

    def _read_alerts(self, stopping: threading.Event, ready: threading.Event) -> None:
        """Thread body: one consumer after another until ``stopping`` is set."""
        conf = self._consumer_options()
        if self._log_reader is not None:
            conf["topic.metadata.refresh.interval.ms"] = _NEW_PARTITIONS_MS
        positions: dict[int, int] = {}  # next offset by partition; survives a reconnection
        while not stopping.is_set():
            consumer: Any = None
            try:
                if self._log_reader is not None and not self._log_reader.identify():
                    stopping.wait(self._retry_s)
                    continue
                self._parts = 0
                consumer = self._new_consumer(conf)
                consumer.subscribe(
                    [self._alerts_topic], on_assign=partial(self._on_assign, positions, ready)
                )
                self._poll_alerts(consumer, positions, stopping, self._idle(consumer, conf))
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
        self._parts = len(partitions)
        if not partitions:
            ready.clear()  # it reads nothing: see _idle
        if self._log_reader is not None:
            try:
                self._log_reader.assigned(consumer, partitions, _WATERMARK_TIMEOUT_S)
            except Exception as exc:  # noqa: BLE001 - tried again with a new consumer
                self._poll_error(type(exc).__name__)
                self._log_reader.again.set()
            return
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
        if self._readback is None and partitions:
            # a partition whose end could not be asked for has no position: it counts as starting
            # at 0, so nothing of it is read back, and a repeat of an alert there from before the
            # start is not recognised
            start = [0] * (max(part.partition for part in partitions) + 1)
            for p, at in positions.items():
                if p < len(start):
                    start[p] = at
            topic = Topic(self._alerts_topic, self._temporary_consumer, self._tp)
            dedup = AlertDedup(self._dedup_window_ms)
            self._readback = Readback(dedup, start, partial(read_back, topic, start))
        consumer.assign(partitions)
        self._find_rules_end(consumer)
        if partitions:
            ready.set()

    def _idle(self, consumer: Any, conf: Mapping[str, Any]) -> IdleMember:
        """Notices a consumer that got no partition although the topic has some. It is the only
        member of its group, so none is without an owner then."""

        def ask() -> tuple[int, int] | None:
            topic = self._alerts_topic
            found = consumer.list_topics(topic, timeout=_WATERMARK_TIMEOUT_S).topics.get(topic)
            if found is None or found.error is not None:
                return None
            return len(found.partitions), 0

        group = str(conf["group.id"])
        return IdleMember("alert consumer", [self._alerts_topic], group, ask, empty_s=self._empty_s)

    def _find_rules_end(self, consumer: Any) -> None:
        """After a restart, what the workers should have read although nothing changed since."""
        if self._rules is None:
            return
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
        self,
        consumer: Any,
        positions: dict[int, int],
        stopping: threading.Event,
        idle: IdleMember | None = None,
    ) -> None:
        """Read until ``stopping`` is set, the consumer is unusable, or it has no partition."""
        since = time.monotonic()
        while not stopping.is_set():
            if idle is not None and idle.check(self._parts):
                return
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
            reader = self._log_reader
            if reader is not None:
                if reader.again.is_set():
                    return
                known = reader.alerts.topic_id is not None
                if not self._ready.is_set() and known and self._parts:
                    self._ready.set()
            if msg is None:
                continue
            err = msg.error()
            if err is None and reader is not None:
                self._count_alert(reader.take(msg))
            elif err is None:
                self._receive(msg)
                positions[msg.partition()] = msg.offset() + 1
            elif _code(err) == ERR_PARTITION_EOF:
                if reader is not None:
                    reader.reached_end(msg)
            else:
                self._poll_error(_error_name(err))
                if _code(err) in AUTHORIZATION_CODES:
                    self._alerts_refused(err)
                    return
                if _is_fatal(err) or (reader is not None and _code(err) not in CONSUMER_TOLERATED):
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
        for publisher in filter(None, (self._rules, self._events)):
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

    def _receive(self, msg: Any) -> None:
        """Raises if the readback that a repeat needs fails: the alert is read again then."""
        alert = parse_alert(msg.value())
        readback = self._readback
        if (
            alert is not None
            and readback is not None
            and readback.seen(msg.partition(), msg.offset(), alert["match_id"], alert["ts_ms"])
        ):
            self._repeats += 1
            return
        if alert is not None:
            self._alerts.publish(alert)
        self._count_alert(None if alert is None else True)

    def _temporary_consumer(self) -> Any:
        """For a readback: without commits, it reports the end of a partition."""
        conf = self._consumer_options() | {
            "auto.offset.reset": "error",
            "enable.partition.eof": True,
        }
        return self._new_consumer(bounded(conf))

    def _count_alert(self, new: bool | None) -> None:
        """``None``: it was no alert; false: one from before the start."""
        if new is None:
            self._count("alerts_invalid")
        elif new:
            self._count("alerts")

    def alerts(self) -> AlertBuffer:
        return self._alerts

    # ------------------------------------------------------------------- info
    def info(self) -> dict[str, Any]:
        with self._lock:
            counters = dict(self._counters)
        loaded, regex_fields = self._rules_now()
        return {
            "mode": "kafka",
            "rules_loaded": loaded,
            "rules_position": None if self._rules is None else self._rules.end,
            "regex_fields": sorted(regex_fields),
            "event_key_fields": list(self._key_fields),
            "shared_events": self._shared,
            "alert_consumer_ready": self._ready.is_set(),
            "alerts_refused": self._refused,
            **counters,
            "alert_subscribers": self._alerts.subscriber_count,
            "alert_subscribers_dropped": self._alerts.subscribers_dropped,
            "alert_repeats_dropped": (
                self._alerts.repeats if isinstance(self._alerts, AlertLog) else self._repeats
            ),
        }

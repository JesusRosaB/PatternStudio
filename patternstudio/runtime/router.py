"""The router (R28): copies the events of the route sources into the routed topics, exactly once.

A rule that joins streams of several topics, or whose ``partition_by`` does not hold the event key
fields, gets a **route** in the config topic (:mod:`patternstudio.api.config_records`):
``["route", topic]`` names its source topics and key fields. A router follows the config topic
(:class:`RouteTable`) and copies every event of the sources into ``topic``, keyed by the compact
JSON list of the values of the key fields (:func:`patternstudio.api.kafka_backend.routed_key`,
``["u1"]``), so that the workers that read the routed topics (``--routed-events``, Task 31) get
every event of one key in one partition.

**Exactly once** (V4, ``tests/integration/copy_loop.py``). Each batch that the consumer gives is
copied in one Kafka transaction, in this order: ``begin_transaction``, the copies,
``send_offsets_to_transaction`` with the positions of the consumer and its group metadata,
``commit_transaction`` (tried again while its error is retriable). The consumer reads
``read_committed`` and never commits offsets by itself: the offsets of the group move only with
the copies. On an error that ``txn_requires_abort`` the transaction is aborted; on any other error
of the client, or a failed abort, the producer is replaced by one with the same
``transactional.id`` (``<group>.<instance>``), whose ``init_transactions`` settles what the old one
left. Either way the consumer goes back to the committed offsets of the group, which say what was
copied, and the records come again. A rewind that fails is tried again before anything more is
read. Routers of one group share the partitions of the sources; any number may run.

**Each copy** has the value of the event as it is, the headers of the event, and:

* ``patternstudio-event-id``: kept if the event has one (the id of the API, by which workers drop a
  resent event), else ``route:<topic>:<partition>:<offset>`` of the source record;
* ``patternstudio-stream``: the stream of the event in its source topic, by the convention of the
  API (:func:`~patternstudio.api.config_records.route_need`): a topic other than the events topic of
  ``["meta"]`` holds the stream of its name; the events topic holds the default stream, or, if it is
  shared, the stream that the header of the record names (the default stream without one). A header
  that the event had is replaced by this one, except in a shared events topic;
* ``patternstudio-source``: ``<topic>:<partition>:<offset>:<time>`` of the source record, its
  timestamp being its time (:mod:`patternstudio.runtime.routed_order`).

**Progress** (:mod:`patternstudio.runtime.routed_order`). Every ``progress_every_s`` the router
writes a progress record into every partition of the routed topic of each route, in a transaction
of its own: for each source partition of the route that it copies, the bound of the copies still to
come. After a record that it copied (committed), that is its time and the next offset. For a
partition that it has read to its end (its position is the end of the log, asked of the broker),
it is also the wall time of the router, taken before it asked, less ``progress_margin_ms``: any
record written later has a later append time, as long as the clocks of the router and of the
brokers differ by less than that. With the number of partitions of each source. The workers run a
routed copy only once every source partition is past it, so a source that is quiet still lets the
others through, and a router that stands still holds them back instead of letting them through out
of order.

**Refused records.** A time marker of a source (no value, header ``patternstudio-time``) is not an
event: it is skipped. A record without an append time (a source topic with ``CreateTime``) is not
copied: the order of the routed rules is that of the append times, and a time that a producer chose
proves nothing of it. It goes to the dead letter with the reason ``source_not_append_time``, counted
in ``router_not_append_time`` and logged once per topic. A record whose value is not a JSON object,
or that lacks a key field of a route (a top-level field, as the engine reads ``partition_by``;
``null`` is a value), goes to the dead letter with the reason ``route_key_missing`` (with the cause
after ``: `` when the value cannot be read), once per record. A copy that the broker refuses for
itself (too large, invalid) aborts its transaction; when the record comes again it goes to the dead
letter with the reason ``route_copy_failed: <error>`` and the others are copied, so no record stops
the router. A dead letter that cannot be written is counted (``router_dead_letter_failures``) and
the record is consumed all the same (:mod:`patternstudio.runtime.deadletter`). Dead letters are not
part of the transaction: those of a batch are put after its commit, then flushed (at most the sink's
``flush_timeout_s``), so an aborted batch puts none; they are lost if the process ends between the
commit and their delivery.

**No backfill.** A route copies nothing older than itself: for each (route, source) the
:class:`RouteTable` keeps the timestamp of the route record that first named the source, and a
record of that source with an older timestamp is consumed without a copy for that route
(``router_older_than_route``). See :class:`RouteTable` and ``docs/runtime.md`` for the limits
(clocks, a compacted config topic).

**A router that stands still** (a paused container, a host that sleeps) keeps its transaction open:
until the broker aborts it after ``transaction.timeout.ms`` (``transaction_timeout_ms``,
``--transaction-timeout-ms``; 60 s by default in librdkafka), a ``read_committed`` reader of the
routed partitions it wrote to reads nothing past it, the workers included. Its partitions go to
another router of the group after the session timeout of its consumer (45 s by default of
librdkafka; ``consumer_config``, ``--consumer-config session.timeout.ms=10000`` in the HA compose
file, as for the workers). One that is killed and started again with the same ``--instance-id``
settles its open transaction at once (``init_transactions``): the HA compose file gives each
machine's router a fixed one.

**Routes change while it runs.** Before each batch the router takes the routes and subscribes to
the union of their sources, so a route added or removed is followed without a restart. Nothing is
copied before ``["meta"]`` is read: the streams depend on it.

**Signed routes.** With ``public_keys`` (``--rules-public-key``, at most two) a route record, a
tombstone included, is taken only with a valid signature of one of them over the config topic, its
key and its value (:mod:`patternstudio.runtime.rule_signing`); another one is skipped, the route
stays as it was, and it is counted in ``router_route_records_invalid{reason="signature"}``. So is a
route written before the API had a signing key. ``["meta"]`` is not signed, and a signed route
record written again later is valid again (both: ``docs/runtime.md``, The router).
"""

from __future__ import annotations

import logging
import os
import socket
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from functools import partial
from typing import TYPE_CHECKING, Any, Protocol

from patternstudio.api.config_reader import TopicFollower
from patternstudio.api.config_records import ConfigState, Meta, Route, encode_key
from patternstudio.api.kafka_backend import routed_key
from patternstudio.runtime.contracts import Headers, Record
from patternstudio.runtime.deadletter import DeadLetterSink
from patternstudio.runtime.decode import DecodeError, decode_record
from patternstudio.runtime.event_dedup import EVENT_ID_HEADER, ROUTE_ID_PREFIX
from patternstudio.runtime.health import UNHEALTHY_S, stalled
from patternstudio.runtime.kafka import (
    OFFSET_BEGINNING,
    ClientFactory,
    TopicPartitionFactory,
    _clients,
    _code,
    _error_text,
    _verifying_keys,
)
from patternstudio.runtime.kafka_config import connection_options
from patternstudio.runtime.routed_order import (
    PROGRESS_HEADER,
    SOURCE_HEADER,
    encode_progress,
    encode_source,
)
from patternstudio.runtime.streams import STREAM_HEADER

if TYPE_CHECKING:
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

__all__ = [
    "DEFAULT_GROUP",
    "INVALID_ROUTE_REASONS",
    "ROUTER_METRIC_NAMES",
    "ROUTE_COPY_FAILED",
    "ROUTE_KEY_MISSING",
    "RouteFollower",
    "RouteTable",
    "Router",
    "RouterError",
]

logger = logging.getLogger(__name__)

DEFAULT_GROUP = "patternstudio-router"
ROUTE_KEY_MISSING = "route_key_missing"
ROUTE_COPY_FAILED = "route_copy_failed"
ROUTE_NOT_APPEND_TIME = "source_not_append_time"
INVALID_ROUTE_REASONS = ("signature",)
BATCH = 500
"""Records in one transaction at most."""
CALL_S = 30.0
"""Limit of one call of the client."""
COMMIT_TRIES = 10
"""Tries of one commit that fails with a retriable error; then a new producer settles it."""
LAG_EVERY_S = 1.0
IDLE_S = 0.1
OWN_CONSUMER_KEYS = ("group.id", "isolation.level", "enable.auto.commit", "auto.offset.reset")
"""Settings of the consumer that exactly once depends on: ``consumer_config`` may not change them
(``group.id`` is ``--group``)."""
LOG_APPEND_TIME = 2  # the timestamp type of confluent-kafka for an append time of the broker
PROGRESS_EVERY_S = 0.2
"""How often the router writes progress records (module doc, Progress)."""
PROGRESS_MARGIN_MS = 1000
"""How far the clocks of the router and of the brokers may differ."""
COUNTS_EVERY_S = 30.0
"""How long the number of partitions of a topic is taken as known."""

ROUTER_METRIC_NAMES = (
    "router_copied",
    "router_transactions",
    "router_aborts",
    "router_producers_replaced",
    "router_dead_lettered",
    "router_dead_letter_failures",
    "router_time_markers_skipped",
    "router_not_append_time",
    "router_older_than_route",
    "router_consumer_errors",
    "router_progress_records",
)
"""The counters of :attr:`Router.metrics`."""

_META_KEY = encode_key(("meta",))
_ROUTE_KEY = encode_key(("route",))[:-1] + b","  # the start of the key of every route record
_REFUSED_COPY = {
    2,  # CORRUPT_MESSAGE
    10,  # MSG_SIZE_TOO_LARGE
    18,  # RECORD_LIST_TOO_LARGE
    87,  # INVALID_RECORD
}
"""Errors of the broker about the copy itself: the same copy fails again, whatever the state."""


class RouterError(Exception):
    """The router cannot go on (the config topic cannot be used, a client failed for good)."""


class Follower(Protocol):
    """What keeps :attr:`Router.table` up to date (:class:`RouteFollower`)."""

    def start(self) -> None: ...

    def wait_loaded(self, timeout_s: float) -> bool: ...

    def problem(self) -> str | None: ...

    def stop(self) -> None: ...


class RouteTable:
    """The routes and ``["meta"]`` of the config topic; the other records are passed over. A
    :class:`~patternstudio.api.config_reader.Followed`: only the thread that reads changes it, any
    thread may ask.

    **Starts.** For each source of each route, the time of the route record that first named it
    (:meth:`note_time`, the timestamp of the record in the config topic): the router copies no
    record of that source that is older (module doc, No backfill). A route removed and written
    again starts anew; a record that changes a route keeps the start of the sources that it had."""

    def __init__(self, config_topic: str, public_keys: Sequence[Ed25519PublicKey] = ()) -> None:
        self.topic = config_topic
        self._keys = _verifying_keys(public_keys)
        self._state = ConfigState()
        self.invalid_reasons: dict[str, int] = dict.fromkeys(INVALID_ROUTE_REASONS, 0)
        self._lock = threading.Lock()
        self._starts: dict[tuple[str, str], int] = {}  # (routed topic, source) -> ms
        self._time: tuple[int, int] | None = None  # offset and timestamp of the next record

    @property
    def verified(self) -> bool:
        return bool(self._keys)

    @property
    def position(self) -> int:
        return self._state.position

    def advance(self, position: int) -> None:
        self._state.advance(position)

    def note_time(self, offset: int, ts_ms: int | None) -> None:
        """The timestamp of the record at ``offset``, before :meth:`apply` gets it; ``None`` or
        a negative one: not known (the sources of a new route then have no start)."""
        self._time = None if ts_ms is None or ts_ms < 0 else (offset, ts_ms)

    def apply(self, offset: int, key: bytes, value: bytes | None, headers: Headers = ()) -> None:
        """Raises :class:`~patternstudio.api.config_records.ConfigRecordError` for an unreadable
        ``["meta"]`` or a newer format: the follower stops there."""
        if key == _META_KEY:
            self._state.apply(offset, key, value)
        elif key.startswith(_ROUTE_KEY):
            why = self._unsigned(key, value, headers)
            if why is None:
                self._apply_route(offset, key, value)
                return
            self.invalid_reasons["signature"] += 1
            self._state.advance(offset + 1)
            logger.warning(
                "route record invalid: offset=%d reason=signature (config topic %r: %s); the "
                "route stays as it was",
                offset,
                self.topic,
                why,
            )
        else:
            self._state.advance(offset + 1)

    def _apply_route(self, offset: int, key: bytes, value: bytes | None) -> None:
        noted, self._time = self._time, None
        ts_ms = noted[1] if noted is not None and noted[0] == offset else None
        with self._lock:
            before = self._state.routes
            self._state.apply(offset, key, value)
            after = self._state.routes
            for topic in before.keys() | after.keys():
                old, new = before.get(topic), after.get(topic)
                kept = set() if new is None else set(new.sources)
                for source in (set() if old is None else set(old.sources)) - kept:
                    self._starts.pop((topic, source), None)
                if new is None:
                    continue
                for source in kept - (set() if old is None else set(old.sources)):
                    if ts_ms is None:
                        self._starts.pop((topic, source), None)
                    else:
                        self._starts[(topic, source)] = ts_ms

    def active(self) -> tuple[dict[str, Route], dict[tuple[str, str], int], Meta | None]:
        """The routes, the starts of their sources, and ``["meta"]``, of one moment."""
        with self._lock:
            return self._state.routes, dict(self._starts), self._state.meta

    def _unsigned(self, key: bytes, value: bytes | None, headers: Headers) -> str | None:
        if not self._keys:
            return None
        from patternstudio.runtime.rule_signing import (
            SignatureInvalid,
            signature_of,
            verify_record,
        )

        try:
            verify_record(self._keys, self.topic, key, value, signature_of(headers))
        except SignatureInvalid as exc:
            return str(exc)
        return None

    def routes(self) -> dict[str, Route]:
        """By routed topic."""
        return self._state.routes

    def meta(self) -> Meta | None:
        return self._state.meta


class RouteFollower(TopicFollower[RouteTable]):
    """Follows the config topic for a :class:`RouteTable`."""

    held_back = _META_KEY

    def _take(self, msg: Any) -> None:
        if msg.error() is None:
            try:
                kind, ts_ms = msg.timestamp()
            except Exception:  # noqa: BLE001 - as no time: the route has no start
                kind, ts_ms = 0, -1
            self.state.note_time(msg.offset(), ts_ms if kind else None)
        super()._take(msg)


def default_instance() -> str:
    """Of this process: the host name and the process id."""
    return f"{socket.gethostname()}.{os.getpid()}"


def copy_stream(topic: str, headers: Headers, meta: Meta) -> bytes:
    """The ``patternstudio-stream`` of a copy of a record of ``topic`` (module doc)."""
    if topic != meta.events_topic:
        return topic.encode("utf-8")
    if meta.shared:
        named = next((v for k, v in headers if k == STREAM_HEADER and v), None)
        if named is not None:
            return bytes(named)
    return meta.default_stream.encode("utf-8")


def _txn_error(exc: BaseException) -> Any | None:
    """The ``KafkaError`` of a ``KafkaException`` of a transactional call; ``None`` for anything
    else, which is a fault of the router."""
    err = exc.args[0] if exc.args else None
    return err if callable(getattr(err, "txn_requires_abort", None)) else None


def _flag(err: Any, name: str) -> bool:
    return bool(getattr(err, name)())


def _name(err: Any) -> str:
    name = getattr(err, "name", None)
    return str(name()) if callable(name) else f"code {_code(err)}"


class Router:
    """See the module doc. ``client_config`` holds ``bootstrap.servers`` and the options to
    connect (TLS, SASL). The factories replace the confluent-kafka clients and ``follower`` the
    reader of the config topic in tests. :meth:`run` on one thread; :meth:`stop` from any."""

    def __init__(
        self,
        client_config: Mapping[str, Any],
        config_topic: str,
        group: str = DEFAULT_GROUP,
        *,
        instance: str | None = None,
        public_keys: Sequence[Ed25519PublicKey] = (),
        dead_letter: DeadLetterSink | None = None,
        consumer_factory: ClientFactory | None = None,
        producer_factory: ClientFactory | None = None,
        topic_partition: TopicPartitionFactory | None = None,
        follower: Follower | None = None,
        beat: Callable[[], None] | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        batch: int = BATCH,
        call_s: float = CALL_S,
        transaction_timeout_ms: int | None = None,
        consumer_config: Mapping[str, Any] | None = None,
        progress_every_s: float | None = PROGRESS_EVERY_S,
        progress_margin_ms: int = PROGRESS_MARGIN_MS,
        wall: Callable[[], float] = time.time,
    ) -> None:
        bootstrap = client_config.get("bootstrap.servers")
        if not bootstrap:
            raise ValueError("the client config of the router needs bootstrap.servers")
        self.table = RouteTable(config_topic, public_keys)
        self.group = group
        self.transactional_id = f"{group}.{instance or default_instance()}"
        self.dead_letter = dead_letter
        self.metrics: dict[str, int] = dict.fromkeys(ROUTER_METRIC_NAMES, 0)
        self.lag: dict[tuple[str, int], int] = {}
        self._bootstrap = str(bootstrap)
        self._client_config = dict(client_config)
        self._new_consumer, self._tp = _clients(consumer_factory, topic_partition, "Consumer")
        self._new_producer_client, _ = _clients(producer_factory, topic_partition, "Producer")
        self.follower = follower
        self._beat = beat or (lambda: None)
        self._monotonic = monotonic
        self._batch = batch
        self._call_s = call_s
        self._transaction_timeout_ms = transaction_timeout_ms
        self._consumer_config = dict(consumer_config or {})
        own = sorted(set(self._consumer_config) & set(OWN_CONSUMER_KEYS))
        if own:
            raise ValueError(
                f"--consumer-config may not set {', '.join(own)}: the router reads read_committed, "
                "commits its offsets only in its transactions and starts at the earliest offset "
                "(the group is --group)"
            )
        self._progress_every_s = progress_every_s
        self._margin_ms = progress_margin_ms
        self._wall = wall
        self._progress_sent = monotonic()
        self._copied: dict[tuple[str, int], tuple[int, int]] = {}
        """Per source partition: the time of the last record of it in a committed transaction, and
        the next offset."""
        self._counts: dict[str, tuple[float, int]] = {}  # topic -> (when asked, partitions)
        self._stopping = threading.Event()
        self._done = threading.Event()
        self._opened = False
        self._consumer: Any = None
        self._ends: Any = None  # asks the ends of the source partitions (_bounds)
        self._producer: Any = None
        self._subscribed: tuple[str, ...] = ()
        self._rewind_needed = False
        self._poison: dict[tuple[str, int, int, str], str] = {}
        """Copies that the broker refused: (source topic, partition, offset, routed topic) to the
        name of the error."""
        self._progress_at = monotonic()
        self._lag_at = float("-inf")
        self._no_meta_logged = False
        self._create_time_logged: set[str] = set()  # source topics without append times
        self._failing: tuple[float, str] | None = None
        """Since when transactions fail without one committed in between, and the last error."""
        self._refused: list[tuple[Record, str]] = []
        """The refused records of the batch under way, with their reasons."""

    # -- life -------------------------------------------------------------------------------------

    def run(self) -> None:
        """Open, copy until :meth:`stop`, then close: the transaction under way is finished, and the
        consumer leaves its group. Raises :class:`RouterError` if it cannot go on."""
        try:
            self.open()
            while not self._stopping.is_set():
                self.step()
        finally:
            self.close()

    def stop(self, timeout_s: float = 30.0) -> bool:
        """Ask :meth:`run` to end after the current transaction; whether it has ended within
        ``timeout_s`` (0: do not wait)."""
        self._stopping.set()
        return self._done.wait(timeout_s) if timeout_s > 0 else self._done.is_set()

    def open(self) -> None:
        """Read the config topic, then make the clients."""
        if self.follower is None:
            self.follower = RouteFollower(
                self._bootstrap,
                self.table.topic,
                self.table,
                config=connection_options(self._client_config),
            )
        self.follower.start()
        if not self.table.verified:
            logger.warning(
                "route records are not verified: give --rules-public-key to copy only the routes "
                "that the API signed"
            )
        while not self.follower.wait_loaded(0.5):  # /healthz names the problem meanwhile
            self._beat()
            if self._stopping.is_set():
                return
        self._consumer = self._new_consumer(
            {
                **self._client_config,
                "group.id": self.group,
                "isolation.level": "read_committed",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                **self._consumer_config,
            }
        )
        self._start_producer()
        self._progress_at = self._monotonic()
        self._opened = True

    def close(self) -> None:
        try:
            if self._ends is not None:
                self._ends.close()
            if self._consumer is not None:
                self._consumer.close()
            if self._producer is not None:
                self._producer.flush(self._call_s)
        finally:
            if self.follower is not None:
                self.follower.stop()
            self._done.set()

    # -- the loop ---------------------------------------------------------------------------------

    def step(self) -> None:
        """One batch: follow the routes, read, copy in one transaction."""
        self._beat()
        if self._rewind_needed and not self._rewind():
            self._stopping.wait(IDLE_S)
            return
        routes, starts, meta = self.table.active()
        if meta is None:
            if routes and not self._no_meta_logged:
                logger.warning('no ["meta"] record in the config topic yet: nothing is copied')
                self._no_meta_logged = True
            routes = {}
        self._follow(routes)
        if not self._subscribed:
            self.lag = {}
            self._progress_at = self._monotonic()
            self._stopping.wait(IDLE_S)
            return
        batch = self._consumer.consume(self._batch, IDLE_S)
        records = []
        for msg in batch:
            err = msg.error()
            if err is None:
                records.append(msg)
                continue
            if _flag(err, "fatal"):
                raise RouterError(f"the consumer failed: {_error_text(err)}")
            self.metrics["router_consumer_errors"] += 1
            logger.warning("consumer of the route sources: %s", _error_text(err))
        if records or self._poison:
            # a partition revoked in this poll: its offsets cannot go with the copies, so its next
            # owner copies these records
            owned = {(p.topic, p.partition) for p in self._consumer.assignment()}
            records = [m for m in records if (m.topic(), m.partition()) in owned]
            for where in [w for w in self._poison if (w[0], w[1]) not in owned]:
                del self._poison[where]
        if records and meta is not None:
            self._copy(records, routes, starts, meta)
        if meta is not None and not self._rewind_needed:
            self._progress(routes)
        self.update_lag()

    def _follow(self, routes: Mapping[str, Route]) -> None:
        sources = tuple(sorted({s for route in routes.values() for s in route.sources}))
        if sources == self._subscribed:
            return
        if sources:
            self._consumer.subscribe(list(sources))
        else:
            self._consumer.unsubscribe()
        logger.info("routes: copying from %s", ", ".join(sources) or "no topic")
        self._subscribed = sources

    def _copy(
        self,
        records: list[Any],
        routes: Mapping[str, Route],
        starts: Mapping[tuple[str, str], int],
        meta: Meta,
    ) -> None:
        by_source: dict[str, list[tuple[Route, int | None]]] = {}
        for route in routes.values():
            for source in route.sources:
                start = starts.get((route.topic, source))
                by_source.setdefault(source, []).append((route, start))
        self._refused = []
        step = "begin_transaction"
        try:
            self._producer.begin_transaction()
            step = "produce"
            copies = sum(self._route(msg, by_source, meta) for msg in records)
            step = "send_offsets_to_transaction"
            positions = self._consumer.position(self._consumer.assignment())
            self._producer.send_offsets_to_transaction(
                [p for p in positions if p.offset >= 0],
                self._consumer.consumer_group_metadata(),
                self._call_s,
            )
            step = "commit_transaction"
            self._commit()
        except Exception as exc:
            err = _txn_error(exc)
            if err is None:
                raise
            self._refused = []  # they come again with their records
            self._recover(step, err)
            return
        for msg in records:  # in offset order within each partition
            where = (msg.topic(), msg.partition())
            kind, ts_ms = msg.timestamp()
            if kind == LOG_APPEND_TIME and ts_ms >= 0:
                self._copied[where] = (ts_ms, msg.offset() + 1)
            elif where in self._copied:  # refused: its own time says nothing of what comes
                self._copied[where] = (self._copied[where][0], msg.offset() + 1)
        self.metrics["router_copied"] += copies
        self.metrics["router_transactions"] += 1
        self._progress_at = self._monotonic()
        self._failing = None
        self._put_refused()

    def _progress(self, routes: Mapping[str, Route]) -> None:
        """Write the progress records when they are due (module doc, Progress)."""
        every = self._progress_every_s
        now = self._monotonic()
        if every is None or not routes or now - self._progress_sent < every:
            return
        self._progress_sent = now
        bounds = self._bounds()
        if not bounds:
            return
        out: list[tuple[str, int, bytes]] = []
        for route in routes.values():
            mine = {where: b for where, b in bounds.items() if where[0] in route.sources}
            counts = {source: self._count(source) for source in route.sources}
            partitions = self._count(route.topic)
            if not mine or partitions is None or None in counts.values():
                continue
            value = encode_progress(mine, {t: n for t, n in counts.items() if n is not None})
            out += [(route.topic, p, value) for p in range(partitions)]
        if not out:
            return
        step = "begin_transaction"
        try:
            self._producer.begin_transaction()
            step = "produce"
            for topic, partition, value in out:
                self._producer.produce(
                    topic, partition=partition, value=None, headers=[(PROGRESS_HEADER, value)]
                )
            self._producer.poll(0)
            step = "commit_transaction"
            self._commit()
        except Exception as exc:
            err = _txn_error(exc)
            if err is None:
                raise
            self._recover(step, err)
            return
        self.metrics["router_progress_records"] += len(out)
        self._failing = None

    def _bounds(self) -> dict[tuple[str, int], tuple[int, int]]:
        """The bound of each source partition that this router copies, where it knows one."""
        assigned = self._consumer.assignment()
        owned = {(p.topic, p.partition) for p in assigned}
        self._copied = {where: b for where, b in self._copied.items() if where in owned}
        bounds: dict[tuple[str, int], tuple[int, int]] = dict(self._copied)
        try:
            positions = self._consumer.position(assigned)
        except Exception:
            logger.debug("positions of the router unknown", exc_info=True)
            return bounds
        unread = [p for p in positions if p.offset < 0]  # nothing fetched yet
        starts: dict[tuple[str, int], int] = {}
        if unread:
            try:
                committed = self._consumer.committed(unread, self._call_s)
            except Exception:
                logger.debug("committed offsets of the router unknown", exc_info=True)
                committed = []
            starts = {(c.topic, c.partition): c.offset for c in committed}
        for p in positions:
            where = (p.topic, p.partition)
            at = p.offset if p.offset >= 0 else starts.get(where, -1)
            if bounds.get(where, (0, -1))[1] > at >= 0:
                continue
            try:
                if p.offset >= 0:  # what it fetched says whether it is at the end: no call
                    _, high = self._consumer.get_watermark_offsets(p, cached=True)
                    if high < 0 or high > at:
                        continue  # records to copy: their own times will say
                wall_ms = int(self._wall() * 1000)  # before the broker is asked
                low, high = self._end_client().get_watermark_offsets(p, self._call_s, cached=False)
                if at < 0:  # no committed offset either: it starts at the beginning
                    at = low
            except Exception:
                logger.debug("end of %s unknown", where, exc_info=True)
                continue
            if at >= 0 and high == at:
                known = bounds.get(where)
                time_ms = wall_ms - self._margin_ms
                bounds[where] = (time_ms if known is None else max(known[0], time_ms), at)
        return bounds

    def _end_client(self) -> Any:
        """A client of its own for the ends of the source partitions: the consumer would send the
        question after its fetch, which waits up to ``fetch.wait.max.ms`` (500 ms) at each broker.
        It reads uncommitted, so the end is that of the log, an open transaction included: a
        record in it may have an older append time than the wall clock of the router."""
        if self._ends is None:
            self._ends = self._new_consumer(
                {
                    **self._client_config,
                    "group.id": self.group,  # never joins: no other permission is needed
                    "isolation.level": "read_uncommitted",
                    "enable.auto.commit": False,
                }
            )
        return self._ends

    def _count(self, topic: str) -> int | None:
        """The partitions of ``topic``, asked again after ``COUNTS_EVERY_S``; ``None``: unknown."""
        now = self._monotonic()
        known = self._counts.get(topic)
        if known is not None and now - known[0] < COUNTS_EVERY_S:
            return known[1]
        try:
            found = self._end_client().list_topics(topic, self._call_s).topics.get(topic)
            n = len(found.partitions) if found is not None and found.error is None else 0
        except Exception:
            logger.debug("partitions of %s unknown", topic, exc_info=True)
            return None if known is None else known[1]
        if n <= 0:
            return None if known is None else known[1]
        self._counts[topic] = (now, n)
        return n

    def _route(
        self, msg: Any, by_source: Mapping[str, list[tuple[Route, int | None]]], meta: Meta
    ) -> int:
        """Copies of ``msg`` produced."""
        found = by_source.get(msg.topic())
        if not found:
            return 0
        record = _record(msg)
        kind, _ = msg.timestamp()
        routes = [r for r, start in found if start is None or not kind or record.ts_ms >= start]
        if len(routes) < len(found):
            self.metrics["router_older_than_route"] += 1
        if not routes:
            return 0
        if record.is_time_marker:
            self.metrics["router_time_markers_skipped"] += 1
            return 0
        if not record.append_time:
            self._not_append_time(record)
            return 0
        try:
            event, _ = decode_record(record)
        except DecodeError as exc:
            self._dead(record, f"{ROUTE_KEY_MISSING}: {exc.reason}")
            return 0
        headers = _copy_headers(record, copy_stream(record.topic, record.headers, meta))
        copies, missing = 0, False
        for route in routes:
            if any(name not in event for name in route.key_fields):
                missing = True
                continue
            where = (record.topic, record.partition, record.offset, route.topic)
            refused = self._poison.pop(where, None)
            if refused is not None:
                self._dead(record, f"{ROUTE_COPY_FAILED}: {refused}")
                continue
            key = routed_key(event, route.key_fields)
            copies += self._produce(route.topic, key, record, headers, where)
        if missing:
            self._dead(record, ROUTE_KEY_MISSING)
        return copies

    def _produce(
        self,
        topic: str,
        key: bytes,
        record: Record,
        headers: list[tuple[str, bytes | None]],
        where: tuple[str, int, int, str],
    ) -> int:
        while True:
            try:
                self._producer.produce(
                    topic,
                    value=record.value,
                    key=key,
                    headers=headers,
                    on_delivery=partial(self._delivered, where),
                )
                self._producer.poll(0)
                return 1
            except BufferError:
                self._beat()
                self._producer.poll(IDLE_S)
            except Exception as exc:
                err = exc.args[0] if exc.args else None
                if _code(err) not in _REFUSED_COPY:
                    raise
                # refused before it was sent: the transaction is not harmed
                self._dead(record, f"{ROUTE_COPY_FAILED}: {_name(err)}")
                return 0

    def _delivered(self, where: tuple[str, int, int, str], err: Any, msg: Any) -> None:
        if err is not None and _code(err) in _REFUSED_COPY:
            self._poison[where] = _name(err)

    def _commit(self) -> None:
        tries = 0
        while True:
            self._beat()
            tries += 1
            try:
                self._producer.commit_transaction(self._call_s)
                return
            except Exception as exc:
                err = _txn_error(exc)
                if err is None or not _flag(err, "retriable"):
                    raise
                if _flag(err, "txn_requires_abort") or _flag(err, "fatal"):
                    raise
                if tries >= COMMIT_TRIES or self._stopping.is_set():
                    raise  # a new producer settles the transaction
                logger.info("commit of the copies: %s, tried again", _name(err))

    def _recover(self, step: str, err: Any) -> None:
        since = self._monotonic() if self._failing is None else self._failing[0]
        self._failing = (since, f"{step}: {_name(err)}")
        if _flag(err, "txn_requires_abort") and not _flag(err, "fatal"):
            try:
                self._producer.abort_transaction(self._call_s)
            except Exception as exc:
                failed = _txn_error(exc)
                if failed is None:
                    raise
                logger.warning(
                    "%s: %s; the abort failed (%s): a new producer",
                    step,
                    _name(err),
                    _name(failed),
                )
            else:
                self.metrics["router_aborts"] += 1
                logger.warning("%s: %s; the copies are aborted and read again", step, _name(err))
                self._rewind_needed = True
                self._rewind()
                return
        else:
            logger.warning("%s: %s; a new producer", step, _name(err))
        self.metrics["router_producers_replaced"] += 1
        self._start_producer()
        self._rewind_needed = True
        self._rewind()

    def _start_producer(self) -> None:
        """A producer with the transactional id; its ``init_transactions`` settles what one before
        it left. Raises :class:`RouterError` for an error that is not retriable."""
        self._producer = self._new_producer_client(
            {
                **self._client_config,
                "transactional.id": self.transactional_id,
                "enable.idempotence": True,
                "acks": "all",
                "linger.ms": 5,
                # CRC32 of the key, as the API writes the events topic
                "partitioner": "consistent",
                **(
                    {}
                    if self._transaction_timeout_ms is None
                    else {"transaction.timeout.ms": self._transaction_timeout_ms}
                ),
            }
        )
        while True:
            self._beat()
            try:
                self._producer.init_transactions(self._call_s)
                return
            except Exception as exc:
                err = _txn_error(exc)
                if err is None:
                    raise
                if not _flag(err, "retriable"):
                    raise RouterError(f"transactions do not work: {_error_text(err)}") from None
                logger.warning("init_transactions: %s, tried again", _name(err))
                if self._stopping.wait(IDLE_S):
                    return

    def _rewind(self) -> bool:
        """Back to the committed offsets of the group; whether that was done."""
        try:
            assigned = self._consumer.assignment()
            if assigned:
                committed = self._consumer.committed(assigned, self._call_s)
                for p in committed:
                    offset = p.offset if p.offset >= 0 else OFFSET_BEGINNING
                    self._consumer.seek(self._tp(p.topic, p.partition, offset))
        except Exception as exc:  # noqa: BLE001 - tried again before anything more is read
            logger.warning("the copies cannot be read again yet: %s", exc)
            return False
        self._rewind_needed = False
        return True

    def _not_append_time(self, record: Record) -> None:
        """A source record timed by its producer: its time says nothing of the order in which the
        sources were written, so no routed rule may run on it (module doc, Refused records)."""
        self.metrics["router_not_append_time"] += 1
        if record.topic not in self._create_time_logged:
            self._create_time_logged.add(record.topic)
            logger.warning(
                "source topic %r has records without an append time: they are not copied but "
                "dead-lettered (%s); set message.timestamp.type=LogAppendTime on it "
                "(logged once per topic; metric router_not_append_time)",
                record.topic,
                ROUTE_NOT_APPEND_TIME,
            )
        self._dead(record, ROUTE_NOT_APPEND_TIME)

    def _dead(self, record: Record, reason: str) -> None:
        """Kept until the transaction of the batch is committed (:meth:`_put_refused`)."""
        self._refused.append((record, reason))

    def _put_refused(self) -> None:
        """The refused records of a committed batch into the dead letter, then a flush of at most
        the sink's ``flush_timeout_s``; a failure is counted, the records stay consumed."""
        refused, self._refused = self._refused, []
        self.metrics["router_dead_lettered"] += len(refused)
        if self.dead_letter is None or not refused:
            return
        for record, reason in refused:
            try:
                self.dead_letter.put(record, reason)
            except Exception:
                self.metrics["router_dead_letter_failures"] += 1
                logger.warning(
                    "a record refused by the router was not dead-lettered", exc_info=True
                )
        flush = getattr(self.dead_letter, "flush", None)
        if callable(flush):
            try:
                flush()
            except Exception:
                self.metrics["router_dead_letter_failures"] += 1
                logger.warning("dead letter flush failed", exc_info=True)

    # -- what it tells ----------------------------------------------------------------------------

    def update_lag(self, *, force: bool = False) -> None:
        """``lag``: per source partition, the end of its log minus the position of the consumer."""
        now = self._monotonic()
        if not force and now - self._lag_at < LAG_EVERY_S:
            return
        self._lag_at = now
        lag: dict[tuple[str, int], int] = {}
        try:
            for p in self._consumer.position(self._consumer.assignment()):
                _, high = self._consumer.get_watermark_offsets(p, cached=True)
                if p.offset >= 0 and high >= 0:
                    lag[(p.topic, p.partition)] = max(0, high - p.offset)
        except Exception:
            logger.debug("lag of the router unknown", exc_info=True)
            return
        self.lag = lag
        if not any(lag.values()):
            self._progress_at = now

    def health(self) -> str:
        """``ok``, ``starting`` or why the router does not do its work (``/healthz``)."""
        problem = None if self.follower is None else self.follower.problem()
        if problem is not None:
            return problem
        if not self._opened:
            return "starting"
        now = self._monotonic()
        failing = self._failing
        if failing is not None and now - failing[0] >= UNHEALTHY_S:
            return (
                f"routes: no transaction committed for {now - failing[0]:.0f} s; last error: "
                f"{failing[1]}"
            )
        waiting = sum(self.lag.values())
        why = stalled("routes", waiting, now - self._progress_at, "no transaction committed")
        return why or "ok"

    def warnings(self) -> list[str]:
        """What is not as it should be without making the router unhealthy:
        ``route_records_invalid`` once a route record was refused for its signature."""
        return ["route_records_invalid"] if any(self.table.invalid_reasons.values()) else []


def _record(msg: Any) -> Record:
    try:
        headers: Headers = tuple(msg.headers() or ())
        unreadable = False
    except Exception:  # noqa: BLE001 - as the worker: the headers are not known
        headers, unreadable = (), True
    kind, ts_ms = msg.timestamp()
    return Record(
        msg.topic(),
        msg.partition(),
        msg.offset(),
        msg.key(),
        msg.value() or b"",
        ts_ms,
        append_time=kind == LOG_APPEND_TIME and ts_ms >= 0,
        headers=headers,
        headers_unreadable=unreadable,
    )


def _copy_headers(record: Record, stream: bytes) -> list[tuple[str, bytes | None]]:
    headers: list[tuple[str, bytes | None]] = [
        (k, v) for k, v in record.headers if k != STREAM_HEADER
    ]
    if not any(k == EVENT_ID_HEADER for k, _ in headers):
        where = f"{record.topic}:{record.partition}:{record.offset}".encode()
        headers.append((EVENT_ID_HEADER, ROUTE_ID_PREFIX + where))
    headers.append((STREAM_HEADER, stream))
    where = encode_source(record.topic, record.partition, record.offset, record.ts_ms)
    return [(k, v) for k, v in headers if k != SOURCE_HEADER] + [(SOURCE_HEADER, where)]

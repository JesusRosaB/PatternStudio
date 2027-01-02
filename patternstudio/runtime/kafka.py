"""Kafka adapters of the runtime contracts (``confluent-kafka``, optional extra ``kafka``).

**Verification status.** These adapters are unit-tested against fake clients shaped like
``confluent_kafka.Consumer`` / ``Producer``. The integration tests (``tests/integration``) and the
compose stack ran against one ``apache/kafka:3.8.0`` broker, and fault tests against three (see
``docs/runtime.md``, "What is NOT verified"). The error codes below were
checked against the ``confluent_kafka.KafkaError`` constants of the library, not against broker
behaviour.

``confluent_kafka`` is imported **lazily**, inside the constructors, only when no client
factory is injected: ``import patternstudio.runtime.kafka`` works without the extra. Without
it a constructor raises :class:`KafkaUnavailableError` (an ``ImportError``) pointing to
``pip install patternstudio[kafka]``.

:class:`KafkaSource` (``Source``), consumer group member
    * ``enable.auto.commit=false`` and ``enable.auto.offset.store=false``: offsets move only
      through :meth:`KafkaSource.commit`, synchronously, with the **next** offset to read
      (the worker passes its runtime's ``next_offset``).
    * **Eager** rebalancing: ``partition.assignment.strategy=range`` is set explicitly (a
      ``cooperative-sticky`` strategy is refused): the worker assumes every revoke of a
      rebalance happens before any assign, and that an assignment callback carries the full
      new assignment.
    * ``auto.offset.reset=earliest``: a partition without committed offset and without
      snapshot is read from the start of the log. **Backfill hazard:** a new group (or a
      wiped state directory plus reset offsets) replays the whole retained event topic. Rules in
      processing time see that history as a burst that happens now, so windows and absences do
      not give the alerts they gave live; rules in event time give the same alerts again (with
      new ``match_id``\\ s only where the offsets differ). Use a fresh group deliberately.
      ``auto.offset.reset=latest`` does not avoid it: the worker seeks to 0 when there is no
      committed offset, so commit one for the group first.
    * ``socket.timeout.ms=10000`` (librdkafka: 60 s): a fetch that waits for a broker that hangs
      keeps its partition from reading from the new leader, while the timers go on.
    * ``topic.metadata.refresh.interval.ms=10000`` (librdkafka: 5 min): a leader that is cut off
      from the other brokers goes on answering, and only the other brokers know the new one.
    * That refresh asks a broker the consumer is connected to, which can be the one that is cut
      off. :meth:`KafkaSource.reconnect` (called by
      :class:`~patternstudio.runtime.health.Monitor` when another broker has had more records
      of a partition for ``RECONNECT_S`` while it read nothing) gives up every owned partition
      as in an eager rebalance (the worker checkpoints and commits through the old consumer),
      and joins the group again with a new consumer whose ``bootstrap.servers`` is a broker that
      knows. The old one leaves the group in a thread of its own; its callbacks touch nothing.
    * Ownership (:meth:`KafkaSource.assign`) is tracked here, from the callbacks: a revoked
      partition is still owned **during** its ``on_revoke`` callback (so the worker's revoke
      checkpoint may commit it) and removed right after; a **lost** partition (``on_lost``:
      session timeout, fencing) is removed **before** the worker's revoke callback runs, so
      the worker never saves nor commits it (it counts ``checkpoint_skipped``; its snapshot
      stays the restore point of the next owner) and :meth:`KafkaSource.commit` refuses it
      with :class:`CommitFailedError`.
    * The assignment callback always installs the new assignment itself with
      ``Consumer.assign`` (start offset = the worker's seek, else the committed offset) and
      then ``Consumer.resume``\\ s those partitions (a pause must not survive a
      reassignment). :meth:`KafkaSource.seek` inside the callback (where confluent-kafka
      rejects ``Consumer.seek``) is only recorded for that ``assign``. Outside the callback it
      calls ``Consumer.seek``; if that fails (a partition whose fetcher has not started yet)
      the seek is retried at the start of every following :meth:`KafkaSource.poll` until it
      succeeds, and **until then every record of that partition is dropped** by ``poll`` and
      :meth:`KafkaSource.seek_pending` reports it (the worker never takes a record fetched
      from the wrong position for a hole in the log). A seek that never applies therefore
      stalls the partition (safe) instead of skipping records.
    * Known benign: the worker may ``pause`` a partition from inside the assignment callback
      (its assignment failed); the pause applies to a partition that the callback then
      assigns and resumes, so the paused partition may fetch until the worker
      retries it (records without runtime are discarded and redelivered after the seek).
    * After :class:`SourceError` the consumer is left as it is (no close, no rejoin): the
      process is expected to exit; a library user must close and recreate the source.
    * :meth:`KafkaSource.poll` calls ``Consumer.poll`` once with ``poll_timeout_s``, then with
      timeout 0 until ``max_records`` messages or an empty poll. A tombstone (``value`` None)
      becomes ``b""`` (the worker dead-letters it as undecodable). Records of a partition no
      longer owned at the end of the poll (revoked by a callback inside it) are dropped.
    * **Consumer errors** are classified by an explicit code table
      (:data:`CONSUMER_TOLERATED`): confluent-kafka builds consumer message errors with
      ``retriable()`` and ``fatal()`` false, so those flags cannot be relied upon. Partition
      EOF is ignored; a tolerated code (transport, resolve, all brokers down, timeouts,
      ``_MAX_POLL_EXCEEDED``, unknown topic/partition, leader changes) is counted per code
      (:attr:`KafkaSource.error_counts`) and logged (first occurrence of each code, then
      every 100th): librdkafka keeps retrying by itself. An error whose ``fatal()`` is true,
      ``_FATAL``, or any code not in the table raises :class:`SourceError` (``Worker.run``
      ends; the CLI exits 1). A tolerated ``UNKNOWN_TOPIC_OR_PART`` for a misspelt events
      topic therefore does not stop the worker: watch the log and the counter.
    * :meth:`KafkaSource.end_offset` asks the broker (``get_watermark_offsets(cached=False)``,
      ``request_timeout_s``): the worker uses it once per restore to reject a snapshot past
      the end of the log, where a stale cached value could wrongly reject a valid snapshot.
      :meth:`KafkaSource.cached_end_offset` (``cached=True``, no network) is what the worker
      uses for lag metrics. Unknown or negative -> ``None``.
    * :meth:`KafkaSource.confirm_ownership` commits the last committed offset of every owned
      partition again (or the offset it was started at). It changes nothing, but the broker
      refuses it from a member that is no longer in the group. A poll cannot replace it: after a
      pause of the process it returns records fetched before, and learns of the loss later.
    * :meth:`KafkaSource.group_metadata` is the membership (member id, generation) that came with
      the current assignment, for :mod:`patternstudio.runtime.kafka_state`. It is read once, in the
      assignment callback: read later, it may belong to another generation, or to none, and the
      broker checks no transaction that names no member.
    * ``pause`` / ``resume`` map to ``Consumer.pause`` / ``resume``.

:class:`KafkaRuleFeed` (``RuleFeed``), compacted rules topic
    It uses ``Consumer.assign`` (no group membership, a unique ``group.id`` that never
    commits), so it never rebalances and ``max.poll.interval.ms`` does not apply to it. At its
    first successful assignment it reads the high watermark, then the topic from the beginning. The
    topic must keep its rules: with a ``cleanup.policy`` that deletes, the feed raises
    :class:`SourceError`; if the settings cannot be read it warns
    (:func:`check_topic_keeps_everything`). Message key = ``rule_id``
    (UTF-8), empty or ``None`` value = delete tombstone, otherwise the rule JSON: a document with
    ``ir_version`` 3, or 2 upgraded to 3 (:func:`~patternstudio.ir.upgrade`); anything else, a
    document without ``ir_version`` and a rule of 1.x included, is invalid
    (:func:`parse_rule_document`). JSON is strict (``NaN``/``Infinity`` rejected); duplicate
    object keys keep the last value. An invalid message is skipped: the previous version of that
    rule stays active. It is counted by reason (``invalid_reasons``, the metric
    ``patternstudio_rule_records_invalid_total{reason}``) and logged as ``rule record invalid:
    rule=<id> offset=<n> reason=<r>``. The reasons (:data:`INVALID_RULE_REASONS`):
    ``signature`` (with ``public_keys``: a record, a tombstone included, without a valid signature
    of one of them, :mod:`patternstudio.runtime.rule_signing`; without them every record is taken,
    and the feed says once at the start that rules are not verified);
    ``no_ir_version`` (the key is missing); ``unknown_rule_format`` (an ``ir_version`` other
    than 2 or 3, ``null`` included); ``not_json`` (a value that is not UTF-8 or not JSON);
    ``invalid_literal`` and ``regex_unsupported`` (the checks of 3.0); ``invalid_rule``
    (anything else: a value that is not a JSON object, a rule that validation refuses, a missing
    or non-UTF-8 key, a key that is not the rule's ``id``). A worker that gets a rule equal to the
    one it runs (after the upgrade, whatever the bytes) keeps the rule's open windows and
    sequences.

    **Version = message offset.** Monotonic per partition, hence per ``rule_id`` as long as
    producers key messages by ``rule_id``, so the topic must have **one partition**: if
    it has more, or gets more later (asked once a minute), the feed raises :class:`SourceError`.
    Partition snapshots remember the version of every rule, and a restored
    partition ignores an update with a lower version. **Recreating or moving the rules topic
    restarts its offsets at 0**, so restored partitions would ignore the re-published rules:
    when recreating the rules topic, stop every worker, clear the state (snapshots)
    and restart; the partitions then restart from their committed offsets without open runs. The
    feed and the worker raise :class:`SourceError` when they notice that this was not done.

    **Is that all?** The broker that the feed reads from may be cut off from the others and not know
    of newer changes (:mod:`patternstudio.runtime.kafka_probe`). With ``check_with`` somebody else
    asks all brokers every few seconds (:mod:`patternstudio.runtime.health`). If one of them has
    more, and the feed does not get it within ``REPLACE_AFTER_S``, the consumer is replaced by one
    that starts at that broker, unless the broker of the feed has the change as well: then it is
    in a transaction that is still open, which another broker does not show either, and the feed
    waits up to ``OPEN_TRANSACTION_S``. :meth:`KafkaRuleFeed.trouble` says so when this does not
    help. The same check finds a topic that was deleted and created again: :class:`SourceError`.

    ``caught_up()`` becomes true once the position reached the high watermark
    read at assignment, and the other brokers have no more (``enable.partition.eof`` events
    count, so transaction markers and
    compaction at the tail cannot hold it back) and then **stays true** (latched): the worker
    only uses it to know that its startup rule set is complete. Metadata failures:

    * ``UNKNOWN_TOPIC_OR_PART`` means "the topic does not exist" (``topic_missing``, logged
      at WARNING): ``caught_up()`` stays **false** (the worker processes no event and never
      reconciles its restored rules against an empty set);
    * any other failure (authorization, leader not available, timeouts, an exception) is
      retried the same way;
    * every ``retry_s`` seconds the assignment is retried; once failures (a missing topic
      included) have lasted ``fail_after_s`` (default 60 s) without a success,
      :meth:`KafkaRuleFeed.poll` raises :class:`SourceError`: a misspelt ``--rules-topic``
      makes the CLI exit 1 instead of running with an empty rule set.

    ``metrics()["position"]`` is the next offset to read: two workers
    that show the same number have read the same rule changes.

    ``require()`` and ``last_version()`` (optional ``RuleFeed`` methods): a worker takes over a
    partition only when it has read as many rule changes as the former owner had.

    ``authoritative()`` (optional ``RuleFeed`` method) is false while the topic is missing:
    a worker never removes restored rules on the word of a feed that could not read the
    topic.

:class:`KafkaSink` (``Sink``), alerts topic
    One message per match: key ``match_id`` (ASCII), value
    :func:`~patternstudio.runtime.serialize.match_to_json`. Producer defaults: ``acks=all``,
    ``enable.idempotence=true``, ``socket.timeout.ms=10000`` (a broker that hangs keeps the
    alerts sent to it for that long; librdkafka's 60 s is six flushes); an ``error_cb`` is always
    registered.

    * :meth:`KafkaSink.emit` produces, then serves delivery reports with ``poll(0)``; a full
      local queue (``BufferError``) is retried after ``poll(buffer_wait_s)`` up to
      ``buffer_retries`` times, then (or for another produce error)
      :class:`TransientSinkError` is raised: the worker never treats a sink failure as
      poison, it resets the partition with backoff and re-emits once the sink recovers.
    * :meth:`KafkaSink.flush` waits for every queued message (``flush(flush_timeout_s)``) and
      raises :class:`TransientSinkError` when messages remain **or** a delivery report failed
      since the last successful flush (the ``Sink.flush`` contract). ``on_flush_failed``
      clears that state (the worker replays the affected partitions).
    * **Fatal producer error** (``error_cb`` or a delivery report with ``fatal()`` true or
      code ``_FATAL``, e.g. an idempotence/fencing failure): every later ``emit``/``flush``
      raises :class:`FatalSinkError`; the worker lets it propagate out of ``step``/``run``
      without checkpointing and the CLI exits 4. Restart the process.
    * **``MSG_SIZE_TOO_LARGE``** (raised by ``produce`` or reported by delivery): the alert is
      replaced **once** by a truncated document
      (:func:`~patternstudio.runtime.serialize.match_to_truncated_json`: ids, rule, partition
      key, timestamp, ``"truncated": true``, no events/details; ``truncated``). If that fails
      too, it is an ordinary delivery failure.
    * Unknown topic / authorization errors on delivery (``UNKNOWN_TOPIC_OR_PART``,
      ``_UNKNOWN_TOPIC``, ``TOPIC_AUTHORIZATION_FAILED``, ``CLUSTER_AUTHORIZATION_FAILED``)
      count in ``permanent_errors`` (logged at ERROR once) and otherwise behave like a
      transient failure: the partition blocks with backoff until an operator fixes it.

:class:`KafkaDeadLetter` (``DeadLetterSink``), optional topic of refused events
    One message per refused record: the original key and value, and the headers ``reason``,
    ``topic``, ``partition``, ``offset`` and ``timestamp`` (all UTF-8 text). An incident (such as
    an overflow, :mod:`patternstudio.runtime.deadletter`) is a JSON message keyed by its rule id,
    with the headers ``patternstudio-incident`` and ``reason``, both its kind. It never blocks the
    worker for long: a message that cannot be delivered within ``message.timeout.ms`` (10 s) is
    dropped and counted (``dead_letter_undelivered``); one that does not fit in the queue makes
    ``put`` raise, which the worker counts (``dead_letter_failures``). The
    worker waits up to ``flush_timeout_s`` for the messages at each checkpoint; after a wait
    that was not enough it does not wait again for ``RETRY_FLUSH_S``.

**Logs of librdkafka** go to the logger ``patternstudio.kafka.client``, limited
(:mod:`patternstudio.runtime.kafka_logs`), not to stderr. They are handed over by polling, so the
worker calls the optional ``serve()`` method of its sinks at each step.

Every adapter has a ``metrics() -> dict[str, int]`` method; ``Metrics.from_worker`` exports
the sink's, the rule feed's and the dead letter's as ``sink_*`` / ``rule_feed_*`` /
``dead_letter_*`` gauges.
"""

from __future__ import annotations

import json
import logging
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, NoReturn

from patternstudio.engine.match import Match
from patternstudio.ir.models import UNKNOWN_RULE_FORMAT, Rule
from patternstudio.ir.upgrade import upgrade
from patternstudio.runtime import tier_guard
from patternstudio.runtime.clock import SystemClock
from patternstudio.runtime.contracts import (
    CommitFailedError,
    FatalSinkError,
    Headers,
    RebalanceCallback,
    Record,
    RuleUpdate,
    SourceError,
    TopicPartition,
    TransientSinkError,
    shown,
)
from patternstudio.runtime.deadletter import encode_incident
from patternstudio.runtime.kafka_config import connection_options, refused_config
from patternstudio.runtime.kafka_logs import LogLimit, client_logger, left_out
from patternstudio.runtime.kafka_probe import View
from patternstudio.runtime.serialize import match_to_json, match_to_truncated_json
from patternstudio.runtime.streams import STREAM_HEADER

if TYPE_CHECKING:
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

logger = logging.getLogger(__name__)

__all__ = [
    "CONSUMER_TOLERATED",
    "KAFKA_ERROR_CODES",
    "KAFKA_INSTALL_HINT",
    "KafkaDeadLetter",
    "KafkaRuleFeed",
    "KafkaSink",
    "KafkaSource",
    "KafkaUnavailableError",
    "check_topic_keeps_everything",
    "parse_rule_document",
    "read_topic_config",
]

KAFKA_INSTALL_HINT = "pip install patternstudio[kafka]"

OFFSET_BEGINNING = -2
OFFSET_STORED = -1000
OFFSET_INVALID = -1001

KAFKA_ERROR_CODES: dict[str, int] = {
    # verified against confluent_kafka.KafkaError (2.15.1 and 2.16.2; 2.6.1 by a reviewer)
    "_FATAL": -150,
    "_MAX_POLL_EXCEEDED": -147,
    "_TRANSPORT": -195,
    "_RESOLVE": -193,
    "_MSG_TIMED_OUT": -192,
    "_PARTITION_EOF": -191,
    "_UNKNOWN_PARTITION": -190,
    "_UNKNOWN_TOPIC": -188,
    "_ALL_BROKERS_DOWN": -187,
    "_TIMED_OUT": -185,
    "UNKNOWN_TOPIC_OR_PART": 3,
    "LEADER_NOT_AVAILABLE": 5,
    "NOT_LEADER_FOR_PARTITION": 6,
    "REQUEST_TIMED_OUT": 7,
    "MSG_SIZE_TOO_LARGE": 10,
    "NETWORK_EXCEPTION": 13,
    "TOPIC_AUTHORIZATION_FAILED": 29,
    "GROUP_AUTHORIZATION_FAILED": 30,
    "TRANSACTIONAL_ID_AUTHORIZATION_FAILED": 53,
    "CLUSTER_AUTHORIZATION_FAILED": 31,
}
"""librdkafka error codes used here (name -> ``KafkaError`` code)."""

_E = KAFKA_ERROR_CODES
ERR_PARTITION_EOF = _E["_PARTITION_EOF"]
ERR_FATAL = _E["_FATAL"]
ERR_UNKNOWN_TOPIC_OR_PART = _E["UNKNOWN_TOPIC_OR_PART"]
ERR_MSG_SIZE_TOO_LARGE = _E["MSG_SIZE_TOO_LARGE"]

CONSUMER_TOLERATED: frozenset[int] = frozenset(
    _E[name]
    for name in (
        "_TRANSPORT",
        "_RESOLVE",
        "_ALL_BROKERS_DOWN",
        "_TIMED_OUT",
        "_MAX_POLL_EXCEEDED",
        "UNKNOWN_TOPIC_OR_PART",
        "LEADER_NOT_AVAILABLE",
        "NOT_LEADER_FOR_PARTITION",
        "REQUEST_TIMED_OUT",
        "NETWORK_EXCEPTION",
    )
)
"""Consumer error codes counted and logged instead of raised (librdkafka recovers)."""

SINK_PERMANENT: frozenset[int] = frozenset(
    _E[name]
    for name in (
        "UNKNOWN_TOPIC_OR_PART",
        "_UNKNOWN_TOPIC",
        "TOPIC_AUTHORIZATION_FAILED",
        "CLUSTER_AUTHORIZATION_FAILED",
    )
)
"""Delivery error codes that need an operator (counted in ``permanent_errors``)."""

AUTHORIZATION_CODES: frozenset[int] = frozenset(
    code for name, code in _E.items() if name.endswith("_AUTHORIZATION_FAILED")
)
"""A permission (ACL) is missing: trying again does not help until an operator grants it."""

_TIMESTAMP_NOT_AVAILABLE = 0
_TIMESTAMP_LOG_APPEND_TIME = 2

ClientFactory = Callable[[dict[str, Any]], Any]
TopicPartitionFactory = Callable[..., Any]


class KafkaUnavailableError(ImportError):
    """``confluent-kafka`` is not installed (``pip install patternstudio[kafka]``)."""


def _confluent() -> Any:
    try:
        import confluent_kafka
    except ImportError as exc:
        raise KafkaUnavailableError(
            f"the Kafka adapters need confluent-kafka: {KAFKA_INSTALL_HINT}"
        ) from exc
    return confluent_kafka


@dataclass
class _TopicPartition:
    """Stand-in for ``confluent_kafka.TopicPartition`` used with injected (fake) clients."""

    topic: str
    partition: int
    offset: int = OFFSET_INVALID
    error: Any = None


def _forgiving(client: Any, idle: Any) -> Any:
    """The client class, for a Windows that is not in English: the text of a system error reaches
    the client in the code page of the computer, and confluent-kafka raises ``UnicodeDecodeError``
    from the call that would log the line. The line is lost, nothing else: librdkafka ends the call
    before it takes a message."""

    class _Client(client):  # type: ignore[misc]
        def poll(self, timeout: float = -1) -> Any:
            try:
                return super().poll(timeout)
            except UnicodeDecodeError:
                logger.debug("a log line of the Kafka client is not UTF-8", exc_info=True)
                return idle

        def flush(self, timeout: float) -> Any:
            deadline = time.monotonic() + timeout
            while True:
                try:
                    return super().flush(max(0.0, deadline - time.monotonic()))
                except UnicodeDecodeError:
                    logger.debug("a log line of the Kafka client is not UTF-8", exc_info=True)

    return _Client


def _clients(
    factory: ClientFactory | None, tp_factory: TopicPartitionFactory | None, kind: str
) -> tuple[ClientFactory, TopicPartitionFactory]:
    if factory is None:
        ck = _confluent()
        client = _forgiving(getattr(ck, kind), None if kind == "Consumer" else 0)

        def build(conf: dict[str, Any]) -> Any:
            return client(tier_guard.named({"logger": client_logger(), **conf}))

        return build, ck.TopicPartition
    return factory, _TopicPartition if tp_factory is None else tp_factory


class RefusedOptionsError(ValueError):
    """The client library refused an option. The message names it, but not its value."""


def admin_client(bootstrap: str, config: Mapping[str, Any]) -> Any:
    """An ``AdminClient`` with the connection options of ``config``, which may be of another client.
    :class:`RefusedOptionsError` in place of the error of the library, which quotes the value: that
    can be a secret."""
    _confluent()
    from confluent_kafka import admin as module

    ck: Any = module
    options = {
        **connection_options(config),
        "bootstrap.servers": bootstrap,
        # an admin client is a producer inside, and to ask about a missing topic creates it
        "allow.auto.create.topics": False,
    }
    try:
        return ck.AdminClient(tier_guard.named({**options, "logger": client_logger()}))
    except Exception as exc:
        why = refused_config(exc, options)
        if why is None:
            raise
        raise RefusedOptionsError(why) from None


def may_change(failure: Exception) -> bool:
    """Whether another try can end differently: not without a permission or with a bad option."""
    if isinstance(failure, RefusedOptionsError):
        return False
    return _exc_code(failure) not in AUTHORIZATION_CODES


ConfigReader = Callable[[str], Mapping[str, str]]
"""Topic name -> its settings (``cleanup.policy``, ``retention.ms``, ...)."""


def _config_reader(bootstrap: str, config: Mapping[str, Any], timeout_s: float) -> ConfigReader:
    """Asks the broker; ``config`` may hold the options of another client."""

    def read(topic: str) -> Mapping[str, str]:
        admin = admin_client(bootstrap, config)
        from confluent_kafka import admin as module

        ck: Any = module
        resource = ck.ConfigResource(ck.ResourceType.TOPIC, topic)
        [answer] = admin.describe_configs([resource], request_timeout=timeout_s).values()
        return {name: str(entry.value) for name, entry in answer.result(timeout_s + 1).items()}

    return read


CONFIG_TRIES = 3


def read_topic_config(
    topic: str,
    read: ConfigReader,
    sleep: Callable[[float], None] = time.sleep,
    *,
    stop: Callable[[], bool] = lambda: False,
    beat: Callable[[], None] = lambda: None,
) -> tuple[Mapping[str, str] | None, Exception | None]:
    """The settings of ``topic``, or ``None`` and why they could not be read: the ACL is missing, an
    option is refused, or ``CONFIG_TRIES`` failures. ``stop`` ends the tries; ``beat`` is called
    before each."""
    failure: Exception | None = None
    for attempt in range(CONFIG_TRIES):
        if attempt:
            sleep(1.0)
            if stop():
                break
        beat()
        try:
            return read(topic), None
        except Exception as exc:  # noqa: BLE001 - any client error
            failure = exc
            if not may_change(exc):
                break
    return None, failure


def check_topic_keeps_everything(
    what: str,
    topic: str,
    read: ConfigReader | None,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """Raise :class:`SourceError` if Kafka may delete the last message of a key of ``topic``.

    Settings that cannot be read (the ACL is missing, or ``CONFIG_TRIES`` failures) are only warned
    about. ``read=None``: no check (injected clients)."""
    if read is None:
        return
    config, failure = read_topic_config(topic, read, sleep)
    if config is None:
        logger.warning(
            "%s topic %r: its settings could not be read (%s); make sure that it has "
            "cleanup.policy=compact, or Kafka deletes what it holds after the retention time",
            what,
            topic,
            failure,
        )
        return
    policies = {p.strip() for p in config.get("cleanup.policy", "").split(",")}
    limits = [
        f"{name}={config[name]}"
        for name in ("retention.ms", "retention.bytes")
        if config.get(name, "-1") != "-1"
    ]
    if "delete" in policies and limits:
        raise SourceError(
            f"{what} topic {topic!r} has cleanup.policy={config['cleanup.policy']} with "
            f"{' and '.join(limits)}: Kafka would delete what is still needed. Set "
            "cleanup.policy=compact (kafka-configs.sh --alter --entity-type topics --entity-name "
            f"{topic} --add-config cleanup.policy=compact)"
        )
    if "compact" not in policies:
        logger.warning("%s topic %r is not compacted: it only grows", what, topic)


def _merge_config(base: dict[str, Any], extra: Mapping[str, Any] | None) -> dict[str, Any]:
    conf = dict(base)
    if extra:
        conf.update(extra)
    return conf


def _error_text(err: Any) -> str:
    name = getattr(err, "name", None)
    text = getattr(err, "str", None)
    parts = [str(name()) if callable(name) else "", str(text()) if callable(text) else str(err)]
    return " ".join(p for p in parts if p)


def _flag(err: Any, method: str) -> bool:
    fn = getattr(err, method, None)
    return bool(fn()) if callable(fn) else False


def _code(err: Any) -> int | None:
    fn = getattr(err, "code", None)
    if not callable(fn):
        return None
    code = fn()
    return code if isinstance(code, int) else None


def _exc_code(exc: BaseException) -> int | None:
    """Code of a ``KafkaException`` (its first argument is the ``KafkaError``)."""
    for arg in getattr(exc, "args", ()):
        code = _code(arg)
        if code is not None:
            return code
    return None


def _is_fatal(err: Any) -> bool:
    return _flag(err, "fatal") or _code(err) == ERR_FATAL


# --------------------------------------------------------------------------------- source


class KafkaSource:
    """A Kafka consumer-group member implementing ``Source`` (see the module doc).

    ``config`` adds or overrides librdkafka properties; ``enable.auto.commit=true`` and
    cooperative assignment strategies are refused (``ValueError``). ``consumer_factory``
    (``conf -> consumer``) and ``topic_partition`` replace ``confluent_kafka.Consumer`` /
    ``TopicPartition`` (tests).
    """

    def __init__(
        self,
        bootstrap: str,
        group_id: str,
        topics: Iterable[str],
        *,
        config: Mapping[str, Any] | None = None,
        poll_timeout_s: float = 0.1,
        request_timeout_s: float = 10.0,
        consumer_factory: ClientFactory | None = None,
        topic_partition: TopicPartitionFactory | None = None,
    ) -> None:
        self.topics = list(topics)
        if not self.topics or not all(isinstance(t, str) and t for t in self.topics):
            raise ValueError(f"topics must be non-empty names, got {self.topics!r}")
        conf = _merge_config(
            {
                "bootstrap.servers": bootstrap,
                "group.id": group_id,
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "auto.offset.reset": "earliest",
                "partition.assignment.strategy": "range",
                # a fetch from a broker that hangs: until it ends, the partition reads nothing
                # from the new leader while its timers go on
                "socket.timeout.ms": 10_000,
                # a leader that is cut off from the other brokers answers that there is nothing
                # new; the others, asked every five minutes by default, know the new leader
                "topic.metadata.refresh.interval.ms": 10_000,
            },
            config,
        )
        if str(conf["enable.auto.commit"]).lower() not in ("false", "0"):
            raise ValueError("KafkaSource commits manually: enable.auto.commit must be false")
        if "cooperative" in str(conf["partition.assignment.strategy"]):
            raise ValueError(
                "the worker assumes eager rebalancing: use range or roundrobin, "
                f"not {conf['partition.assignment.strategy']!r}"
            )
        factory, self._tp_factory = _clients(consumer_factory, topic_partition, "Consumer")
        self.config = conf
        self.poll_timeout_s = poll_timeout_s
        self.request_timeout_s = request_timeout_s
        self.error_counts: dict[int, int] = {}  # tolerated consumer errors by code
        self.lost_partitions = 0
        # half of what it takes to lose a partition: no broker gives one away in a shorter pause
        limits = (("session.timeout.ms", 45_000), ("max.poll.interval.ms", 300_000))
        self.stall_ms = min(5000, *(int(conf.get(name, ms)) // 2 for name, ms in limits))
        self._owned: set[TopicPartition] = set()
        self._restore_points: dict[TopicPartition, int] = {}  # last commit, else last seek
        self._paused: set[TopicPartition] = set()
        self._in_assign = False
        self._assign_seeks: dict[TopicPartition, int] = {}
        self._deferred_seeks: dict[TopicPartition, int] = {}
        self._revoked_cb: RebalanceCallback | None = None
        self._assigned_cb: RebalanceCallback | None = None
        self._closed = False
        self._member: Any | None = None
        self._header_logs = LogLimit()
        self._factory = factory
        self._again = threading.Event()
        self._again_owned = False  # set before _again: resubscribe also if it owns partitions
        self._move_to: str | None = None  # set by any thread, taken by the one that polls
        self._move_lock = threading.Lock()
        self.reconnects = 0
        self._consumer = self._subscribed()

    def _subscribed(self, config: dict[str, Any] | None = None) -> Any:
        consumer = self._factory(self.config if config is None else config)
        consumer.subscribe(
            self.topics,
            on_assign=self._on_assign,
            on_revoke=self._on_revoke,
            on_lost=self._on_lost,
        )
        return consumer

    def subscribe(self, topics: Iterable[str]) -> None:
        """Read ``topics`` from now on (optional ``Source`` method; the routed topics of
        ``--routed-events``). The group rebalances: every partition is revoked in the next poll,
        then the new ones are assigned. A topic that does not exist yet is a tolerated error until
        it is made. Only for the thread that polls."""
        names = list(dict.fromkeys(topics))
        if not names or not all(isinstance(t, str) and t for t in names):
            raise ValueError(f"topics must be non-empty names, got {names!r}")
        if names == self.topics:
            return
        self._consumer.subscribe(
            names, on_assign=self._on_assign, on_revoke=self._on_revoke, on_lost=self._on_lost
        )
        self.topics = names  # a new consumer (resubscribe, reconnect) subscribes to them too

    def resubscribe(self, owned_too: bool = False) -> None:
        """Join the group again with a new consumer, if this one still owns no partition. Any
        thread may call it; the thread that polls does it. ``owned_too``: also if it owns some
        (a partial assignment, :mod:`patternstudio.runtime.assignment`); they are given up first
        as in a rebalance, so that the worker saves and commits them."""
        if owned_too:
            self._again_owned = True
        self._again.set()

    def _renew(self) -> None:
        if not self._again.is_set():
            return
        self._again.clear()
        owned_too, self._again_owned = self._again_owned, False
        if (self._owned and not owned_too) or self._closed:
            return
        try:
            new = self._subscribed()
        except Exception as exc:  # noqa: BLE001 - the old one goes on; asked again later
            why = type(exc).__name__  # the text of the library can quote a secret option
            logger.warning("no new consumer of group %r: %s", self.config["group.id"], why)
            return
        owned = set(self._owned)
        if owned:
            logger.warning(
                "consumer of group %r joins again with a new consumer; it gives up %s as in a "
                "rebalance",
                self.config["group.id"],
                sorted(owned),
            )
        try:
            if owned and self._revoked_cb is not None:
                self._revoked_cb(set(owned))  # still owned here: the worker may commit
        finally:  # as in _move: a failed give-up must not keep both consumers in the group
            self._release(owned)
            old, self._consumer, self._member = self._consumer, new, None
            # it leaves the group, so that no member of it waits for nothing; a close that hangs
            # must not hold up the worker
            threading.Thread(
                target=_close_quietly, args=(old,), name="consumer-close", daemon=True
            ).start()

    def reconnect(self, address: str) -> bool:
        """Read through a new consumer that starts at the broker ``address``: the leader of a
        partition may be cut off from the other brokers (see the module doc). Any thread may call
        it; the thread that polls does it. False if the consumer owns no partition: nothing to
        read, and a new member costs the group a rebalance."""
        if not self._owned:
            logger.debug(
                "consumer of group %r owns no partition: no reconnect", self.config["group.id"]
            )
            return False
        with self._move_lock:
            self._move_to = address
        return True

    def _move(self) -> None:
        # under the lock: a request that the monitor makes meanwhile is neither lost nor taken twice
        with self._move_lock:
            address, self._move_to = self._move_to, None
        if address is None or self._closed:
            return
        if not self._owned:  # the group took them away since the request
            logger.debug(
                "consumer of group %r owns no partition: no reconnect", self.config["group.id"]
            )
            return
        try:
            # not to every broker: the client could choose the one that is cut off again
            new = self._subscribed({**self.config, "bootstrap.servers": address})
        except Exception as exc:  # noqa: BLE001 - the old one goes on; asked again later
            why = type(exc).__name__  # the text of the library can quote a secret option
            logger.warning("no new consumer of group %r: %s", self.config["group.id"], why)
            return
        self.reconnects += 1
        owned = set(self._owned)
        logger.warning(
            "consumer of group %r connects again through %s; it gives up %s as in a rebalance",
            self.config["group.id"],
            address,
            sorted(owned),
        )
        try:
            if owned and self._revoked_cb is not None:
                self._revoked_cb(set(owned))  # still owned here: the worker may commit
        finally:
            self._release(owned)
            self._member = None
            old, self._consumer = self._consumer, new
            # it leaves the group; a close that hangs must not hold up the worker
            threading.Thread(
                target=_close_quietly, args=(old,), name="consumer-close", daemon=True
            ).start()

    @property
    def transient_errors(self) -> int:
        """Tolerated consumer errors so far (all codes)."""
        return sum(self.error_counts.values())

    def _tp(self, topic: str, partition: int, offset: int | None = None) -> Any:
        if offset is None:
            return self._tp_factory(topic, partition)
        return self._tp_factory(topic, partition, offset)

    # -- rebalance callbacks (run inside Consumer.poll) --------------------------------------

    def _replaced(self, consumer: Any) -> bool:
        """A consumer that was replaced serves its last rebalance events while it closes, on the
        thread that closes it: they must touch nothing (see :meth:`resubscribe`)."""
        return consumer is not None and consumer is not self._consumer

    def _on_assign(self, consumer: Any, partitions: list[Any]) -> None:
        if self._replaced(consumer):
            return
        tps = [(p.topic, p.partition) for p in partitions]
        new = set(tps)
        self._member = self._consumer.consumer_group_metadata()
        self._owned |= new
        self._paused -= new  # a new assignment starts unpaused
        for tp in new:
            self._deferred_seeks.pop(tp, None)
        self._in_assign = True
        self._assign_seeks = {}
        try:
            if self._assigned_cb is not None:
                self._assigned_cb(set(new))
        finally:
            self._in_assign = False
            seeks, self._assign_seeks = self._assign_seeks, {}
            # install the assignment with the start offsets (seek is refused in here)
            self._consumer.assign(
                [self._tp(t, p, seeks.get((t, p), OFFSET_STORED)) for t, p in tps]
            )
            if tps:
                try:  # librdkafka may keep a pause flag across a reassignment
                    self._consumer.resume([self._tp(t, p) for t, p in tps])
                except Exception:
                    logger.debug("resume of new assignment failed", exc_info=True)

    def _on_revoke(self, consumer: Any, partitions: list[Any]) -> None:
        if self._replaced(consumer):
            return
        tps = {(p.topic, p.partition) for p in partitions}
        try:
            if self._revoked_cb is not None:
                self._revoked_cb(set(tps))  # still owned here: the worker may commit
        finally:
            self._release(tps)
            self._member = None

    def _on_lost(self, consumer: Any, partitions: list[Any]) -> None:
        if self._replaced(consumer):
            return
        tps = {(p.topic, p.partition) for p in partitions}
        self.lost_partitions += len(tps)
        logger.warning("partitions lost (no commit possible): %s", sorted(tps))
        self._member = None
        self._release(tps)  # before the callback: the worker must not save nor commit them
        if self._revoked_cb is not None:
            self._revoked_cb(set(tps))

    def _release(self, tps: set[TopicPartition]) -> None:
        self._owned -= tps
        self._paused -= tps
        for tp in tps:
            self._deferred_seeks.pop(tp, None)
            self._restore_points.pop(tp, None)

    # -- Source -----------------------------------------------------------------------------

    def assign(self) -> set[TopicPartition]:
        return set(self._owned)

    def on_rebalance(
        self,
        revoked: Callable[[set[tuple[str, int]]], None],
        assigned: Callable[[set[tuple[str, int]]], None],
    ) -> None:
        self._revoked_cb = revoked
        self._assigned_cb = assigned

    def poll(self, max_records: int = 500) -> list[Record]:
        if max_records <= 0:
            raise ValueError(f"max_records must be positive, got {max_records}")
        self._renew()
        self._move()
        self._apply_deferred_seeks()
        out: list[Record] = []
        timeout = self.poll_timeout_s
        while len(out) < max_records:
            msg = self._consumer.poll(timeout)
            timeout = 0.0
            if msg is None:
                break
            err = msg.error()
            if err is not None:
                self._handle_error(err)
                continue
            value = msg.value()
            ts_type, ts = msg.timestamp()
            headers, unreadable = self._headers_of(msg)
            out.append(
                Record(
                    msg.topic(),
                    msg.partition(),
                    msg.offset(),
                    msg.key(),
                    b"" if value is None else bytes(value),
                    ts if ts_type != _TIMESTAMP_NOT_AVAILABLE and ts >= 0 else 0,
                    ts_type == _TIMESTAMP_LOG_APPEND_TIME and ts >= 0,
                    headers,
                    unreadable,
                )
            )
        owned = self._owned
        pending = self._deferred_seeks  # fetched from the wrong position: drop
        return [
            r
            for r in out
            if (r.topic, r.partition) in owned and (r.topic, r.partition) not in pending
        ]

    def _headers_of(self, msg: Any) -> tuple[Headers, bool]:
        """The headers of a message, and whether they could not be read.

        Any producer can write a header name that is not UTF-8, and the client then raises
        (``SystemError``). It must be asked only once: after a failure the message is not in a
        state to be asked again."""
        try:
            return tuple(msg.headers() or ()), False
        except Exception as exc:  # noqa: BLE001 - one record must not end the worker
            skipped = self._header_logs.check("headers")
            if skipped is not None:
                logger.warning(
                    "the headers of %s[%d] offset %d cannot be read (%s)%s",
                    msg.topic(),
                    msg.partition(),
                    msg.offset(),
                    type(exc).__name__,
                    left_out(skipped),
                )
            return (), True

    def _handle_error(self, err: Any) -> None:
        code = _code(err)
        if code == ERR_PARTITION_EOF:
            return
        if _is_fatal(err) or code not in CONSUMER_TOLERATED:
            raise SourceError(f"Kafka consumer error {code}: {_error_text(err)}")
        n = self.error_counts.get(code, 0) + 1
        self.error_counts[code] = n
        if n == 1 or n % 100 == 0:
            logger.warning(
                "tolerated Kafka consumer error (code %s, %d so far): %s",
                code,
                n,
                _error_text(err),
            )

    def seek(self, topic: str, partition: int, offset: int) -> None:
        tp = self._owned_tp(topic, partition)
        if offset < 0:
            raise ValueError(f"offset must be non-negative, got {offset}")
        self._restore_points.setdefault(tp, offset)
        if self._in_assign:
            self._assign_seeks[tp] = offset
            return
        try:
            self._consumer.seek(self._tp(topic, partition, offset))
        except Exception as exc:  # noqa: BLE001  (fetcher not started: retried at poll)
            logger.info("seek of %s to %d deferred: %s", tp, offset, exc)
            self._deferred_seeks[tp] = offset
            return
        self._deferred_seeks.pop(tp, None)

    def seek_pending(self, topic: str, partition: int) -> bool:
        """Whether a seek of the partition has not been applied yet (optional ``Source``
        method: the worker never accepts a gap of such a partition)."""
        return (topic, partition) in self._deferred_seeks

    def _apply_deferred_seeks(self) -> None:
        for tp, offset in sorted(self._deferred_seeks.items()):
            try:
                self._consumer.seek(self._tp(tp[0], tp[1], offset))
            except Exception:
                logger.debug("deferred seek of %s still failing", tp, exc_info=True)
                continue
            del self._deferred_seeks[tp]

    def commit(self, offsets: Mapping[TopicPartition, int]) -> None:
        for tp, off in offsets.items():
            if off < 0:
                raise ValueError(f"offset must be non-negative, got {off} for {tp}")
            if tp not in self._owned:
                raise CommitFailedError(f"partition {tp} is not owned (revoked or lost)")
        if not offsets:
            return
        try:
            result = self._consumer.commit(
                offsets=[self._tp(t, p, off) for (t, p), off in offsets.items()],
                asynchronous=False,
            )
        except Exception as exc:
            raise CommitFailedError(f"commit of {dict(offsets)} failed: {exc}") from exc
        for part in result or ():
            if getattr(part, "error", None):
                raise CommitFailedError(
                    f"commit of {(part.topic, part.partition)} failed: {part.error}"
                )
        self._restore_points.update(offsets)

    def confirm_ownership(self) -> bool:
        """Whether the group still counts this member as the owner of its partitions (see the
        module doc); false if the broker says no or does not answer."""
        try:
            self.commit(dict(self._restore_points))
        except CommitFailedError as exc:
            logger.warning("ownership not confirmed: %s", exc)
            return False
        return True

    def note_commit(self, offsets: Mapping[TopicPartition, int]) -> None:
        """These offsets were committed for this member by a transaction of the state store."""
        self._restore_points.update(offsets)

    def group_metadata(self) -> Any | None:
        """The membership of the current assignment (see the module doc); ``None`` without one."""
        return self._member

    def committed(self, topic: str, partition: int) -> int | None:
        parts = self._consumer.committed(
            [self._tp(topic, partition)], timeout=self.request_timeout_s
        )
        if not parts:
            return None
        part = parts[0]
        if getattr(part, "error", None):
            raise SourceError(f"committed offset of {(topic, partition)}: {part.error}")
        offset = part.offset
        return offset if isinstance(offset, int) and offset >= 0 else None

    def _watermark(self, topic: str, partition: int, cached: bool) -> int | None:
        try:
            _low, high = self._consumer.get_watermark_offsets(
                self._tp(topic, partition), timeout=self.request_timeout_s, cached=cached
            )
        except Exception:
            logger.debug("end offset of %s unavailable", (topic, partition), exc_info=True)
            return None
        return high if type(high) is int and high >= 0 else None

    def end_offset(self, topic: str, partition: int) -> int | None:
        """High watermark asked from the broker (restore check); ``None`` when unknown."""
        return self._watermark(topic, partition, cached=False)

    def cached_end_offset(self, topic: str, partition: int) -> int | None:
        """High watermark of the last fetch response, no network (lag metrics)."""
        return self._watermark(topic, partition, cached=True)

    def pause(self, topic: str, partition: int) -> None:
        tp = self._owned_tp(topic, partition)
        self._consumer.pause([self._tp(topic, partition)])
        self._paused.add(tp)

    def resume(self, topic: str, partition: int) -> None:
        tp = (topic, partition)
        if tp not in self._paused:
            return
        self._paused.discard(tp)
        if tp in self._owned:
            self._consumer.resume([self._tp(topic, partition)])

    def paused(self) -> set[TopicPartition]:
        return set(self._paused)

    def metrics(self) -> dict[str, int]:
        """``consumer_errors`` (all tolerated codes), ``consumer_errors_<code name>`` per code,
        ``lost_partitions``, ``pending_seeks``, ``reconnects`` (:meth:`reconnect`)."""
        names = {code: name.strip("_").lower() for name, code in KAFKA_ERROR_CODES.items()}
        out = {
            "consumer_errors": self.transient_errors,
            "lost_partitions": self.lost_partitions,
            "pending_seeks": len(self._deferred_seeks),
            "reconnects": self.reconnects,
        }
        for code, n in sorted(self.error_counts.items()):
            out[f"consumer_errors_{names.get(code, f'code{abs(code)}')}"] = n
        return out

    def close(self) -> None:
        """Leave the group (a final ``on_revoke`` may run) and close the consumer."""
        if self._closed:
            return
        self._closed = True
        self._consumer.close()

    def _owned_tp(self, topic: str, partition: int) -> TopicPartition:
        tp = (topic, partition)
        if tp not in self._owned:
            raise ValueError(f"partition {tp} is not owned")
        return tp


# ------------------------------------------------------------------------------- rule feed


def _close_quietly(client: Any) -> None:
    try:
        client.close()
    except Exception:
        logger.debug("a client could not be closed", exc_info=True)


def _reject_constant(name: str) -> NoReturn:
    raise ValueError(f"non-finite number {name}")


INVALID_RULE_REASONS = (
    "signature",
    "no_ir_version",
    "unknown_rule_format",
    "not_json",
    "invalid_rule",
    "invalid_literal",
    "regex_unsupported",
)
"""Why a record of the rules topic is skipped (module doc, :class:`KafkaRuleFeed`)."""


class RuleRecordError(ValueError):
    """A record of the rules topic that holds no rule; ``reason`` is one of
    :data:`INVALID_RULE_REASONS`."""

    def __init__(self, reason: str, detail: str) -> None:
        super().__init__(f"{reason}: {detail}")
        self.reason = reason
        self.detail = detail


def parse_rule_document(doc: Mapping[str, Any]) -> Rule:
    """The rule of format 3 that ``doc`` says: ``ir_version`` 3, or 2 (upgraded). Raises
    ``ValueError`` for anything else: :class:`RuleRecordError` (``no_ir_version``) for a document
    without ``ir_version``, a rule of 1.x included, :class:`~patternstudio.ir.UpgradeError`
    otherwise."""
    if "ir_version" not in doc:
        raise RuleRecordError("no_ir_version", UNKNOWN_RULE_FORMAT)
    return upgrade(doc)


def _reason(exc: Exception) -> str:
    reason = getattr(exc, "reason", None)
    return reason if reason in INVALID_RULE_REASONS else "invalid_rule"


COUNT_CHECK_S = 60.0
REPLACE_AFTER_S = 2.0
REPLACE_EVERY_S = 10.0
OPEN_TRANSACTION_S = 22.0
"""The brokers end a transaction of the replicated API after ``transaction.timeout.ms`` (10 s), and
look for such ones every 10 s."""
UNCONFIRMED_S = 30.0
"""So long nobody may confirm that there is no newer rule change (:meth:`KafkaRuleFeed.trouble`)."""
START_UNCONFIRMED_S = 30.0
REWOUND_TWICE = 2


def _knows_end(consumer: Any, part: Any, end: int) -> bool:
    """Whether the leader that ``consumer`` reads from has the records before ``end`` too. Then an
    open transaction hides them, and another broker would not give them either. The *cached* end is
    the high watermark of the last fetch; asked for, a ``read_committed`` consumer gets the last
    stable offset (seen with Kafka 3.8 and confluent-kafka 2.15.1)."""
    try:
        _, high = consumer.get_watermark_offsets(part, cached=True)
    except Exception:
        logger.debug("cached end unknown", exc_info=True)
        return False
    return bool(high >= end)


class KafkaRuleFeed:
    """Reader of the compacted rules topic implementing ``RuleFeed`` (see the module doc)."""

    def __init__(
        self,
        bootstrap: str,
        topic: str = "patternstudio.rules",
        *,
        config: Mapping[str, Any] | None = None,
        poll_timeout_s: float = 0.0,
        request_timeout_s: float = 10.0,
        max_messages: int = 1000,
        retry_s: float = 5.0,
        fail_after_s: float = 60.0,
        read_config: ConfigReader | None = None,
        consumer_factory: ClientFactory | None = None,
        topic_partition: TopicPartitionFactory | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        public_keys: Sequence[Ed25519PublicKey] = (),
    ) -> None:
        self._keys = _verifying_keys(public_keys)
        if self._keys:
            ids = " and ".join(self._keys)
            plural = "s" if len(self._keys) > 1 else ""
            logger.info("rules are verified with the public key%s %s", plural, ids)
        else:
            logger.warning(
                "rules are not verified: without --rules-public-key this worker runs every rule "
                "record of topic %r, also one that the API did not write",
                topic,
            )
        conf = _merge_config(
            {
                "bootstrap.servers": bootstrap,
                "group.id": f"patternstudio-rules-{uuid.uuid4().hex}",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "auto.offset.reset": "earliest",
                "enable.partition.eof": True,
                "socket.timeout.ms": 10_000,
                "reconnect.backoff.max.ms": 2_000,
            },
            config,
        ) | {"isolation.level": "read_committed"}  # a rule whose change was aborted is no rule
        factory, self._tp_factory = _clients(consumer_factory, topic_partition, "Consumer")
        self.topic = topic
        self.config = conf
        self.poll_timeout_s = poll_timeout_s
        self.request_timeout_s = request_timeout_s
        self.max_messages = max_messages
        self.retry_s = retry_s
        self.fail_after_s = fail_after_s
        self.invalid = 0
        self.invalid_reasons: dict[str, int] = dict.fromkeys(INVALID_RULE_REASONS, 0)
        self.errors = 0
        self.topic_missing = False
        self._monotonic = monotonic
        self._target: int | None = None  # high watermark at start
        self._pos = 0
        self._last: dict[str, int] = {}  # rule id -> offset of its newest message, valid or not
        # the check against the other brokers (module doc)
        self._check: Callable[[], None] | None = None
        self._view: tuple[View, int] | None = None  # written by the thread of the monitor
        self._topic_id: str | None = None
        # the end to reach, a broker that has it, how far the feed was, since when, and what
        # self._confirmed_at will be then
        self._behind: tuple[int, str, int, float, float | None] | None = None
        self._asked_at = 0  # position when the brokers were asked
        self._confirmed_at = 0.0
        self._started_at = 0.0
        self._required = 0
        self._required_at = 0.0
        self._rewound = 0
        self._next_replace = 0.0
        self.replaced = 0
        self._caught_up = False
        self._next_try = 0.0
        self._failing_since: float | None = None
        self._error_logs = LogLimit()
        self._next_count_check = 0.0
        if read_config is None and consumer_factory is None:
            read_config = _config_reader(bootstrap, conf, request_timeout_s)
        self._read_config = read_config
        self._new_consumer = factory
        self._consumer = factory(conf)

    def _assign(self) -> bool:
        """Assign the partition from the beginning; returns whether it is assigned.

        Raises :class:`SourceError` once metadata failures lasted ``fail_after_s``."""
        now = self._monotonic()
        if now < self._next_try:
            return False
        self._next_try = now + self.retry_s
        try:
            meta = self._consumer.list_topics(self.topic, timeout=self.request_timeout_s)
            tmeta = meta.topics.get(self.topic)
        except Exception as exc:  # noqa: BLE001  (counted, retried, raised after fail_after_s)
            return self._assign_failed(now, f"metadata request failed: {exc}")
        err = None if tmeta is None else getattr(tmeta, "error", None)
        if err is not None and _code(err) == ERR_UNKNOWN_TOPIC_OR_PART:
            if not self.topic_missing:
                logger.warning(
                    "rules topic %r does not exist: no event is processed until it is "
                    "created (giving up after %.0f s)",
                    self.topic,
                    self.fail_after_s,
                )
            self.topic_missing = True
            return self._assign_failed(now, "the topic does not exist")
        if tmeta is None or err is not None or not tmeta.partitions:
            why = "not in metadata" if tmeta is None else _error_text(err) or "no partitions"
            return self._assign_failed(now, why)
        if len(tmeta.partitions) != 1:
            raise SourceError(
                f"rules topic {self.topic!r} has {len(tmeta.partitions)} partitions, but it must "
                "have one: the version of a rule is its offset, and offsets of two partitions "
                "cannot be compared. Make a new topic with one partition, publish the rules again "
                "and clear the state (docs/runtime.md, Rule hot deploy)"
            )
        try:
            _low, high = self._consumer.get_watermark_offsets(
                self._tp_factory(self.topic, 0), timeout=self.request_timeout_s, cached=False
            )
            self._consumer.assign([self._tp_factory(self.topic, 0, OFFSET_BEGINNING)])
        except Exception as exc:  # noqa: BLE001  (counted, retried, raised after fail_after_s)
            return self._assign_failed(now, f"assignment failed: {exc}")
        check_topic_keeps_everything("rules", self.topic, self._read_config)
        self._failing_since = None
        self._next_count_check = self._monotonic() + COUNT_CHECK_S
        if self.topic_missing:
            logger.warning("rules topic %r now exists: reading it", self.topic)
        self.topic_missing = False
        self._target = max(0, int(high))
        self._pos = 0
        self._started_at = self._confirmed_at = self._monotonic()
        if self._check is not None:
            self._check()
        self._check_caught_up()
        return True

    def _assign_failed(self, now: float, why: str) -> bool:
        self.errors += 1
        if self._failing_since is None:
            self._failing_since = now
        elapsed = now - self._failing_since
        logger.warning(
            "rules topic %r unavailable (%s); retrying for %.0f s more",
            self.topic,
            why,
            max(0.0, self.fail_after_s - elapsed),
        )
        if elapsed >= self.fail_after_s:
            raise SourceError(f"rules topic {self.topic!r} unavailable for {elapsed:.0f} s: {why}")
        return False

    def poll(self) -> list[RuleUpdate]:
        """Updates read since the last poll. Bad messages and consumer errors never raise; a
        topic that is unavailable for ``fail_after_s``, or that loses or mixes up rules (see the
        module doc), raises :class:`SourceError`."""
        if self._target is None and not self._assign():
            return []
        self._check_partition_count()
        updates: list[RuleUpdate] = []
        timeout = self.poll_timeout_s
        self._judge()
        for _ in range(self.max_messages):
            try:
                msg = self._consumer.poll(timeout)
            except Exception:
                self.errors += 1
                logger.warning("rules consumer poll failed", exc_info=True)
                break
            timeout = 0.0
            if msg is None:
                break
            err = msg.error()
            if err is not None:
                if _code(err) == ERR_PARTITION_EOF:
                    self._pos = max(self._pos, msg.offset())
                else:
                    self.errors += 1
                    more = self._error_logs.check(_code(err))
                    if more is not None:
                        logger.warning(
                            "rules consumer error: %s%s", _error_text(err), left_out(more)
                        )
                continue
            self._pos = max(self._pos, msg.offset() + 1)
            update = self._parse(msg)
            if update is not None:
                updates.append(update)
        self._catch_up()
        self._check_caught_up()
        return updates

    # -- the check against the other brokers ------------------------------------------------

    def check_with(self, ask_now: Callable[[], None]) -> None:
        """Somebody calls :meth:`offer` from time to time, and soon after ``ask_now()``. Without
        this the feed believes what its broker says."""
        self._check = ask_now

    def wanted(self) -> list[TopicPartition]:
        """What a :class:`~patternstudio.runtime.kafka_probe.View` has to hold."""
        self._asked_at = self._pos
        return [] if self._target is None else [(self.topic, 0)]

    def offer(self, view: View) -> None:
        """What the brokers say after :meth:`wanted`; the next :meth:`poll` uses it. For any
        thread."""
        self._view = (view, self._asked_at)

    def _judge(self) -> None:
        offered, self._view = self._view, None
        if offered is None:
            return
        view, asked_at = offered  # not self._asked_at: the next look may have begun
        if view.conclusive and view.topic_id is not None:
            if self._topic_id is None:
                self._topic_id = view.topic_id
            elif view.topic_id != self._topic_id:
                raise SourceError(self._recreated("it has another id than before"))
        end = view.ends.get((self.topic, 0))
        if end is None:
            return
        proven = (self.topic, 0) in view.proven
        if end > self._pos:
            _, _, pos, since, _ = self._behind or (0, "", self._pos, self._monotonic(), None)
            started = view.started if proven else None
            self._behind = (end, view.where[self.topic, 0], pos, since, started)
        elif proven:
            self._confirmed_at = max(self._confirmed_at, view.started)
        if not proven:
            return
        # The id says it better than the end, which may come from a broker that is cut off
        needed = asked_at if view.topic_id is None else 0
        if self._required > needed and view.started > self._required_at:
            needed = self._required
        if end >= needed:
            self._rewound = 0
            return
        # a new leader may be some moments behind the old one: ask again before giving up
        self._rewound += 1
        if self._rewound >= REWOUND_TWICE:
            raise SourceError(self._recreated(f"it ends at {end}, but {needed} was read before"))
        if self._check is not None:
            self._check()

    def _recreated(self, why: str) -> str:
        return (
            f"rules topic {self.topic!r} was deleted and created again ({why}). The workers would "
            "go on with rules that it does not hold, and ignore changes. Stop every worker, clear "
            "the state of each partition and start them again (docs/runtime.md, Rule hot deploy)"
        )

    def _catch_up(self) -> None:
        """Replace a consumer that does not get what another broker has."""
        if self._behind is None:
            return
        end, address, before, since, confirms = self._behind
        now = self._monotonic()
        if self._pos >= end:
            self._behind = None
            if confirms is not None:
                self._confirmed_at = max(self._confirmed_at, confirms)
            if self._check is not None:
                self._check()  # is that all?
            return
        if self._pos > before:  # it is reading
            self._behind = (end, address, self._pos, now, confirms)
            return
        if now - since < REPLACE_AFTER_S or now < self._next_replace:
            return
        if now - since < OPEN_TRANSACTION_S and _knows_end(
            self._consumer, self._tp_factory(self.topic, 0), end
        ):
            return
        self._next_replace = now + REPLACE_EVERY_S
        self.replaced += 1
        logger.error(
            "rule changes are late: read up to %d, but broker %s has %d. The broker that the feed "
            "reads from may be cut off from the others; connecting again",
            self._pos,
            address,
            end,
        )
        try:
            # not to every broker: the client could choose the one that is cut off again
            consumer = self._new_consumer({**self.config, "bootstrap.servers": address})
            consumer.assign([self._tp_factory(self.topic, 0, self._pos or OFFSET_BEGINNING)])
        except Exception:
            self.errors += 1
            logger.warning("rules consumer not replaced", exc_info=True)
            return
        old, self._consumer = self._consumer, consumer
        threading.Thread(target=_close_quietly, args=(old,), daemon=True).start()

    def require(self, version: int) -> bool:
        """Whether every message up to ``version`` was read. If not, find out soon whether the
        topic has it at all: :meth:`poll` raises if not."""
        if version < self._pos:
            return True
        if version >= self._required:
            self._required, self._required_at = version + 1, self._monotonic()
            if self._check is not None:
                self._check()
        return False

    def last_version(self, rule_id: str) -> int | None:
        """The offset of the newest message about a rule, also of one that was not valid."""
        return self._last.get(rule_id)

    def trouble(self) -> str | None:
        """Why the rules may be old; ``None`` if they are not. For any thread."""
        if self._check is None or self._target is None:
            return None
        late_s = self._monotonic() - self._confirmed_at
        if late_s < UNCONFIRMED_S:
            return None
        behind = self._behind
        if behind is None:
            return f"not known for {late_s:.0f} s whether there is a newer change"
        return f"changes are missing for {late_s:.0f} s (read up to {self._pos} of {behind[0]})"

    def _check_partition_count(self) -> None:
        """Partitions added later are not read, and rules move to them with versions from 0."""
        now = self._monotonic()
        if now < self._next_count_check:
            return
        self._next_count_check = now + COUNT_CHECK_S
        try:
            meta = self._consumer.list_topics(self.topic, timeout=1.0).topics.get(self.topic)
        except Exception:
            logger.debug("partition count of the rules topic unknown", exc_info=True)
            return
        if meta is None or getattr(meta, "error", None) is not None:
            return
        if len(meta.partitions) > 1:
            raise SourceError(
                f"rules topic {self.topic!r} went from 1 to {len(meta.partitions)} "
                "partitions: rules that move to a new one are missed or taken for old ones"
            )

    def _check_caught_up(self) -> None:
        if self._caught_up or self._target is None or self._pos < self._target:
            return
        confirmed = self._behind is None and self._confirmed_at > self._started_at
        if self._check is not None and not confirmed:
            if self._monotonic() - self._started_at < START_UNCONFIRMED_S:
                return
            logger.error(
                "starting with rules that may be old: less than half of the brokers confirm that "
                "there is no newer change"
            )
        self._caught_up = True

    def caught_up(self) -> bool:
        """True once the rules present at assignment were all read (latched)."""
        return self._caught_up

    def authoritative(self) -> bool:
        """False while the rules topic is missing (see the module doc)."""
        return not self.topic_missing

    def metrics(self) -> dict[str, int]:
        return {
            "invalid": self.invalid,
            "errors": self.errors,
            "topic_missing": int(self.topic_missing),
            "caught_up": int(self._caught_up),
            "position": self._pos,
            "end": max(self._pos, 0 if self._behind is None else self._behind[0]),
            "unconfirmed_seconds": 0
            if self._check is None or self._target is None
            else int(self._monotonic() - self._confirmed_at),
            "reconnects": self.replaced,
        }

    def _invalid(self, msg: Any, rule_id: str, reason: str, why: str) -> None:
        self.invalid += 1
        self.invalid_reasons[reason] += 1
        logger.warning(
            "rule record invalid: rule=%s offset=%s reason=%s (rules topic %r partition %s: %s)",
            shown(rule_id),
            msg.offset(),
            reason,
            self.topic,
            msg.partition(),
            why[:500],
        )

    def _parse(self, msg: Any) -> RuleUpdate | None:
        key = msg.key()
        if not key:
            self._invalid(msg, "-", "invalid_rule", "message without key (rule_id)")
            return None
        try:
            rule_id = bytes(key).decode("utf-8")
        except UnicodeDecodeError:
            self._invalid(msg, repr(bytes(key)[:100]), "invalid_rule", "key is not UTF-8")
            return None
        version = msg.offset()
        self._last[rule_id] = max(version, self._last.get(rule_id, version))
        value = msg.value()
        if self._keys:
            why = self._unsigned(msg, key, value)
            if why is not None:
                self._invalid(msg, rule_id, "signature", why)
                return None
        if not value:
            return RuleUpdate(rule_id, None, version)
        try:
            doc = json.loads(bytes(value).decode("utf-8"), parse_constant=_reject_constant)
        except (UnicodeDecodeError, ValueError, RecursionError) as exc:
            self._invalid(msg, rule_id, "not_json", f"value is not JSON: {exc}")
            return None
        if not isinstance(doc, dict):
            why = f"value must be a JSON object, got {type(doc).__name__}"
            self._invalid(msg, rule_id, "invalid_rule", why)
            return None
        try:
            rule = parse_rule_document(doc)
            return RuleUpdate(rule_id, rule, version)
        except Exception as exc:  # noqa: BLE001  (pydantic, format, id mismatch)
            self._invalid(msg, rule_id, _reason(exc), f"{type(exc).__name__}: {exc}")
            return None

    def _unsigned(self, msg: Any, key: bytes, value: bytes | None) -> str | None:
        """Why the record is not signed by one of the keys; ``None`` if it is."""
        from patternstudio.runtime.rule_signing import (
            SignatureInvalid,
            signature_of,
            verify_record,
        )

        try:
            headers = msg.headers()
        except Exception:  # noqa: BLE001 - as no header: the record is refused
            headers = None
        try:
            header = signature_of(headers)
            verify_record(self._keys, self.topic, bytes(key), value, header)
        except SignatureInvalid as exc:
            return str(exc)
        return None

    def close(self) -> None:
        self._consumer.close()


def _verifying_keys(keys: Sequence[Ed25519PublicKey]) -> dict[str, Ed25519PublicKey]:
    """Key id to key. Raises ``ValueError`` for more than two (one before and one after a
    rotation)."""
    if not keys:
        return {}
    from patternstudio.runtime.rule_signing import MAX_PUBLIC_KEYS, public_key_id

    if len(keys) > MAX_PUBLIC_KEYS:
        raise ValueError(f"at most {MAX_PUBLIC_KEYS} public keys of the rules, not {len(keys)}")
    return {public_key_id(key): key for key in keys}


# ------------------------------------------------------------------------------------ sink


class KafkaSink:
    """Producer of alert messages implementing ``Sink`` (see the module doc)."""

    def __init__(
        self,
        bootstrap: str,
        topic: str = "patternstudio.alerts",
        *,
        config: Mapping[str, Any] | None = None,
        flush_timeout_s: float = 10.0,
        buffer_retries: int = 5,
        buffer_wait_s: float = 0.5,
        producer_factory: ClientFactory | None = None,
        now_ms: Callable[[], int] | None = None,
    ) -> None:
        conf = _merge_config(
            {
                "bootstrap.servers": bootstrap,
                "acks": "all",
                "enable.idempotence": True,
                "socket.timeout.ms": 10_000,
            },
            config,
        )
        conf["error_cb"] = self._on_error
        factory, _ = _clients(producer_factory, None, "Producer")
        self.topic = topic
        self.config = conf
        self._now_ms = SystemClock().now_ms if now_ms is None else now_ms
        self.flush_timeout_s = flush_timeout_s
        self.buffer_retries = buffer_retries
        self.buffer_wait_s = buffer_wait_s
        self.delivered = 0
        self.delivery_failures = 0  # since the last successful flush / on_flush_failed
        self.delivery_failures_total = 0
        self.permanent_errors = 0
        self.truncated = 0
        self.fatal_error: str | None = None
        self._permanent_logged = False
        self._error_logs = LogLimit()
        self._last_error: str | None = None
        self._producer = factory(conf)

    # -- callbacks (served inside produce/poll/flush on the calling thread) -------------------

    def _on_error(self, err: Any) -> None:
        if _is_fatal(err):
            if self.fatal_error is None:
                logger.error("fatal Kafka producer error: %s", _error_text(err))
            self.fatal_error = _error_text(err)
            return
        more = self._error_logs.check(_code(err))
        if more is not None:
            logger.warning(
                "Kafka producer error (librdkafka retries): %s%s", _error_text(err), left_out(more)
            )

    def _on_delivery(self, err: Any, match: Match, truncated: bool) -> None:
        if err is None:
            self.delivered += 1
            return
        code = _code(err)
        if code == ERR_MSG_SIZE_TOO_LARGE and not truncated:
            try:
                self._produce_truncated(match)
                return
            except Exception:
                logger.exception("truncated alert of %s could not be produced", match.match_id)
        if _is_fatal(err):
            self._on_error(err)
        if code in SINK_PERMANENT:
            self.permanent_errors += 1
            if not self._permanent_logged:
                self._permanent_logged = True
                logger.error(
                    "alerts topic %r rejects deliveries (%s): an operator must fix the topic "
                    "or its ACLs; the partitions block and retry with backoff meanwhile",
                    self.topic,
                    _error_text(err),
                )
        self.delivery_failures += 1
        self.delivery_failures_total += 1
        self._last_error = _error_text(err)

    # -- produce ----------------------------------------------------------------------------

    def _check_fatal(self) -> None:
        if self.fatal_error is not None:
            raise FatalSinkError(f"Kafka producer failed fatally: {self.fatal_error}")

    def _produce(
        self, key: bytes, value: bytes, match: Match, *, truncated: bool, retries: int
    ) -> None:
        producer = self._producer

        def on_delivery(err: Any, msg: Any) -> None:
            self._on_delivery(err, match, truncated)

        # the record time is the alert's ``ts_ms`` (V6), so that a reader can find where to read
        # back from with ``offsets_for_times`` (R24); 0 and below would mean "now" or be refused
        when = {"timestamp": match.ts_ms} if match.ts_ms > 0 else {}
        for attempt in range(retries + 1):
            try:
                producer.produce(self.topic, key=key, value=value, on_delivery=on_delivery, **when)
            except BufferError as exc:
                if attempt >= retries:
                    raise TransientSinkError(
                        f"producer queue still full after {attempt + 1} attempts"
                    ) from exc
                producer.poll(self.buffer_wait_s)  # serve delivery reports: frees the queue
                self._check_fatal()
                continue
            except Exception as exc:
                if _exc_code(exc) == ERR_MSG_SIZE_TOO_LARGE and not truncated:
                    self._produce_truncated(match)
                    return
                raise TransientSinkError(f"produce failed: {exc}") from exc
            return

    def _produce_truncated(self, match: Match) -> None:
        self.truncated += 1
        logger.warning(
            "alert %s (rule %s) is too large: producing a truncated alert instead",
            match.match_id,
            match.rule_id,
        )
        self._produce(
            match.match_id.encode("ascii"),
            match_to_truncated_json(match, self._now_ms()),
            match,
            truncated=True,
            retries=0,
        )

    def emit(self, match: Match) -> None:
        self._check_fatal()
        self._produce(
            match.match_id.encode("ascii"),
            match_to_json(match, self._now_ms()),
            match,
            truncated=False,
            retries=self.buffer_retries,
        )
        self._producer.poll(0)
        self._check_fatal()

    def serve(self) -> None:
        """Handle what the client has to report; never waits."""
        self._producer.poll(0)

    def flush(self) -> None:
        """Wait for every emitted match; raise unless all were delivered (see module doc)."""
        self._check_fatal()
        remaining = self._producer.flush(self.flush_timeout_s)
        self._check_fatal()
        if remaining:
            raise TransientSinkError(
                f"{remaining} matches not delivered within {self.flush_timeout_s} s"
            )
        if self.delivery_failures:
            raise TransientSinkError(
                f"{self.delivery_failures} matches failed delivery since the last successful "
                f"flush (last error: {self._last_error})"
            )

    def on_flush_failed(self) -> None:
        """The worker replays every match that may be lost: clear the failure state (a fatal
        error stays)."""
        self.delivery_failures = 0
        self._last_error = None

    def metrics(self) -> dict[str, int]:
        return {
            "delivered": self.delivered,
            "delivery_failures": self.delivery_failures_total,
            "permanent_errors": self.permanent_errors,
            "truncated": self.truncated,
            "fatal": int(self.fatal_error is not None),
        }

    def close(self) -> None:
        """Flush what is queued (best effort)."""
        self._producer.flush(self.flush_timeout_s)


# ----------------------------------------------------------------------------- dead letter

RETRY_FLUSH_S = 30.0
_MSG_SIZE_TOO_LARGE = 10  # of the client before sending, and of the broker


class KafkaDeadLetter:
    """Producer of refused records implementing ``DeadLetterSink`` (see the module doc)."""

    def __init__(
        self,
        bootstrap: str,
        topic: str,
        *,
        config: Mapping[str, Any] | None = None,
        flush_timeout_s: float = 2.0,
        producer_factory: ClientFactory | None = None,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        conf = _merge_config(
            {"bootstrap.servers": bootstrap, "acks": "all", "message.timeout.ms": 10_000}, config
        )
        conf["error_cb"] = self._on_error
        factory, _ = _clients(producer_factory, None, "Producer")
        self.topic = topic
        self.config = conf
        self.flush_timeout_s = flush_timeout_s
        self.delivered = 0
        self.failed = 0
        self._logs = LogLimit()
        self._monotonic = monotonic
        self._no_flush_until = 0.0
        self._producer = factory(conf)

    def _on_error(self, err: Any) -> None:
        self._log("error", err)

    def _log(self, what: str, err: Any) -> None:
        more = self._logs.check((what, _code(err)))
        if more is not None:
            logger.warning(
                "dead-letter topic %r: %s: %s%s", self.topic, what, _error_text(err), left_out(more)
            )

    def _on_delivery(self, err: Any, msg: Any) -> None:
        if err is None:
            self.delivered += 1
        else:
            self.failed += 1
            self._log("a refused event was lost", err)

    def put(self, record: Record, reason: str) -> None:
        """Queue ``record``. Raises if it cannot be queued (the worker counts it)."""
        headers = {
            "reason": reason,
            "topic": record.topic,
            "partition": str(record.partition),
            "offset": str(record.offset),
            "timestamp": str(record.ts_ms),
        }
        try:
            self._produce(record, headers, whole=True)
        except Exception as exc:
            if not exc.args or _code(exc.args[0]) != _MSG_SIZE_TOO_LARGE:
                raise
            self._produce(record, headers, whole=False)
        self._producer.poll(0)

    def incident(self, record: Mapping[str, Any]) -> None:
        """Queue an incident. Raises if it cannot be queued (the worker counts it)."""
        value, headers = encode_incident(record)
        self._producer.produce(
            self.topic,
            key=str(record["rule_id"]).encode(),
            value=value,
            headers=headers,
            on_delivery=self._on_delivery,
        )
        self._producer.poll(0)

    def _produce(self, record: Record, headers: dict[str, str], *, whole: bool) -> None:
        """``whole=False``: without key, value and stream, which the topic or the client finds too
        large; the headers say where the record is."""

        def delivered(err: Any, msg: Any) -> None:
            if whole and err is not None and _code(err) == _MSG_SIZE_TOO_LARGE:
                try:
                    self._produce(record, headers, whole=False)
                    return
                except Exception as exc:  # noqa: BLE001 - counted as lost, like any other error
                    err = exc.args[0] if exc.args else exc
            self._on_delivery(err, msg)

        if not whole:
            headers = {**headers, "value-left-out": f"{len(record.value or b'')} bytes"}
        out: list[tuple[str, bytes | None]]
        out = [(k, v.encode("utf-8", "replace")) for k, v in headers.items()]
        if whole:  # as it was: sent again without it, the event would be of the default stream
            out += [(k, v) for k, v in record.headers if k == STREAM_HEADER]
        self._producer.produce(
            self.topic,
            key=record.key if whole else None,
            value=record.value if whole else None,
            headers=out,
            on_delivery=delivered,
        )

    def serve(self) -> None:
        self._producer.poll(0)

    def flush(self) -> None:
        """Wait a moment for the queued records; never raises for what is not delivered."""
        if self._monotonic() < self._no_flush_until:
            self._producer.poll(0)
        elif self._producer.flush(self.flush_timeout_s):
            self._no_flush_until = self._monotonic() + RETRY_FLUSH_S

    def metrics(self) -> dict[str, int]:
        return {"delivered": self.delivered, "undelivered": self.failed}

    def close(self) -> None:
        self._producer.flush(self.flush_timeout_s)

"""Kafka adapters of the runtime contracts (``confluent-kafka``, optional extra ``kafka``).

``confluent_kafka`` is imported **lazily**, inside the constructors, only when no client
factory is injected: ``import patternstudio.runtime.kafka`` works without the extra, and the
classes are unit-tested against fake clients shaped like ``confluent_kafka.Consumer`` /
``Producer``. Without the extra a constructor raises :class:`KafkaUnavailableError` (an
``ImportError``) pointing to ``pip install patternstudio[kafka]``.

:class:`KafkaSource` (``Source``), consumer group member
    * ``enable.auto.commit=false`` and ``enable.auto.offset.store=false``: offsets move only
      through :meth:`KafkaSource.commit`, synchronously, with the **next** offset to read
      (the worker passes its runtime's ``next_offset``).
    * **Eager** rebalancing: ``partition.assignment.strategy=range`` is set explicitly (a
      ``cooperative-sticky`` strategy is refused): the worker assumes every revoke of a
      rebalance happens before any assign, and that an assignment callback carries the full
      new assignment.
    * Ownership (:meth:`KafkaSource.assign`) is tracked here, from the callbacks: a revoked
      partition is still owned **during** its ``on_revoke`` callback (so the worker's revoke
      checkpoint may commit it) and removed right after; a **lost** partition (``on_lost``:
      session timeout, fencing) is removed **before** the worker's revoke callback runs, so
      the worker never saves nor commits it (it counts ``checkpoint_skipped``; its snapshot
      stays the restore point of the next owner) and :meth:`KafkaSource.commit` refuses it
      with :class:`CommitFailedError`.
    * :meth:`KafkaSource.seek` inside the assignment callback (where confluent-kafka rejects
      ``Consumer.seek``) is recorded, and after the worker's callback the new assignment is
      installed with those start offsets through ``Consumer.assign`` (other partitions start
      at their committed offset). Outside the callback it calls ``Consumer.seek``; if that
      fails (a partition whose fetcher has not started yet) the seek is retried at the start
      of every following :meth:`KafkaSource.poll` until it succeeds. The worker's seek gap
      detection is the safety net for a seek that still did not apply.
    * :meth:`KafkaSource.poll` calls ``Consumer.poll`` once with ``poll_timeout_s``, then with
      timeout 0 until ``max_records`` messages or an empty poll. A tombstone (``value`` None)
      becomes ``b""`` (the worker dead-letters it as undecodable). Records of a partition no
      longer owned at the end of the poll (revoked by a callback inside it) are dropped.
      Errors: partition EOF is ignored; transient errors (``_TRANSPORT``,
      ``_ALL_BROKERS_DOWN``, ``_TIMED_OUT``, or ``retriable()``, unless ``fatal()``) are
      logged and counted (:attr:`KafkaSource.transient_errors`), librdkafka recovers by itself;
      any other error raises :class:`SourceError` (``Worker.run`` ends: restart the process).
    * ``end_offset`` queries the broker (``get_watermark_offsets(cached=False)``): a cached
      high watermark may be stale and lower than a valid snapshot written by another member,
      which the worker would reject as past the log end. Unknown or negative -> ``None``.
      Each metrics publication therefore costs one request per owned partition.
    * ``pause`` / ``resume`` map to ``Consumer.pause`` / ``resume``; a new assignment starts
      unpaused.

:class:`KafkaRuleFeed` (``RuleFeed``), compacted rules topic
    It uses ``Consumer.assign`` (no group membership, a unique ``group.id`` that never
    commits), so it never rebalances and ``max.poll.interval.ms`` does not apply to it. At its
    first poll it reads the topic's partitions and their high watermarks, then reads every
    partition from the beginning. Message key = ``rule_id`` (UTF-8), empty or ``None`` value
    = delete tombstone, otherwise the rule JSON: a document with ``ir_version`` 2 (or without
    ``ir_version`` but with a ``pattern``) is an IR v2 rule, anything else a v1 rule compiled
    by :func:`patternstudio.ir.compile_v1` (partition field ``v1_key_field``). The update
    version is the message **offset**: monotonic per partition, so per ``rule_id`` as long as
    producers key messages by ``rule_id``; a single-partition rules topic is recommended
    (the compose stack creates it so). JSON is strict (``NaN``/``Infinity`` rejected);
    duplicate object keys keep the last value (``json`` default). An invalid message (no
    key, bad UTF-8/JSON, invalid rule, key not equal to the rule's ``id``) is logged and
    skipped (:attr:`KafkaRuleFeed.invalid`): the previous version of that rule stays active.
    ``caught_up()`` becomes true once every partition's position reached the high watermark
    read at the first poll (``enable.partition.eof`` events count, so transaction markers
    and compaction at the tail cannot hold it back) and then **stays true** (latched): the
    worker only uses it to know that its startup rule set is complete; later updates are
    returned by later polls. A missing rules topic counts as empty (caught up); its
    assignment is retried every ``retry_s`` seconds.

:class:`KafkaSink` (``Sink``), alerts topic
    One message per match: key ``match_id`` (ASCII), value
    :func:`~patternstudio.runtime.serialize.match_to_json`. Producer defaults:
    ``acks=all``, ``enable.idempotence=true``. :meth:`KafkaSink.emit` produces, then serves
    delivery reports with ``poll(0)``; a full local queue (``BufferError``) is retried after
    ``poll(buffer_wait_s)`` up to ``buffer_retries`` times, then (or for any other produce
    error) :class:`TransientSinkError` is raised: the worker never treats a sink failure as
    poison, it resets the partition with backoff and re-emits once the sink recovers.
    :meth:`KafkaSink.flush` waits for every queued message (``flush(flush_timeout_s)``) and
    raises :class:`TransientSinkError` when messages remain **or** a delivery report failed
    since the last successful flush (the ``Sink.flush`` contract: never report success over
    a dropped match). :meth:`KafkaSink.on_flush_failed` clears the failure state (the worker
    replays the affected partitions). A permanent produce error (e.g. a message larger than
    ``message.max.bytes``) is reported the same way and blocks the partition until fixed.

**Not verified against a real broker in this repository's unit tests** (fakes only); see
``tests/integration/test_kafka_worker.py`` for the end-to-end scenario.
"""

from __future__ import annotations

import json
import logging
import time
import uuid
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any, NoReturn

from patternstudio.engine.match import Match
from patternstudio.ir.compat_v1 import compile_v1
from patternstudio.ir.models import Rule
from patternstudio.runtime.contracts import (
    CommitFailedError,
    RebalanceCallback,
    Record,
    RuleUpdate,
    SourceError,
    TopicPartition,
    TransientSinkError,
)
from patternstudio.runtime.serialize import match_to_json

logger = logging.getLogger(__name__)

__all__ = [
    "KAFKA_INSTALL_HINT",
    "KafkaRuleFeed",
    "KafkaSink",
    "KafkaSource",
    "KafkaUnavailableError",
    "parse_rule_document",
]

KAFKA_INSTALL_HINT = "pip install patternstudio[kafka]"

OFFSET_BEGINNING = -2
OFFSET_STORED = -1000
OFFSET_INVALID = -1001

ERR_PARTITION_EOF = -191
_TRANSIENT_CODES = frozenset({-195, -187, -185})  # _TRANSPORT, _ALL_BROKERS_DOWN, _TIMED_OUT
_TIMESTAMP_NOT_AVAILABLE = 0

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


def _clients(
    factory: ClientFactory | None, tp_factory: TopicPartitionFactory | None, kind: str
) -> tuple[ClientFactory, TopicPartitionFactory]:
    if factory is None:
        ck = _confluent()
        return getattr(ck, kind), ck.TopicPartition
    return factory, _TopicPartition if tp_factory is None else tp_factory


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
        self.transient_errors = 0
        self.lost_partitions = 0
        self._owned: set[TopicPartition] = set()
        self._paused: set[TopicPartition] = set()
        self._in_assign = False
        self._assign_seeks: dict[TopicPartition, int] = {}
        self._deferred_seeks: dict[TopicPartition, int] = {}
        self._revoked_cb: RebalanceCallback | None = None
        self._assigned_cb: RebalanceCallback | None = None
        self._closed = False
        self._consumer = factory(conf)
        self._consumer.subscribe(
            self.topics,
            on_assign=self._on_assign,
            on_revoke=self._on_revoke,
            on_lost=self._on_lost,
        )

    def _tp(self, topic: str, partition: int, offset: int | None = None) -> Any:
        if offset is None:
            return self._tp_factory(topic, partition)
        return self._tp_factory(topic, partition, offset)

    # -- rebalance callbacks (run inside Consumer.poll) --------------------------------------

    def _on_assign(self, consumer: Any, partitions: list[Any]) -> None:
        tps = [(p.topic, p.partition) for p in partitions]
        new = set(tps)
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
            if seeks:  # start offsets of the new assignment (seek is refused in here)
                self._consumer.assign(
                    [self._tp(t, p, seeks.get((t, p), OFFSET_STORED)) for t, p in tps]
                )

    def _on_revoke(self, consumer: Any, partitions: list[Any]) -> None:
        tps = {(p.topic, p.partition) for p in partitions}
        try:
            if self._revoked_cb is not None:
                self._revoked_cb(set(tps))  # still owned here: the worker may commit
        finally:
            self._release(tps)

    def _on_lost(self, consumer: Any, partitions: list[Any]) -> None:
        tps = {(p.topic, p.partition) for p in partitions}
        self.lost_partitions += len(tps)
        logger.warning("partitions lost (no commit possible): %s", sorted(tps))
        self._release(tps)  # before the callback: the worker must not save nor commit them
        if self._revoked_cb is not None:
            self._revoked_cb(set(tps))

    def _release(self, tps: set[TopicPartition]) -> None:
        self._owned -= tps
        self._paused -= tps
        for tp in tps:
            self._deferred_seeks.pop(tp, None)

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
            out.append(
                Record(
                    msg.topic(),
                    msg.partition(),
                    msg.offset(),
                    msg.key(),
                    b"" if value is None else bytes(value),
                    ts if ts_type != _TIMESTAMP_NOT_AVAILABLE and ts >= 0 else 0,
                )
            )
        owned = self._owned
        return [r for r in out if (r.topic, r.partition) in owned]

    def _handle_error(self, err: Any) -> None:
        code = err.code()
        if code == ERR_PARTITION_EOF:
            return
        if not _flag(err, "fatal") and (code in _TRANSIENT_CODES or _flag(err, "retriable")):
            self.transient_errors += 1
            if self.transient_errors == 1 or self.transient_errors % 100 == 0:
                logger.warning(
                    "transient Kafka consumer error (%d so far): %s",
                    self.transient_errors,
                    _error_text(err),
                )
            return
        raise SourceError(f"Kafka consumer error {code}: {_error_text(err)}")

    def seek(self, topic: str, partition: int, offset: int) -> None:
        tp = self._owned_tp(topic, partition)
        if offset < 0:
            raise ValueError(f"offset must be non-negative, got {offset}")
        if self._in_assign:
            self._assign_seeks[tp] = offset
            return
        try:
            self._consumer.seek(self._tp(topic, partition, offset))
        except Exception as exc:  # noqa: BLE001  (e.g. fetcher not started: retried)
            logger.info("seek of %s to %d deferred: %s", tp, offset, exc)
            self._deferred_seeks[tp] = offset
            return
        self._deferred_seeks.pop(tp, None)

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

    def end_offset(self, topic: str, partition: int) -> int | None:
        """High watermark from the broker; ``None`` when unknown (see the module doc)."""
        try:
            _low, high = self._consumer.get_watermark_offsets(
                self._tp(topic, partition), timeout=self.request_timeout_s, cached=False
            )
        except Exception:
            logger.debug("end offset of %s unavailable", (topic, partition), exc_info=True)
            return None
        return high if type(high) is int and high >= 0 else None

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


def _reject_constant(name: str) -> NoReturn:
    raise ValueError(f"non-finite number {name}")


def parse_rule_document(doc: Mapping[str, Any], v1_key_field: str = "sensor_id") -> Rule:
    """An IR v2 rule from ``doc`` (``ir_version`` 2, or a ``pattern`` without
    ``ir_version``) or a v1 rule dict compiled by ``compile_v1``."""
    if "ir_version" in doc:
        version = doc["ir_version"]
        if version == 2 and not isinstance(version, bool):
            return Rule.model_validate(dict(doc))
        if version == 1 and not isinstance(version, bool):
            return compile_v1(dict(doc), key_field=v1_key_field)
        raise ValueError(f"unsupported ir_version {version!r}")
    if "pattern" in doc:
        return Rule.model_validate(dict(doc))
    return compile_v1(dict(doc), key_field=v1_key_field)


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
        v1_key_field: str = "sensor_id",
        consumer_factory: ClientFactory | None = None,
        topic_partition: TopicPartitionFactory | None = None,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        conf = _merge_config(
            {
                "bootstrap.servers": bootstrap,
                "group.id": f"patternstudio-rules-{uuid.uuid4().hex}",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "auto.offset.reset": "earliest",
                "enable.partition.eof": True,
            },
            config,
        )
        factory, self._tp_factory = _clients(consumer_factory, topic_partition, "Consumer")
        self.topic = topic
        self.config = conf
        self.poll_timeout_s = poll_timeout_s
        self.request_timeout_s = request_timeout_s
        self.max_messages = max_messages
        self.retry_s = retry_s
        self.v1_key_field = v1_key_field
        self.invalid = 0
        self.errors = 0
        self._monotonic = monotonic
        self._targets: dict[int, int] | None = None  # partition -> high watermark at start
        self._pos: dict[int, int] = {}
        self._caught_up = False
        self._next_try = 0.0
        self._consumer = factory(conf)

    def _assign(self) -> bool:
        """Assign every partition from the beginning; returns whether it is assigned."""
        now = self._monotonic()
        if now < self._next_try:
            return False
        self._next_try = now + self.retry_s
        try:
            meta = self._consumer.list_topics(self.topic, timeout=self.request_timeout_s)
            tmeta = meta.topics.get(self.topic)
            if tmeta is None or getattr(tmeta, "error", None) is not None or not tmeta.partitions:
                if not self._caught_up:
                    logger.warning(
                        "rules topic %r not found: starting with no rules (retrying every %.0f s)",
                        self.topic,
                        self.retry_s,
                    )
                self._caught_up = True  # no topic: no rules
                return False
            parts = sorted(tmeta.partitions)
            targets: dict[int, int] = {}
            for p in parts:
                _low, high = self._consumer.get_watermark_offsets(
                    self._tp_factory(self.topic, p), timeout=self.request_timeout_s, cached=False
                )
                targets[p] = max(0, int(high))
            self._consumer.assign(
                [self._tp_factory(self.topic, p, OFFSET_BEGINNING) for p in parts]
            )
        except Exception:
            self.errors += 1
            logger.warning("rules topic %r: assignment failed; retrying", self.topic, exc_info=True)
            return False
        self._targets = targets
        self._pos = dict.fromkeys(parts, 0)
        self._check_caught_up()
        return True

    def poll(self) -> list[RuleUpdate]:
        """Updates read since the last poll (never raises for bad messages or errors)."""
        if self._targets is None and not self._assign():
            return []
        updates: list[RuleUpdate] = []
        timeout = self.poll_timeout_s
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
                if err.code() == ERR_PARTITION_EOF:
                    p = msg.partition()
                    self._pos[p] = max(self._pos.get(p, 0), msg.offset())
                else:
                    self.errors += 1
                    logger.warning("rules consumer error: %s", _error_text(err))
                continue
            p = msg.partition()
            self._pos[p] = max(self._pos.get(p, 0), msg.offset() + 1)
            update = self._parse(msg)
            if update is not None:
                updates.append(update)
        self._check_caught_up()
        return updates

    def _check_caught_up(self) -> None:
        if self._caught_up or self._targets is None:
            return
        if all(self._pos.get(p, 0) >= high for p, high in self._targets.items()):
            self._caught_up = True

    def caught_up(self) -> bool:
        """True once the rules present at the first poll were all read (latched)."""
        return self._caught_up

    def _invalid(self, msg: Any, why: str) -> None:
        self.invalid += 1
        logger.warning(
            "rules topic %r partition %s offset %s skipped: %s",
            self.topic,
            msg.partition(),
            msg.offset(),
            why[:500],
        )

    def _parse(self, msg: Any) -> RuleUpdate | None:
        key = msg.key()
        if not key:
            self._invalid(msg, "message without key (rule_id)")
            return None
        try:
            rule_id = bytes(key).decode("utf-8")
        except UnicodeDecodeError:
            self._invalid(msg, "key is not UTF-8")
            return None
        version = msg.offset()
        value = msg.value()
        if not value:
            return RuleUpdate(rule_id, None, version)
        try:
            doc = json.loads(bytes(value).decode("utf-8"), parse_constant=_reject_constant)
        except (UnicodeDecodeError, ValueError, RecursionError) as exc:
            self._invalid(msg, f"value is not JSON: {exc}")
            return None
        if not isinstance(doc, dict):
            self._invalid(msg, f"value must be a JSON object, got {type(doc).__name__}")
            return None
        try:
            rule = parse_rule_document(doc, self.v1_key_field)
            return RuleUpdate(rule_id, rule, version)
        except Exception as exc:  # noqa: BLE001  (pydantic, v1 compile, id mismatch)
            self._invalid(msg, f"invalid rule: {type(exc).__name__}: {exc}")
            return None

    def close(self) -> None:
        self._consumer.close()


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
    ) -> None:
        conf = _merge_config(
            {"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True},
            config,
        )
        factory, _ = _clients(producer_factory, None, "Producer")
        self.topic = topic
        self.config = conf
        self.flush_timeout_s = flush_timeout_s
        self.buffer_retries = buffer_retries
        self.buffer_wait_s = buffer_wait_s
        self.delivered = 0
        self.delivery_failures = 0  # since the last successful flush / on_flush_failed
        self._last_error: str | None = None
        self._producer = factory(conf)

    def _on_delivery(self, err: Any, msg: Any) -> None:
        if err is not None:
            self.delivery_failures += 1
            self._last_error = _error_text(err)
        else:
            self.delivered += 1

    def emit(self, match: Match) -> None:
        key = match.match_id.encode("ascii")
        value = match_to_json(match)
        producer = self._producer
        for attempt in range(self.buffer_retries + 1):
            try:
                producer.produce(self.topic, key=key, value=value, on_delivery=self._on_delivery)
            except BufferError as exc:
                if attempt >= self.buffer_retries:
                    raise TransientSinkError(
                        f"producer queue still full after {attempt + 1} attempts"
                    ) from exc
                producer.poll(self.buffer_wait_s)  # serve delivery reports: frees the queue
                continue
            except Exception as exc:
                raise TransientSinkError(f"produce failed: {exc}") from exc
            break
        producer.poll(0)

    def flush(self) -> None:
        """Wait for every emitted match; raise unless all were delivered (see module doc)."""
        remaining = self._producer.flush(self.flush_timeout_s)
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
        """The worker replays every match that may be lost: clear the failure state."""
        self.delivery_failures = 0
        self._last_error = None

    def close(self) -> None:
        """Flush what is queued (best effort)."""
        self._producer.flush(self.flush_timeout_s)

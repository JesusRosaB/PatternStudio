"""Writes the config topic and the rules topic in one transaction per change (design 6.3).

**One writer at a time.** Every instance uses the same ``transactional.id``. A new producer ends the
transaction of the one before and *fences* it: nothing that the older one still sends is ever
visible. So a change is:

1. Begin a transaction, with a new producer if there is none that works.
2. Write the barrier record. That it was stored with ``acks=all`` proves that the broker is not a
   leader that was cut off from the others.
3. Wait until the own reader has reached the offset of the barrier. Everything that was committed
   before is in the state then, and nobody can add to it without fencing this writer.
4. Let ``work`` decide, against that state, what to write.
5. Write the rules, each with its signature if the writer has a key (R19), then the config records,
   which contain the offsets of the rules. The routes among them (R28) are signed as the rules are,
   for the routers: the config topic as the topic of the signed message.
6. Commit, and wait until the reader has applied it.

**Again.** After any failure except an error of ``work`` the producer is replaced and the change
starts again, after a random wait, until its time is up. ``work`` may therefore run several times.
If somebody else took over while it ran, it may have seen a mixture of two states, so its answer
is thrown away, also when it is an error.

**A failed commit says nothing**, not even when it says "fenced": the broker may have committed, and
only the answer was lost. The barrier record carries the id of the operation. The next producer
settles the old transaction, and once the reader has reached the new barrier, the id is in the state
or the change was not made. If the time is up before that, the result is :class:`OutcomeUnknown`.
With every other exception nothing was written.

**Broken clients.** Every call is bounded (:mod:`patternstudio.runtime.kafka_calls`). All but the
first call of a new producer get half of the time that is left, so that a call that never returns,
or a commit without an answer, leaves time to try again.

**A topic that was created again** is noticed here by its offsets: a barrier below what was read
before, or a rule that is not behind every rule that the state knows. No change is made after that,
until the process is started again. If the new topic has already grown past that offset, the offsets
cannot tell. For the config topic the reader notices when it asks the brokers the next time, and a
change made in the seconds before is decided against the old state. For the rules topic the
offsets are not enough: the refused records of one instance would make the new topic longer for
the others. So before each change, and before its transaction begins, a broker is asked for the id
of the rules topic (:meth:`check_rules_topic_with`): another id than the one that was read, or no
topic, refuses the change. Nothing is written then, so the offsets of a new topic stay low for
the others. A topic that is created again between that question and the commit is not noticed by
the change (the rules reader notices it a few seconds later). A missing topic is never created by
this client, whatever the brokers allow: it would get their default settings.
"""

from __future__ import annotations

import logging
import random
import threading
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Any

from patternstudio.api.config_reader import ConfigFollower
from patternstudio.api.config_records import (
    Barrier,
    ConfigState,
    Key,
    Meta,
    WebhookDefinition,
    encode_key,
    encode_value,
)
from patternstudio.api.fairlock import FairLock
from patternstudio.runtime.kafka import (
    AUTHORIZATION_CODES,
    ERR_FATAL,
    ERR_MSG_SIZE_TOO_LARGE,
    KAFKA_ERROR_CODES,
    ClientFactory,
    _clients,
    _code,
    _error_text,
    _flag,
    _is_fatal,
)
from patternstudio.runtime.kafka_calls import BoundedCalls, ClientHungError
from patternstudio.runtime.kafka_config import principal
from patternstudio.runtime.kafka_logs import LogLimit, left_out, shared_writer_logger

if TYPE_CHECKING:
    from patternstudio.runtime.rule_signing import RuleSigner

logger = logging.getLogger(__name__)

__all__ = [
    "ConfigWriter",
    "Draft",
    "OutcomeUnknown",
    "RecordTooLarge",
    "RulesBusy",
    "WriterUnavailable",
    "Written",
]

TRANSACTION_TIMEOUT_MS = 10_000
RETRY_WAIT_S = (0.05, 0.5)
MIN_CALL_S = 1.0
BATCH_BYTES = 16_384
CLIENT_MAX_RECORD_BYTES = 1_000_000  # the default of the client

FENCED: frozenset[int] = frozenset(
    {
        -144,  # _FENCED
        90,  # PRODUCER_FENCED
        47,  # INVALID_PRODUCER_EPOCH
        49,  # INVALID_PRODUCER_ID_MAPPING: the broker forgot the id, which was not used for long
        59,  # UNKNOWN_PRODUCER_ID
    }
)
"""Codes that say: this producer is not the newest writer."""
CONCURRENT_TRANSACTIONS = 51
"""The last transaction of the id is still being ended. It may be one of this instance."""

_BARRIER = encode_key(("barrier",))
_ROUTE = encode_key(("route",))[:-1] + b","  # the start of the key of every route record
_Record = tuple[bytes, bytes | None]
_Report = tuple[Any, int]  # error or None, offset
_Headers = Callable[[str, bytes, bytes | None], list[tuple[str, bytes]]]


class RulesBusy(Exception):
    """Other writers were faster until the time was up. Nothing was written."""


class OutcomeUnknown(Exception):
    """The time was up after a commit without an answer: the change may have been made."""


class WriterUnavailable(Exception):
    """The brokers or the own reader did not let the change be made. Nothing was written."""


class RecordTooLarge(Exception):
    """The broker or the client does not take a record of this size. Nothing was written."""


@dataclass
class Draft:
    """What ``work`` wants to write. ``rules``: rule id, and its JSON or a tombstone, for the rules
    topic. ``config`` gets the offset of each of these rules and gives the config records."""

    rules: list[tuple[str, bytes | None]]
    config: Callable[[Mapping[str, int]], list[tuple[Key, Any]]]


@dataclass(frozen=True)
class Written[T]:
    """What ``work`` returned. A reader that has reached ``config_position`` knows the change (or,
    if there was no draft, what ``work`` saw); ``rules_position`` is the same for the rules."""

    value: T
    config_position: int
    rules_position: int | None


class _Failed(Exception):
    """An attempt that did not succeed. ``fenced``: another writer was the reason; ``None``: this
    failure does not tell. ``final``: another attempt will not succeed either."""

    def __init__(self, why: str, *, fenced: bool | None = False, final: bool = False) -> None:
        super().__init__(why)
        self.fenced = fenced
        self.final = final


class _Change[T]:
    def __init__(
        self,
        work: Callable[[ConfigState, str], tuple[T, Draft | None]],
        deadline: float,
        monotonic: Callable[[], float],
        rules_topic_may_be_new: bool,
    ) -> None:
        self.work = work
        self.rules_topic_may_be_new = rules_topic_may_be_new
        self.operation = uuid.uuid4().hex
        self.unknown = False  # whether a commit had no good answer
        self.written: Written[T] | None = None  # by that commit; None: perhaps only a part
        self._deadline = deadline
        self._monotonic = monotonic

    def left(self) -> float:
        return max(0.0, self._deadline - self._monotonic())

    def share(self) -> float:
        """The time for one call; see "Broken clients" in the module doc."""
        left = self.left()
        return max(left / 2, min(left, MIN_CALL_S))


class ConfigWriter:
    """See the module doc. ``reader`` must have been started. ``client_config`` holds connection
    options, ``producer_factory`` replaces ``confluent_kafka.Producer`` in tests. ``signer`` signs
    every record of the rules topic (R19). For any thread: the changes of one instance wait for each
    other."""

    def __init__(
        self,
        bootstrap: str,
        config_topic: str,
        rules_topic: str,
        reader: ConfigFollower,
        *,
        client_config: Mapping[str, Any] | None = None,
        producer_factory: ClientFactory | None = None,
        grace_s: float = 0.5,
        monotonic: Callable[[], float] = time.monotonic,
        signer: RuleSigner | None = None,
    ) -> None:
        self.config_topic = config_topic
        self.rules_topic = rules_topic
        self.signer = signer
        self.transactional_id = f"{config_topic}-writer"
        self._reader = reader
        self._monotonic = monotonic
        self._new_producer, _ = _clients(producer_factory, None, "Producer")
        self._calls = BoundedCalls(grace_s)
        self._logs = LogLimit()
        self._conf: dict[str, Any] = {
            "socket.timeout.ms": TRANSACTION_TIMEOUT_MS,
            "reconnect.backoff.max.ms": 2_000,
            "linger.ms": 0,
            # The broker compares its limit with the whole batch. With small batches a large record
            # has one of its own, so records that are allowed are never refused together.
            "batch.size": BATCH_BYTES,
            **(client_config or {}),
            "bootstrap.servers": bootstrap,
            "transactional.id": self.transactional_id,
            "transaction.timeout.ms": TRANSACTION_TIMEOUT_MS,
            "message.timeout.ms": TRANSACTION_TIMEOUT_MS,
            "enable.idempotence": True,
            "allow.auto.create.topics": False,  # for a producer the default is true
            "acks": "all",
            "partitioner": "consistent",  # as the other writer of the rules topic (kafka_backend)
            "error_cb": self._on_error,
            "logger": shared_writer_logger(),
        }
        # the client refuses a request that may outlive the transaction
        socket_ms = min(int(self._conf["socket.timeout.ms"]), TRANSACTION_TIMEOUT_MS)
        self._conf["socket.timeout.ms"] = socket_ms
        self._principal = principal(self._conf)
        self._closed = threading.Event()
        self._other_topic: str | None = None  # why no change is made any more
        self._rules_check: Callable[[float], tuple[str, bool] | None] | None = None
        self._lock = FairLock()  # guards what follows; no request waits for all the later ones
        self._producer: Any = None
        self._open = False  # a transaction that nobody has tried to commit
        self._began = 0.0  # when the newest one began

    @property
    def hung(self) -> int:
        """Calls of a client that never returned."""
        return self._calls.hung

    @property
    def refusing(self) -> str | None:
        """Why this writer makes no change any more until the process starts again; ``None``."""
        return self._other_topic

    def check_rules_topic_with(self, check: Callable[[float], tuple[str, bool] | None]) -> None:
        """Before each change: ``check(timeout_s)`` says why the rules topic is not the one that was
        read, and whether another try may end differently (``RulesFollower.same_topic``)."""
        self._rules_check = check

    @property
    def closed(self) -> bool:
        return self._closed.is_set()

    @property
    def max_record_bytes(self) -> int:
        """The largest record that the client sends (``message.max.bytes``)."""
        return int(self._conf.get("message.max.bytes", CLIENT_MAX_RECORD_BYTES))

    def run[T](
        self,
        work: Callable[[ConfigState, str], tuple[T, Draft | None]],
        timeout_s: float,
        *,
        rules_topic_may_be_new: bool = False,
    ) -> Written[T]:
        """Make one change. ``work`` gets the state and the operation id that its records carry. It
        may run several times, so it must have no effect but its answer; its errors are raised
        here. Without a draft nothing is written.

        ``rules_topic_may_be_new`` is for the repair at the start, which writes the rules that a
        new topic does not have: their offsets may be below those that the state names.

        Raises :class:`RulesBusy`, :class:`OutcomeUnknown`, :class:`WriterUnavailable` or
        :class:`RecordTooLarge`."""
        deadline = self._monotonic() + timeout_s
        change = _Change(work, deadline, self._monotonic, rules_topic_may_be_new)
        self._check_rules_topic(change)  # outside the lock and the transaction: it may wait
        if not self._lock.acquire(timeout=max(0.0, timeout_s)):
            raise RulesBusy("another change of this instance is not finished")
        try:
            return self._run(change)
        except BaseException:
            if self._open:
                self._drop()
            raise
        finally:
            if self._closed.is_set():
                self._drop()
            self._lock.release()

    def serve(self) -> None:
        """Handle what an idle client has to report; never waits for a change."""
        if self._lock.acquire(timeout=0):
            try:
                if self._producer is not None:
                    self._call(self._producer.poll, 0)
            except _Failed:
                self._drop()
            finally:
                self._lock.release()

    def close(self) -> None:
        """A change that is running ends by itself, at the latest when its time is up."""
        self._closed.set()
        if self._lock.acquire(timeout=1):
            try:
                self._drop()
            finally:
                self._lock.release()

    # -- one change ---------------------------------------------------------------------------

    def _run[T](self, change: _Change[T]) -> Written[T]:
        fenced = False
        while True:
            if self._other_topic is not None:
                failure = _Failed(self._other_topic, final=True)
            elif self._closed.is_set():
                failure = _Failed("the writer is closed", final=True)
            else:
                try:
                    return self._attempt(change)
                except _Failed as exc:
                    failure = exc
            self._drop()
            fenced = fenced if failure.fenced is None else failure.fenced
            wait = random.uniform(*RETRY_WAIT_S)
            if failure.final or change.left() <= wait:
                if change.unknown:
                    raise OutcomeUnknown(f"the commit was not confirmed: {failure}") from failure
                if fenced and not failure.final:
                    raise RulesBusy(f"other writers were faster: {failure}") from failure
                raise WriterUnavailable(str(failure)) from failure
            more = self._logs.check(("again", fenced))
            if more is not None:
                level = logging.INFO if fenced else logging.WARNING
                logger.log(level, "a change starts again: %s%s", failure, left_out(more))
            self._closed.wait(wait)

    def _attempt[T](self, change: _Change[T]) -> Written[T]:
        reader, state = self._reader, self._reader.state
        # first of all, so that an instance that cannot make changes does not disturb the others
        if not reader.wait_loaded(change.left()):
            raise self._not_read()
        known = state.position
        if self._producer is None:
            self._began = self._monotonic()  # a fence from here on is no slow transaction
            self._producer = self._call(self._connected, change.left())

        first = (_BARRIER, encode_value(Barrier(change.operation)))
        [barrier] = self._store(change, self.config_topic, [first], begin=True)
        if barrier < known:
            raise self._created_again(
                f"config topic {self.config_topic!r}", barrier, f"{known} was read before"
            )
        if not reader.wait_for(barrier, change.left()):
            raise self._not_read()

        if change.unknown:
            if change.operation in state.operations:
                if change.written is None:
                    raise _Failed("a commit succeeded without all of its records", final=True)
                self._abort(change)
                return change.written
            change.unknown = False

        # not later: if another writer takes over, the state soon names its rules, which are newer
        newest = state.newest_rules_offset()
        value, draft = self._ask(change, barrier, lambda: change.work(state, change.operation))
        if draft is None:
            self._abort(change)
            return Written(value, barrier, None)

        rules = [(rule_id.encode(), document) for rule_id, document in draft.rules]
        sign = None if self.signer is None else self.signer.headers
        offsets = self._store(change, self.rules_topic, rules, sign=sign)
        if offsets and min(offsets) <= newest and not change.rules_topic_may_be_new:
            raise self._created_again(
                *(f"rules topic {self.rules_topic!r}", min(offsets)),
                f"the config topic names {newest}",
            )
        by_id = {rule_id: offset for (rule_id, _), offset in zip(draft.rules, offsets, strict=True)}
        records = self._ask(
            change,
            barrier,
            lambda: _encoded(draft.config(by_id), state),
        )
        sign_routes = None if self.signer is None else partial(_routes_only, self.signer.headers)
        stored = self._store(change, self.config_topic, records, sign=sign_routes)
        last = stored[-1] if records else barrier
        written = Written(value, last + 1, max(offsets) + 1 if offsets else None)

        if not change.left():
            raise _Failed("the time was up before the commit")
        change.unknown, change.written, self._open = True, written, False
        self._call(self._producer.commit_transaction, change.share())
        change.unknown = False
        reader.wait_for(written.config_position, change.left())  # late or not, it is written
        return written

    def _check_rules_topic(self, change: _Change[Any]) -> None:
        """Raises :class:`WriterUnavailable` if the rules topic must not take the change."""
        while self._rules_check is not None:
            found = self._rules_check(change.share())
            if found is None:
                return
            why, again = found
            wait = random.uniform(*RETRY_WAIT_S)
            if not again or change.left() <= wait:
                raise WriterUnavailable(
                    f"{why}. It does not hold the rules that the config topic names: no change is "
                    "made"
                )
            self._closed.wait(wait)

    def _created_again(self, topic: str, offset: int, known: str) -> _Failed:
        """No change is made any more by this process: the record that was refused took an offset
        too, so after some more of them the offsets would look right."""
        self._other_topic = (
            f"{topic} was deleted and created again, or got more partitions: a new record got the "
            f"offset {offset}, but {known}. Stop every instance before you start one with the new "
            "topic"
        )
        return _Failed(self._other_topic, final=True)

    def _ask[A](self, change: _Change[Any], barrier: int, question: Callable[[], A]) -> A:
        """The answer of the code that wants the change. If it raises, the transaction ends."""
        try:
            answer = question()
        except BaseException:
            self._check_not_mixed(barrier)
            self._abort(change)
            raise
        self._check_not_mixed(barrier)
        return answer

    def _check_not_mixed(self, barrier: int) -> None:
        # the reader stops at an open transaction, so this one was ended by somebody else
        if self._reader.state.position > barrier:
            raise self._ended("another writer took over")

    def _ended(self, why: str) -> _Failed:
        """The broker or another writer ended the transaction."""
        limit = TRANSACTION_TIMEOUT_MS / 1000
        if self._monotonic() - self._began >= limit:
            return _Failed(f"the change took longer than the {limit:.0f} s of a transaction: {why}")
        return _Failed(why, fenced=True)

    def _not_read(self) -> _Failed:
        why = self._reader.problem() or (
            f"config topic {self.config_topic!r} was not read up to the newest change in time"
        )
        return _Failed(why, final=True)

    # -- the producer -------------------------------------------------------------------------

    def _connected(self, timeout_s: float) -> Any:
        until = time.monotonic() + timeout_s
        producer = self._new_producer(dict(self._conf))
        # A client that does not know a topic keeps its first record for a second: always with
        # confluent-kafka 2.4.0, now and then with 2.15.1. So it learns them before it fences
        # anybody. The metadata of all topics at once does not help.
        for topic in (self.config_topic, self.rules_topic):
            left = max(0.0, until - time.monotonic())
            try:
                found = producer.list_topics(topic, timeout=left).topics.get(topic)
                error = None if found is None else found.error
            except Exception as exc:
                error = _kafka_error(exc)
                if error is None:
                    raise
            if error is not None:
                raise self._failure(error, f"topic {topic!r}")
        # ends what another writer left open, and fences it
        producer.init_transactions(max(0.0, until - time.monotonic()))
        return producer

    def _call(self, call: Callable[[float], Any], timeout_s: float) -> Any:
        try:
            return self._calls.run(call, timeout_s)
        except ClientHungError as exc:  # it must not be called again
            self._producer, self._open = None, False
            raise _Failed(str(exc)) from exc
        except _Failed:
            raise
        except Exception as exc:
            error = _kafka_error(exc)
            if error is None:
                raise _Failed(f"{type(exc).__name__}: {exc}") from exc
            raise self._failure(error, f"transactional id {self.transactional_id!r}") from exc

    def _failure(self, error: Any, what: str) -> _Failed:
        text, code = _error_text(error), _code(error)
        if code == KAFKA_ERROR_CODES["TRANSACTIONAL_ID_AUTHORIZATION_FAILED"]:
            what = f"transactional id {self.transactional_id!r}"
        if code in AUTHORIZATION_CODES:
            return _Failed(
                f"no permission: {self._principal} needs Write on {what} ({text})", final=True
            )
        if code in FENCED:
            return self._ended(text)
        if code == CONCURRENT_TRANSACTIONS:
            return _Failed(text, fenced=None)
        return _Failed(f"{what}: {text}")

    def _store(
        self,
        change: _Change[Any],
        topic: str,
        records: Sequence[_Record],
        *,
        begin: bool = False,
        sign: _Headers | None = None,
    ) -> list[int]:
        """Write the records, with the headers that ``sign`` gives each, and wait until they are
        stored; their offsets."""
        if not records:
            return []
        if begin:
            self._began = self._monotonic()
        self._open = True
        producer = self._producer
        reports: dict[int, _Report] = self._call(
            partial(_send, producer, topic, records, begin, sign), change.share()
        )
        failed = {i: error for i, (error, _) in reports.items() if error is not None}
        for i, error in failed.items():
            if _code(error) == ERR_MSG_SIZE_TOO_LARGE:
                self._abort(change)
                self._drop()
                size = len(records[i][1] or b"")
                raise RecordTooLarge(f"a record of {size} bytes is too large for topic {topic!r}")
        if failed:
            raise self._reason(change, topic, next(iter(failed.values())))
        if len(reports) < len(records):
            raise _Failed(f"topic {topic!r}: not every record was stored in time")
        return [reports[i][1] for i in range(len(records))]

    def _reason(self, change: _Change[Any], topic: str, error: Any) -> _Failed:
        """Why a record was not stored. If the transaction failed as a whole, the report says only
        that the record was thrown away. The commit, which cannot succeed any more, says why.
        Unless it says so clearly, that is not taken for granted: a part of the change may be there
        then, and it must neither be made again nor be called a success."""
        before = change.unknown, change.written
        change.unknown, change.written = True, None
        try:
            self._calls.run(self._producer.commit_transaction, min(change.left(), MIN_CALL_S))
        except ClientHungError:
            self._producer, self._open = None, False
        except Exception as exc:  # noqa: BLE001 - its text is the answer
            why = _kafka_error(exc)
            if why is not None:
                error = why
                if _is_fatal(why) or _flag(why, "txn_requires_abort"):
                    change.unknown, change.written = before
        return self._failure(error, f"topic {topic!r}")

    def _abort(self, change: _Change[Any]) -> None:
        """End the transaction and keep the producer, if that works."""
        left = change.share()
        if not left or self._producer is None:
            self._drop()
            return
        self._open = False
        try:
            self._call(self._producer.abort_transaction, left)
        except _Failed as exc:
            logger.debug("a transaction could not be aborted: %s", exc)
            self._drop()

    def _drop(self) -> None:
        """Leave the producer to a thread that ends it, and its transaction if the broker answers.
        An open transaction does not hide changes of other instances: they end it before they make
        one. But without another change every reader stops in front of it, until the broker ends
        it 10 to 20 s later."""
        producer, was_open = self._producer, self._open
        self._producer, self._open = None, False
        if producer is not None:
            args = (producer, was_open)
            threading.Thread(target=_end, args=args, name="kafka-end", daemon=True).start()

    def _on_error(self, err: Any) -> None:
        if _code(err) in FENCED:  # normal: another instance made a change
            return
        more = self._logs.check(_code(err))
        if more is not None:
            logger.warning("config producer error: %s%s", _error_text(err), left_out(more))


def _encoded(records: Sequence[tuple[Key, Any]], state: ConfigState) -> list[_Record]:
    """The records as bytes. Webhooks are sealed with the key that ``["meta"]`` names: the one
    that these records write, else the one of ``state``. So an instance that holds a new key as its
    current one goes on sealing with the old one until the rotation names the new one in
    ``["meta"]``. Raises :class:`WriterUnavailable` if this instance does not hold that key."""
    box = state.box
    if any(isinstance(value, WebhookDefinition) for _, value in records):
        metas = [value for key, value in records if key == ("meta",) and isinstance(value, Meta)]
        meta = metas[-1] if metas else state.meta
        if meta is not None and meta.format >= 2:
            held = () if box is None else box.key_ids()
            if box is None or meta.secret_key_id not in held:
                raise WriterUnavailable(
                    f"the config topic seals the secrets of webhooks with the key "
                    f"{meta.secret_key_id}, and this instance holds the key "
                    f"{' and the key '.join(held) or 'none'}: restart it with that key file. "
                    "Nothing was written"
                )
            box = box.sealing_with(meta.secret_key_id)
    return [(encode_key(key), encode_value(value, box)) for key, value in records]


def _routes_only(
    sign: _Headers, topic: str, key: bytes, value: bytes | None
) -> list[tuple[str, bytes]]:
    """The signature of a route record; no headers for the other config records."""
    return sign(topic, key, value) if key.startswith(_ROUTE) else []


def _kafka_error(exc: BaseException) -> Any | None:
    """The ``KafkaError`` of an exception. If the client raises one while it reports a delivery, the
    exception is a ``SystemError`` that it caused."""
    for found in (exc, exc.__cause__, exc.__context__):
        for arg in getattr(found, "args", ()):
            if _code(arg) is not None:
                return arg
    return None


def _send(
    producer: Any,
    topic: str,
    records: Sequence[_Record],
    begin: bool,
    sign: _Headers | None,
    timeout_s: float,
) -> dict[int, _Report]:
    """The delivery report of each record, by its place; those that did not come are missing."""
    until = time.monotonic() + timeout_s
    reports: dict[int, _Report] = {}

    def report(i: int, error: Any, message: Any) -> None:
        reports[i] = (error, -1 if error is not None else message.offset())

    if begin:
        producer.begin_transaction()
    for i, (key, value) in enumerate(records):
        more = {} if sign is None else {"headers": sign(topic, key, value)}
        while True:
            try:
                producer.produce(
                    topic, key=key, value=value, on_delivery=partial(report, i), **more
                )
                break
            except BufferError:  # the queue of the client is full
                if time.monotonic() >= until:
                    return reports
                producer.poll(0.05)
            except Exception as exc:
                error = _kafka_error(exc)
                if _code(error) not in (ERR_MSG_SIZE_TOO_LARGE, ERR_FATAL):
                    raise
                reports[i] = (error, -1)
                return reports
    producer.flush(max(0.0, until - time.monotonic()))
    return reports


def _end(producer: Any, was_open: bool) -> None:
    try:
        if was_open:
            producer.abort_transaction(TRANSACTION_TIMEOUT_MS / 1000)
        producer.purge()  # or its destructor waits for what is queued
    except Exception:
        logger.debug("a producer could not be ended", exc_info=True)

"""Follows the config topic and keeps a :class:`ConfigState` up to date (design 6.2 to 6.4).

**Position.** ``read_committed`` hides the records of open and aborted transactions, and the markers
of transactions never reach the client, but all of them take up offsets. So the position comes from
the end-of-partition event as well as from the records. Behind an open transaction it is the offset
of the first record of that transaction.

**Is that all?** The leader that the reader is connected to may be cut off from the others and not
know of newer changes (:mod:`patternstudio.runtime.kafka_probe`). So a thread asks the brokers every
few seconds how far the topic reaches for a ``read_committed`` reader: the last stable offset, so
that a transaction held open is no change that is missing (R31). When more than half of them
named an end, and the reader has read up to the highest, the state was complete at the time of the
question: :meth:`ConfigFollower.confirmed_age_s` counts from there. If the reader does not get
there, it is connected again, starting at a broker that has the rest, unless the rest is hidden by
an open transaction.

**The load** is complete with the first confirmation. The ``["meta"]`` records that are read until
then are kept back and only the newest is judged: an older one may be from a release that is no
longer in use. Before that, :meth:`ConfigFollower.wait_for` reaches nothing.

**For good.** After a record of a newer format, an unreadable ``["meta"]`` record, or two answers
in a row that the topic is another one than before, the reader stops: whatever follows might be
misunderstood. The state stays as it was, :meth:`ConfigFollower.problem` says why, and only a new
process can go on.

**Broken clients.** Every call of a client is bounded (:mod:`patternstudio.runtime.kafka_calls`).
After an error or a hung call there is a new client, which starts at the position of the state, so
nothing is skipped.

:class:`TopicFollower` does this for any compacted topic with one partition;
:class:`ConfigFollower` adds what belongs to the config topic.
"""

from __future__ import annotations

import dataclasses
import logging
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable, Collection, Mapping
from functools import partial
from typing import Any, Protocol

from patternstudio.api.config_records import (
    ConfigRecordError,
    ConfigState,
    Key,
    VersionRecord,
    decode,
    encode_key,
)
from patternstudio.api.store import VersionNotFound
from patternstudio.runtime.contracts import Headers, SourceError, TopicPartition
from patternstudio.runtime.kafka import (
    AUTHORIZATION_CODES,
    CONSUMER_TOLERATED,
    ERR_PARTITION_EOF,
    KAFKA_ERROR_CODES,
    OFFSET_BEGINNING,
    OPEN_TRANSACTION_S,
    REPLACE_AFTER_S,
    REPLACE_EVERY_S,
    UNCONFIRMED_S,
    ClientFactory,
    ConfigReader,
    TopicPartitionFactory,
    _clients,
    _close_quietly,
    _code,
    _config_reader,
    _error_text,
    _exc_code,
    _knows_end,
    admin_client,
    check_topic_keeps_everything,
)
from patternstudio.runtime.kafka_calls import BoundedCalls, ClientHungError
from patternstudio.runtime.kafka_config import principal
from patternstudio.runtime.kafka_logs import LogLimit, left_out
from patternstudio.runtime.kafka_probe import KafkaProbe, View, ask_broker

logger = logging.getLogger(__name__)

__all__ = ["ConfigFollower", "ConfigUnavailableError", "TopicFollower"]

PROBE_TIMEOUT_S = 3.0
BATCH_RECORDS = 500
BATCH_BYTES = 8_000_000
ANSWERS_TO_STOP = 2

_META = encode_key(("meta",))

_ONE_RECORD: dict[str, Any] = {"fetch.wait.max.ms": 5, "fetch.message.max.bytes": 65_536}
"""For a client that jumps from record to record. It asks for what follows each record too, and the
next jump waits until the broker has answered that. A larger record still comes whole."""


_NO_GROUP = KAFKA_ERROR_CODES["GROUP_AUTHORIZATION_FAILED"]
"""No right on the group. It is only a name that a client must have: nobody joins it, nor commits
to it. A new client reports this once, and reads all the same."""


class ConfigUnavailableError(Exception):
    """The config topic did not give an answer in time."""


class _StopForGood(Exception):
    """See the module doc."""


class _ClientError(Exception):
    """An error that the client reported and does not recover from."""


class Followed(Protocol):
    """What a :class:`TopicFollower` keeps up to date. Only the thread that reads changes it."""

    @property
    def position(self) -> int:
        """The offset of the next record to read."""
        ...

    def advance(self, position: int) -> None:
        """The topic was read up to ``position``."""
        ...

    def apply(self, offset: int, key: bytes, value: bytes | None, headers: Headers = ()) -> None:
        """Raises :class:`ConfigRecordError` if nothing after this record can be understood."""
        ...


class TopicFollower[S: Followed]:
    """See the module doc. ``config`` holds connection options. ``look`` replaces the
    :class:`KafkaProbe`, the factories the clients and ``read_config`` the request for the settings
    of the topic, in tests; whoever injects ``consumer_factory`` injects ``look`` too.

    :meth:`start` once, :meth:`stop` once. The other methods are for any thread."""

    kind = "config"
    """What the topic holds, for the messages."""
    held_back: bytes | None = None
    """The key of which the load judges only the newest record."""

    def __init__(
        self,
        bootstrap: str,
        topic: str,
        state: S,
        *,
        config: Mapping[str, Any] | None = None,
        look: Callable[[Collection[TopicPartition]], View] | None = None,
        read_config: ConfigReader | None = None,
        consumer_factory: ClientFactory | None = None,
        topic_partition: TopicPartitionFactory | None = None,
        timeout_s: float = 10.0,
        grace_s: float = 3.0,
        poll_s: float = 0.2,
        retry_s: float = 1.0,
        fail_after_s: float = 60.0,
        check_every_s: float = 5.0,
        replace_after_s: float = REPLACE_AFTER_S,
        monotonic: Callable[[], float] = time.monotonic,
        describe: Describe | None = None,
    ) -> None:
        self.topic = topic
        self.state = state
        self._bootstrap = bootstrap
        self._timeout_s = timeout_s
        self._poll_s = poll_s
        self._retry_s = retry_s
        self._fail_after_s = fail_after_s
        self._check_every_s = check_every_s
        self._replace_after_s = replace_after_s
        self._monotonic = monotonic
        self._calls = BoundedCalls(grace_s)
        self._new_consumer, self._tp = _clients(consumer_factory, topic_partition, "Consumer")
        self._conf: dict[str, Any] = {
            "socket.timeout.ms": 10_000,
            "reconnect.backoff.max.ms": 2_000,
            "fetch.wait.max.ms": 100,
            "queued.max.messages.kbytes": 16_384,
            **(config or {}),
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            # never start somewhere else in silence: the state would miss records
            "auto.offset.reset": "error",
            "enable.partition.eof": True,
            "isolation.level": "read_committed",
        }
        if look is None:
            # the reader is read_committed: its ends are the last stable offsets, which leave out
            # a transaction that is held open, and it gets nothing of one (R31)
            ask = ask_broker(self._conf, topic, PROBE_TIMEOUT_S, committed=True)
            look = KafkaProbe(bootstrap, ask, monotonic=monotonic).look
        if consumer_factory is None:
            if read_config is None:
                read_config = _config_reader(bootstrap, self._conf, timeout_s)
            if describe is None:
                describe = _topic_id_asker(bootstrap, self._conf)
        self._look = look
        self._describe = self._described_by_look if describe is None else describe
        self._read_config = read_config
        self._principal = principal(self._conf)

        self._threads: list[threading.Thread] = []
        self._stopping = threading.Event()  # also set when the reader stops for good
        self._closed = False
        self._ask_now = threading.Event()
        self._error_logs = LogLimit()
        self._changed = threading.Condition()  # guards what follows, and tells of progress
        self._started_at: float | None = None
        self._confirmed_at: float | None = None
        self._stopped_why: str | None = None
        self._last_error: str | None = None
        self._late: tuple[int, str, int, float] | None = None
        """The end to reach, a broker that has it, how far the reader was, and since when."""

        # only the thread that reads uses these; the deque is filled by the one that asks
        self._answers: deque[tuple[View, int]] = deque(maxlen=64)
        self._pending: deque[tuple[int, float]] = deque(maxlen=64)
        self._client: Any = None
        self._newest: tuple[int, bytes | None] | None = None  # of ``held_back``
        self._topic_id: str | None = None
        self._other_topic = 0
        self._next_replace = float("-inf")

        self._version_lock = threading.Lock()
        self._version_client: Any = None

    # -- for the others -----------------------------------------------------------------------

    @property
    def hung(self) -> int:
        """Calls of a client that never returned."""
        return self._calls.hung

    def start(self) -> None:
        """Check the topic and begin to read. Raises :class:`SourceError` if its settings are
        wrong, or if there was no answer for ``fail_after_s``. Then use :meth:`wait_loaded`."""
        self._check_topic()
        self._started_at = self._monotonic()
        for name, target in (("reader", self._follow), ("probe", self._ask)):
            thread = threading.Thread(target=target, name=f"{self.kind}-{name}", daemon=True)
            self._threads.append(thread)
            thread.start()

    def cancel(self) -> None:
        """End what waits for this reader, and the reader; :meth:`stop` is needed all the same."""
        self._end()

    def stop(self) -> None:
        self._closed = True
        self._end()
        for thread in self._threads:
            thread.join(1)  # it may be waiting for a broker; it ends with the process
        if self._version_lock.acquire(timeout=1):
            try:
                self._drop(self._version_client)
                self._version_client = None
            finally:
                self._version_lock.release()

    def wait_loaded(self, timeout_s: float) -> bool:
        """Whether the state held, at some time since the start, all there was. False when the
        reader has stopped (:meth:`problem`)."""
        return self._wait(lambda: True, timeout_s)

    def wait_for(self, position: int, timeout_s: float) -> bool:
        """Whether everything committed before the offset ``position`` is in the state. False when
        the reader has stopped: the offset may be one of another topic."""
        return self._wait(lambda: self.state.position >= position, timeout_s)

    def wait_confirmed(self, timeout_s: float) -> bool:
        """Whether everything that was committed before this call is in the state."""
        asked = self._monotonic()
        self._ask_now.set()
        # not at the same time: that may be before, as the clock of some systems moves in steps
        return self._wait(lambda: (self._confirmed_at or 0.0) > asked, timeout_s)

    def _wait(self, reached: Callable[[], bool], timeout_s: float) -> bool:
        def done() -> bool:
            return self._stopping.is_set() or (self._confirmed_at is not None and reached())

        with self._changed:
            self._changed.wait_for(done, timeout_s)
            return not self._stopping.is_set() and done()

    def topic_settings(self, topic: str | None = None) -> Mapping[str, str] | None:
        """The settings of ``topic`` (default: the own one) as the brokers name them; ``None`` if
        they cannot be asked, for instance without DescribeConfigs."""
        read = self._read_config
        if read is None:
            return None
        name = self.topic if topic is None else topic
        try:
            return self._calls.run(lambda _: read(name), self._timeout_s + 1)
        except Exception as exc:  # noqa: BLE001 - the caller decides without them
            logger.debug("the settings of topic %r were not read: %s", name, type(exc).__name__)
            return None

    def confirmed_age_s(self) -> float:
        """For how long nobody has confirmed that there is nothing newer; infinite before the end
        of the load."""
        at = self._confirmed_at
        return float("inf") if at is None else self._monotonic() - at

    def problem(self) -> str | None:
        """Why the state may be old, or never gets newer; ``None`` if all is well."""
        with self._changed:
            if self._stopped_why is not None:
                return self._stopped_why
            since = self._started_at if self._confirmed_at is None else self._confirmed_at
            late, error = self._late, self._last_error
        if since is None:
            return None
        age = self._monotonic() - since
        if age < UNCONFIRMED_S:
            return None
        why = (
            f"not known for {age:.0f} s whether there is a newer change"
            if late is None
            else f"changes are missing for {age:.0f} s (read up to {self.state.position} of "
            f"{late[0]})"
        )
        return f"{self.kind} topic {self.topic!r}: {why}{f'; last error: {error}' if error else ''}"

    def same_topic(self, timeout_s: float) -> tuple[str, bool] | None:
        """Whether the topic is still the one that was read, as one broker says now: ``None`` if it
        is, or if the broker gives no id. Otherwise why not, and whether another try may end
        differently. A topic that was deleted and created again has another id; the offsets cannot
        tell, as other writers can have made the new one longer already. A broker that has not
        heard of the new topic yet gives the old id: then the offsets are the guard that is left.
        No answer is kept: one costs about a millisecond, and a kept one would widen the window in
        which a topic made again goes unnoticed."""
        what = f"{self.kind} topic {self.topic!r}"
        try:
            found = self._calls.run(lambda left: self._describe(self.topic, left), timeout_s)
        except LookupError:
            return f"{what} does not exist", False
        except Exception as exc:  # noqa: BLE001 - any client error: not known, for now
            return f"{what}: its id was not asked ({type(exc).__name__}: {exc})", True
        known = self._topic_id
        if found is not None and known is not None and found != known:
            return f"{what} was deleted and created again: it has another id than before", False
        return None

    def _described_by_look(self, topic: str, timeout_s: float) -> str | None:
        """``describe`` for test doubles that give only ``look``."""
        view = self._look([(topic, 0)])
        if view.topic_id is None and (topic, 0) not in view.ends:
            raise LookupError(topic)
        return view.topic_id

    # -- the start ----------------------------------------------------------------------------

    def _connect(self, bootstrap: str | None = None, **settings: Any) -> Any:
        return self._new_consumer(
            {
                **self._conf,
                **settings,
                "bootstrap.servers": bootstrap or self._bootstrap,
                # never joins the group, nor commits
                "group.id": f"patternstudio-{self.kind}-{uuid.uuid4().hex}",
            }
        )

    def _drop(self, client: Any) -> None:
        if client is not None:
            threading.Thread(target=_close_quietly, args=(client,), daemon=True).start()

    def _check_topic(self) -> None:
        began = self._monotonic()
        while True:
            why = self._count_partitions()
            if why is None:
                break
            waited = self._monotonic() - began
            if waited >= self._fail_after_s or self._stopping.is_set():
                raise SourceError(f"{self.kind} topic {self.topic!r}: {why} (for {waited:.0f} s)")
            logger.warning("%s topic %r: %s; trying again", self.kind, self.topic, why)
            self._stopping.wait(self._retry_s)
        read = self._read_config
        if read is not None:
            # the request keeps to its timeout, plus a second
            limit = self._timeout_s + 1
            check_topic_keeps_everything(
                self.kind, self.topic, lambda t: self._calls.run(lambda _: read(t), limit)
            )

    def _count_partitions(self) -> str | None:
        """Why the topic cannot be used yet. Raises if it never can."""
        client = self._connect()
        try:
            meta = self._calls.run(
                lambda timeout: client.list_topics(self.topic, timeout=timeout), self._timeout_s
            )
        except ClientHungError as exc:
            return str(exc)
        except Exception as exc:  # noqa: BLE001 - any client error
            self._drop(client)
            return f"metadata request failed: {exc}"
        self._drop(client)
        found = meta.topics.get(self.topic)
        err = None if found is None else getattr(found, "error", None)
        if err is not None and _code(err) in AUTHORIZATION_CODES:
            return self._denied("Describe", err)
        if found is None or err is not None or not found.partitions:
            return "it does not exist" + ("" if err is None else f" ({_error_text(err)})")
        if len(found.partitions) != 1:
            raise SourceError(
                f"{self.kind} topic {self.topic!r} has {len(found.partitions)} partitions, but it "
                "must have one, which gives all changes one order. Make a new topic with one "
                "partition"
            )
        return None

    def _denied(self, operation: str, err: Any) -> str:
        text = _error_text(err)
        return (
            f"no permission: {self._principal} needs {operation} on topic {self.topic!r} ({text})"
        )

    # -- the thread that asks the brokers -----------------------------------------------------

    def _ask(self) -> None:
        while not self._stopping.is_set():
            self._ask_now.clear()
            asked_at = self.state.position  # an answer is compared with this, not with later (L6)
            try:
                self._answers.append((self._look([(self.topic, 0)]), asked_at))
            except Exception:
                logger.exception("the brokers could not be asked about the %s topic", self.kind)
            loading = self._confirmed_at is None
            self._ask_now.wait(min(1.0, self._check_every_s) if loading else self._check_every_s)

    # -- the thread that reads ----------------------------------------------------------------

    def _follow(self) -> None:
        while not self._stopping.is_set():
            try:
                self._step()
            except _StopForGood as exc:
                why = f"{self.kind} topic {self.topic!r}: {exc}"
                logger.error("%s. No change is read any more", why)
                with self._changed:
                    self._stopped_why = why
                self._end()
            except Exception as exc:  # noqa: BLE001 - logged by _failed
                if isinstance(exc, ClientHungError):  # it must not be called again, nor closed
                    self._client = None
                self._drop(self._client)
                self._client = None
                self._failed(exc)
                self._stopping.wait(self._retry_s)
        self._drop(self._client)
        self._client = None

    def _end(self) -> None:
        self._stopping.set()
        self._ask_now.set()
        with self._changed:
            self._changed.notify_all()

    def _failed(self, exc: Exception) -> None:
        self._note(str(exc))
        more = self._error_logs.check(_exc_code(exc))
        if more is not None:
            expected = isinstance(exc, (ClientHungError, _ClientError))
            logger.warning(
                "%s topic %r: connecting again after an error: %s%s",
                self.kind,
                self.topic,
                exc,
                left_out(more),
                exc_info=None if expected else exc,
            )

    def _note(self, error: str) -> None:
        with self._changed:
            self._last_error = error

    def _step(self) -> None:
        while self._answers:
            self._judge(*self._answers.popleft())
        if self._client is None:
            self._client = self._assigned(None)
        for msg in self._calls.run(partial(_read_batch, self._client), self._poll_s):
            self._take(msg)
        self._confirm()
        with self._changed:
            self._changed.notify_all()
        self._catch_up()

    def _assigned(self, bootstrap: str | None) -> Any:
        client = self._connect(bootstrap)
        part = self._tp(self.topic, 0, self.state.position or OFFSET_BEGINNING)
        try:
            self._calls.run(lambda _: client.assign([part]), self._timeout_s)
        except Exception as exc:
            if not isinstance(exc, ClientHungError):
                self._drop(client)
            raise _ClientError(f"not assigned: {exc}") from exc  # not about self._client
        return client

    def _take(self, msg: Any) -> None:
        err = msg.error()
        if err is None:
            offset, key, value = msg.offset(), msg.key() or b"", msg.value()
            if offset < self.state.position:
                return
            if key == self.held_back and self._confirmed_at is None:
                self._newest = (offset, value)
                self.state.advance(offset + 1)
            else:
                self._apply(offset, key, value, _headers(msg))
        elif _code(err) == ERR_PARTITION_EOF:
            self.state.advance(msg.offset())
        elif _code(err) == _NO_GROUP:
            pass
        elif _code(err) in CONSUMER_TOLERATED:  # the client recovers
            self._note(_error_text(err))
        elif _code(err) in AUTHORIZATION_CODES:
            raise _ClientError(self._denied("Read", err))
        else:
            raise _ClientError(_error_text(err))

    def _apply(self, offset: int, key: bytes, value: bytes | None, headers: Headers = ()) -> None:
        try:
            self.state.apply(offset, key, value, headers)
        except ConfigRecordError as exc:
            raise _StopForGood(f"the record at offset {offset} cannot be used: {exc}") from exc

    # -- what the brokers say -----------------------------------------------------------------

    def _judge(self, view: View, asked_at: int) -> None:
        end = view.ends.get((self.topic, 0))
        proven = end is not None and (self.topic, 0) in view.proven
        if view.conclusive and self._is_other_topic(
            view.topic_id, end if proven else None, asked_at
        ):
            return
        if end is None:
            return
        if end > self.state.position:
            address = view.where[self.topic, 0]
            with self._changed:
                _, _, pos, since = self._late or (0, "", self.state.position, self._monotonic())
                self._late = (end, address, pos, since)
        # a leader whose end was passed before the question is one that does not know the newest
        if proven and end >= asked_at:
            self._pending.append((end, view.started))

    def _is_other_topic(self, topic_id: str | None, end: int | None, asked_at: int) -> bool:
        """Whether the answer speaks of another topic of the same name. The end counts only when
        no broker has ever given an id: it may come from a leader that is cut off."""
        why = None
        if topic_id is not None:
            if self._topic_id is None:
                self._topic_id = topic_id
            if topic_id != self._topic_id:
                why = "it has another id than before"
        elif self._topic_id is not None or end is None:
            return False
        elif end < asked_at:
            why = f"it ends at {end}, but {asked_at} was read before"
        if why is None:
            self._other_topic = 0
            return False
        self._other_topic += 1
        if self._other_topic >= ANSWERS_TO_STOP:
            raise _StopForGood(
                f"it was deleted and created again ({why}). It does not hold the changes that this "
                "instance knows. Stop every instance before you start one with the new topic"
            )
        self._ask_now.set()
        return True

    def _confirm(self) -> None:
        position = self.state.position
        reached = [started for end, started in self._pending if end <= position]
        if not reached:
            return
        still = [(end, started) for end, started in self._pending if end > position]
        self._pending = deque(still, maxlen=self._pending.maxlen)
        if self._confirmed_at is None and self._newest is not None and self.held_back is not None:
            offset, value = self._newest
            self._apply(offset, self.held_back, value)
        with self._changed:
            self._confirmed_at = max(*reached, self._confirmed_at or reached[0])
            self._last_error = None

    def _catch_up(self) -> None:
        """Replace a client that does not get what another broker has."""
        if self._late is None:
            return
        end, address, before, since = self._late
        position, now = self.state.position, self._monotonic()
        if position >= end or position > before:  # it is there, or reading
            with self._changed:
                self._late = None if position >= end else (end, address, position, now)
            return
        if now - since < self._replace_after_s or now < self._next_replace:
            return
        part, client = self._tp(self.topic, 0), self._client
        if now - since < OPEN_TRANSACTION_S and self._calls.run(
            lambda _: _knows_end(client, part, end), self._timeout_s
        ):
            return
        self._next_replace = now + REPLACE_EVERY_S
        logger.error(
            "%s changes are late: read up to %d, but broker %s has %d. The broker that this "
            "instance reads from may be cut off from the others; connecting again",
            *(self.kind, position, address, end),
        )
        # not to every broker: the client could choose the one that is cut off again
        self._client = self._assigned(address)
        self._drop(client)


class ConfigFollower(TopicFollower[ConfigState]):
    """Follows the config topic; reads old versions from it too."""

    held_back = _META

    def read_version(
        self, rule_id: str, version: int, timeout_s: float | None = None
    ) -> dict[str, Any]:
        """The fields of the :class:`VersionRecord`, read from the topic.

        :class:`VersionNotFound` if the state has no such version, :class:`ConfigUnavailableError`
        if the topic does not give it within ``timeout_s`` (default: that of the reader)."""
        limit = self._timeout_s if timeout_s is None else timeout_s
        until = time.monotonic() + limit
        what = f"version {version} of rule {rule_id!r}"
        if not self._version_lock.acquire(timeout=limit):
            raise ConfigUnavailableError(f"{what} could not be read: others are waiting too")
        try:
            why = "no answer in time"
            while True:
                offset = self.state.version_offsets(rule_id).get(version)
                if offset is None:
                    raise VersionNotFound(f"{rule_id} v{version}")
                left = until - time.monotonic()
                if self._closed or left <= 0:
                    raise ConfigUnavailableError(f"{what} could not be read: {why}")
                try:
                    found = self._record_at(offset, ("version", rule_id, version), left)
                except Exception as exc:
                    logger.debug("%s could not be read", what, exc_info=True)
                    if not isinstance(exc, ClientHungError):
                        self._drop(self._version_client)
                    self._version_client, why, found = None, str(exc), None
                if found is not None:
                    return {f.name: getattr(found, f.name) for f in dataclasses.fields(found)}
                time.sleep(min(0.1, self._retry_s))  # or it was written again, further on
        finally:
            self._version_lock.release()

    def _record_at(self, offset: int, key: Key, timeout_s: float) -> VersionRecord | None:
        if self._version_client is None:
            self._version_client = self._connect(**_ONE_RECORD)
        client, part = self._version_client, self._tp(self.topic, 0, offset)
        msg = self._calls.run(lambda timeout: _read_one(client, part, timeout), timeout_s)
        if msg is None or msg.offset() != offset:
            return None
        found, value = decode(msg.key() or b"", msg.value())
        return value if found == key else None


def _headers(msg: Any) -> Headers:
    """The headers of a record; none if they cannot be read."""
    try:
        return tuple(msg.headers() or ())
    except Exception:
        logger.debug("the headers of a record cannot be read", exc_info=True)
        return ()


def _read_batch(client: Any, timeout_s: float) -> list[Any]:
    """What is there now, or comes within ``timeout_s``. One bounded call for many records: a thread
    for each would make the load slow."""
    batch: list[Any] = []
    size = 0
    msg = client.poll(timeout_s)
    while msg is not None:
        batch.append(msg)
        if msg.error() is None:
            size += len(msg.value() or b"")
        if len(batch) >= BATCH_RECORDS or size >= BATCH_BYTES:
            break
        msg = client.poll(0)
    return batch


def _read_one(client: Any, part: Any, timeout_s: float) -> Any | None:
    """The first record from the offset of ``part`` on, or ``None``."""
    until = time.monotonic() + timeout_s
    client.assign([part])
    try:
        while (left := until - time.monotonic()) > 0:
            msg = client.poll(left)
            if msg is None:
                continue
            err = msg.error()
            if err is None:
                return msg
            if _code(err) == ERR_PARTITION_EOF:
                return None
            if _code(err) not in CONSUMER_TOLERATED and _code(err) != _NO_GROUP:
                raise _ClientError(_error_text(err))
        return None
    finally:
        client.unassign()


Describe = Callable[[str, float], str | None]
"""The id of a topic as one broker gives it, ``None`` if it gives none; ``LookupError`` if the
topic does not exist."""


def _topic_id_asker(bootstrap: str, config: Mapping[str, Any]) -> Describe:
    """One admin client for the life of the process: a new one for each question would connect,
    and with TLS shake hands, each time."""
    admin: Any = None
    lock = threading.Lock()

    def describe(topic: str, timeout_s: float) -> str | None:
        nonlocal admin
        from confluent_kafka import TopicCollection

        with lock:
            if admin is None:
                admin = admin_client(bootstrap, config)
            client = admin
        [answer] = client.describe_topics(
            TopicCollection([topic]), request_timeout=max(timeout_s, 0.1)
        ).values()
        try:
            found = answer.result(timeout_s + 1)
        except Exception as exc:
            if _exc_code(exc) == KAFKA_ERROR_CODES["UNKNOWN_TOPIC_OR_PART"]:
                raise LookupError(topic) from exc
            raise
        return None if found.topic_id is None else str(found.topic_id)

    return describe

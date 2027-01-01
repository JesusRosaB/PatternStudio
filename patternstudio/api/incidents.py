"""Incidents of the workers, counted by rule (P13).

A worker writes what it drops for a reason of its own to its dead-letter topic as an incident, such
as an overflow of a rule (R26) or the state of a key shed to stay within ``--max-state-bytes``
(``state_shed``, R30; :mod:`patternstudio.runtime.deadletter`). :class:`IncidentReader` reads that
topic from its start, like the alert log, and counts the incidents of the kinds it was given (by
default both) by rule: :meth:`IncidentReader.counts` answers ``GET /v2/rules/{id}`` (field
``overflow``); ``counts(rule_id, "state_shed")`` gives the sheds.

* **Refused events** in the same topic have no incident header and are passed over, as are
  incidents of other kinds and those that cannot be read (:attr:`IncidentReader.unreadable`).
* **Counted once.** An event that a worker reads again after a takeover or a reset overflows again
  and is written again, with the same rule, key and time: the reader counts such a repeat once. It
  remembers the newest ``max_seen`` incidents for that (repeats come soon after the first one).
  Two overflows of one key at one millisecond are counted once too.
* **No topic yet.** Until the topic exists (no worker has written to it) the counts are 0 and the
  reader asks again every ``retry_s``. New partitions are found every ``refresh_s``.
* **Errors** of the client are logged, at most once a minute per kind, and the reader connects
  again, at the offsets it had read.

The counts cover what retention keeps in the topic.
"""

from __future__ import annotations

import logging
import threading
import time
import uuid
from collections import OrderedDict
from collections.abc import Callable, Collection, Mapping
from typing import Any

from patternstudio.runtime.deadletter import INCIDENT_KINDS, read_incident
from patternstudio.runtime.kafka import (
    ERR_PARTITION_EOF,
    OFFSET_BEGINNING,
    ClientFactory,
    TopicPartitionFactory,
    _clients,
    _close_quietly,
    _code,
)
from patternstudio.runtime.kafka_logs import LogLimit, left_out

__all__ = ["IncidentReader"]

log = logging.getLogger("patternstudio.api")

THREAD_NAME = "patternstudio-incidents"
BATCH = 500
MAX_SEEN = 100_000
"""Incidents remembered to count a repeat once."""
MAX_RULES = 100_000
"""Rules (per kind) whose incidents are counted; further ones are left out."""
LIST_TIMEOUT_S = 5.0


class IncidentReader:
    """Counts the incidents of ``kinds`` in ``dead_letter_topic`` by rule (module doc). Start it
    with :meth:`start`; :meth:`counts` may be called from any thread. ``consumer_factory`` and
    ``topic_partition`` replace the Kafka client in tests."""

    def __init__(
        self,
        bootstrap: str,
        dead_letter_topic: str,
        *,
        kinds: Collection[str] = INCIDENT_KINDS,
        client_config: Mapping[str, Any] | None = None,
        consumer_factory: ClientFactory | None = None,
        topic_partition: TopicPartitionFactory | None = None,
        poll_s: float = 0.5,
        retry_s: float = 5.0,
        refresh_s: float = 30.0,
        max_seen: int = MAX_SEEN,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self.topic = dead_letter_topic
        self.kinds = frozenset(kinds)
        self._conf: dict[str, Any] = {
            **(client_config or {}),
            "bootstrap.servers": bootstrap,
            "group.id": f"patternstudio-api-incidents-{uuid.uuid4().hex}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "allow.auto.create.topics": False,
        }
        self._new_consumer, self._tp = _clients(consumer_factory, topic_partition, "Consumer")
        self._poll_s = poll_s
        self._retry_s = retry_s
        self._refresh_s = refresh_s
        self._max_seen = max_seen
        self._monotonic = monotonic
        self._lock = threading.Lock()
        self._counts: dict[tuple[str, str], tuple[int, int]] = {}  # (kind, rule) -> count, last
        self._seen: OrderedDict[tuple[str, str, str, int], None] = OrderedDict()
        self.unreadable = 0
        """Records with the incident header that could not be read."""
        self._logs = LogLimit()
        self._thread: threading.Thread | None = None
        self._stopping = threading.Event()

    # ------------------------------------------------------------------- reads
    def counts(self, rule_id: str, kind: str = "overflow") -> tuple[int, int | None]:
        """How many incidents of ``kind`` the rule had, and the ``ts_ms`` of the newest."""
        with self._lock:
            found = self._counts.get((kind, rule_id))
        return (0, None) if found is None else found

    def take(self, value: bytes | None, headers: Any) -> bool:
        """Count the record of the topic if it is a new incident of a kind of the reader."""
        record = read_incident(value, headers)
        if record is None:
            if headers and any(name == "patternstudio-incident" for name, _ in headers):
                with self._lock:
                    self.unreadable += 1
            return False
        kind = record["kind"]
        if kind not in self.kinds:
            return False
        rule_id, ts_ms = record["rule_id"], record["ts_ms"]
        mark = (kind, rule_id, record["key"], ts_ms)
        with self._lock:
            if mark in self._seen:
                return False
            self._seen[mark] = None
            if len(self._seen) > self._max_seen:
                self._seen.popitem(last=False)
            found = self._counts.get((kind, rule_id))
            if found is None:
                if len(self._counts) >= MAX_RULES:
                    return False
                found = (0, ts_ms)
            count, last = found
            self._counts[(kind, rule_id)] = (count + 1, max(last, ts_ms))
        return True

    # --------------------------------------------------------------- lifecycle
    def start(self) -> None:
        """Start the thread that reads the topic; no-op when it runs."""
        if self._thread is not None:
            return
        self._stopping.clear()
        self._thread = threading.Thread(target=self._run, name=THREAD_NAME, daemon=True)
        self._thread.start()

    def stop(self, timeout_s: float = 10.0) -> None:
        thread, self._thread = self._thread, None
        self._stopping.set()
        if thread is not None:
            thread.join(timeout_s)

    # ------------------------------------------------------------------ thread
    def _run(self) -> None:
        client: Any = None
        positions: dict[int, int] = {}  # next offset of each partition read so far
        assigned: set[int] = set()
        next_look = 0.0
        while not self._stopping.is_set():
            try:
                if client is None:
                    client = self._new_consumer(dict(self._conf))
                    assigned.clear()
                    next_look = 0.0
                if self._monotonic() >= next_look:
                    found = self._partitions(client)
                    if not found:  # no topic yet
                        next_look = self._monotonic() + self._retry_s
                    else:
                        next_look = self._monotonic() + self._refresh_s
                        if not found <= assigned:
                            assigned |= found
                            client.assign(
                                [
                                    self._tp(self.topic, p, positions.get(p, OFFSET_BEGINNING))
                                    for p in sorted(assigned)
                                ]
                            )
                if not assigned:
                    self._stopping.wait(min(self._retry_s, max(0.0, next_look - self._monotonic())))
                    continue
                for msg in client.consume(num_messages=BATCH, timeout=self._poll_s) or ():
                    err = msg.error()
                    if err is not None:
                        if _code(err) != ERR_PARTITION_EOF:
                            self._log("error", err)
                        continue
                    positions[msg.partition()] = msg.offset() + 1
                    self.take(msg.value(), msg.headers())
            except Exception as exc:  # noqa: BLE001 - connect again after a while
                self._log("the client failed", exc)
                if client is not None:
                    _close_quietly(client)
                client = None
                self._stopping.wait(self._retry_s)
        if client is not None:
            _close_quietly(client)

    def _partitions(self, client: Any) -> set[int]:
        """The partitions of the topic; none while it does not exist."""
        metadata = client.list_topics(self.topic, timeout=LIST_TIMEOUT_S)
        topic = metadata.topics.get(self.topic)
        if topic is None or topic.error is not None:
            return set()
        return set(topic.partitions)

    def _log(self, what: str, err: Any) -> None:
        more = self._logs.check((what, _code(err)))
        if more is not None:
            log.warning(
                "incidents of dead-letter topic %r: %s: %s%s",
                self.topic,
                what,
                type(err).__name__ if isinstance(err, Exception) else err,
                left_out(more),
            )

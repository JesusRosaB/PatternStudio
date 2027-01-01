"""``EmbeddedBackend``: one in-process ``Engine`` behind a lock (no Kafka).

For tests, embedding and single-node use. State (partitions, alerts, counters) lives in memory
and is lost on restart; the app re-publishes the stored rules at startup.

**Time.** An event's time is its ``timestamp`` field, else the clock. An event more than
``max_future_skew_ms`` ahead of the clock is rejected. The watermark is processing time: a daemon
thread calls :meth:`EmbeddedBackend.tick` every ``watermark_interval_ms``. So:

* *Event-time rules* drop as late every event older than the clock minus their
  ``allowed_lateness_ms``. ``ingest`` still reports such an event as accepted;
  ``info()["late_dropped"]`` counts the drops (once per rule). Applying an event-time rule logs
  a warning and counts in ``info()["semantics_mismatch"]``. Run those rules on a worker with an
  event-time watermark policy; a configurable event-time watermark here is a later item.
* *Processing-time rules* that keep state (sequences, windows, composites, cooldowns) use the
  clock, read for each event when it reaches the engine, and ignore ``timestamp``: old events sent
  now count as happening now, and the events of one batch as a burst (which the ``rate`` aggregate
  shows). Their alerts carry that time. A single-event rule reports the event's ``timestamp``. A
  worker does the same with its own clock (``docs/runtime.md``).
* *Window closes.* A tumbling or session window that alerts at its close (``emit: on_close``, the
  default of new rules) closes on a tick: the tick at or after its end fires it, as it fires an
  absence, and the alert has ``ts_ms`` = the end of the window and ``emitted_at_ms`` = the tick.

**Locking.** The engine runs under a fair lock that a batch gives up every ``INGEST_CHUNK``
events, so a rule change, a tick or another batch waits for one chunk at most, not for a whole
batch: a batch is not atomic with respect to them. A batch that exceeds ``ingest_budget_s``
(waiting included) has its remaining events rejected. ``info`` and ``alerts`` never take the
engine lock; ``info`` counters are updated after each chunk.

**Event ids** are ``api:<boot>:<seq>``: ``boot`` is random per backend instance and ``seq``
counts from 1, so a ``match_id`` is not repeated after a restart.

**Memory.** A stateful rule keeps one state per partition key until it matches, or its window,
``within_ms`` or cooldown is over. What has no such end (a sequence or ``all_of`` without
``within_ms``) stays for ever without ``state_ttl_ms`` (the default), so high-cardinality
``partition_by`` fields grow memory. With it, a tick drops partitions whose last event is older
than the clock minus the TTL. Idleness of event-time rules is measured on event timestamps: a
backfill of events older than the TTL loses its state at the next tick, so leave it unset for
backfills.

**Alert log** (``alert_log``, one server with ``--db``, R23). The alerts are written to it in
batches before anyone gets them: a thread writes, in one transaction, what the engine raised in
at most ``BATCH_WAIT_S`` (50 ms) or ``BATCH_MAX`` (500) alerts, and only then publishes it to the
buffer, which the stream, ``GET /v2/alerts`` and the webhooks read. A batch of events or a tick
that is over does not wait for more, so an alert comes a commit later than without the log, and
right after ``ingest`` returns it may not be in the buffer yet. An alert whose ``match_id`` is in
the log already is not published again. At the start the buffer is filled with the newest alerts
of the log, and ``seq`` goes on from the log. :meth:`EmbeddedBackend.stop` writes what is left;
:meth:`EmbeddedBackend.flush` does it at once.

**Residual risk.** Rules run user-supplied regexes inside the API process, and a running regex
cannot be interrupted. The static regex guard (:mod:`patternstudio.api.safety`) and the length
cap on every field a regex reads (:mod:`patternstudio.api.limits`) bound the time of one rule for
one event to about a second, but not the sum over rules: a running regex holds the engine lock (and
the GIL), so many slow rules can still block ingestion, rule changes and the whole API.
Operators who need isolation should use the Kafka backend, whose separate workers do the matching.
"""

from __future__ import annotations

import logging
import math
import secrets
import threading
import time
from collections import deque
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any

from patternstudio.api.alerts import MAX_BYTES, AlertBuffer
from patternstudio.api.backend import BackendError, IngestResult, Rejection
from patternstudio.api.fairlock import FairLock
from patternstudio.api.limits import MAX_STRING_LEN, regex_field_too_long, regex_fields_of
from patternstudio.engine.engine import Engine
from patternstudio.engine.match import Match
from patternstudio.engine.matcher import DEFAULT_MAX_RUN_EVENTS
from patternstudio.ir.models import Rule
from patternstudio.runtime.clock import Clock, SystemClock
from patternstudio.runtime.decode import (
    DEFAULT_MAX_FUTURE_SKEW_MS,
    DecodeError,
    check_future_skew,
    event_timestamp,
)
from patternstudio.runtime.serialize import match_to_dict

if TYPE_CHECKING:
    from patternstudio.api.sqlite_alert_log import SqliteAlertLog

log = logging.getLogger("patternstudio.api")

THREAD_NAME = "patternstudio-watermark"
STOP_TIMEOUT_S = 10.0
INGEST_CHUNK = 16
"""Events processed per hold of the engine lock."""
BATCH_MAX = 500
"""Alerts written to the alert log in one transaction, at most."""
BATCH_WAIT_S = 0.05
"""How long the first alert of a batch waits for others before the batch is written."""
RETRY_S = 1.0
WRITER_THREAD = "patternstudio-alert-log"


EVENT_TIME_WARNING = (
    "event-time rule: the embedded API uses a processing-time watermark and drops late events; "
    "dry-run does not show this. Use a worker with event-time watermarks"
)


class AlertWriter:
    """Writes alerts to the alert log in batches, then publishes them to the buffer (see the module
    doc). Thread-safe; :meth:`add` never waits for the database."""

    def __init__(self, alert_log: SqliteAlertLog, buffer: AlertBuffer) -> None:
        self._log = alert_log
        self._buffer = buffer
        self._cond = threading.Condition()
        self._pending: deque[dict[str, Any]] = deque()  # by ``_cond``
        self._arrived: deque[float] = deque()  # when each pending alert came, by ``_cond``
        self._due = False  # the producer is done for now: write without waiting
        self._stopping = False
        self._thread: threading.Thread | None = None
        self._writing = threading.Lock()  # one batch at a time: written and published in order
        self.repeats = 0
        """Alerts whose ``match_id`` was in the log already, not published."""
        self.write_failures = 0
        """Batches that the log refused; they are tried again."""
        for alert in alert_log.newest_alerts(buffer.size):
            seq = alert.pop("seq")
            buffer.publish(alert, seq=seq)

    def add(self, alert: dict[str, Any]) -> None:
        with self._cond:
            self._arrived.append(time.monotonic())
            self._pending.append(alert)
            if len(self._pending) in (1, BATCH_MAX):  # a batch begins, or is full
                self._cond.notify_all()

    def kick(self) -> None:
        """The caller has nothing more for now: write what is pending without waiting for more."""
        with self._cond:
            if self._pending:
                self._due = True
                self._cond.notify_all()

    @property
    def pending(self) -> int:
        with self._cond:
            return len(self._pending)

    def start(self) -> None:
        with self._cond:
            if self._thread is not None:
                return
            self._stopping = False
            self._thread = threading.Thread(target=self._run, name=WRITER_THREAD, daemon=True)
            self._thread.start()

    def stop(self) -> None:
        """Write what is pending and stop the thread; can be started again."""
        with self._cond:
            thread, self._thread = self._thread, None
            self._stopping = True
            self._cond.notify_all()
        if thread is not None:
            thread.join(STOP_TIMEOUT_S)
        self.flush()

    def flush(self) -> None:
        """Write and publish every pending alert now, in the caller's thread; a batch that the
        thread is writing is published first."""
        with self._writing:
            pass
        while self.pending:
            if not self._write_batch():
                lost = self.pending
                with self._cond:
                    self._pending.clear()
                    self._arrived.clear()
                log.error("%d alerts could not be written to the alert log and are lost", lost)
                return

    def _run(self) -> None:
        while True:
            with self._cond:
                self._cond.wait_for(lambda: self._pending or self._stopping)
                if self._stopping:
                    return  # ``stop`` writes the rest
                # the oldest pending alert waits BATCH_WAIT_S at most, also after a full batch
                while 0 < len(self._pending) < BATCH_MAX and not self._stopping and not self._due:
                    left = self._arrived[0] + BATCH_WAIT_S - time.monotonic()
                    if left <= 0:
                        break
                    self._cond.wait(left)
            if not self._write_batch():
                with self._cond:
                    self._cond.wait_for(lambda: self._stopping, RETRY_S)

    def _write_batch(self) -> bool:
        """Write the oldest pending alerts, at most ``BATCH_MAX``, then publish them; false if the
        log refused them (they stay pending)."""
        with self._writing:
            with self._cond:
                count = min(BATCH_MAX, len(self._pending))
                batch = [self._pending.popleft() for _ in range(count)]
                arrived = [self._arrived.popleft() for _ in range(count)]
                self._due = bool(self._pending) and self._due
            if not batch:
                return True
            try:
                seqs = self._log.append_many(batch)
            except Exception as exc:  # noqa: BLE001 - kept and tried again
                with self._cond:
                    self._pending.extendleft(reversed(batch))
                    self._arrived.extendleft(reversed(arrived))
                    self.write_failures += 1
                log.error("alerts could not be written to the alert log: %s", type(exc).__name__)
                return False
            for alert, seq in zip(batch, seqs, strict=True):
                if seq > self._buffer.latest_seq:
                    self._buffer.publish(alert, seq=seq)
                else:  # its ``match_id`` is in the log already
                    self.repeats += 1
            return True


class EmbeddedBackend:
    """Implements ``Backend``.

    ``max_regex_field_len`` caps ``str(value)`` of regex fields. ``boot`` (the event id prefix)
    and ``monotonic`` (the clock of the batch budget) are injectable for tests.
    """

    def __init__(
        self,
        *,
        clock: Clock | None = None,
        alert_buffer: int = 10_000,
        alert_buffer_bytes: int = MAX_BYTES,
        watermark_interval_ms: int = 1000,
        max_regex_field_len: int = MAX_STRING_LEN,
        ingest_budget_s: float = 5.0,
        state_ttl_ms: int | None = None,
        max_future_skew_ms: int | None = DEFAULT_MAX_FUTURE_SKEW_MS,
        max_run_events: int = DEFAULT_MAX_RUN_EVENTS,
        boot: str | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        alert_log: SqliteAlertLog | None = None,
    ) -> None:
        if watermark_interval_ms < 1:
            raise ValueError("watermark_interval_ms must be >= 1")
        if max_regex_field_len < 1:
            raise ValueError("max_regex_field_len must be >= 1")
        if not math.isfinite(ingest_budget_s) or ingest_budget_s <= 0:
            raise ValueError("ingest_budget_s must be a finite number > 0")
        if state_ttl_ms is not None and state_ttl_ms < 1:
            raise ValueError("state_ttl_ms must be >= 1 when set")
        if max_future_skew_ms is not None and max_future_skew_ms < 0:
            raise ValueError("max_future_skew_ms must be >= 0 when set")
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._interval_s = watermark_interval_ms / 1000
        self._max_regex_field_len = max_regex_field_len
        self._budget_s = ingest_budget_s
        self._max_future_skew_ms = max_future_skew_ms
        self._monotonic = monotonic
        self.boot = boot if boot is not None else secrets.token_hex(4)
        self._alerts = AlertBuffer(alert_buffer, max_bytes=alert_buffer_bytes)
        self._writer = None if alert_log is None else AlertWriter(alert_log, self._alerts)
        # guards the engine and ``_event_seq``; held while publishing, so alert order is engine
        # order. The two locks below are only ever held for a few operations, and may be taken
        # while holding this one, never the reverse.
        self._lock = FairLock()
        self._engine = Engine(state_ttl_ms=state_ttl_ms, max_run_events=max_run_events)
        self._event_seq = 0
        self._applied: dict[str, str] = {}  # the rules the engine runs, as JSON; by ``_lock``
        self._rules_lock = threading.Lock()
        self._rule_regex_fields: dict[str, frozenset[str]] = {}  # one entry per loaded rule
        self._regex_fields: frozenset[str] = frozenset()  # their union
        self._counters_lock = threading.Lock()
        self._counters = dict.fromkeys(
            (
                "accepted",
                "rejected",
                "alerts",
                "ingest_errors",
                "watermark_errors",
                "semantics_mismatch",
            ),
            0,
        )
        self._engine_stats = dict(self._engine.stats)  # copy taken after each engine step
        self._runs_capped: dict[str, int] = {}  # likewise, by rule id
        self._lifecycle = threading.Lock()
        self._ticker: tuple[threading.Thread, threading.Event] | None = None

    # -------------------------------------------------------------- lifecycle
    def start(self) -> None:
        """Start the watermark thread (and the writer of the alert log); no-op when running."""
        with self._lifecycle:
            if self._writer is not None:
                self._writer.start()
            if self._ticker is not None:
                return
            stopping = threading.Event()
            thread = threading.Thread(
                target=self._run, args=(stopping,), name=THREAD_NAME, daemon=True
            )
            self._ticker = (thread, stopping)
            thread.start()

    def stop(self) -> None:
        """Stop and join the watermark thread, then write the alerts that wait for the alert log;
        no-op when stopped. Can be started again."""
        with self._lifecycle:
            if self._ticker is not None:
                thread, stopping = self._ticker
                self._ticker = None
                stopping.set()
                thread.join(STOP_TIMEOUT_S)
                if thread.is_alive():  # a tick waits for the engine lock; it ends right after
                    log.error("the watermark thread did not stop in %s s", STOP_TIMEOUT_S)
            if self._writer is not None:
                self._writer.stop()

    def flush(self) -> None:
        """Write the alerts that wait for the alert log, and publish them, now."""
        if self._writer is not None:
            self._writer.flush()

    def _run(self, stopping: threading.Event) -> None:
        while not stopping.wait(self._interval_s):
            try:
                self.tick()
            except Exception as exc:  # noqa: BLE001 - the thread must outlive one bad tick
                self._count("watermark_errors")
                log.error("watermark tick failed: %s", type(exc).__name__)

    def tick(self) -> None:
        """Advance the watermark to the clock's now; publishes the matches that fire."""
        with self._lock:
            try:
                self._publish(self._engine.on_watermark(self._clock.now_ms()))
            finally:
                self._copy_engine_stats()
        if self._writer is not None:
            self._writer.kick()

    def _publish(self, matches: list[Match]) -> None:
        for match in matches:
            alert = match_to_dict(match, self._clock.now_ms())
            if self._writer is None:
                self._alerts.publish(alert)
            else:  # the log first, then the buffer (the writer's thread)
                self._writer.add(alert)
            self._count("alerts")

    def _count(self, name: str, n: int = 1) -> None:
        with self._counters_lock:
            self._counters[name] += n

    def _copy_engine_stats(self) -> None:
        """Make the engine's counters readable without its lock (which the caller holds)."""
        with self._counters_lock:
            self._engine_stats = dict(self._engine.stats)
            self._runs_capped = self._engine.runs_capped_by_rule

    # ------------------------------------------------------------------ rules
    def check_rule(self, rule: Rule) -> None:
        """One engine sees every event, so any ``partition_by`` works."""

    def rule_warnings(self, rule: Rule) -> list[str]:
        return [EVENT_TIME_WARNING] if rule.time_semantics == "event" else []

    def apply_rule(self, rule: Rule) -> None:
        """Run ``rule``. An equal rule that already runs keeps its open windows, sequences and
        cooldowns, as in a worker; any change starts it again."""
        if not rule.enabled:
            self.remove_rule(rule.id)
            return
        text = rule.model_dump_json()  # not ``==``: 1, 1.0 and true are equal in Python
        with self._lock:
            if self._applied.get(rule.id) == text:
                return
            try:
                fields = regex_fields_of(rule)
                self._engine.add_rule(rule)
            except Exception as exc:  # noqa: BLE001
                raise BackendError(f"rule not applied ({type(exc).__name__})") from None
            self._applied[rule.id] = text
            self._set_regex_fields(rule.id, fields)
        if rule.time_semantics == "event":
            self._count("semantics_mismatch")
            log.warning(
                "rule %s uses event time, but the embedded backend advances a processing-time "
                "watermark: late events are dropped",
                rule.id,
            )

    def remove_rule(self, rule_id: str) -> None:
        with self._lock:
            try:
                self._engine.remove_rule(rule_id)
            except Exception as exc:  # noqa: BLE001
                raise BackendError(f"rule not removed ({type(exc).__name__})") from None
            self._applied.pop(rule_id, None)
            self._set_regex_fields(rule_id, None)

    def _set_regex_fields(self, rule_id: str, fields: frozenset[str] | None) -> None:
        """Record the regex fields of a loaded rule (``None``: no longer loaded)."""
        with self._rules_lock:
            if fields is None:
                self._rule_regex_fields.pop(rule_id, None)
            else:
                self._rule_regex_fields[rule_id] = fields
            self._regex_fields = frozenset().union(*self._rule_regex_fields.values())

    # ----------------------------------------------------------------- events
    def ingest(self, stream: str, events: Sequence[dict[str, Any]]) -> IngestResult:
        """Offer the events in order, ``INGEST_CHUNK`` per hold of the engine lock."""
        rejected: list[Rejection] = []
        deadline = self._monotonic() + self._budget_s
        done = 0  # events offered so far
        while done < len(events) and self._monotonic() <= deadline:
            with self._lock:
                done = self._ingest_chunk(stream, events, done, deadline, rejected)
        rejected += [
            {"index": index, "reason": "ingest time budget exceeded"}
            for index in range(done, len(events))
        ]
        self._count("rejected", len(events) - done)
        if self._writer is not None:
            self._writer.kick()
        return IngestResult(len(events) - len(rejected), rejected, list(range(done, len(events))))

    def _ingest_chunk(
        self,
        stream: str,
        events: Sequence[dict[str, Any]],
        first: int,
        deadline: float,
        rejected: list[Rejection],
    ) -> int:
        """Offer up to ``INGEST_CHUNK`` events from ``first`` on; the index of the next one."""
        failed_before = len(rejected)
        index = first
        while index < min(first + INGEST_CHUNK, len(events)) and self._monotonic() <= deadline:
            reason = self._offer(stream, events[index])
            if reason is not None:
                rejected.append({"index": index, "reason": reason})
            index += 1
        failed = len(rejected) - failed_before
        self._count("accepted", index - first - failed)
        self._count("rejected", failed)
        self._copy_engine_stats()
        return index

    def _offer(self, stream: str, event: dict[str, Any]) -> str | None:
        """Run one event through the engine; the rejection reason, or ``None``."""
        # checked again under the engine lock, which every rule change holds: a regex rule may
        # have been applied since the caller validated the event against ``info()["regex_fields"]``
        if regex_field_too_long(event, self._regex_fields, self._max_regex_field_len):
            return "regex field value too long"
        now_ms = self._clock.now_ms()  # per event: the time of processing-time rules
        try:
            ts_ms = event_timestamp(event, now_ms)
            check_future_skew(ts_ms, now_ms, self._max_future_skew_ms)
        except DecodeError as exc:
            return exc.reason
        self._event_seq += 1
        event_id = f"api:{self.boot}:{self._event_seq}"
        try:
            self._publish(self._engine.on_event(event, ts_ms, stream, event_id, now_ms))
        except Exception as exc:  # noqa: BLE001 - one event must not fail the batch
            self._count("ingest_errors")
            log.error("event processing failed: %s", type(exc).__name__)
            return "event could not be processed"
        return None

    def note_rejected(self, count: int) -> None:
        """Count events the API rejected before calling :meth:`ingest`."""
        self._count("rejected", count)

    # ------------------------------------------------------------------ reads
    def alerts(self) -> AlertBuffer:
        return self._alerts

    def info(self) -> dict[str, Any]:
        with self._rules_lock:
            rules_loaded, regex_fields = len(self._rule_regex_fields), self._regex_fields
        with self._counters_lock:
            counters, engine_stats = dict(self._counters), dict(self._engine_stats)
            runs_capped = dict(self._runs_capped)
        writer = {}
        if self._writer is not None:
            writer = {
                "alert_log_pending": self._writer.pending,
                "alert_log_write_failures": self._writer.write_failures,
                "alert_repeats_dropped": self._writer.repeats,
            }
        return {
            "mode": "embedded",
            "rules_loaded": rules_loaded,
            "regex_fields": sorted(regex_fields),
            **counters,
            "late_dropped": engine_stats["late_dropped"],
            "runs_capped_by_rule": runs_capped,
            "alert_subscribers": self._alerts.subscriber_count,
            "alert_subscribers_dropped": self._alerts.subscribers_dropped,
            "engine": engine_stats,
            **writer,
        }

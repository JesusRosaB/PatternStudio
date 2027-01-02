"""``EmbeddedBackend``: one in-process ``Engine`` behind a lock (no Kafka).

For tests, embedding and single-node use. State (partitions, alerts, counters) lives in memory;
the app re-publishes the stored rules at startup. With ``--db`` the alert log and the engine
snapshot keep alerts and open state across a restart (below); without it all is lost.

**Time.** An event's time is its ``timestamp`` field, else the clock. An event more than
``max_future_skew_ms`` ahead of the clock is rejected. A daemon thread calls
:meth:`EmbeddedBackend.tick` every ``watermark_interval_ms``. By default the watermark is processing
time: each tick moves it to the clock. So:

* *Event-time rules* drop as late every event older than the clock minus their
  ``allowed_lateness_ms``. ``ingest`` still reports such an event as accepted;
  ``info()["late_dropped"]`` counts the drops (once per rule). Applying an event-time rule logs
  a warning and counts in ``info()["semantics_mismatch"]``. Run those rules in event time (below).
* *Processing-time rules* that keep state (sequences, windows, composites, cooldowns) use the
  clock, read for each event when it reaches the engine, and ignore ``timestamp``: old events sent
  now count as happening now, and the events of one batch as a burst (which the ``rate`` aggregate
  shows). Their alerts carry that time. A single-event rule reports the event's ``timestamp``. A
  worker does the same with its own clock (``docs/runtime.md``).
* *Window closes.* A tumbling or session window that alerts at its close (``emit: on_close``, the
  default of new rules) closes on a tick: the tick at or after its end fires it, as it fires an
  absence, and the alert has ``ts_ms`` = the end of the window and ``emitted_at_ms`` = the tick.

**Event time** (R27; ``event_time``, an
:class:`~patternstudio.runtime.watermark.EventTimeWatermark`: ``serve --event-time``). The
watermark is that of a worker with ``--event-time`` on one partition: after each event that reached
the engine, the policy is asked with the event's time (the greatest timestamp seen minus
``max_out_of_orderness_ms`` minus 1), and on each tick without one (only its ``idle_timeout_ms``
moves it then, by the clock). Every rule runs on the timestamps of the events,
those in processing time too, and no rule is warned about. So the same events in the same order,
at the same clock, give the same alerts as such a worker, whatever the batches. The watermark is
the engine's, and rides the engine snapshot with it: after a restart the policy starts empty, as in
a worker, and never moves the watermark back, so what was late stays late. A snapshot of processing
time holds the clock as watermark: event time goes on from there.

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
at most ``BATCH_WAIT_S`` (50 ms) or ``BATCH_MAX`` (5000) alerts, and only then publishes it to the
buffer, which the stream, ``GET /v2/alerts`` and the webhooks read. A batch of events or a tick
that is over does not wait for more, so an alert comes a commit later than without the log, and
right after ``ingest`` returns it may not be in the buffer yet. **Group commit:** the thread begins
a transaction at most every ``COMMIT_EVERY_S`` (100 ms) unless a batch is full, so in a steady
flow an alert waits up to that long for the next commit, and a busy log writes few large
transactions instead of one per ingest: on an SD card the pages that each commit writes again (the
index of ``match_id`` above all) bound the speed of the server. An alert whose ``match_id`` is in
the log already is not published again. At the start the buffer is filled with the newest alerts
of the log, and ``seq`` goes on from the log. :meth:`EmbeddedBackend.stop` writes what is left;
:meth:`EmbeddedBackend.flush` does it at once.

**Run bounds** (R26, P13). A run of a rule that goes over the ``max_run_events`` of a step
(clamped to ``max_run_events_cap``) is dropped and reported: it counts in
``info()["run_overflow_by_rule"]`` and, with the alert log, is written there as an incident of
kind ``overflow`` (``{"kind", "rule_id", "key", "ts_ms"}``, in a table of its own, through the
writer, after the alerts before it). :meth:`EmbeddedBackend.incident_counts` gives the count and
the last time of a rule: from the log, which keeps them across a restart, or else since the start.

**State limit** (R30). ``max_state_bytes`` bounds the estimated bytes of the engine state
(:class:`~patternstudio.engine.engine.StateBudget`; ``PATTERNSTUDIO_API_MAX_STATE_BYTES``, by
default 60 % of the memory limit of the container, none without one). Past it the keys updated
longest ago are shed, their open windows and sequences dropped: each one counts in
``info()["state_keys_shed_by_rule"]`` and, with the alert log, is written there as an incident of
kind ``state_shed`` (at most 1 000 a minute, the rest count in
``info()["state_shed_records_omitted"]``); :meth:`EmbeddedBackend.incident_counts` gives them as for
overflows. ``info()["state_shedding"]`` is true for a minute after the last shed. A shed key is gone
from the next engine snapshot: a later event of it starts afresh. A shed key can also alert
**again**: its cooldown goes with its state, so it alerts again within the cooldown; a window of
"fewer than" (``<``, ``<=``) can alert on the fresh state of its next event; and an ``all_of``
forgets the matches it remembered. Nothing is kept of a shed key (no tombstone).

**Engine snapshot** (``snapshots``, one server with ``--db``, R23). Every ``snapshot_interval_s``
(5 s) the watermark thread writes the engine state (open windows, sequences, cooldowns, the
watermark) to the ``engine_snapshot`` row, compressed, in one transaction; only when the state
changed since the last one (an event reached the engine, or a tick fired or dropped something), so
an idle server does not write (L11). The alerts that the state already raised are written to the
alert log first: the restored engine would not raise them again. :meth:`EmbeddedBackend.stop`
writes one after the alerts. The first :meth:`EmbeddedBackend.start`, which the app calls after the
stored rules were applied, restores it: a rule keeps its state only if it is the same rule as in the
snapshot (its version there is a digest of its JSON), else it starts empty, as in a worker. When a
rule lost its state that way, and after each rule change from then on, a snapshot is written at
once: a rule changed A, B, A and a crash must not get the state of the first A back. Alerts that
:meth:`EmbeddedBackend.flush` could not write are lost, and no snapshot is written after them: it
would hold a state that does not raise them again. So a
graceful restart loses nothing, and a crash loses at most the last ``snapshot_interval_s`` of open
state plus the time of one save. A window close or an absence that fell due while the server was
down fires at the first tick; if the server dies before the next snapshot, the restored engine
raises it again with the same ``match_id``, and the alert log does not give it out twice. A
snapshot that cannot be read is logged, by the kind of its fault only, and the engine starts empty.

**Resent events** (R25). An event that comes with an id (the ``Idempotency-Key`` of its request
and its index there) is passed to an :class:`~patternstudio.runtime.event_dedup.EventDedup` under
the engine lock, right before the engine: one whose id was seen within ``event_dedup_window_ms``
(10 min, by the clock) is reported as accepted and does not reach the engine
(``info()["event_repeats_dropped"]``). An event that is refused or that the budget leaves out is not
seen, so a resend of a batch stored in part gives the engine the rest. The seen state is in the
engine snapshot (the field ``event_dedup`` next to the state of the engine; a snapshot without it,
as one of 2.1, restores an empty one), so a restart does not count a resent batch twice; keys shed
because of ``event_dedup_max_keys`` count in ``info()["event_dedup_keys_shed"]``, and the first one
is logged as a warning.

**Residual risk.** Rules run inside the API process, and a running rule cannot be interrupted.
Regexes run on RE2 (design R29) and every text is capped (:mod:`patternstudio.api.limits`), which
bounds one search, but not the sum over rules: a running rule holds the engine lock (and the GIL),
so many large rules can still slow ingestion, rule changes and the whole API. Operators who need
isolation should use the Kafka backend, whose separate workers do the matching.
"""

from __future__ import annotations

import copy
import hashlib
import json
import logging
import math
import secrets
import threading
import time
import zlib
from collections import deque
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any

from patternstudio.api.alerts import MAX_BYTES, AlertBuffer
from patternstudio.api.backend import BackendError, IngestResult, Rejection
from patternstudio.api.fairlock import FairLock
from patternstudio.api.store import EngineSnapshot
from patternstudio.engine.engine import Engine, Overflow, StateBudget
from patternstudio.engine.match import Match
from patternstudio.engine.matcher import DEFAULT_MAX_RUN_EVENTS_CAP
from patternstudio.ir.models import Rule
from patternstudio.runtime.clock import Clock, SystemClock
from patternstudio.runtime.deadletter import incident_record
from patternstudio.runtime.decode import (
    DEFAULT_MAX_FUTURE_SKEW_MS,
    DecodeError,
    check_future_skew,
    event_timestamp,
)
from patternstudio.runtime.event_dedup import (
    DEFAULT_WINDOW_MS,
    MAX_KEYS,
    EventDedup,
    EventId,
)
from patternstudio.runtime.serialize import match_to_dict
from patternstudio.runtime.watermark import EventTimeWatermark

if TYPE_CHECKING:
    from patternstudio.api.sqlite_alert_log import SqliteAlertLog
    from patternstudio.api.store import SqliteEngineSnapshot

log = logging.getLogger("patternstudio.api")

THREAD_NAME = "patternstudio-watermark"
STOP_TIMEOUT_S = 10.0
INGEST_CHUNK = 16
"""Events processed per hold of the engine lock."""
BATCH_MAX = 5000
"""Alerts written to the alert log in one transaction, at most. A commit costs by the pages it
writes, and the index of ``match_id`` is written again in each one: few large transactions write
far less than many small ones (on an SD card, that bounds the speed of one server)."""
BATCH_WAIT_S = 0.05
"""How long the first alert of a batch waits for others before the batch is written."""
COMMIT_EVERY_S = 0.1
"""Group commit: the writer's thread begins a transaction at most this often, unless a batch is
full. An alert after a quiet time is written at once; in a steady flow alerts wait for the next
commit, at most this long. ``flush``, ``settle`` and ``stop`` do not wait for it."""
RETRY_S = 1.0
WRITER_THREAD = "patternstudio-alert-log"
SNAPSHOT_COMPRESSION = 1
"""zlib level of the snapshot: fast, and most of the bytes of a JSON state go."""
MAX_OVERFLOW_RULES = 1024
"""Rules whose overflows are counted in memory; the one that overflowed longest ago goes first."""
EVENT_DEDUP_FIELD = "event_dedup"
"""The field of the snapshot that holds the seen state of resent events, next to the engine's."""


EVENT_TIME_WARNING = (
    "event-time rule: this server runs in processing time and drops late events; dry-run does not "
    "show this. Start it, or the workers, with --event-time"
)


class AlertWriter:
    """Writes alerts to the alert log in batches, then publishes them to the buffer (see the module
    doc). Thread-safe; :meth:`add` never waits for the database."""

    def __init__(self, alert_log: SqliteAlertLog, buffer: AlertBuffer) -> None:
        self._log = alert_log
        self._buffer = buffer
        self._cond = threading.Condition()
        # alerts, and incidents as ``(record,)``; by ``_cond``
        self._pending: deque[dict[str, Any] | tuple[dict[str, Any]]] = deque()
        self._arrived: deque[float] = deque()  # when each pending alert came, by ``_cond``
        self._due = False  # the producer is done for now: write without waiting
        self._last_commit = -math.inf  # when the thread began its last transaction (monotonic)
        self._stopping = False
        self._thread: threading.Thread | None = None
        self._writing = threading.Lock()  # one batch at a time: written and published in order
        self.repeats = 0
        """Alerts whose ``match_id`` was in the log already, not published."""
        self.write_failures = 0
        """Batches that the log refused; they are tried again."""
        self.added = 0
        """Alerts given to :meth:`add` so far (by ``_cond``)."""
        self._settled = 0  # of those, the first ones that were all written; by ``_cond``
        self.lost = 0
        """Alerts that ``flush`` gave up. From them on no alert counts as settled, so no snapshot is
        written: it would hold a state that does not raise them again."""
        for alert in alert_log.newest_alerts(buffer.size):
            seq = alert.pop("seq")
            buffer.publish(alert, seq=seq)

    def add(self, alert: dict[str, Any]) -> None:
        self._add(alert)

    def add_incident(self, record: dict[str, Any]) -> None:
        """An incident for the log (module doc, Run bounds); never published."""
        self._add((record,))

    def _add(self, item: dict[str, Any] | tuple[dict[str, Any]]) -> None:
        with self._cond:
            self._arrived.append(time.monotonic())
            self._pending.append(item)
            self.added += 1
            if len(self._pending) in (1, BATCH_MAX):  # a batch begins, or is full
                self._cond.notify_all()

    def kick(self) -> None:
        """The caller has nothing more for now: write what is pending without waiting for more."""
        with self._cond:
            if self._pending:
                self._due = True
                self._cond.notify_all()

    def incident_counts(self, kind: str, rule_id: str) -> tuple[int, int | None]:
        """Those of the log (:meth:`SqliteAlertLog.incident_counts`)."""
        return self._log.incident_counts(kind, rule_id)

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
                with self._cond:
                    lost = len(self._pending)
                    self._pending.clear()
                    self._arrived.clear()
                    self.lost += lost
                log.error("%d alerts could not be written to the alert log and are lost", lost)
                return

    def settle(self, mark: int) -> bool:
        """Write the first ``mark`` alerts given to :meth:`add`, in the caller's thread if need be;
        false if the log refused them (they stay pending) or ``flush`` lost one of them."""
        while True:
            with self._cond:
                if self._settled >= mark:
                    return True
                empty = not self._pending
            if empty:
                with self._writing:  # a batch that the thread is writing
                    pass
                with self._cond:
                    if self._settled >= mark:
                        return True
                    if not self._pending:  # lost: they never will be
                        return False
            if not self._write_batch():
                return False

    def _run(self) -> None:
        while True:
            with self._cond:
                self._cond.wait_for(lambda: self._pending or self._stopping)
                if self._stopping:
                    return  # ``stop`` writes the rest
                # the oldest pending alert waits BATCH_WAIT_S at most (not when the producer is
                # done for now), and a transaction begins COMMIT_EVERY_S after the last one at the
                # earliest; a full batch waits for neither
                while 0 < len(self._pending) < BATCH_MAX and not self._stopping:
                    ready = self._last_commit + COMMIT_EVERY_S
                    if not self._due:
                        ready = max(ready, self._arrived[0] + BATCH_WAIT_S)
                    left = ready - time.monotonic()
                    if left <= 0:
                        break
                    self._cond.wait(left)
                if self._stopping:
                    return  # ``stop`` writes the rest
            self._last_commit = time.monotonic()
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
            alerts = [item for item in batch if isinstance(item, dict)]
            incidents = [item[0] for item in batch if isinstance(item, tuple)]
            sizes: list[int] = []  # encoded once, for the log and the buffer
            try:
                seqs = self._log.append_many(alerts, incidents, sizes=sizes)
            except Exception as exc:  # noqa: BLE001 - kept and tried again
                with self._cond:
                    self._pending.extendleft(reversed(batch))
                    self._arrived.extendleft(reversed(arrived))
                    self.write_failures += 1
                log.error("alerts could not be written to the alert log: %s", type(exc).__name__)
                return False
            with self._cond:
                if not self.lost:  # after a loss, the alerts before are not all written
                    self._settled += count
            for alert, seq, nbytes in zip(alerts, seqs, sizes, strict=True):
                if seq > self._buffer.latest_seq:
                    self._buffer.publish(alert, seq=seq, nbytes=nbytes)
                else:  # its ``match_id`` is in the log already
                    self.repeats += 1
            return True


class EmbeddedBackend:
    """Implements ``Backend``.

    ``boot`` (the event id prefix) and ``monotonic`` (the clock of the batch budget) are
    injectable for tests.
    ``event_dedup_window_ms`` and ``event_dedup_max_keys``: see "Resent events" in the module doc.
    ``event_time``: the watermark policy of event time (module doc, Event time), copied; ``None``
    (the default) is processing time. ``max_state_bytes``: module doc, State limit (``None``, the
    default here: no limit).
    """

    def __init__(
        self,
        *,
        clock: Clock | None = None,
        alert_buffer: int = 10_000,
        alert_buffer_bytes: int = MAX_BYTES,
        watermark_interval_ms: int = 1000,
        ingest_budget_s: float = 5.0,
        state_ttl_ms: int | None = None,
        max_future_skew_ms: int | None = DEFAULT_MAX_FUTURE_SKEW_MS,
        max_run_events_cap: int = DEFAULT_MAX_RUN_EVENTS_CAP,
        boot: str | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        alert_log: SqliteAlertLog | None = None,
        snapshots: SqliteEngineSnapshot | None = None,
        snapshot_interval_s: float = 5.0,
        event_dedup_window_ms: int = DEFAULT_WINDOW_MS,
        event_dedup_max_keys: int = MAX_KEYS,
        event_time: EventTimeWatermark | None = None,
        max_state_bytes: int | None = None,
    ) -> None:
        if watermark_interval_ms < 1:
            raise ValueError("watermark_interval_ms must be >= 1")
        if not math.isfinite(ingest_budget_s) or ingest_budget_s <= 0:
            raise ValueError("ingest_budget_s must be a finite number > 0")
        if state_ttl_ms is not None and state_ttl_ms < 1:
            raise ValueError("state_ttl_ms must be >= 1 when set")
        if max_future_skew_ms is not None and max_future_skew_ms < 0:
            raise ValueError("max_future_skew_ms must be >= 0 when set")
        if not math.isfinite(snapshot_interval_s) or snapshot_interval_s <= 0:
            raise ValueError("snapshot_interval_s must be a finite number > 0")
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._interval_s = watermark_interval_ms / 1000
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
        self._state_budget = StateBudget(max_state_bytes, monotonic=monotonic)  # by ``_lock``
        self._engine = Engine(
            state_ttl_ms=state_ttl_ms,
            max_run_events_cap=max_run_events_cap,
            # without a limit nothing is measured: it costs time at each event
            state_budget=None if max_state_bytes is None else self._state_budget,
        )
        self._event_seq = 0
        self._event_time = event_time
        self._policy = copy.deepcopy(event_time)  # by ``_lock``; its one partition is 0
        self._watermark_ms: int | None = None  # the last one given to the engine; by ``_lock``
        self._failed_wm: int | None = None  # one the engine did not take: given again; by ``_lock``
        self._event_dedup = EventDedup(event_dedup_window_ms, event_dedup_max_keys)  # by ``_lock``
        self._applied: dict[str, str] = {}  # the rules the engine runs, as JSON; by ``_lock``
        self._rules_lock = threading.Lock()
        self._loaded: set[str] = set()  # the ids of the rules the engine runs; by ``_rules_lock``
        self._counters_lock = threading.Lock()
        self._counters = dict.fromkeys(
            (
                "accepted",
                "rejected",
                "alerts",
                "ingest_errors",
                "watermark_errors",
                "semantics_mismatch",
                "engine_snapshots_written",
                "engine_snapshot_failures",
                "event_repeats_dropped",
            ),
            0,
        )
        self._engine_stats = dict(self._engine.stats)  # copy taken after each engine step
        self._runs_capped: dict[str, int] = {}  # likewise, by rule id
        self._overflows: dict[str, tuple[int, int]] = {}  # rule id -> count, last; by counters
        self._sheds: dict[str, tuple[int, int]] = {}  # likewise, the recorded state sheds
        self._shed_counts: dict[str, int] = {}  # every shed, by rule id; by counters
        self._shed_omitted = 0  # by counters
        self._shed_logged = False
        self._snapshots = snapshots
        self._snapshot_interval_s = snapshot_interval_s
        self._changed = False  # the engine state changed since the last snapshot; by ``_lock``
        self._restored = False  # the snapshot was read (at the first start)
        self._saving = threading.Lock()  # one snapshot at a time
        self._told_blocked = False  # that lost alerts block the snapshots (logged once)
        self._lifecycle = threading.Lock()
        self._ticker: tuple[threading.Thread, threading.Event] | None = None

    # -------------------------------------------------------------- lifecycle
    def start(self) -> None:
        """Start the watermark thread (and the writer of the alert log); no-op when running. The
        first start restores the snapshot, for the rules that were applied by then."""
        with self._lifecycle:
            if not self._restored:
                self._restored = True
                if self._restore():  # the snapshot holds state that is gone now
                    self.save_snapshot()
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
        """Stop and join the watermark thread, write the alerts that wait for the alert log and then
        the snapshot (if the state changed); no-op when stopped. Can be started again."""
        with self._lifecycle:
            if self._ticker is not None:
                thread, stopping = self._ticker
                self._ticker = None
                stopping.set()
                thread.join(STOP_TIMEOUT_S)
                if thread.is_alive():  # a tick waits for the engine lock; it ends right after
                    log.error("the watermark thread did not stop in %s s", STOP_TIMEOUT_S)
            self.save_snapshot()
            if self._writer is not None:
                self._writer.stop()

    def flush(self) -> None:
        """Write the alerts that wait for the alert log, and publish them, now."""
        if self._writer is not None:
            self._writer.flush()

    def _run(self, stopping: threading.Event) -> None:
        """Tick every ``watermark_interval_ms`` and, with a snapshot store, save every
        ``snapshot_interval_s`` (counted from the start of the last save, so the state that a
        crash loses is at most that old, plus the time of one save)."""
        now = time.monotonic()
        next_tick, next_save = now + self._interval_s, now + self._snapshot_interval_s
        saving = self._snapshots is not None
        while not stopping.wait(max(0.0, min(next_tick, next_save if saving else next_tick) - now)):
            now = time.monotonic()
            if now >= next_tick:
                next_tick = now + self._interval_s
                try:
                    self.tick()
                except Exception as exc:  # noqa: BLE001 - the thread must outlive one bad tick
                    self._count("watermark_errors")
                    log.error("watermark tick failed: %s", type(exc).__name__)
            if saving and now >= next_save:
                next_save = now + self._snapshot_interval_s
                self.save_snapshot()
            now = time.monotonic()

    @property
    def event_time(self) -> EventTimeWatermark | None:
        """The policy of event time that was given, or ``None``: processing time."""
        return self._event_time

    def tick(self) -> None:
        """Advance the watermark to the clock's now (in event time: as far as the idle timeout of
        the policy says); publishes the matches that fire."""
        with self._lock:
            try:
                due = self._engine.next_deadline()
                evicted = self._engine.stats["evicted_partitions"]
                wm: int | None
                if self._policy is None:
                    wm = self._clock.now_ms()
                    matches = self._engine.on_watermark(wm)
                else:
                    matches = self._advance(None, self._clock.now_ms())
                    wm = self._watermark_ms
                fired = due is not None and wm is not None and due <= wm
                if matches or fired or self._engine.stats["evicted_partitions"] != evicted:
                    self._changed = True
                self._publish(matches)
            finally:
                self._copy_engine_stats()
        if self._writer is not None:
            self._writer.kick()

    def _advance(self, event_ts: int | None, now_ms: int) -> list[Match]:
        """Event time: ask the policy, and give the engine a watermark newer than the last one.

        The state TTL is checked only when the watermark enters a new tenth of it, as in a worker
        that moves the watermark after each event (``PartitionRuntime.advance_watermark``)."""
        assert self._policy is not None
        wm = self._policy.advance(0, event_ts, now_ms)
        if wm is None:  # the policy gives each watermark once
            wm = self._failed_wm
        previous = self._watermark_ms
        if wm is None or (previous is not None and wm <= previous):
            return []
        ttl = self._engine.state_ttl_ms
        evict = True
        if ttl is not None and previous is not None:
            part = max(1, ttl // 10)
            evict = wm // part > previous // part
        try:
            matches = self._engine.on_watermark(wm, evict=evict)
        except Exception:
            self._failed_wm = wm  # given again with the next event or tick
            raise
        self._watermark_ms, self._failed_wm = wm, None
        return matches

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
        """Make the engine's counters readable without its lock (which the caller holds), and
        report the states shed for the memory limit."""
        budget = self._state_budget
        sheds = budget.take_shed()
        with self._counters_lock:
            self._engine_stats = dict(self._engine.stats)
            self._runs_capped = self._engine.runs_capped_by_rule
            self._shed_counts = dict(budget.shed_by_rule)
            self._shed_omitted = budget.records_omitted
            for shed in sheds:
                count, _ = self._sheds.pop(shed.rule_id, (0, 0))
                self._sheds[shed.rule_id] = (count + 1, shed.ts_ms)  # newest last
                if len(self._sheds) > MAX_OVERFLOW_RULES:
                    del self._sheds[next(iter(self._sheds))]
        if not sheds:
            return
        self._changed = True  # a snapshot must not bring them back
        if not self._shed_logged:
            self._shed_logged = True
            log.warning(
                "the engine state went over PATTERNSTUDIO_API_MAX_STATE_BYTES (%s): the keys "
                "updated longest ago are shed, their open windows and sequences lost (metric "
                "state_keys_shed; logged once)",
                budget.limit,
            )
        if self._writer is not None:
            for shed in sheds:
                self._writer.add_incident(incident_record("state_shed", *shed))

    @property
    def state_budget(self) -> StateBudget:
        """The bound on the engine state (module doc, State limit); read it under no lock only
        in tests."""
        return self._state_budget

    # --------------------------------------------------------------- snapshot
    def save_snapshot(self) -> bool:
        """Write the engine snapshot if the state changed since the last one; whether it was
        written. The alerts that the state already raised are written to the alert log first: the
        restored engine would not raise them again. A write that fails leaves the snapshot before
        it, and the next one tries again. Never raises."""
        if self._snapshots is None:
            return False
        with self._saving:
            with self._lock:
                if not self._changed:
                    return False
                try:
                    state = self._engine.snapshot()
                    state[EVENT_DEDUP_FIELD] = self._event_dedup.snapshot()
                    data = json.dumps(state, separators=(",", ":"))
                except Exception as exc:  # noqa: BLE001 - the next one tries again
                    self._snapshot_failed(exc)
                    return False
                versions = {rule_id: _version(text) for rule_id, text in self._applied.items()}
                written_ms = self._clock.now_ms()
                raised = 0 if self._writer is None else self._writer.added
                self._changed = False
            try:
                if self._writer is not None and not self._writer.settle(raised):
                    if self._writer.lost:
                        raise _BlockedByLoss
                    raise OSError("the alert log refused the alerts before the snapshot")
                blob = zlib.compress(data.encode(), SNAPSHOT_COMPRESSION)
                self._snapshots.write(EngineSnapshot(versions, blob, written_ms))
            except _BlockedByLoss:
                with self._lock:
                    self._changed = True
                self._count("engine_snapshot_failures")
                if not self._told_blocked:  # once: it stays so until a restart
                    self._told_blocked = True
                    log.error(
                        "no engine snapshot is written any more: alerts were lost before the "
                        "alert log had them, and a snapshot after them would not raise them "
                        "again. Restart the server to write snapshots again"
                    )
                return False
            except Exception as exc:  # noqa: BLE001
                with self._lock:
                    self._changed = True
                self._snapshot_failed(exc)
                return False
        self._count("engine_snapshots_written")
        return True

    def _snapshot_failed(self, exc: Exception) -> None:
        self._count("engine_snapshot_failures")
        log.error("the engine snapshot was not written: %s", type(exc).__name__)

    def _restore(self) -> bool:
        """Bring back the state of the snapshot, for each applied rule of the same version (the
        same rule); the state of the others is dropped. An unreadable snapshot is logged, by the
        kind of its fault only, and the engine starts empty. Whether the snapshot holds the state
        of a rule that is now dropped: it must be written again before the rule can come back (a
        rule changed A, B, A and a crash would else get the state of the first A)."""
        if self._snapshots is None:
            return False
        try:
            found = self._snapshots.read()
            if found is None:
                return False
            snap = json.loads(zlib.decompress(found.data))
            if not isinstance(snap, dict) or not isinstance(snap.get("partitions"), dict):
                raise TypeError("not an engine snapshot")
            self._restore_event_dedup(snap.pop(EVENT_DEDUP_FIELD, None))
            with self._lock:
                kept = {
                    rule_id
                    for rule_id, text in self._applied.items()
                    if found.rule_versions.get(rule_id) == _version(text)
                }
                merged = {
                    **snap,
                    "rules": self._engine.snapshot()["rules"],  # the rules applied now
                    "partitions": {
                        rule_id: parts
                        for rule_id, parts in snap["partitions"].items()
                        if rule_id in kept
                    },
                }
                if isinstance(snap.get("closes"), list):
                    merged["closes"] = [
                        c for c in snap["closes"] if isinstance(c, list) and c and c[0] in kept
                    ]
                self._engine.restore(merged, now_ms=found.written_ms)
                self._watermark_ms = merged["watermark"]  # checked by ``restore``
                self._copy_engine_stats()
        except Exception as exc:  # noqa: BLE001 - fail safe: the engine starts empty
            log.error(
                "the engine snapshot could not be restored (%s): the engine starts without the "
                "open windows and sequences of the last run",
                type(exc).__name__,
            )
            return False  # it cannot bring back anything either
        dropped = sorted(set(found.rule_versions) - kept)
        log.info(
            "engine snapshot restored: the state of %d rules is back; %d rules changed or are gone "
            "and start empty",
            len(kept),
            len(dropped),
        )
        if dropped:
            with self._lock:
                self._changed = True
        return bool(dropped)

    def _restore_event_dedup(self, data: Any) -> None:
        """The seen state of resent events; an empty one when the snapshot has none (2.1) or it
        cannot be read, which is logged by the kind of its fault only. Rules do not matter here.

        The restored state replaces the one in memory. That is right because the restore runs at
        the first :meth:`start`, which the app calls before it serves any request: no event with an
        id has come yet. An embedder that ingests before ``start`` loses those ids here (and the
        engine state of those events, as before)."""
        if data is None:
            return
        if len(self._event_dedup):
            log.warning(
                "events with an Idempotency-Key came before the start: their ids are replaced by "
                "those of the snapshot"
            )
        current = self._event_dedup
        try:
            restored = EventDedup.restore(data, current.window_ms, current.max_keys)
        except Exception as exc:  # noqa: BLE001 - fail safe: a resend may count again
            log.error(
                "the seen state of resent events could not be restored (%s): a batch sent again "
                "now may count twice",
                type(exc).__name__,
            )
            return
        with self._lock:
            self._event_dedup = restored

    # ------------------------------------------------------------------ rules
    def check_rule(self, rule: Rule) -> None:
        """One engine sees every event, so any ``partition_by`` works."""

    def rule_warnings(self, rule: Rule) -> list[str]:
        if rule.time_semantics == "event" and self._event_time is None:
            return [EVENT_TIME_WARNING]
        return []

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
                self._engine.add_rule(rule)
            except Exception as exc:  # noqa: BLE001
                raise BackendError(f"rule not applied ({type(exc).__name__})") from None
            self._applied[rule.id] = text
            # the state of the rule went: a snapshot must not bring it back (before the first
            # start the snapshot is still to be restored, and a rule change there is no change)
            self._changed = self._changed or self._restored
            self._set_loaded(rule.id, True)
        self._save_after_rule_change()
        if rule.time_semantics == "event" and self._event_time is None:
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
            removed = self._applied.pop(rule_id, None) is not None
            if removed:
                self._changed = self._changed or self._restored
            self._set_loaded(rule_id, False)
        if removed:
            self._save_after_rule_change()

    def _save_after_rule_change(self) -> None:
        """At once, not at the next interval: a crash before it would restore the state that the
        rule had before it changed, if it is changed back (A, B, A)."""
        if self._restored:
            self.save_snapshot()

    def _set_loaded(self, rule_id: str, loaded: bool) -> None:
        """Record whether the engine runs a rule, for :meth:`info`."""
        with self._rules_lock:
            if loaded:
                self._loaded.add(rule_id)
            else:
                self._loaded.discard(rule_id)

    # ----------------------------------------------------------------- events
    def ingest(
        self,
        stream: str,
        events: Sequence[dict[str, Any]],
        event_ids: Sequence[EventId] | None = None,
    ) -> IngestResult:
        """Offer the events in order, ``INGEST_CHUNK`` per hold of the engine lock. An event whose
        id (``event_ids``) was seen within the window is accepted without reaching the engine."""
        if event_ids is not None and len(event_ids) != len(events):
            raise ValueError("event_ids must have one id per event")
        rejected: list[Rejection] = []
        deadline = self._monotonic() + self._budget_s
        done = 0  # events offered so far
        while done < len(events) and self._monotonic() <= deadline:
            with self._lock:
                done = self._ingest_chunk(stream, events, event_ids, done, deadline, rejected)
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
        event_ids: Sequence[EventId] | None,
        first: int,
        deadline: float,
        rejected: list[Rejection],
    ) -> int:
        """Offer up to ``INGEST_CHUNK`` events from ``first`` on; the index of the next one."""
        failed_before = len(rejected)
        index = first
        end = min(first + INGEST_CHUNK, len(events))
        offer, monotonic = self._offer, self._monotonic  # per event: looked up once
        while index < end and monotonic() <= deadline:
            reason = offer(stream, events[index], None if event_ids is None else event_ids[index])
            if reason is not None:
                rejected.append({"index": index, "reason": reason})
            index += 1
        failed = len(rejected) - failed_before
        self._count("accepted", index - first - failed)
        self._count("rejected", failed)
        self._copy_engine_stats()
        return index

    def _offer(self, stream: str, event: dict[str, Any], seen_id: EventId | None) -> str | None:
        """Run one event through the engine; the rejection reason, or ``None``. A repeat of an
        event seen before (by ``seen_id``) is not run, and is no rejection."""
        now_ms = self._clock.now_ms()  # per event: the time of processing-time rules
        try:
            ts_ms = event_timestamp(event, now_ms)
            check_future_skew(ts_ms, now_ms, self._max_future_skew_ms)
        except DecodeError as exc:
            return exc.reason
        self._changed = True
        # only now, after every check that can refuse it: a refused event must not count as seen,
        # or a resend of it would be dropped. Asked and noted under the engine lock, which the
        # caller holds, so two copies sent at once are not both run.
        if seen_id is not None and self._event_dedup.is_repeat(seen_id, now_ms):
            self._event_dedup.seen(seen_id, now_ms)  # the copy keeps its key in the window
            self._count("event_repeats_dropped")
            return None
        self._event_seq += 1
        event_id = f"api:{self.boot}:{self._event_seq}"
        try:
            if self._policy is None:
                matches = self._engine.on_event(event, ts_ms, stream, event_id, now_ms)
            else:  # every rule on the time of the event, as in a worker with --event-time
                matches = self._engine.on_event(event, ts_ms, stream, event_id)
        except Exception as exc:  # noqa: BLE001 - one event must not fail the batch
            self._count("ingest_errors")
            log.error("event processing failed: %s", type(exc).__name__)
            return "event could not be processed"  # not seen: a resend runs it again
        if seen_id is not None:
            self._event_dedup.seen(seen_id, now_ms)
        for overflow in self._engine.take_overflows():
            self._overflowed(overflow)
        reason = None
        try:
            self._publish(matches)
        except Exception as exc:  # noqa: BLE001 - one event must not fail the batch
            self._count("ingest_errors")
            log.error("event processing failed: %s", type(exc).__name__)
            reason = "event could not be processed"
        if self._policy is not None:
            try:  # after each event, also one whose alerts failed: the engine has taken it
                self._publish(self._advance(ts_ms, now_ms))
            except Exception as exc:  # noqa: BLE001 - the event itself was processed
                self._count("watermark_errors")
                log.error("watermark after an event failed: %s", type(exc).__name__)
        return reason

    def _overflowed(self, overflow: Overflow) -> None:
        """Report a run dropped at its bound (module doc, Run bounds)."""
        with self._counters_lock:
            count, _ = self._overflows.pop(overflow.rule_id, (0, 0))
            self._overflows[overflow.rule_id] = (count + 1, overflow.ts_ms)  # newest last
            if len(self._overflows) > MAX_OVERFLOW_RULES:
                del self._overflows[next(iter(self._overflows))]
        if self._writer is not None:
            self._writer.add_incident(incident_record("overflow", *overflow))

    def incident_counts(self, rule_id: str, kind: str = "overflow") -> tuple[int, int | None]:
        """How many incidents of ``kind`` the rule had, and the time of the last one (module doc,
        Run bounds). With the alert log those that it keeps, else those since the start."""
        writer = self._writer
        if writer is not None:
            return writer.incident_counts(kind, rule_id)
        counts = {"overflow": self._overflows, "state_shed": self._sheds}.get(kind)
        if counts is None:
            return 0, None
        with self._counters_lock:
            found = counts.get(rule_id)
        return (0, None) if found is None else found

    def note_rejected(self, count: int) -> None:
        """Count events the API rejected before calling :meth:`ingest`."""
        self._count("rejected", count)

    # ------------------------------------------------------------------ reads
    def alerts(self) -> AlertBuffer:
        return self._alerts

    def info(self) -> dict[str, Any]:
        with self._rules_lock:
            rules_loaded = len(self._loaded)
        with self._counters_lock:
            counters, engine_stats = dict(self._counters), dict(self._engine_stats)
            snapshot_counters = {
                name: counters.pop(name, 0)
                for name in ("engine_snapshots_written", "engine_snapshot_failures")
            }
            runs_capped = dict(self._runs_capped)
            overflows = {rule_id: count for rule_id, (count, _) in self._overflows.items()}
            shed = dict(self._shed_counts)
            shed_omitted = self._shed_omitted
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
            **counters,
            "late_dropped": engine_stats["late_dropped"],
            "runs_capped_by_rule": runs_capped,
            "run_overflow_by_rule": overflows,
            "state_keys_shed_by_rule": shed,
            "state_shed_records_omitted": shed_omitted,
            "state_shedding": self._state_budget.shedding(),  # two numbers: any thread
            "alert_subscribers": self._alerts.subscriber_count,
            "alert_subscribers_dropped": self._alerts.subscribers_dropped,
            "engine": engine_stats,
            "event_dedup_keys_shed": self._event_dedup.shed,
            **writer,
            **(snapshot_counters if self._snapshots is not None else {}),
        }


class _BlockedByLoss(Exception):
    """Alerts that the state raised were lost: no snapshot may be written after them."""


def _version(text: str) -> str:
    """The version of a rule in the snapshot: a digest of its JSON. A rule that is the same keeps
    its state, whatever its number in the store, as in a worker; any change drops it."""
    return hashlib.sha256(text.encode()).hexdigest()[:32]

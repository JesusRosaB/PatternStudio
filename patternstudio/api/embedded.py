"""``EmbeddedBackend``: one in-process ``Engine`` behind a lock (no Kafka).

For tests, embedding and single-node use. State (partitions, alerts, counters) lives in memory
and is lost on restart; the app re-publishes the stored rules at startup.

**Time.** An event's time is its ``timestamp`` field, else the clock. The watermark is
processing time: a daemon thread calls :meth:`EmbeddedBackend.tick` every
``watermark_interval_ms``. Event-time rules therefore drop as late every event older than the
clock minus their ``allowed_lateness_ms``.

**Event ids** are ``api:<seq>``, and ``seq`` starts again at 1 in every process, so a
``match_id`` is only unique within one run of the process.

**Memory.** The engine has no state TTL: a stateful rule keeps one state per partition key until
it matches, expires or is replaced, so high-cardinality ``partition_by`` fields grow memory.

**Residual risk.** Rules run user-supplied regexes inside the API process, and a running regex
cannot be interrupted. The static regex guard (:mod:`patternstudio.api.safety`) and the length
cap on every field a regex reads (:mod:`patternstudio.api.limits`) are mitigations, not a
guarantee: a long-running regex still holds the engine lock (and the GIL), so it can block
ingestion, rule changes and the whole API. Operators who need isolation should use the Kafka
backend, whose separate workers do the matching.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Sequence
from typing import Any

from patternstudio.api.alerts import AlertBuffer
from patternstudio.api.backend import BackendError, IngestResult, Rejection
from patternstudio.api.limits import MAX_STRING_LEN, regex_field_too_long, regex_fields_of
from patternstudio.engine.engine import Engine
from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule
from patternstudio.runtime.clock import Clock, SystemClock
from patternstudio.runtime.decode import DecodeError, event_timestamp
from patternstudio.runtime.serialize import match_to_dict

log = logging.getLogger("patternstudio.api")

THREAD_NAME = "patternstudio-watermark"
STOP_TIMEOUT_S = 10.0


class EmbeddedBackend:
    """Implements ``Backend``. ``max_regex_field_len`` caps ``str(value)`` of regex fields."""

    def __init__(
        self,
        *,
        clock: Clock | None = None,
        alert_buffer: int = 10_000,
        watermark_interval_ms: int = 1000,
        max_regex_field_len: int = MAX_STRING_LEN,
    ) -> None:
        if watermark_interval_ms < 1:
            raise ValueError("watermark_interval_ms must be >= 1")
        if max_regex_field_len < 1:
            raise ValueError("max_regex_field_len must be >= 1")
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._interval_s = watermark_interval_ms / 1000
        self._max_regex_field_len = max_regex_field_len
        self._alerts = AlertBuffer(alert_buffer)
        # guards everything below; held while publishing, so alert order is engine order
        self._lock = threading.RLock()
        self._engine = Engine()
        self._rule_regex_fields: dict[str, frozenset[str]] = {}  # one entry per loaded rule
        self._regex_fields: frozenset[str] = frozenset()  # their union
        self._event_seq = 0
        self._counters = dict.fromkeys(
            ("accepted", "rejected", "alerts", "ingest_errors", "watermark_errors"), 0
        )
        self._lifecycle = threading.Lock()
        self._ticker: tuple[threading.Thread, threading.Event] | None = None

    # -------------------------------------------------------------- lifecycle
    def start(self) -> None:
        """Start the watermark thread; no-op when running."""
        with self._lifecycle:
            if self._ticker is not None:
                return
            stopping = threading.Event()
            thread = threading.Thread(
                target=self._run, args=(stopping,), name=THREAD_NAME, daemon=True
            )
            self._ticker = (thread, stopping)
            thread.start()

    def stop(self) -> None:
        """Stop and join the watermark thread; no-op when stopped. Can be started again."""
        with self._lifecycle:
            if self._ticker is None:
                return
            thread, stopping = self._ticker
            self._ticker = None
            stopping.set()
            thread.join(STOP_TIMEOUT_S)
            if thread.is_alive():  # a tick waits for the engine lock; it ends right after
                log.error("the watermark thread did not stop in %s s", STOP_TIMEOUT_S)

    def _run(self, stopping: threading.Event) -> None:
        while not stopping.wait(self._interval_s):
            try:
                self.tick()
            except Exception as exc:  # noqa: BLE001 - the thread must outlive one bad tick
                with self._lock:
                    self._counters["watermark_errors"] += 1
                log.error("watermark tick failed: %s", type(exc).__name__)

    def tick(self) -> None:
        """Advance the watermark to the clock's now; publishes the matches that fire."""
        with self._lock:
            self._publish(self._engine.on_watermark(self._clock.now_ms()))

    def _publish(self, matches: list[Match]) -> None:
        for match in matches:
            self._alerts.publish(match_to_dict(match))
            self._counters["alerts"] += 1

    # ------------------------------------------------------------------ rules
    def apply_rule(self, rule: Rule) -> None:
        if not rule.enabled:
            self.remove_rule(rule.id)
            return
        with self._lock:
            try:
                fields = regex_fields_of(rule)
                self._engine.add_rule(rule)
            except Exception as exc:  # noqa: BLE001
                raise BackendError(f"rule not applied ({type(exc).__name__})") from None
            self._rule_regex_fields[rule.id] = fields
            self._refresh_regex_fields()

    def remove_rule(self, rule_id: str) -> None:
        with self._lock:
            try:
                self._engine.remove_rule(rule_id)
            except Exception as exc:  # noqa: BLE001
                raise BackendError(f"rule not removed ({type(exc).__name__})") from None
            self._rule_regex_fields.pop(rule_id, None)
            self._refresh_regex_fields()

    def _refresh_regex_fields(self) -> None:
        self._regex_fields = frozenset().union(*self._rule_regex_fields.values())

    # ----------------------------------------------------------------- events
    def ingest(self, stream: str, events: Sequence[dict[str, Any]]) -> IngestResult:
        """Offer the batch atomically with respect to rule changes and ticks."""
        accepted = 0
        rejected: list[Rejection] = []
        with self._lock:
            now_ms = self._clock.now_ms()
            for index, event in enumerate(events):
                reason = self._offer(stream, event, now_ms)
                if reason is None:
                    accepted += 1
                else:
                    rejected.append({"index": index, "reason": reason})
            self._counters["accepted"] += accepted
            self._counters["rejected"] += len(rejected)
        return IngestResult(accepted, rejected)

    def _offer(self, stream: str, event: dict[str, Any], now_ms: int) -> str | None:
        """Run one event through the engine; the rejection reason, or ``None``."""
        # checked again under the lock: a regex rule may have been applied since the caller
        # validated the event against ``info()["regex_fields"]``
        if regex_field_too_long(event, self._regex_fields, self._max_regex_field_len):
            return "regex field value too long"
        try:
            ts_ms = event_timestamp(event, now_ms)
        except DecodeError as exc:
            return exc.reason
        self._event_seq += 1
        try:
            self._publish(self._engine.on_event(event, ts_ms, stream, f"api:{self._event_seq}"))
        except Exception as exc:  # noqa: BLE001 - one event must not fail the batch
            self._counters["ingest_errors"] += 1
            log.error("event processing failed: %s", type(exc).__name__)
            return "event could not be processed"
        return None

    def note_rejected(self, count: int) -> None:
        """Count events the API rejected before calling :meth:`ingest`."""
        with self._lock:
            self._counters["rejected"] += count

    # ------------------------------------------------------------------ reads
    def alerts(self) -> AlertBuffer:
        return self._alerts

    def info(self) -> dict[str, Any]:
        with self._lock:
            return {
                "mode": "embedded",
                "rules_loaded": len(self._rule_regex_fields),
                "regex_fields": sorted(self._regex_fields),
                **self._counters,
                "alert_subscribers": self._alerts.subscriber_count,
                "alert_subscribers_dropped": self._alerts.subscribers_dropped,
                "engine": dict(self._engine.stats),
            }

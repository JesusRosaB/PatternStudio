"""Dead-letter contract and an in-memory dead-letter sink.

The worker hands a record to its dead-letter sink when it cannot be processed and is skipped:

* records whose value does not decode (:class:`~patternstudio.runtime.decode.DecodeError`:
  not UTF-8, not strict JSON, not an object, bad ``timestamp``, nesting too deep) or whose
  timestamp is too far in the future (``WorkerConfig.max_future_skew_ms``); the reason is
  the error's ``reason``;
* **poison** records: a record on which the **engine** raised (``WorkerConfig.strict``)
  ``WorkerConfig.quarantine_after_resets`` consecutive times at the same offset (see the
  worker module doc); the reason is ``"poison: <exception class>: <repr of the message>"``,
  at most 500 characters. Sink failures (``emit``/``flush``) never make a record poison: they
  block the partition with backoff until the sink recovers.

The record is consumed either way (the partition's ``next_offset`` moves past it). A ``put``
that raises is counted (``metrics["dead_letter_failures"]``) and the record is still consumed:
losing a dead letter is accepted rather than blocking the partition (a dead-letter destination
that is down would otherwise stop all processing). A sink may also have ``flush()`` and
``serve()``, see the worker module. :class:`~patternstudio.runtime.kafka.KafkaDeadLetter` writes to
a Kafka topic.

**Incidents** (P13). A sink may also have ``incident(record)``: the worker hands it what it drops
for a reason of its own rather than a bad record, such as a run over its bound (R26):
``{"kind": "overflow", "rule_id": str, "key": str, "ts_ms": int}`` (:func:`incident_record`), or the
state of a key dropped to stay within the memory limit (R30), ``{"kind": "state_shed", "rule_id",
"key", "ts_ms"}`` (``ts_ms``: the event or watermark that went over the limit). In the
topic such a record is JSON with the header :data:`INCIDENT_HEADER` naming its kind, which tells it
from a refused event (whose value could look the same); :func:`read_incident` reads it back.
"""

from __future__ import annotations

import json
from collections import deque
from collections.abc import Mapping, Sequence
from typing import Any, Protocol, runtime_checkable

from patternstudio.runtime.contracts import Record


@runtime_checkable
class DeadLetterSink(Protocol):
    """Destination of records the worker skips (undecodable or poison)."""

    def put(self, record: Record, reason: str) -> None: ...


DEFAULT_DEAD_LETTER_CAPACITY = 10_000

INCIDENT_HEADER = "patternstudio-incident"
"""Header of an incident in the dead-letter topic; its value is the kind."""

INCIDENT_KINDS = ("overflow", "state_shed")
"""The kinds of incidents that this release writes."""


def incident_record(kind: str, rule_id: str, key: str, ts_ms: int) -> dict[str, Any]:
    """An incident as the dead-letter sink gets it."""
    return {"kind": kind, "rule_id": rule_id, "key": key, "ts_ms": ts_ms}


def encode_incident(record: Mapping[str, Any]) -> tuple[bytes, list[tuple[str, bytes]]]:
    """The value and the headers of ``record`` in the dead-letter topic."""
    value = json.dumps(dict(record), separators=(",", ":")).encode()
    kind = str(record["kind"])
    return value, [(INCIDENT_HEADER, kind.encode()), ("reason", kind.encode())]


def read_incident(
    value: bytes | None, headers: Sequence[tuple[str, bytes | None]] | None
) -> dict[str, Any] | None:
    """The incident in a record of the dead-letter topic, or ``None`` when it is not one (no
    :data:`INCIDENT_HEADER`: a refused event) or cannot be read."""
    kind = next((v for k, v in headers or () if k == INCIDENT_HEADER), None)
    if kind is None or not value:
        return None
    try:
        record = json.loads(value)
    except (ValueError, UnicodeDecodeError, RecursionError):
        return None
    if not isinstance(record, dict) or record.get("kind") != kind.decode("utf-8", "replace"):
        return None
    rule_id, key, ts_ms = record.get("rule_id"), record.get("key"), record.get("ts_ms")
    if not isinstance(rule_id, str) or not isinstance(key, str):
        return None
    if type(ts_ms) is not int:
        return None
    return incident_record(record["kind"], rule_id, key, ts_ms)


class MemoryDeadLetter:
    """Keeps ``(record, reason)`` pairs in arrival order (implements ``DeadLetterSink``).

    Only the most recent ``capacity`` pairs are kept (default
    :data:`DEFAULT_DEAD_LETTER_CAPACITY`, 10 000, so a stream of bad records cannot exhaust
    memory); the older ones are dropped and counted in :attr:`dropped`. ``None`` keeps
    everything (unbounded: tests only).
    """

    def __init__(self, capacity: int | None = DEFAULT_DEAD_LETTER_CAPACITY) -> None:
        if capacity is not None and (type(capacity) is not int or capacity <= 0):
            raise ValueError(f"capacity must be None or a positive int, got {capacity!r}")
        self.capacity = capacity
        self.dropped = 0
        self._items: deque[tuple[Record, str]] = deque(maxlen=capacity)
        self._incidents: deque[dict[str, Any]] = deque(maxlen=capacity)

    def incident(self, record: Mapping[str, Any]) -> None:
        """Keep an incident (module doc); the same capacity applies, counted in ``dropped``."""
        if self.capacity is not None and len(self._incidents) == self.capacity:
            self.dropped += 1
        self._incidents.append(dict(record))

    @property
    def incidents(self) -> list[dict[str, Any]]:
        """Copy of the kept incidents, oldest first."""
        return list(self._incidents)

    def put(self, record: Record, reason: str) -> None:
        if self.capacity is not None and len(self._items) == self.capacity:
            self.dropped += 1
        self._items.append((record, reason))

    @property
    def records(self) -> list[tuple[Record, str]]:
        """Copy of the kept ``(record, reason)`` pairs, oldest first."""
        return list(self._items)

    def __len__(self) -> int:
        return len(self._items)

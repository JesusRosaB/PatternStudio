"""Dead-letter contract and an in-memory dead-letter sink.

The worker hands a record to its dead-letter sink when it cannot be processed and is skipped:

* records whose value does not decode (:class:`~patternstudio.runtime.decode.DecodeError`:
  not UTF-8, not strict JSON, not an object, bad ``timestamp``, nesting too deep) or whose
  timestamp is too far ahead of the clock (``WorkerConfig.max_future_skew_ms``); the reason is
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
"""

from __future__ import annotations

from collections import deque
from typing import Protocol, runtime_checkable

from patternstudio.runtime.contracts import Record


@runtime_checkable
class DeadLetterSink(Protocol):
    """Destination of records the worker skips (undecodable or poison)."""

    def put(self, record: Record, reason: str) -> None: ...


DEFAULT_DEAD_LETTER_CAPACITY = 10_000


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

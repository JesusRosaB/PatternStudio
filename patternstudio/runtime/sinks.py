"""Match sinks layered over the ``Sink`` contract, and the dead-letter contract."""

from __future__ import annotations

from collections import OrderedDict
from typing import Protocol, runtime_checkable

from patternstudio.engine.match import Match
from patternstudio.runtime.contracts import Record, Sink


@runtime_checkable
class DeadLetterSink(Protocol):
    """Destination of records the worker could not decode (completed in Task 6)."""

    def put(self, record: Record, reason: str) -> None: ...


class DedupSink:
    """Forwards each ``match_id`` to ``inner`` once while it is remembered (implements ``Sink``).

    Delivery is at-least-once, so a replay after a crash re-emits matches with the same
    ``match_id``; this sink suppresses them (counted in :attr:`suppressed`). Memory is bounded:
    it remembers the ``capacity`` most recently **seen** ids (a duplicate refreshes its id);
    an id evicted from the LRU is forwarded again if it reappears. Reading ``match_id`` forces
    the lazy id computation (a few microseconds per match).
    """

    def __init__(self, inner: Sink, capacity: int = 100_000) -> None:
        if type(capacity) is not int or capacity <= 0:
            raise ValueError(f"capacity must be a positive int, got {capacity!r}")
        self.inner = inner
        self.capacity = capacity
        self.suppressed = 0
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._unflushed: list[str] = []  # forwarded since the last successful flush

    def __len__(self) -> int:
        """Number of remembered ids."""
        return len(self._seen)

    def emit(self, match: Match) -> None:
        match_id = match.match_id
        seen = self._seen
        if match_id in seen:
            seen.move_to_end(match_id)
            self.suppressed += 1
            return
        self.inner.emit(match)
        seen[match_id] = None
        self._unflushed.append(match_id)
        if len(seen) > self.capacity:
            seen.popitem(last=False)

    def flush(self) -> None:
        """Flush ``inner`` if it has a ``flush`` method (optional ``Sink`` method).

        On success the ids forwarded so far are durable and stay remembered. If the inner
        flush raises, the ids forwarded since the last good flush are forgotten (their
        matches may be lost and will be replayed) and the exception propagates."""
        flush = getattr(self.inner, "flush", None)
        if callable(flush):
            try:
                flush()
            except BaseException:
                self._forget_unflushed()
                raise
        self._unflushed.clear()

    def on_flush_failed(self) -> None:
        """Forget the ids forwarded since the last successful :meth:`flush`, so their
        replayed matches are forwarded again; forwarded to ``inner`` if it has the hook."""
        self._forget_unflushed()
        hook = getattr(self.inner, "on_flush_failed", None)
        if callable(hook):
            hook()

    def _forget_unflushed(self) -> None:
        seen = self._seen
        for match_id in self._unflushed:
            seen.pop(match_id, None)
        self._unflushed.clear()

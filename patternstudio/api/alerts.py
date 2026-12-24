"""In-memory alert history and fan-out to live subscribers.

Every published alert gets the next ``seq`` (1, 2, 3, ...). ``seq`` is local to one
:class:`AlertBuffer`: it starts again at 1 when the process restarts. Alert dicts are shared
between the ring and all subscribers: treat them as read-only.

Lock order: the buffer lock may be held while taking a subscription's lock, never the reverse.
"""

from __future__ import annotations

import threading
from collections import deque
from typing import Any

MAX_QUERY_LIMIT = 1000
MAX_SUBSCRIBERS = 100
SUBSCRIBER_QUEUE = 1000


class TooManySubscribers(Exception):
    """The buffer already serves its maximum number of subscribers."""


class Subscription:
    """A bounded queue of the alerts published since :meth:`AlertBuffer.subscribe`.

    A subscriber whose queue is full when an alert arrives is **dropped**: its queue is
    discarded, ``dropped`` becomes true and ``get`` returns ``None`` from then on. It can
    subscribe again and catch up with :meth:`AlertBuffer.events_after`.
    """

    def __init__(self, buffer: AlertBuffer, max_queue: int) -> None:
        self._buffer = buffer
        self._max_queue = max_queue
        self._queue: deque[dict[str, Any]] = deque()
        self._cond = threading.Condition()
        self._dropped = False
        self._closed = False

    @property
    def dropped(self) -> bool:
        return self._dropped

    @property
    def closed(self) -> bool:
        return self._closed

    def get(self, timeout_s: float) -> dict[str, Any] | None:
        """The next alert; ``None`` after ``timeout_s`` or once closed or dropped (check
        ``dropped``/``closed`` to tell them apart)."""
        with self._cond:
            self._cond.wait_for(
                lambda: self._queue or self._dropped or self._closed, max(0.0, timeout_s)
            )
            return self._queue.popleft() if self._queue else None

    def close(self) -> None:
        """Stop receiving and wake a blocked ``get``; idempotent."""
        with self._cond:
            self._closed = True
            self._queue.clear()
            self._cond.notify_all()
        self._buffer._unsubscribe(self)

    def _offer(self, alert: dict[str, Any]) -> bool:
        """Queue ``alert`` without waiting for the consumer; false when it was dropped."""
        with self._cond:
            if self._closed:
                return True  # being closed: ``close`` unsubscribes it
            if len(self._queue) >= self._max_queue:
                self._dropped = True
                self._queue.clear()
            else:
                self._queue.append(alert)
            self._cond.notify_all()
            return not self._dropped


class AlertBuffer:
    """Thread-safe ring of the last ``size`` alerts; ``publish`` never waits for a consumer."""

    def __init__(
        self,
        size: int = 10_000,
        *,
        max_subscribers: int = MAX_SUBSCRIBERS,
        subscriber_queue: int = SUBSCRIBER_QUEUE,
    ) -> None:
        if size < 1:
            raise ValueError("alert buffer size must be >= 1")
        self._lock = threading.Lock()
        self._ring: deque[dict[str, Any]] = deque(maxlen=size)
        self._seq = 0
        self._subs: list[Subscription] = []
        self._max_subscribers = max_subscribers
        self._subscriber_queue = subscriber_queue
        self._subscribers_dropped = 0

    def publish(self, alert: dict[str, Any]) -> int:
        """Store a copy of ``alert`` with its ``seq``, hand it to subscribers, return ``seq``."""
        with self._lock:
            self._seq += 1
            doc = {**alert, "seq": self._seq}
            self._ring.append(doc)
            kept = [sub for sub in self._subs if sub._offer(doc)]
            self._subscribers_dropped += len(self._subs) - len(kept)
            self._subs = kept
            return self._seq

    def query(
        self, *, rule_id: str | None = None, since_ms: int | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        """The newest ``limit`` (clamped to 1..1000) matching alerts, ascending by ``seq``.

        ``since_ms`` keeps alerts with ``ts_ms >= since_ms`` (match time, not arrival time).
        """
        limit = max(1, min(MAX_QUERY_LIMIT, limit))
        out: list[dict[str, Any]] = []
        with self._lock:
            for alert in reversed(self._ring):
                if rule_id is not None and alert["rule_id"] != rule_id:
                    continue
                if since_ms is not None and alert["ts_ms"] < since_ms:
                    continue
                out.append(alert)
                if len(out) == limit:
                    break
        out.reverse()
        return out

    def events_after(self, seq: int) -> list[dict[str, Any]]:
        """Every alert still in the ring with a greater ``seq``, ascending.

        The ring forgets its oldest alerts: when ``seq + 1 < oldest_seq`` the alerts in
        between are lost and the result starts at ``oldest_seq``. A ``seq`` greater than
        ``latest_seq`` comes from an earlier process and yields nothing. To replay without a
        gap, subscribe first, then call this, and skip queued alerts already replayed.
        """
        with self._lock:
            return [alert for alert in self._ring if alert["seq"] > seq]

    def subscribe(self) -> Subscription:
        with self._lock:
            if len(self._subs) >= self._max_subscribers:
                raise TooManySubscribers(f"at most {self._max_subscribers} subscribers")
            sub = Subscription(self, self._subscriber_queue)
            self._subs.append(sub)
            return sub

    def _unsubscribe(self, sub: Subscription) -> None:
        with self._lock:
            self._subs = [s for s in self._subs if s is not sub]

    @property
    def latest_seq(self) -> int:
        """``seq`` of the last published alert (0 before the first)."""
        with self._lock:
            return self._seq

    @property
    def oldest_seq(self) -> int | None:
        """``seq`` of the oldest alert still in the ring."""
        with self._lock:
            return int(self._ring[0]["seq"]) if self._ring else None

    @property
    def subscriber_count(self) -> int:
        with self._lock:
            return len(self._subs)

    @property
    def subscribers_dropped(self) -> int:
        """How many slow subscribers were dropped so far."""
        with self._lock:
            return self._subscribers_dropped

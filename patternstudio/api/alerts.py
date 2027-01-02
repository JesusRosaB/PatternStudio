"""In-memory alert history and fan-out to live subscribers.

Every published alert gets the next ``seq`` (1, 2, 3, ...). ``seq`` is local to one
:class:`AlertBuffer`: it starts again at 1 when the process restarts. Alert dicts are shared
between the ring and all subscribers: treat them as read-only.

The history is bounded by count and by bytes. The byte size of an alert is the length of its JSON
text, measured once at publish; the Python objects take several times that. An alert bigger than
the whole byte bound is kept as a stub (:data:`STUB_FIELDS`, ``seq`` and ``"truncated": true``),
so the ring never has a hole: ``seq`` is contiguous from ``oldest_seq`` to ``latest_seq``.

Lock order: the buffer lock may be held while taking a subscription's lock, never the reverse.
"""

from __future__ import annotations

import json
import logging
import threading
from collections import deque
from typing import Any

log = logging.getLogger("patternstudio.api")

MAX_QUERY_LIMIT = 1000
MAX_BYTES = 64 * 1024 * 1024
MAX_SUBSCRIBERS = 100
SUBSCRIBER_QUEUE = 1000
STUB_FIELDS = ("match_id", "rule_id", "rule_name", "severity", "ts_ms", "emitted_at_ms")


def _json_size(alert: dict[str, Any]) -> int:
    return len(json.dumps(alert, separators=(",", ":")))


class TooManySubscribers(Exception):
    """The buffer already serves its maximum number of subscribers."""


class StoredAlert(dict[str, Any]):
    """An alert with its ``seq``. ``place`` says where it comes from, if the buffer keeps that."""

    __slots__ = ("place",)
    place: Any


class Subscription:
    """A bounded queue of the alerts published since :meth:`AlertBuffer.subscribe`.

    A subscriber whose queue is full when an alert arrives is **dropped**: its queue is
    discarded, ``dropped`` becomes true and ``get`` returns ``None`` from then on. It can
    subscribe again and catch up with :meth:`AlertBuffer.events_after`.
    """

    def __init__(self, buffer: AlertBuffer, max_queue: int) -> None:
        self._buffer = buffer
        self._max_queue = max_queue
        self._queue: deque[StoredAlert] = deque()
        self._cond = threading.Condition()
        self._dropped = False
        self._closed = False

    @property
    def dropped(self) -> bool:
        return self._dropped

    @property
    def closed(self) -> bool:
        return self._closed

    def get(self, timeout_s: float) -> StoredAlert | None:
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

    def _offer(self, alert: StoredAlert) -> bool:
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
    """Thread-safe ring of the last ``size`` alerts, at most ``max_bytes`` of JSON in total;
    ``publish`` never waits for a consumer."""

    def __init__(
        self,
        size: int = 10_000,
        *,
        max_bytes: int = MAX_BYTES,
        max_subscribers: int = MAX_SUBSCRIBERS,
        subscriber_queue: int = SUBSCRIBER_QUEUE,
    ) -> None:
        if size < 1:
            raise ValueError("alert buffer size must be >= 1")
        if max_bytes < 1:
            raise ValueError("max_bytes must be >= 1")
        self.size = size
        self.max_bytes = max_bytes
        self._lock = threading.Lock()
        self._ring: deque[StoredAlert] = deque()
        self._sizes: deque[int] = deque()  # JSON size of each alert of the ring
        self._bytes = 0  # their sum
        self._seq = 0
        self._subs: list[Subscription] = []
        self._max_subscribers = max_subscribers
        self._subscriber_queue = subscriber_queue
        self._subscribers_dropped = 0

    def _place_of(self, source: Any) -> Any:
        """For a subclass: the ``place`` of the alert from ``source``. The lock is held."""
        return None

    def _forgotten(self, alert: StoredAlert) -> None:
        """For a subclass: ``alert`` left the ring. The lock is held."""

    def publish(
        self,
        alert: dict[str, Any],
        source: Any = None,
        *,
        seq: int | None = None,
        nbytes: int | None = None,
    ) -> int:
        """Store a copy of ``alert`` with its ``seq``, hand it to subscribers, return ``seq``.

        The oldest alerts are dropped until both bounds hold. An alert bigger than
        ``max_bytes`` on its own reaches the current subscribers in full, and ``query`` and
        ``events_after`` as a stub (logged).

        ``seq``: the one that the alert has already (in the alert log of one server); it must be
        greater than ``latest_seq``. The next alert without one gets ``seq + 1``.
        ``nbytes``: the size of ``alert`` if the caller measured it already, as ``_json_size``.
        """
        if nbytes is None:
            nbytes = _json_size(alert)
        stub: dict[str, Any] | None = None
        if nbytes > self.max_bytes:
            stub = {k: alert[k] for k in STUB_FIELDS if k in alert} | {"truncated": True}
            nbytes = _json_size(stub)
            log.warning("an alert of rule %r is too big for the alert buffer", alert["rule_id"])
        with self._lock:
            if seq is not None and seq <= self._seq:
                raise ValueError(f"seq {seq} is not after {self._seq}")
            self._seq = self._seq + 1 if seq is None else seq
            doc = StoredAlert(alert, seq=self._seq)
            kept_doc = doc if stub is None else StoredAlert(stub, seq=self._seq)
            doc.place = kept_doc.place = self._place_of(source)
            self._ring.append(kept_doc)
            self._sizes.append(nbytes)
            self._bytes += nbytes
            while len(self._ring) > self.size or self._bytes > self.max_bytes:
                self._forgotten(self._ring.popleft())
                self._bytes -= self._sizes.popleft()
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
        between are lost and the result starts at ``oldest_seq``; there are no other gaps. An
        oversize alert comes as its stub. A ``seq`` greater than
        ``latest_seq`` comes from an earlier process and yields nothing. To replay without a
        gap, subscribe first, then call this, and skip queued alerts already replayed.
        """
        with self._lock:
            return [alert for alert in self._ring if alert["seq"] > seq]

    def subscribe(self) -> Subscription:
        with self._lock:
            if len(self._subs) >= self._max_subscribers:
                raise TooManySubscribers(f"at most {self._max_subscribers} subscribers")
            return self._new_subscription()

    def _new_subscription(self) -> Subscription:
        """The lock is held."""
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
    def size_bytes(self) -> int:
        """JSON size of the alerts in the ring."""
        with self._lock:
            return self._bytes

    @property
    def subscriber_count(self) -> int:
        with self._lock:
            return len(self._subs)

    @property
    def subscribers_dropped(self) -> int:
        """How many slow subscribers were dropped so far."""
        with self._lock:
            return self._subscribers_dropped

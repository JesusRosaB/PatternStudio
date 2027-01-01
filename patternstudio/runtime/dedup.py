"""Repeated alerts, as every reader of the alerts topic drops them (R24 of 3.0).

Delivery from the workers is at least once: after a crash a worker raises the alerts since its last
commit again, with the same ``match_id`` and ``ts_ms``. The rule that every consumer applies:

    An alert is a **repeat** if an alert with the same ``match_id`` came earlier in the alerts
    topic with a ``ts_ms`` within ``window_ms`` of its own (``|Δ| <= window_ms``).

The rule depends only on the topic, so all readers and restarts agree, with two limits:

* **Memory.** A reader remembers the alerts of a partition while their ``ts_ms`` is at most
  ``keep_ms`` (4 windows by default) older than the newest alert it read there. A copy that comes
  after the alerts of its partition have moved on further than that is not recognised.
* **Partitions.** The set is one for the topic, not one per partition, so a copy that lands in
  another partition, because partitions were added to the topic or a producer uses another
  partitioner, is still a repeat. Which of such copies is kept depends on the order in which a
  reader met them; in any order only one of them is kept.

A reader that starts somewhere in the topic must know the alerts before its start: every alert
whose ``ts_ms`` is within the window of one that it will decide. The record time of an alert is its
``ts_ms`` (the worker writes it so since 3.0), so ``offsets_for_times(readback_from(t))`` gives the
first offset from which on it must read, and every offset before holds an older alert.
:class:`Readback` does this on demand, also for an alert that comes much older than the first.

Own readers of the alerts topic can use both classes; ``fetch`` of :class:`Readback` is the only
part that talks to Kafka.
"""

from __future__ import annotations

import heapq
from collections.abc import Callable, Iterable, Sequence

DEFAULT_WINDOW_MS = 900_000
"""15 minutes, ``PATTERNSTUDIO_API_ALERT_DEDUP_WINDOW_S`` of the API."""
KEEP_WINDOWS = 4
"""How many windows a reader remembers behind the newest alert of a partition."""

Fetch = Callable[[int, int | None], Iterable[tuple[int, str, int]]]
"""``fetch(since_ms, until_ms)``: ``(partition, match_id, ts_ms)`` of the alerts before the start of
the reader, from ``offsets_for_times(since_ms)`` up to ``offsets_for_times(until_ms)`` of each
partition (up to the start when ``until_ms`` is ``None``, or when no record is that new)."""


class AlertDedup:
    """The rule of the module doc for one reader. Not thread-safe."""

    def __init__(self, window_ms: int = DEFAULT_WINDOW_MS, *, keep_ms: int | None = None) -> None:
        if type(window_ms) is not int or window_ms <= 0:
            raise ValueError(f"window_ms must be a positive int, got {window_ms!r}")
        keep = KEEP_WINDOWS * window_ms if keep_ms is None else keep_ms
        if type(keep) is not int or keep < 2 * window_ms:
            raise ValueError(f"keep_ms must be an int of at least two windows, got {keep!r}")
        self.window_ms = window_ms
        self.keep_ms = keep
        self._seen: dict[str, list[tuple[int, int]]] = {}  # match_id: (ts_ms, partition)
        self._order: dict[int, list[tuple[int, str]]] = {}  # by partition: heap of (ts_ms, id)
        self._newest: dict[int, int] = {}  # by partition: the newest ts_ms read

    def __len__(self) -> int:
        """How many alerts are remembered."""
        return sum(len(found) for found in self._seen.values())

    def seen(self, partition: int, match_id: str, ts_ms: int) -> bool:
        """Whether the alert is a repeat of one that came before. It is remembered either way: a
        later copy within the window of this one is a repeat too."""
        self._move(partition, ts_ms)
        found = self._seen.get(match_id, ())
        repeat = any(abs(ts_ms - ts) <= self.window_ms for ts, _ in found)
        self._note(partition, match_id, ts_ms)
        return repeat

    def remember(self, partition: int, match_id: str, ts_ms: int) -> None:
        """An alert before the start of the reader: it decides nothing, but later ones may be
        repeats of it."""
        self._note(partition, match_id, ts_ms)

    def readback_from(self, start_ts_ms: int) -> int:
        """The record time from which on a reader must know the alerts before its start to decide
        an alert of ``start_ts_ms``: ``offsets_for_times`` of it is where to begin."""
        return start_ts_ms - self.window_ms

    def _move(self, partition: int, ts_ms: int) -> None:
        newest = self._newest.get(partition)
        if newest is not None and ts_ms <= newest:
            return
        self._newest[partition] = ts_ms
        order = self._order.get(partition)
        horizon = ts_ms - self.keep_ms
        while order and order[0][0] < horizon:
            ts, match_id = heapq.heappop(order)
            found = self._seen[match_id]
            found.remove((ts, partition))
            if not found:
                del self._seen[match_id]

    def _note(self, partition: int, match_id: str, ts_ms: int) -> None:
        newest = self._newest.get(partition)
        if newest is not None and ts_ms < newest - self.keep_ms:
            return  # it would be forgotten at once
        found = self._seen.setdefault(match_id, [])
        if (ts_ms, partition) not in found:
            found.append((ts_ms, partition))
            heapq.heappush(self._order.setdefault(partition, []), (ts_ms, match_id))


class Readback:
    """An :class:`AlertDedup` for a reader that starts at ``start`` (the next offset of each
    partition): before it decides an alert at or after the start, it fetches the alerts before the
    start that the window of that alert reaches, as far as it has not fetched them yet. An alert
    before the start, such as one that a reader that is ahead of another gives it, is remembered
    without a fetch. Not thread-safe."""

    def __init__(self, dedup: AlertDedup, start: Sequence[int], fetch: Fetch) -> None:
        self.dedup = dedup
        self.start = tuple(start)
        self._fetch = fetch
        self._from: int | None = None  # the alerts before the start from this record time on

    def cover(self, ts_ms: int) -> None:
        """Fetch what an alert of ``ts_ms`` needs. A fetch goes one window further back than that,
        so that the next alert, which is a little older, does not need another one."""
        need = self.dedup.readback_from(ts_ms)
        if self._from is not None and need >= self._from:
            return
        since = self.dedup.readback_from(need)
        for partition, match_id, ts in self._fetch(since, self._from):
            self.dedup.remember(partition, match_id, ts)
        self._from = since

    def seen(self, partition: int, offset: int, match_id: str, ts_ms: int) -> bool:
        """:meth:`AlertDedup.seen`, after the fetch that it needs."""
        if offset >= (self.start[partition] if partition < len(self.start) else 0):
            self.cover(ts_ms)
        return self.dedup.seen(partition, match_id, ts_ms)

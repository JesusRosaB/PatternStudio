"""Repeated alerts, as every reader of the alerts topic drops them (R24 of 3.0).

Delivery from the workers is at least once: after a crash a worker raises the alerts since its last
commit again, with the same ``match_id`` and ``ts_ms``. The rule that every consumer applies:

    An alert is a **repeat** if an alert with the same ``match_id`` came earlier in the alerts
    topic with a ``ts_ms`` within ``window_ms`` of its own (``|Δ| <= window_ms``).

The rule depends only on the topic, so all readers and restarts agree, with three limits:

* **Time.** A reader remembers the alerts of a partition while their ``ts_ms`` is at most
  ``keep_ms`` (4 windows by default) older than the *second* newest ``ts_ms`` it read there (the
  second newest value: copies of the newest do not count). A copy that comes after the alerts of
  its partition have moved on further than that is not recognised, and no readback is made for it.
  The second newest, not the newest: one alert with a time far in the future (a worker with a wrong
  clock), also when the worker raises it again, must not make the reader forget the partition and
  treat every later alert as too old. Two such alerts with different times in one partition do.
* **Size.** At most ``max_entries`` (``MAX_ENTRIES``) alerts are remembered; past that the oldest
  ``ts_ms`` is forgotten first, and the rule is best effort. ``overflowed`` counts them, and the
  first one is logged.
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
import logging
from collections.abc import Callable, Iterable, Sequence

log = logging.getLogger("patternstudio.dedup")

DEFAULT_WINDOW_MS = 900_000
"""15 minutes, ``PATTERNSTUDIO_API_ALERT_DEDUP_WINDOW_S`` of the API."""
KEEP_WINDOWS = 4
"""How many windows a reader remembers behind the second newest alert of a partition."""
MAX_ENTRIES = 200_000
"""Most alerts that one set remembers (some tens of MB)."""

Fetch = Callable[[int, int | None], Iterable[tuple[int, str, int]]]
"""``fetch(since_ms, until_ms)``: ``(partition, match_id, ts_ms)`` of the alerts before the start of
the reader, from ``offsets_for_times(since_ms)`` up to ``offsets_for_times(until_ms)`` of each
partition (up to the start when ``until_ms`` is ``None``, or when no record is that new)."""


class AlertDedup:
    """The rule of the module doc for one reader. Not thread-safe."""

    def __init__(
        self,
        window_ms: int = DEFAULT_WINDOW_MS,
        *,
        keep_ms: int | None = None,
        max_entries: int = MAX_ENTRIES,
    ) -> None:
        if type(window_ms) is not int or window_ms <= 0:
            raise ValueError(f"window_ms must be a positive int, got {window_ms!r}")
        keep = KEEP_WINDOWS * window_ms if keep_ms is None else keep_ms
        if type(keep) is not int or keep < 2 * window_ms:
            raise ValueError(f"keep_ms must be an int of at least two windows, got {keep!r}")
        if type(max_entries) is not int or max_entries < 1:
            raise ValueError(f"max_entries must be a positive int, got {max_entries!r}")
        self.window_ms = window_ms
        self.keep_ms = keep
        self.max_entries = max_entries
        self.overflowed = 0
        """Alerts forgotten because the set was full."""
        self._seen: dict[str, list[tuple[int, int]]] = {}  # match_id: (ts_ms, partition)
        self._order: dict[int, list[tuple[int, str]]] = {}  # by partition: heap of (ts_ms, id)
        self._top: dict[int, tuple[int, int | None]] = {}  # by partition: newest, second newest
        self._size = 0

    def __len__(self) -> int:
        """How many alerts are remembered."""
        return self._size

    def too_old(self, partition: int, ts_ms: int) -> bool:
        """Whether an alert of ``ts_ms`` is older than what the set keeps of ``partition``: it is
        not remembered, and nothing is read back for it."""
        horizon = self._horizon(partition)
        return horizon is not None and ts_ms < horizon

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

    def lowest_kept(self, alerts: Iterable[tuple[int, int]]) -> int | None:
        """The oldest ``ts_ms`` that a reader which read ``alerts`` (``(partition, ts_ms)``) would
        still keep: per partition the horizon of the module doc (the second newest value minus
        ``keep_ms``), or the oldest alert of it while it has none; the lowest of all partitions.
        ``None`` without alerts. A reader that starts after ``alerts`` needs no readback further
        back than for this time; one alert far in the future does not move it."""
        tops: dict[int, tuple[int, int, int | None]] = {}  # oldest, newest, second newest
        for partition, ts_ms in alerts:
            top = tops.get(partition)
            if top is None:
                tops[partition] = (ts_ms, ts_ms, None)
                continue
            oldest, newest, second = top
            newest, second = _moved(newest, second, ts_ms)
            tops[partition] = (min(oldest, ts_ms), newest, second)
        bounds = [
            oldest if second is None else second - self.keep_ms
            for oldest, _, second in tops.values()
        ]
        return min(bounds) if bounds else None

    def _horizon(self, partition: int) -> int | None:
        second = self._top.get(partition, (0, None))[1]
        return None if second is None else second - self.keep_ms

    def _move(self, partition: int, ts_ms: int) -> None:
        top = self._top.get(partition)
        if top is None:
            self._top[partition] = (ts_ms, None)
            return
        newest, second = _moved(*top, ts_ms)
        if (newest, second) == top or second is None:
            return
        self._top[partition] = (newest, second)
        order = self._order.get(partition)
        horizon = second - self.keep_ms
        while order and order[0][0] < horizon:
            self._forget(partition, *heapq.heappop(order))

    def _forget(self, partition: int, ts_ms: int, match_id: str) -> None:
        found = self._seen[match_id]
        found.remove((ts_ms, partition))
        self._size -= 1
        if not found:
            del self._seen[match_id]

    def _note(self, partition: int, match_id: str, ts_ms: int) -> None:
        if self.too_old(partition, ts_ms):
            return  # it would be forgotten at once
        found = self._seen.setdefault(match_id, [])
        if (ts_ms, partition) in found:
            return
        found.append((ts_ms, partition))
        heapq.heappush(self._order.setdefault(partition, []), (ts_ms, match_id))
        self._size += 1
        while self._size > self.max_entries:
            oldest = min((o for o in self._order.items() if o[1]), key=lambda o: o[1][0][0])
            self._forget(oldest[0], *heapq.heappop(oldest[1]))
            self.overflowed += 1
            if self.overflowed == 1:
                log.warning(
                    "more than %d alerts to remember for repeats: the oldest are forgotten, and a "
                    "repeat of one of them is no longer recognised",
                    self.max_entries,
                )


def _moved(newest: int, second: int | None, ts_ms: int) -> tuple[int, int | None]:
    """The newest and the second newest value after ``ts_ms``. A value equal to the newest, such as
    a copy of the newest alert, is not a second one."""
    if ts_ms > newest:
        return ts_ms, newest
    if ts_ms < newest and (second is None or ts_ms > second):
        return newest, ts_ms
    return newest, second


class Readback:
    """An :class:`AlertDedup` for a reader that starts at ``start`` (the next offset of each
    partition): before it decides an alert at or after the start, it fetches the alerts before the
    start that the window of that alert reaches, as far as it has not fetched them yet. An alert
    before the start, such as one that a reader that is ahead of another gives it, is remembered
    without a fetch. ``not_before_ms``: no fetch reaches further back than for an alert of this
    time, whatever alert comes. Not thread-safe."""

    def __init__(
        self,
        dedup: AlertDedup,
        start: Sequence[int],
        fetch: Fetch,
        *,
        not_before_ms: int | None = None,
    ) -> None:
        self.dedup = dedup
        self.start = tuple(start)
        self.not_before_ms = not_before_ms
        self._fetch = fetch
        self._from: int | None = None  # the alerts before the start from this record time on

    def cover(self, ts_ms: int) -> None:
        """Fetch what an alert of ``ts_ms`` needs. A fetch goes one window further back than that,
        so that the next alert, which is a little older, does not need another one."""
        if self.not_before_ms is not None:
            ts_ms = max(ts_ms, self.not_before_ms)
        need = self.dedup.readback_from(ts_ms)
        if self._from is not None and need >= self._from:
            return
        since = self.dedup.readback_from(need)
        for partition, match_id, ts in self._fetch(since, self._from):
            self.dedup.remember(partition, match_id, ts)
        self._from = since

    def seen(self, partition: int, offset: int, match_id: str, ts_ms: int) -> bool:
        """:meth:`AlertDedup.seen`, after the fetch that it needs. An alert older than what the set
        keeps of its partition gets no fetch: it could not be recognised anyway."""
        after = offset >= (self.start[partition] if partition < len(self.start) else 0)
        if after and not self.dedup.too_old(partition, ts_ms):
            self.cover(ts_ms)
        return self.dedup.seen(partition, match_id, ts_ms)

"""When to write a time marker, so that an absence alerts although nothing else arrives.

In broker time only the log says what time it is. If an alert is due in a partition and no record
has passed that time, its worker writes a *marker* to the partition: a record without a value, with
the header ``patternstudio-time``. Read back, its append time moves the partition like that of any
record, and since it comes after every event stored before it, a payment that nobody has read yet
still cancels the absence. A marker states nothing but the time, so one too many is harmless, also
from a worker that has lost the partition.

:class:`Markers` decides, for the partitions of one worker; a :class:`MarkerWriter` writes. "Due" is
an estimate by the clock of the worker and the difference to the clock of the broker, as far as the
append times have shown it. A marker that turns out to be early is followed by another one.
"""

from __future__ import annotations

import logging
import math
from collections.abc import Callable
from typing import Protocol

from patternstudio.runtime.contracts import TopicPartition
from patternstudio.runtime.kafka_logs import LogLimit, left_out

logger = logging.getLogger(__name__)

GRACE_MS = 200
"""How long a normal record has to make the marker unnecessary."""

MIN_INTERVAL_S = 1.0
"""Least time from one marker of a partition to the next."""

FAILING_S = 60.0
"""Without success for this long, the partition is in trouble. A marker that has not been read by
then (its leader lost it, or there is a long backlog) no longer keeps the next one back. And for no
longer is an alert held back because the clock of the broker was seen to be behind: the one of the
worker may have been corrected since."""

CLOCK_DIFFERENCE_MS = 5_000
"""A larger difference between the clocks of broker and worker is logged."""


class MarkerWriter(Protocol):
    """Writes markers for one worker, on whose thread every method is called."""

    def write(self, topic: str, partition: int, done: Callable[[str | None], None]) -> None:
        """Queue one marker, without waiting. ``done`` is called once, now or during a later
        :meth:`serve`: with ``None`` when the marker is stored, else with the error."""
        ...

    def serve(self) -> None:
        """Call the ``done`` that are ready, without waiting."""
        ...

    def close(self) -> None: ...


class _Marker:
    """One that was written. ``read_ms``: append time of the last marker that was read before the
    answer to this one."""

    __slots__ = ("answered", "at_ms", "read_ms")

    def __init__(self, at_ms: int) -> None:
        self.at_ms = at_ms
        self.answered = False
        self.read_ms: int | None = None


class _Partition:
    __slots__ = ("difference", "error", "failing_since", "known", "last", "last_s", "under_way")

    def __init__(self) -> None:
        self.difference = 0  # broker minus worker clock, in ms
        self.known = False  # whether anything was learnt about it
        self.last: _Marker | None = None
        self.last_s = -math.inf  # when it was written (monotonic)
        self.under_way = False  # it was neither read nor refused
        self.failing_since: float | None = None  # first marker since the last success (monotonic)
        self.error = ""


class Markers:
    """One per worker, on its thread; :meth:`trouble` and :meth:`failing_ms` may be called from any
    thread. ``now_ms`` is the clock of the worker."""

    def __init__(
        self,
        writer: MarkerWriter,
        now_ms: Callable[[], int],
        monotonic: Callable[[], float],
    ) -> None:
        self.written = 0  # stored, as the writer says
        self.errors = 0
        self._writer = writer
        self._now_ms = now_ms
        self._monotonic = monotonic
        self._partitions: dict[TopicPartition, _Partition] = {}
        self._logs = LogLimit(monotonic=monotonic)
        self._warned = False

    def consider(self, tp: TopicPartition, deadline_ms: int | None) -> None:
        """Write a marker to ``tp`` if it is time for one. To be called after each poll, with
        ``Engine.next_alert_deadline()``."""
        state = self._partitions.get(tp)
        if deadline_ms is None:
            if state is not None:
                state.failing_since = None  # none is needed
            return
        if state is None:
            state = self._partitions[tp] = _Partition()
        now, now_s = self._now_ms(), self._monotonic()
        since_last = now_s - state.last_s
        # an append time at the deadline is still too early: an event then would be in time
        overdue_ms = now - (deadline_ms + 1 + GRACE_MS)
        doubtful = overdue_ms >= FAILING_S * 1000 and since_last >= FAILING_S
        if overdue_ms + state.difference < 0 and not doubtful:
            state.failing_since = None
            return
        if since_last < (FAILING_S if state.under_way else MIN_INTERVAL_S):
            return
        self._write(tp, state, now, now_s)

    def _write(self, tp: TopicPartition, state: _Partition, now: int, now_s: float) -> None:
        marker = state.last = _Marker(now)
        state.last_s, state.under_way = now_s, True
        if state.failing_since is None:
            state.failing_since, state.error = now_s, ""

        def done(error: str | None) -> None:
            if marker.answered:
                return
            marker.answered = True
            if error is None:
                self.written += 1
                state.failing_since = None
                if marker.read_ms is not None:
                    self._learn(state, -math.inf, marker.read_ms - marker.at_ms)
                return
            self.errors += 1
            state.error = error
            if state.last is marker:
                state.under_way = False
            more = self._logs.check(error)
            if more is not None:
                logger.warning(
                    "partition %s: a time marker was not written: %s%s", tp, error, left_out(more)
                )

        try:
            self._writer.write(*tp, done)
        except Exception as exc:  # noqa: BLE001 - tried again like any other failure
            done(f"{type(exc).__name__}: {exc}")

    def read_back(self, tp: TopicPartition, append_ms: int) -> None:
        """A marker with this append time was read from ``tp``."""
        state = self._partitions.setdefault(tp, _Partition())
        marker, least = state.last, append_ms - self._now_ms()
        most = math.inf
        if marker is not None and not marker.answered:
            marker.read_ms = append_ms  # it may be older than ours, which may not even be stored
        elif marker is not None and state.under_way:
            # ours. (Or an older one of another worker, but then ours follows and corrects this.)
            most = append_ms - marker.at_ms
        state.under_way = False
        self._learn(state, least, most)

    def seen(self, tp: TopicPartition, append_ms: int) -> None:
        """Another record of ``tp`` has an append time ahead of the clock of the worker."""
        self._learn(
            self._partitions.setdefault(tp, _Partition()), append_ms - self._now_ms(), math.inf
        )

    def _learn(self, state: _Partition, least: float, most: float) -> None:
        """A record was stored before it was read, and after it was written: so the difference is at
        ``least`` and at ``most`` this. What was believed before is kept as far as it fits."""
        difference = int(min(max(state.difference, least), most))
        if difference == state.difference and (state.known or most == math.inf):
            return
        state.difference, state.known = difference, True
        worst = self.difference_ms() or 0
        if abs(worst) <= CLOCK_DIFFERENCE_MS:
            self._warned = False
        elif not self._warned:
            self._warned = True
            logger.warning(
                "the clock of a broker is %.1f s %s that of this worker; one of them needs NTP. If "
                "it is the broker that is ahead of the others, absences alert early",
                abs(worst) / 1000,
                "ahead of" if worst > 0 else "behind",
            )

    def forget(self, tp: TopicPartition) -> None:
        """The partition was revoked."""
        self._partitions.pop(tp, None)

    def difference_ms(self) -> int | None:
        """Broker minus worker clock: the largest over the partitions; ``None``: not known yet."""
        known = [state.difference for state in self._partitions.values() if state.known]
        return max(known, key=abs, default=None)

    def failing_ms(self, tp: TopicPartition) -> int:
        """For how long markers have been needed and none could be written."""
        state = self._partitions.get(tp)
        since = None if state is None else state.failing_since
        return 0 if since is None else round((self._monotonic() - since) * 1000)

    def trouble(self, tp: TopicPartition) -> str | None:
        """Why the absences of ``tp`` come late, once that has lasted for ``FAILING_S``."""
        state = self._partitions.get(tp)
        if state is None or self.failing_ms(tp) < FAILING_S * 1000:
            return None
        error = state.error or "no answer"
        return f"time markers cannot be written, so its absences come late: {error}"

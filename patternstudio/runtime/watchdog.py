"""Ends the process of a worker that hangs, so that whatever supervises it starts it again.

A worker does everything on one thread, and trusts the timeouts of the Kafka client. If one call
ignores its timeout (confluent-kafka 2.16.0 to 2.16.2 do so in the first transaction after a broker
restart), the worker reads and says nothing more, but its process lives, so nobody restarts it.

The worker calls :meth:`Watchdog.beat` between any two calls that can wait: for each record, for
each partition it takes over, saves or gives up, and for each step of a save or a load. So what is
measured is the time spent in *one* call, not in a rebalance or an outage. The longest legitimate
one is a synchronous commit without a coordinator, which the client gives up after
``session.timeout.ms`` (45 s by default); the others end after 10 s.

The time comes from the ticks of the watchdog itself, and each tick counts at most twice its
length: if the whole process was frozen (a paused container, a suspended laptop), the watchdog may
wake up before the worker does, and must not take that for a hang.
"""

from __future__ import annotations

import logging
import os
import sys
import threading
import time
import traceback
from collections.abc import Callable

logger = logging.getLogger(__name__)

EXIT_STUCK = 6
DEFAULT_LIMIT_S = 120.0


class Watchdog:
    """Create it on the thread to watch. ``limit_s=None``: only measure (:attr:`stuck_s`)."""

    def __init__(
        self,
        limit_s: float | None,
        *,
        end: Callable[[int], object] = os._exit,
        tick_s: float = 1.0,
    ) -> None:
        self.limit_s = limit_s
        self.stuck_s = 0.0
        """Seconds since the last sign of life. Safe to read from any thread."""
        self._end = end
        self._tick_s = tick_s
        self._watched = threading.get_ident()
        self._beats = 0
        self._seen = 0
        self._ended = False
        self._stopping = threading.Event()
        self._thread = threading.Thread(
            target=self._run, name="patternstudio-watchdog", daemon=True
        )

    def beat(self) -> None:
        """A sign of life. Costs next to nothing; only for the watched thread."""
        self._beats += 1

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stopping.set()
        if self._thread.is_alive():
            self._thread.join(5)

    def _run(self) -> None:
        last = time.monotonic()
        while not self._stopping.wait(self._tick_s):
            now = time.monotonic()
            self.tick(now - last)
            last = now

    def tick(self, elapsed_s: float) -> None:
        """Called once per ``tick_s``, ``elapsed_s`` after the last call."""
        beats = self._beats
        if beats != self._seen:
            self._seen = beats
            self.stuck_s = 0.0
            return
        self.stuck_s += min(elapsed_s, 2 * self._tick_s)
        if self.limit_s is not None and self.stuck_s >= self.limit_s and not self._ended:
            self._ended = True
            # in a thread of its own: writing the log can block too
            report = threading.Thread(target=self._report, daemon=True)
            report.start()
            report.join(5)
            self._end(EXIT_STUCK)

    def _report(self) -> None:
        frame = sys._current_frames().get(self._watched)
        where = "" if frame is None else "".join(traceback.format_stack(frame))
        logger.critical(
            "no progress for %.0f s: a call hangs, ending the process (exit code %d) without a "
            "checkpoint; the partitions replay from their last snapshot. It hangs here:\n%s",
            self.stuck_s,
            EXIT_STUCK,
            where,
        )

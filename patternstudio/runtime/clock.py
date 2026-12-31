"""Processing-time clocks: the wall clock and a manually driven clock for tests."""

from __future__ import annotations

import time
from typing import Protocol, runtime_checkable


@runtime_checkable
class Clock(Protocol):
    """Source of processing time in epoch milliseconds."""

    def now_ms(self) -> int: ...


class SystemClock:
    """Wall-clock time (``time.time_ns``); may jump backwards if the host clock does."""

    def now_ms(self) -> int:
        return time.time_ns() // 1_000_000


class ManualClock(Clock):
    """A clock that only moves when told to.

    :meth:`advance` never moves it backwards (negative steps are rejected); :meth:`set` jumps
    to any value, backwards included, to simulate host clock jumps.
    """

    def __init__(self, start_ms: int = 0) -> None:
        self._now = start_ms

    def now_ms(self) -> int:
        return self._now

    def advance(self, ms: int) -> None:
        if ms < 0:
            raise ValueError(f"advance() needs a non-negative step, got {ms}")
        self._now += ms

    def set(self, ms: int) -> None:
        self._now = ms

"""A mutual-exclusion lock that serves waiters in arrival order.

``threading.Lock`` is unfair: a thread that releases it and takes it again in a loop can starve
every other thread. ``FairLock.release`` hands the lock directly to the thread that has waited
longest, so a loop that releases between steps lets each waiter in after the current step.
"""

from __future__ import annotations

import threading
from collections import deque
from types import TracebackType


class FairLock:
    """Not re-entrant: a thread that acquires it twice deadlocks."""

    def __init__(self) -> None:
        self._mutex = threading.Lock()  # guards the fields below; held for a few operations
        self._held = False
        self._gates: deque[threading.Lock] = deque()  # one locked gate per waiter, FIFO

    @property
    def waiting(self) -> int:
        """Number of threads waiting for the lock."""
        with self._mutex:
            return len(self._gates)

    def acquire(self, timeout: float | None = None) -> bool:
        """Whether the lock was taken: always, unless ``timeout`` seconds passed before."""
        with self._mutex:
            if not self._held:
                self._held = True
                return True
            if timeout is not None and timeout <= 0:
                return False
            gate = threading.Lock()
            gate.acquire()
            self._gates.append(gate)
        try:
            # opened by ``release``, which leaves ``_held`` true for us
            if gate.acquire(timeout=-1 if timeout is None else timeout):
                return True
        except BaseException:  # e.g. KeyboardInterrupt: never strand the lock
            with self._mutex:
                handed_over = gate not in self._gates
                if not handed_over:
                    self._gates.remove(gate)
            if handed_over:
                self.release()
            raise
        with self._mutex:
            if gate not in self._gates:  # handed over at the last moment
                return True
            self._gates.remove(gate)
            return False

    def release(self) -> None:
        with self._mutex:
            if self._gates:
                self._gates.popleft().release()
            else:
                self._held = False

    def __enter__(self) -> None:
        self.acquire()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.release()

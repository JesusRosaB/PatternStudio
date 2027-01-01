"""Time budgets that a busy or slow machine does not break."""

from __future__ import annotations

import re
import threading
import time
from collections.abc import Iterable

MARGIN = 2.0  # the load can change between the test and the calibration
REFERENCE = ("a*a*$b", 0.0155)  # a backtracking search of ``re`` and its seconds on the reference
TEXTS = ("a" * 256, "a" * 255 + "\n", "a" * 255 + "b")  # machine, on the slowest of these texts


def slowness() -> float:
    """How much slower than the reference machine this one is now (at least 1)."""
    compiled = re.compile(REFERENCE[0])
    slowest = (0.0, "")
    for text in TEXTS:
        started = time.perf_counter()
        compiled.search(text)
        slowest = max(slowest, (time.perf_counter() - started, text))
    started = time.perf_counter()  # again: the lower of the two is less disturbed by the machine
    compiled.search(slowest[1])
    return max(1.0, min(slowest[0], time.perf_counter() - started) / REFERENCE[1])


def within(elapsed_s: float, budget_s: float) -> bool:
    """Whether ``elapsed_s`` fits ``budget_s``, a budget for the reference machine when idle.

    A budget that is exceeded is scaled by how much slower this machine is right now. The budgets
    are there to catch hangs and exponential work, which exceed any such factor.
    """
    return elapsed_s < budget_s or elapsed_s < budget_s * MARGIN * slowness()


def join_all(threads: Iterable[threading.Thread], timeout_s: float = 60.0) -> None:
    """Fail instead of waiting for ever when a thread hangs."""
    for thread in threads:
        thread.join(timeout_s)
        assert not thread.is_alive(), f"{thread.name} did not end"

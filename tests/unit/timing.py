"""Time budgets that a busy or slow machine does not break."""

from __future__ import annotations

import threading
from collections.abc import Iterable

from scripts.regex_worst_case import slowness

MARGIN = 2.0  # the load can change between the test and the calibration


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

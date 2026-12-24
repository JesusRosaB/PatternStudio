"""Time budgets that a busy or slow machine does not break."""

from __future__ import annotations

from scripts.regex_worst_case import slowness

MARGIN = 2.0  # the load can change between the test and the calibration


def within(elapsed_s: float, budget_s: float) -> bool:
    """Whether ``elapsed_s`` fits ``budget_s``, a budget for the reference machine when idle.

    A budget that is exceeded is scaled by how much slower this machine is right now. The budgets
    are there to catch hangs and exponential work, which exceed any such factor.
    """
    return elapsed_s < budget_s or elapsed_s < budget_s * MARGIN * slowness()

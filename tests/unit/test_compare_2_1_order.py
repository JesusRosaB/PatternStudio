"""tests/benchmarks/compare_2_1.py measures both versions in each round, and the one that goes first takes turns:
a machine that warms up or cools down during a run then favours neither (design 13 of 3.0)."""

from __future__ import annotations

from tests.benchmarks.compare_2_1 import order_of_round


def test_the_version_that_goes_first_takes_turns() -> None:
    sides = ("oracle", "candidate")
    orders = [order_of_round(sides, n) for n in range(1, 8)]
    assert [order[0] for order in orders] == ["oracle", "candidate"] * 3 + ["oracle"]
    assert all(sorted(order) == sorted(sides) for order in orders)

from __future__ import annotations

import threading

import pytest

from patternstudio.api.ratelimit import TokenBucket

from ..timing import join_all


class Clock:
    def __init__(self) -> None:
        self.t = 1000.0

    def __call__(self) -> float:
        return self.t


def test_burst_then_refuse_then_refill() -> None:
    clk = Clock()
    b = TokenBucket(60, 3, clock=clk)  # 1 token / s
    assert [b.allow("a")[0] for _ in range(3)] == [True, True, True]
    ok, retry = b.allow("a")
    assert not ok and retry == pytest.approx(1.0)
    clk.t += 0.5
    ok, retry = b.allow("a")
    assert not ok and retry == pytest.approx(0.5)
    clk.t += 0.5
    assert b.allow("a") == (True, 0.0)


def test_keys_are_isolated_and_capacity_capped() -> None:
    clk = Clock()
    b = TokenBucket(6, 1, clock=clk)
    assert b.allow("a")[0] and not b.allow("a")[0]
    assert b.allow("b")[0]
    clk.t += 100
    assert b.allow("a")[0]  # never exceeds burst after a long idle
    assert not b.allow("a")[0]


def test_memory_is_bounded() -> None:
    b = TokenBucket(10, 5, clock=Clock(), max_keys=100)
    for i in range(1000):
        b.allow(f"k{i}")
    assert b.size() <= 100


def test_validates_arguments() -> None:
    with pytest.raises(ValueError):
        TokenBucket(0, 1)
    with pytest.raises(ValueError):
        TokenBucket(1, 0)


def test_thread_safety_never_exceeds_burst() -> None:
    b = TokenBucket(1, 5, clock=Clock())
    granted: list[bool] = []

    def hit() -> None:
        for _ in range(50):
            granted.append(b.allow("k")[0])

    ts = [threading.Thread(target=hit) for _ in range(8)]
    [t.start() for t in ts]
    join_all(ts)
    assert sum(granted) == 5

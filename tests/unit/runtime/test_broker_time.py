"""``BrokerClock``: the time of a partition, from the append times of its records."""

from __future__ import annotations

from hypothesis import given
from hypothesis import strategies as st

from patternstudio.runtime.broker_time import STEP_BACK_LASTS_S, STEP_BACK_MS, BrokerClock


def _read(clock: BrokerClock, *times: int) -> list[int]:
    return [clock.read(t) for t in times]


def test_clamp() -> None:
    clock = BrokerClock()
    assert clock.time_ms is None
    assert _read(clock, 100, 90, 120) == [100, 100, 120]
    assert clock.time_ms == 120


@given(start=st.none() | st.integers(0, 10**6), times=st.lists(st.integers(0, 10**6), min_size=1))
def test_time_is_the_largest_append_time_so_far(start: int | None, times: list[int]) -> None:
    clock = BrokerClock(start)
    known = [] if start is None else [start]
    assert _read(clock, *times) == [max(known + times[: i + 1]) for i in range(len(times))]


def test_small_step_is_not_counted() -> None:
    clock = BrokerClock()
    _read(clock, 20_000, 20_000 - STEP_BACK_MS)
    assert (clock.steps_back, clock.behind_ms, clock.stuck_for(0.0)) == (0, 0, 0.0)


def test_large_step_is_counted_once() -> None:
    clock = BrokerClock()
    _read(clock, 20_000, 9_999, 9_998)
    assert (clock.steps_back, clock.behind_ms) == (1, 10_002)
    _read(clock, 15_000, 9_000)  # it has not caught up in between
    assert clock.steps_back == 1


def test_a_step_back_after_the_clock_caught_up_is_another_one() -> None:
    clock = BrokerClock()
    _read(clock, 20_000, 9_999, 20_000)
    assert clock.behind_ms == 0
    _read(clock, 9_999)
    assert clock.steps_back == 2


def test_records_behind_the_saved_time_are_no_step_back() -> None:
    clock = BrokerClock(100_000)  # the worker was behind when it switched
    assert _read(clock, 50_000, 60_000) == [100_000, 100_000]
    assert (clock.steps_back, clock.time_ms, clock.stuck_for(0.0)) == (0, 100_000, 0.0)
    _read(clock, 49_999)  # behind a record of this log
    assert clock.steps_back == 1


def test_a_step_back_goes_on_after_a_restart() -> None:
    clock = BrokerClock(100_000, newest_ms=90_000)
    assert clock.newest_ms == 90_000
    _read(clock, 60_000)
    assert (clock.steps_back, clock.behind_ms) == (1, 30_000)


def test_how_far_time_is_ahead_of_the_records() -> None:
    """After a switch: the worker was behind, or its clock was ahead."""
    clock = BrokerClock(100_000)
    assert clock.ahead_ms == 0  # not known yet
    _read(clock, 40_000)
    assert clock.ahead_ms == 60_000
    _read(clock, 100_000, 50_000)
    assert clock.ahead_ms == 0  # a step back is ``behind_ms``


def test_stuck_while_records_come_from_before_the_step() -> None:
    clock = BrokerClock()
    assert clock.stuck_for(5.0) == 0.0
    _read(clock, 100_000)
    for i in range(62):  # the clock stands still, 30 s behind
        _read(clock, 70_000)
        assert clock.stuck_for(10.0 + i) == i
    assert clock.stuck_for(71.0) > STEP_BACK_LASTS_S
    _read(clock, 100_000)
    assert clock.stuck_for(72.0) == 0.0
    _read(clock, 70_000)  # the next step is timed from its own start
    assert clock.stuck_for(500.0) == 0.0


def test_a_quiet_partition_is_not_stuck() -> None:
    """One record behind says nothing about the clock an hour later."""
    clock = BrokerClock()
    _read(clock, 100_000, 70_000)
    assert clock.stuck_for(10.0) == 0.0
    assert clock.stuck_for(3_610.0) == 0.0


def test_stuck_ends_when_the_clock_must_have_caught_up() -> None:
    clock = BrokerClock()
    _read(clock, 100_000, 20_000)
    assert clock.stuck_for(0.0) == 0.0
    _read(clock, 82_000)  # 18 s behind
    assert clock.stuck_for(62.0) == 62.0
    assert clock.stuck_for(80.0) == 62.0
    assert clock.stuck_for(80.1) == 0.0
    _read(clock, 83_000)  # behind again, a day later: not for a day
    assert clock.stuck_for(86_400.0) == 0.0
    _read(clock, 84_000)
    assert clock.stuck_for(86_410.0) == 10.0


def test_last_append_time() -> None:
    clock = BrokerClock(1000, 900)
    assert clock.last_ms == 900
    clock.read(2000)
    clock.read(1500)
    assert (clock.last_ms, clock.newest_ms) == (1500, 2000)

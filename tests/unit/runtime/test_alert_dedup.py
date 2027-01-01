"""The rule for repeated alerts (R24): one that streams, one that restarts with a readback, and the
plain rule over the whole log must give the same answers."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass

import pytest
from hypothesis import given
from hypothesis import strategies as st

from patternstudio.runtime.dedup import AlertDedup, Readback

W = 900_000


@dataclass(frozen=True)
class Rec:
    partition: int
    match_id: str
    ts_ms: int


@st.composite
def alert_logs(
    draw: st.DrawFn, partitions: int = 3, repeat_rate: float = 0.2, disorder_ms: int = 2_000
) -> list[Rec]:
    """Alerts as a reader meets them: time goes forward by up to 4 minutes, each one up to
    ``disorder_ms`` out of order. A repeat is a copy of one of the last ten, usually in the same
    partition (sometimes in another one, as after partitions were added); some alerts take the id
    of an old one with a time of their own."""
    count = draw(st.integers(0, 120))
    out: list[Rec] = []
    clock = 0
    for n in range(count):
        clock += draw(st.integers(0, 240_000))
        if out and draw(st.integers(0, 99)) < repeat_rate * 100:
            source = draw(st.sampled_from(out[-10:]))
            moved = draw(st.integers(0, 9)) == 0
            partition = draw(st.integers(0, partitions - 1)) if moved else source.partition
            out.append(Rec(partition, source.match_id, source.ts_ms))
            continue
        name = f"m{n}"
        if out and draw(st.integers(0, 19)) == 0:
            name = draw(st.sampled_from(out)).match_id
        ts = clock + draw(st.integers(-disorder_ms, disorder_ms))
        out.append(Rec(draw(st.integers(0, partitions - 1)), name, ts))
    return out


def reference(log: Sequence[Rec], window_ms: int = W) -> list[bool]:
    """The rule as the design states it, over the whole log."""
    return [
        any(o.match_id == r.match_id and abs(o.ts_ms - r.ts_ms) <= window_ms for o in log[:i])
        for i, r in enumerate(log)
    ]


def decisions(dedup: AlertDedup, log: Sequence[Rec]) -> list[bool]:
    return [dedup.seen(r.partition, r.match_id, r.ts_ms) for r in log]


def with_offsets(log: Sequence[Rec]) -> list[tuple[int, Rec]]:
    count: dict[int, int] = {}
    out = []
    for r in log:
        out.append((count.get(r.partition, 0), r))
        count[r.partition] = count.get(r.partition, 0) + 1
    return out


def topic_fetch(log: Sequence[Rec], start: Sequence[int], fetches: list[tuple[int, int | None]]):
    """``fetch`` of a :class:`Readback` over ``log``, with ``offsets_for_times`` as Kafka has it:
    the first offset whose record time (here ``ts_ms``, V6) is at least the one asked for."""
    by_partition: dict[int, list[Rec]] = {}
    for r in log:
        by_partition.setdefault(r.partition, []).append(r)

    def first_at(records: list[Rec], ts: int) -> int:
        return next((i for i, r in enumerate(records) if r.ts_ms >= ts), len(records))

    def fetch(since: int, until: int | None) -> Iterator[tuple[int, str, int]]:
        fetches.append((since, until))
        for p, records in by_partition.items():
            end = start[p] if p < len(start) else 0
            before = records[:end]
            lo = first_at(before, since)
            hi = end if until is None else min(end, first_at(before, until))
            for r in before[lo:hi]:
                yield p, r.match_id, r.ts_ms

    return fetch


def restarted_at(
    log: Sequence[Rec], cut: int, partitions: int = 3, *, bounded: bool = False
) -> list[bool]:
    """What a reader decides that starts at ``cut``, knowing nothing but the topic. ``bounded``:
    it bounds its readback as the API does at the start, with what it read before ``cut``."""
    placed = with_offsets(log)
    start = [0] * partitions
    for offset, r in placed[:cut]:
        start[r.partition] = offset + 1
    dedup = AlertDedup()
    bound = dedup.lowest_kept((r.partition, r.ts_ms) for r in log[:cut]) if bounded else None
    readback = Readback(dedup, start, topic_fetch(log[:cut], start, []), not_before_ms=bound)
    return [readback.seen(r.partition, offset, r.match_id, r.ts_ms) for offset, r in placed[cut:]]


@given(log=alert_logs(partitions=3, repeat_rate=0.2, disorder_ms=2_000))
def test_streaming_equals_the_reference_rule(log: list[Rec]) -> None:
    assert decisions(AlertDedup(), log) == reference(log)


@given(log=alert_logs(partitions=3, repeat_rate=0.2, disorder_ms=2_000), cut=st.integers(0, 200))
def test_restart_at_a_repeat_agrees(log: list[Rec], cut: int) -> None:
    """Review focus 2: B starts at ``cut`` with the readback and decides as A, which read it all."""
    cut = min(cut, len(log))
    streaming = decisions(AlertDedup(), log)[cut:]
    assert restarted_at(log, cut) == streaming
    assert restarted_at(log, cut, bounded=True) == streaming


def test_a_restart_right_after_the_first_copy() -> None:
    log = [Rec(0, "a", 1_000), Rec(1, "b", 2_000), Rec(0, "a", 1_000), Rec(0, "c", 3_000)]
    assert restarted_at(log, 2) == [True, False]


def repeat_at(delta_ms: int) -> bool:
    dedup = AlertDedup()
    dedup.seen(0, "m", 0)
    return dedup.seen(0, "m", delta_ms)


def test_window_edge() -> None:
    assert repeat_at(900_000) and not repeat_at(900_001)
    assert repeat_at(-900_000) and not repeat_at(-900_001)


def test_new_partition_starts_empty() -> None:
    dedup = AlertDedup()
    assert not dedup.seen(0, "a", 1_000)
    assert not dedup.seen(7, "b", 1_000)  # a partition that it never saw, with a new id
    assert dedup.seen(7, "b", 1_000)


def test_a_copy_in_an_added_partition_is_a_repeat() -> None:
    """R-A: one set for the topic, so a copy that moved with a partition increase is found."""
    dedup = AlertDedup()
    assert not dedup.seen(1, "a", 1_000)
    assert dedup.seen(4, "a", 1_000)


def test_the_same_id_outside_the_window_is_new_and_starts_a_window_of_its_own() -> None:
    dedup = AlertDedup()
    assert not dedup.seen(0, "a", 0)
    assert not dedup.seen(0, "a", W + 1)
    assert dedup.seen(0, "a", 2 * W + 1)  # within the window of the second one


def test_memory_is_bounded_by_the_second_newest_alert_of_each_partition() -> None:
    dedup = AlertDedup(1_000)  # keeps 4 000 ms
    for n in range(100):
        dedup.seen(0, f"m{n}", n * 100)
    assert len(dedup) == 42  # 5 800 ... 9 900: behind 9 800, the second newest
    dedup.seen(1, "quiet", 0)  # another partition keeps its own
    for n in range(100, 200):
        dedup.seen(0, f"m{n}", n * 100)
    assert dedup.seen(1, "quiet", 0)


def test_readback_goes_back_again_only_for_an_older_alert() -> None:
    log = [Rec(0, f"m{n}", n * 60_000) for n in range(100)]
    fetches: list[tuple[int, int | None]] = []
    start = [50]
    readback = Readback(AlertDedup(), start, topic_fetch(log, start, fetches))
    assert not readback.seen(0, 50, "m50", 50 * 60_000)
    assert not readback.seen(0, 51, "m51", 51 * 60_000)
    assert fetches == [(50 * 60_000 - 2 * W, None)]
    assert readback.seen(0, 52, "m10", 10 * 60_000)  # a late copy of an old one
    assert fetches[1] == (10 * 60_000 - 2 * W, 50 * 60_000 - 2 * W)


def test_an_alert_of_a_partition_beyond_the_start_is_decided_after_a_readback() -> None:
    readback = Readback(AlertDedup(), [], lambda since, until: [(0, "x", 5)])
    assert readback.seen(3, 0, "x", 5)  # the fetch told of one in partition 0


@pytest.mark.parametrize("bad", [0, -1, 1.5, True])
def test_the_window_is_a_positive_int(bad: object) -> None:
    with pytest.raises(ValueError, match="window_ms"):
        AlertDedup(bad)  # type: ignore[arg-type]


def test_readback_from_is_one_window_back() -> None:
    assert AlertDedup(1_000).readback_from(5_000) == 4_000
    assert AlertDedup().readback_from(10**12) == 10**12 - W


def test_the_reference_fetch_starts_at_the_first_record_that_is_new_enough() -> None:
    records = [Rec(0, "a", 10), Rec(0, "b", 5), Rec(0, "c", 20)]
    fetch = topic_fetch(records, [3], [])
    assert [m for _, m, _ in fetch(8, None)] == ["a", "b", "c"]  # b is older, but after a


# ------------------------------------------------------------------ a time far in the future
FAR = 10**13


def test_one_alert_far_in_the_future_does_not_switch_dedup_off() -> None:
    dedup = AlertDedup()
    assert not dedup.seen(0, "a", 1_000_000)
    assert not dedup.seen(0, "bogus", FAR)
    assert dedup.seen(0, "a", 1_000_000)
    assert not dedup.seen(0, "b", 1_000_000) and dedup.seen(0, "b", 1_000_000)
    assert len(dedup) == 3


def test_a_second_one_does() -> None:
    """The documented limit: two such alerts in one partition move the horizon."""
    dedup = AlertDedup()
    dedup.seen(0, "a", 1_000_000)
    dedup.seen(0, "bogus", FAR)
    dedup.seen(0, "bogus2", FAR + 1)
    assert dedup.too_old(0, 1_000_000) and not dedup.seen(0, "a", 1_000_000)


def test_a_re_raised_outlier_does_not_switch_dedup_off() -> None:
    """A worker raises the alert far in the future again after a crash: a copy of the newest is
    no second newest."""
    dedup = AlertDedup(1_000)
    assert not dedup.seen(0, "a", 100_000)
    assert not dedup.seen(0, "bogus", FAR)
    assert dedup.seen(0, "bogus", FAR)
    assert not dedup.seen(0, "b", 101_000) and dedup.seen(0, "b", 101_000)
    assert not dedup.too_old(0, 101_000)


def test_the_lowest_kept_is_per_partition_and_not_moved_by_one_outlier() -> None:
    dedup = AlertDedup(1_000)  # keeps 4 000 ms
    assert dedup.lowest_kept([]) is None
    assert dedup.lowest_kept([(0, 50_000), (0, FAR), (0, FAR), (1, 60_000)]) == 46_000
    assert dedup.lowest_kept([(0, 9_000), (0, 10_000), (0, FAR), (1, 30_000), (1, 31_000)]) == 6_000


@st.composite
def with_one_from_the_future(draw: st.DrawFn) -> tuple[list[Rec], int]:
    """One alert far in the future, raised up to three times, in its partition or another one."""
    log = draw(alert_logs(partitions=3, repeat_rate=0.2, disorder_ms=2_000))
    partition = draw(st.integers(0, 2))
    for _ in range(draw(st.integers(1, 3))):
        at = draw(st.integers(0, len(log)))
        moved = draw(st.integers(0, 4)) == 0
        log.insert(at, Rec(draw(st.integers(0, 2)) if moved else partition, "bogus", FAR))
    return log, draw(st.integers(0, len(log)))


@given(case=with_one_from_the_future())
def test_one_alert_from_the_future_changes_no_decision_and_a_restart_agrees(
    case: tuple[list[Rec], int],
) -> None:
    log, cut = case
    streaming = decisions(AlertDedup(), log)
    assert streaming == reference(log)
    assert restarted_at(log, cut) == streaming[cut:]
    assert restarted_at(log, cut, bounded=True) == streaming[cut:]


# ------------------------------------------------------------------ size
def test_past_the_cap_the_oldest_are_forgotten(caplog: pytest.LogCaptureFixture) -> None:
    dedup = AlertDedup(max_entries=3)
    for n, p in enumerate([0, 1, 0, 1, 0]):
        dedup.seen(p, f"m{n}", n)
    assert len(dedup) == 3 and dedup.overflowed == 2
    assert not dedup.seen(1, "m0", 0)  # forgotten: best effort
    assert dedup.seen(0, "m4", 4)
    assert caplog.text.count("are forgotten") == 1


# ------------------------------------------------------------------ cost of a readback
def test_no_readback_for_an_alert_older_than_what_is_kept() -> None:
    fetches: list[tuple[int, int | None]] = []
    readback = Readback(
        AlertDedup(1_000), [5], lambda since, until: fetches.append((since, until)) or []
    )
    readback.seen(0, 5, "a", 100_000)
    readback.seen(0, 6, "b", 100_001)
    assert len(fetches) == 1
    assert not readback.seen(0, 7, "late", 1_000)  # 4 000 behind 100 000 is the horizon
    assert len(fetches) == 1

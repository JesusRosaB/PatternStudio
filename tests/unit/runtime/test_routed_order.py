"""The order of the copies of a routed partition (:mod:`patternstudio.runtime.routed_order`)."""

from __future__ import annotations

from typing import Any

import pytest

from patternstudio.runtime.contracts import Record
from patternstudio.runtime.routed_order import (
    PROGRESS_HEADER,
    SOURCE_HEADER,
    RoutedOrder,
    encode_progress,
    encode_source,
    read_progress,
    source_key,
)

ROUTED = "patternstudio.routed.user"


class _Log:
    """The routed partition: copies and progress records, in the order in which they come."""

    def __init__(self, **kw: Any) -> None:
        self.order = RoutedOrder(**kw)
        self.order.sources = ("a", "b")
        self.offset = 0

    def _add(self, headers: tuple[tuple[str, bytes | None], ...], value: bytes) -> str:
        rec = Record(ROUTED, 0, self.offset, None, value, 0, True, headers)
        self.offset += 1
        return self.order.take(rec, 0.0)

    def copy(self, topic: str, partition: int, offset: int, ts: int) -> str:
        return self._add(((SOURCE_HEADER, encode_source(topic, partition, offset, ts)),), b"{}")

    def progress(self, ts: int, counts: dict[str, int] | None = None, **nxt: int) -> str:
        bounds = {(w[0], int(w[1:])): (ts, n) for w, n in nxt.items()}
        value = encode_progress(bounds, {"a": 2, "b": 1} if counts is None else counts)
        return self._add(((PROGRESS_HEADER, value),), b"")

    def run(self, now_s: float = 0.0) -> list[tuple[int, str, int, int]]:
        return [key for _, key, _ in self.order.release(now_s)]


def test_copies_run_in_key_order_once_every_source_partition_is_past_them() -> None:
    log = _Log()
    log.copy("b", 0, 0, 200)
    log.copy("a", 1, 0, 100)
    log.copy("a", 0, 0, 100)
    assert log.run() == []  # the numbers of partitions are not known yet
    log.progress(150, a0=1, a1=1, b0=1)
    assert log.run() == [(100, "a", 0, 0), (100, "a", 1, 0)]
    assert log.order.time_ms() == 150
    log.progress(300, a0=1, a1=1, b0=1)
    assert log.run() == [(200, "b", 0, 0)]
    assert log.order.held() == 0


def test_a_copy_is_the_bound_of_its_own_source_partition() -> None:
    log = _Log()
    log.progress(0, a0=0, a1=0, b0=0)
    log.copy("a", 0, 0, 100)
    log.copy("a", 1, 0, 120)
    log.copy("b", 0, 0, 110)
    # every source partition has a copy: the least bound is that of a/0, after its copy at 100
    assert log.run() == [(100, "a", 0, 0)]
    assert log.order.limit() == (100, "a", 0, 1)


def test_a_partition_of_a_source_without_a_bound_holds_everything() -> None:
    log = _Log()
    log.copy("a", 0, 0, 100)
    log.progress(500, a0=1, b0=1)
    assert log.run() == []
    log.progress(500, {"a": 2, "b": 1}, a1=0)
    assert log.run() == [(100, "a", 0, 0)]


def test_more_partitions_of_a_source_hold_the_copies_until_they_have_bounds() -> None:
    log = _Log()
    log.progress(500, a0=1, a1=1, b0=1)
    log.progress(500, {"a": 3, "b": 1})  # a partition was added to topic a
    log.copy("a", 0, 1, 200)
    assert log.run() == []


def test_read_again_and_repeated_copies_are_passed() -> None:
    log = _Log()
    assert log.copy("a", 0, 0, 100) == "copy"
    assert log.copy("a", 0, 0, 100) == "passed"  # held already
    log.progress(500, a0=1, a1=1, b0=1)
    assert log.run() == [(100, "a", 0, 0)]
    assert log.copy("a", 0, 0, 100) == "passed"  # ran already
    old = Record(ROUTED, 0, 0, None, b"{}", 0, True, ())
    assert log.order.take(old, 0.0) == "passed"  # below the offset read


def test_forced_after_the_longest_wait_and_late_after_it() -> None:
    log = _Log(max_wait_s=10.0)
    log.copy("b", 0, 0, 200)
    assert log.order.release(9.9) == []
    [(_, key, how)] = log.order.release(10.0)
    assert (key, how, log.order.forced) == ((200, "b", 0, 0), "forced", 1)
    log.copy("a", 0, 0, 100)
    [(_, key, how)] = log.order.release(10.0)
    assert (key, how, log.order.late) == ((100, "a", 0, 0), "late", 1)


def test_the_oldest_are_forced_beyond_the_most_held() -> None:
    log = _Log(max_held=2)
    for n in range(3):
        log.copy("a", 0, n, 100 + n)
    assert log.run() == [(100, "a", 0, 0)]
    assert log.order.held() == 2 and log.order.forced == 1


def test_low_is_the_offset_of_the_oldest_held_copy() -> None:
    log = _Log()
    log.copy("b", 0, 0, 900)  # offset 0
    log.copy("a", 0, 0, 100)  # offset 1
    log.progress(500, a0=1, a1=1, b0=1)  # offset 2
    assert log.run() == [(100, "a", 0, 0)]
    assert log.order.low() == 0 and log.order.read_offset == 3


def test_snapshot_and_restore_pass_what_ran_and_hold_the_rest_again() -> None:
    log = _Log()
    log.copy("b", 0, 0, 900)
    log.copy("a", 0, 0, 100)
    log.progress(500, a0=1, a1=1, b0=1)
    log.run()
    saved = log.order.snapshot()
    again = RoutedOrder.restore(saved, log.order.low())
    again.sources = ("a", "b")
    assert again.limit() == log.order.limit() and again.last == (100, "a", 0, 0)
    copies = [
        Record(ROUTED, 0, 0, None, b"{}", 0, True, ((SOURCE_HEADER, b"b:0:0:900"),)),
        Record(ROUTED, 0, 1, None, b"{}", 0, True, ((SOURCE_HEADER, b"a:0:0:100"),)),
    ]
    assert [again.take(c, 0.0) for c in copies] == ["copy", "passed"]
    assert again.held() == 1


@pytest.mark.parametrize(
    "bad",
    [
        None,
        {"last": None, "seen": 0, "bounds": []},
        {"last": [1, "a", 0], "seen": 0, "bounds": [], "counts": {}},
        {"last": None, "seen": -1, "bounds": [], "counts": {}},
        {"last": None, "seen": 0, "bounds": [["a", 0, 1]], "counts": {}},
        {"last": None, "seen": 0, "bounds": {}, "counts": {}},
        {"last": None, "seen": 0, "bounds": [], "counts": {"a": 0}},
    ],
)
def test_restore_refuses_what_is_not_a_snapshot(bad: Any) -> None:
    with pytest.raises(ValueError, match="routed"):
        RoutedOrder.restore(bad, 0)


@pytest.mark.parametrize(
    ("value", "key"),
    [
        (b"a.b-c_1:2:3:1700000000000", (1700000000000, "a.b-c_1", 2, 3)),
        (b"a:0:0:-5", (-5, "a", 0, 0)),
        (b"a:0:0", None),
        (b":0:0:1", None),
        (b"a:-1:0:1", None),
        (b"a:x:0:1", None),
        (b"\xff", None),
    ],
)
def test_source_keys(value: bytes, key: Any) -> None:
    assert source_key(((SOURCE_HEADER, value),)) == key


@pytest.mark.parametrize(
    "value",
    [
        b"{",
        b"[]",
        b'{"s": {"a:0": [1]}, "n": {}}',
        b'{"s": {}, "n": {"a": 0}}',
        b'{"s": {"a": [1, 2]}, "n": {}}',
        b"[" * 200_000,  # too deep for the parser: not a crash of the worker
    ],
)
def test_progress_records_that_cannot_be_read(value: bytes) -> None:
    assert read_progress(((PROGRESS_HEADER, value),)) is None


def test_a_record_that_is_neither_is_other() -> None:
    log = _Log()
    assert log._add((), b"{}") == "other"
    assert log._add((("patternstudio-time", b""),), b"") == "other"

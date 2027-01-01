"""The seen state of resent events (R25): by batch key, a set of positions, in a time window."""

from __future__ import annotations

import json
import logging
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from patternstudio.runtime.event_dedup import (
    DEFAULT_WINDOW_MS,
    EVENT_ID_HEADER,
    MAX_KEYS,
    SHEDDING_WARNING,
    EventDedup,
    event_id,
    parse_event_id,
)

W = 600_000


def test_the_defaults() -> None:
    assert (DEFAULT_WINDOW_MS, MAX_KEYS, EVENT_ID_HEADER) == (
        600_000,
        200_000,
        "patternstudio-event-id",
    )
    d = EventDedup()
    assert (d.window_ms, d.max_keys, d.shed, d.warning) == (600_000, 200_000, 0, None)


def test_parse_event_id() -> None:
    assert parse_event_id(b"k/12") == ("k", 12) and parse_event_id(b"a/b") == ("a/b", None)
    assert parse_event_id(b"k/0") == ("k", 0)
    assert parse_event_id(b"a/b/3") == ("a/b", 3)
    assert parse_event_id(b"k") == ("k", None)
    assert parse_event_id(b"k/") == ("k/", None)
    assert parse_event_id(b"/4") == ("", 4)
    # one id has one reading: "k/012" and "k/12" are not the same event
    assert parse_event_id(b"k/012") == ("k/012", None)
    assert parse_event_id(b"k/-1") == ("k/-1", None)
    assert parse_event_id("k/\u0663".encode()) == ("k/\u0663", None)  # an Arabic-Indic 3
    # bytes that are no UTF-8 still give one key each, and it goes into a snapshot
    odd = parse_event_id(b"\xff\xfe/1")
    assert odd[1] == 1 and odd != parse_event_id(b"\xff\xfd/1")
    d = EventDedup()
    d.seen(odd, 0)
    json.dumps(d.snapshot())


def test_event_id_is_what_parse_reads() -> None:
    assert event_id("k1", 2) == b"k1/2" and parse_event_id(event_id("k:1.2_3-x", 7)) == (
        "k:1.2_3-x",
        7,
    )


def test_a_position_counts_once_within_the_window() -> None:
    d = EventDedup()
    assert [d.seen(("k", p), 0) for p in (0, 1, 0, 2, 1)] == [False, False, True, False, True]
    assert d.seen(("k", 0), W) is True
    assert d.seen(("other", 0), 10) is False
    assert d.seen(("k", None), 10) is False and d.seen(("k", None), 11) is True
    assert d.repeats == 4


def test_key_after_the_window_counts_again() -> None:
    def seen_at(at_ms: int) -> bool:
        d = EventDedup(window_ms=W)
        d.seen(("k", 0), 0)
        return d.seen(("k", 0), at_ms)

    assert seen_at(600_000) is True
    assert seen_at(600_001) is False


def test_a_resend_keeps_the_key_in_the_window() -> None:
    """Each copy counts as seen at its own time, as for alerts: a third copy within the window of
    the second one is a repeat too."""
    d = EventDedup(window_ms=W)
    d.seen(("k", 0), 0)
    assert d.seen(("k", 0), 500_000) is True
    assert d.seen(("k", 0), 1_000_000) is True


def test_expired_keys_are_forgotten() -> None:
    d = EventDedup(window_ms=W)
    for n in range(5):
        d.seen((f"k{n}", 0), n)
    d.seen(("late", 0), 4 + W + 1)
    assert len(d) == 1 and "late" in d and "k0" not in d


def test_bound_sheds_the_oldest_key() -> None:
    d = EventDedup(max_keys=2)
    d.seen(("a", 0), 0)
    d.seen(("b", 0), 1)
    d.seen(("c", 0), 2)
    oldest_present = "a" in d
    health_warning = d.warning == SHEDDING_WARNING == "event_dedup_shedding"
    assert (d.shed, oldest_present) == (1, False) and health_warning
    assert d.seen(("a", 0), 3) is False  # shed: a resend of it counts again


def test_the_key_seen_last_is_shed_last(caplog: pytest.LogCaptureFixture) -> None:
    d = EventDedup(max_keys=2)
    with caplog.at_level(logging.WARNING, "patternstudio.event_dedup"):
        d.seen(("a", 0), 0)
        d.seen(("b", 0), 1)
        d.seen(("a", 1), 2)  # a is the newest now
        d.seen(("c", 0), 3)
        d.seen(("d", 0), 4)
    assert d.shed == 2 and list(d.keys()) == ["c", "d"]
    assert caplog.text.count("resent events") == 1  # logged once, not per key


@pytest.mark.parametrize(
    "kw", [{"window_ms": 0}, {"window_ms": 1.5}, {"max_keys": 0}, {"max_keys": True}]
)
def test_bad_arguments(kw: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        EventDedup(**kw)


def test_snapshot_and_restore() -> None:
    d = EventDedup(window_ms=W)
    for p in (0, 1, 2, 5, 7, 6):
        d.seen(("k", p), 10)
    d.seen(("raw", None), 20)
    d.seen(("old", 0), 0)
    data = json.loads(json.dumps(d.snapshot()))
    back = EventDedup.restore(data, window_ms=W, max_keys=10)
    assert list(back.keys()) == ["k", "raw", "old"]  # the order in which they were last seen
    assert [back.seen(("k", p), 30) for p in range(9)] == [True] * 3 + [False, False] + [
        True
    ] * 3 + [False]
    assert back.seen(("raw", None), 30) and back.seen(("old", 0), 30)
    # a run of positions is one range in the snapshot: a batch of 1000 is small
    big = EventDedup()
    for p in range(1000):
        big.seen(("b", p), 0)
    assert len(json.dumps(big.snapshot())) < 100


def test_restore_keeps_the_newest_keys_within_the_bound() -> None:
    d = EventDedup()
    for n in range(5):
        d.seen((f"k{n}", 0), n)
    back = EventDedup.restore(d.snapshot(), window_ms=W, max_keys=3)
    assert list(back.keys()) == ["k2", "k3", "k4"] and back.shed == 2


@pytest.mark.parametrize(
    "data",
    [
        {},
        {"keys": {}},
        {"keys": [["k", 0]]},
        {"keys": [["k", "0", [], False]]},
        {"keys": [[1, 0, [], False]]},
        {"keys": [["k", 0, [[3, 1]], False]]},
        {"keys": [["k", 0, [[0, 2], [1, 4]], False]]},
        {"keys": [["k", 0, [[0, True]], False]]},
        {"keys": [["k", 0, [], 1]]},
    ],
)
def test_restore_refuses_what_is_no_snapshot(data: Any) -> None:
    with pytest.raises(ValueError):
        EventDedup.restore(data, window_ms=W, max_keys=10)


@given(
    st.lists(
        st.tuples(
            st.sampled_from(["a", "b", "c"]),
            st.one_of(st.none(), st.integers(0, 40)),
            st.integers(0, 300_000),
        ),
        max_size=200,
    ),
    st.booleans(),
)
def test_the_same_answers_as_the_plain_rule(
    steps: list[tuple[str, int | None, int]], through_snapshot: bool
) -> None:
    """Time goes forward; an id is a repeat when its key was last seen within the window and the
    position was among those seen since the key was last new. A snapshot in the middle changes
    nothing."""
    d = EventDedup(window_ms=W)
    model: dict[str, tuple[int, set[int | None]]] = {}
    now = 0
    for n, (key, position, step) in enumerate(steps):
        now += step
        if through_snapshot and n == len(steps) // 2:
            d = EventDedup.restore(json.loads(json.dumps(d.snapshot())), window_ms=W, max_keys=10)
        last = model.get(key)
        if last is None or now - last[0] > W:
            last = (now, set())
        expected = position in last[1]
        model[key] = (now, last[1] | {position})
        assert d.is_repeat((key, position), now) is expected  # asks only
        assert d.seen((key, position), now) is expected


def test_is_repeat_remembers_nothing() -> None:
    d = EventDedup(window_ms=W)
    assert d.is_repeat(("k", 0), 0) is False and len(d) == 0
    d.seen(("k", 0), 0)
    assert d.is_repeat(("k", 0), W) is True and d.is_repeat(("k", 1), W) is False
    assert d.is_repeat(("k", 0), W + 1) is False
    assert d.seen(("k", 1), 5) is False  # not remembered by the question
    assert d.repeats == 0

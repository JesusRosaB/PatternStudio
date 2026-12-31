"""Engine snapshots of version 2 (R12 of 3.0) and the numeric window history (R11).

The fixtures of ``tests/fixtures/v2_1/snapshots`` were written by the 2.1.0 engine. Restored
by 3.0, each one must give the matches that 2.1.0 gave after it, except the differences of
R9-R11 listed per fixture in :data:`DIFFERENCES`.
"""

from __future__ import annotations

import copy
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from patternstudio.engine.engine import SNAPSHOT_VERSION, Engine, convert_v1
from patternstudio.ir.models import Rule
from patternstudio.ir.upgrade import upgrade

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "v2_1" / "snapshots"

DIFFERENCES: dict[str, str] = {}
"""Fixture name -> why its matches after the upgrade differ from those of 2.1.0. None does: the
fixtures hold numbers only, so R9 (no coercion) and R11 (numeric history) change nothing."""


@dataclass(frozen=True)
class Fixture:
    name: str
    data: dict[str, Any]

    @property
    def snapshot(self) -> dict[str, Any]:
        return copy.deepcopy(self.data["snapshot"])

    @property
    def next_events(self) -> list[tuple[dict[str, Any], int, str, str]]:
        first = self.data["first_event_number"]
        return [
            (e["event"], e["ts_ms"], e["stream"], f"t:0:{n}")
            for n, e in enumerate(self.data["events_after"], start=first)
        ]

    @property
    def expected_after_upgrade(self) -> list[str]:
        assert self.name not in DIFFERENCES  # a listed difference needs its own expectation
        return [m["match_id"] for m in self.data["matches_after"]]


def _load(path: Path) -> Fixture:
    return Fixture(path.stem, json.loads(path.read_text(encoding="utf-8")))


V2_1_SNAPSHOTS = [_load(p) for p in sorted(FIXTURES.glob("*.json"))]


class _Run:
    """``restore(snap) + snap.next_events``: the engine restored, then fed the later events."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine

    def __add__(self, events: list[tuple[dict[str, Any], int, str, str]]) -> list[Any]:
        found: list[Any] = []
        for event, ts, stream, event_id in events:
            found += self.engine.on_event(event, ts, stream, event_id)
        return found


def restore(snap: Any) -> _Run:
    engine = Engine()
    engine.restore(snap.snapshot if isinstance(snap, Fixture) else snap)
    return _Run(engine)


def match_ids(found: list[Any]) -> list[str]:
    return [m.match_id for m in found]


def raises(exc: type[Exception], fn: Any, *args: Any) -> Exception:
    with pytest.raises(exc) as info:
        fn(*args)
    return info.value


def test_the_fixtures_are_there() -> None:
    names = {f.name for f in V2_1_SNAPSHOTS}
    assert names == {"absence", "all_of", "any_of", "sequence", "session", "sliding", "tumbling"}
    assert all(f.data["snapshot"]["version"] == 1 for f in V2_1_SNAPSHOTS)


@pytest.mark.parametrize("snap", V2_1_SNAPSHOTS, ids=lambda f: f.name)
def test_2_1_snapshot_continues(snap: Fixture) -> None:
    run = restore(snap)
    found = run + snap.next_events
    found += run.engine.on_watermark(snap.data["final_watermark_ms"])
    assert match_ids(found) == snap.expected_after_upgrade


@pytest.mark.parametrize("snap", V2_1_SNAPSHOTS, ids=lambda f: f.name)
def test_a_converted_snapshot_continues_like_the_original(snap: Fixture) -> None:
    """A version 2 snapshot (no conversion on restore) gives the matches of 2.1.0 itself."""
    converted = convert_v1(snap.snapshot)
    assert converted["version"] == 2
    run = restore(json.loads(json.dumps(converted)))
    found = run + snap.next_events
    found += run.engine.on_watermark(snap.data["final_watermark_ms"])
    assert [m.match_id for m in found] == [m["match_id"] for m in snap.data["matches_after"]]
    assert [m.details for m in found] == [m["details"] for m in snap.data["matches_after"]]


def test_a_hand_built_v1_snapshot_converts_and_continues() -> None:
    window = {"type": "sliding", "size_ms": 10_000}
    v1 = _v1_window(window, [[0, 2.0], [1000, None], [2000, 4.0]], agg="avg")
    expected = copy.deepcopy(v1)
    expected["partitions"]["w"][0]["state"]["history"] = [[0, 2.0], [2000, 4.0]]
    expected |= {"version": 2, "event_seen": {}, "closes": []}
    assert convert_v1(v1) == expected
    run = Engine()
    run.restore(expected)
    (match,) = run.on_event({"temp": 6}, 3000)
    assert match.details == {"agg": "avg", "value": 4.0, "count": 3}


@pytest.mark.parametrize(
    "broken",
    [
        {"partitions": []},
        {"partitions": {"w": [{"key": []}]}},
        {"partitions": {"w": [{"state": []}]}},
        {"partitions": {"w": [{"state": {"history": [5]}}]}},
        {"partitions": {"w": [{"state": {"history": 5}}]}},
    ],
    ids=["partitions-list", "no-state", "state-list", "entry-int", "history-int"],
)
def test_convert_v1_names_malformed_data(broken: dict[str, Any]) -> None:
    snap = _v1_window({"type": "sliding", "size_ms": 10_000}, [[0, 1.0]])
    snap |= broken
    with pytest.raises(ValueError, match="invalid snapshot"):
        convert_v1(snap)
    with pytest.raises(ValueError, match="invalid snapshot"):
        Engine().restore(snap)
    with pytest.raises(ValueError, match="invalid snapshot"):
        convert_v1([])  # type: ignore[arg-type]


# --------------------------------------------------------------- version 2 written, 1 and 2 read

empty_engine = Engine()


def test_writes_only_version_2() -> None:
    e = Engine()
    e.add_rule(_rule({"type": "sliding", "size_ms": 10_000}))
    e.on_event({"temp": 1}, 0)
    snap = e.snapshot()
    assert snap["version"] == 2 and snap["partitions"]["w"]
    assert empty_engine.snapshot()["version"] == 2
    assert SNAPSHOT_VERSION == 2


def test_version_2_has_the_new_sections() -> None:
    snap = empty_engine.snapshot()
    assert snap["event_seen"] == {} and snap["closes"] == []


def test_the_new_sections_are_optional_on_read() -> None:
    snap = Engine().snapshot()
    del snap["event_seen"], snap["closes"]
    Engine().restore(snap)


def test_unknown_version_is_named() -> None:
    assert "3" in str(raises(ValueError, restore, {"version": 3}))


@pytest.mark.parametrize("version", [0, None, "2", True, 2.0])
def test_other_versions_are_refused(version: Any) -> None:
    snap = Engine().snapshot()
    snap["version"] = version
    with pytest.raises(ValueError, match="unsupported snapshot version"):
        Engine().restore(snap)


def test_a_version_2_snapshot_round_trips() -> None:
    (snap,) = [f for f in V2_1_SNAPSHOTS if f.name == "tumbling"]
    first = restore(snap).engine.snapshot()
    again = Engine()
    again.restore(json.loads(json.dumps(first)))
    assert again.snapshot() == first


def test_convert_v1_leaves_its_argument_alone_and_is_idempotent() -> None:
    snap = _v1_window({"type": "sliding", "size_ms": 10_000}, [[0, 1.0], [500, None]])
    before = copy.deepcopy(snap)
    once = convert_v1(snap)
    assert snap == before
    assert convert_v1(once) == once


# --------------------------------------------------------------- numeric history (R11)


def _rule(window: dict[str, Any], agg: str = "count", op: str = ">=", value: Any = 1) -> Rule:
    return Rule.model_validate(
        {
            "id": "w",
            "name": "W",
            "pattern": {
                "kind": "window",
                "window": window,
                "field": "temp",
                "agg": agg,
                "op": op,
                "value": value,
                "emit": "every_event",
            },
        }
    )


def _v1_window(
    window: dict[str, Any], history: list[list[Any]], agg: str = "rate"
) -> dict[str, Any]:
    """A snapshot as 2.1 wrote it for one window rule; a value that was no number is ``None``."""
    rule = {  # a rule of format 2, as 2.1 held it
        "id": "w",
        "name": "W",
        "ir_version": 2,
        "pattern": {
            "kind": "window",
            "window": window,
            "field": "temp",
            "agg": agg,
            "op": ">",
            "value": 0,
        },
    }
    state: dict[str, Any] = {"at": history[-1][0]}
    if window["type"] == "tumbling":
        state["buckets"] = [[0, history]]
    else:
        state["history"] = history
    slot = {"key": [], "state": state, "last_seen_ts": history[-1][0], "last_match_ts": None}
    return {
        "version": 1,
        "watermark": None,
        "stats": {},
        "rules": [rule],
        "partitions": {"w": [slot]},
    }


def history_after(values: list[Any]) -> list[list[Any]]:
    e = Engine()
    e.add_rule(_rule({"type": "sliding", "size_ms": 100_000}))
    for i, value in enumerate(values):
        e.on_event({"temp": value}, i * 1000)
    (slot,) = e.snapshot()["partitions"]["w"]
    history: list[list[Any]] = slot["state"]["history"]
    return history


def test_history_holds_json_numbers_only() -> None:
    assert len(history_after([1, "2", True, None, 3.5])) == 2  # "2" is text (R9)


def test_history_leaves_out_numbers_that_are_not_finite() -> None:
    assert history_after([1, float("nan"), float("inf"), 10**400, 2]) == [[0, 1.0], [4000, 2.0]]


def rate(entries: list[tuple[int, Any]]) -> float:
    """The ``rate`` at the last entry: live, and after a 2.1 snapshot held the earlier ones.

    2.1 recorded a value that is no number as ``[ts, None]``; the snapshot holds it like that.
    """
    window = {"type": "sliding", "size_ms": 100_000}
    live = Engine()
    live.add_rule(_rule(window, agg="rate", op=">", value=0))
    found: list[Any] = []
    for ts, value in entries:
        found = live.on_event({"temp": value}, ts)
    stored = [
        [ts, float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else None]
        for ts, v in entries[:-1]
    ]
    later = Engine()
    later.restore(_v1_window(window, stored))
    ts, value = entries[-1]
    (match,) = later.on_event({"temp": value}, ts)
    (same,) = found
    assert same.details == match.details
    result: float = match.details["value"]
    return result


def test_rate_spans_numeric_entries() -> None:
    assert rate([(0, 1), (500, "x"), (1000, 2)]) == 2 / 1.0


def test_rate_no_longer_spans_a_value_that_is_no_number() -> None:
    # 2.1: the "x" at 0 widened the span to 4 s (0.5/s); now the span is 2 s
    assert rate([(0, "x"), (2000, 1), (4000, 1)]) == 2 / 2.0


@pytest.mark.parametrize("kind", ["sliding", "tumbling"])
def test_convert_v1_drops_the_entries_without_a_number(kind: str) -> None:
    window = {"type": kind, "size_ms": 10_000}
    state = convert_v1(_v1_window(window, [[0, 1.0], [500, None], [900, 2.0]]))["partitions"]["w"][
        0
    ]["state"]
    history = state["history"] if kind == "sliding" else state["buckets"][0][1]
    assert history == [[0, 1.0], [900, 2.0]]


def test_convert_v1_keeps_a_session_together() -> None:
    # 2.1: the "x" at 4 s held the session 0-8 s together (gap 5 s); it stays as a mark
    window = {"type": "session", "gap_ms": 5000}
    snap = _v1_window(window, [[0, 1.0], [4000, None], [8000, 2.0]], agg="count")
    state = convert_v1(snap)["partitions"]["w"][0]["state"]
    assert state["history"] == [[0, 1.0], [4000, None, 1], [8000, 2.0]]
    run = Engine()
    run.restore(snap)
    (match,) = run.on_event({"temp": 3}, 9000)
    assert match.details["count"] == 3


def test_a_session_value_that_is_no_number_keeps_the_session_open() -> None:
    e = Engine()
    e.add_rule(_rule({"type": "session", "gap_ms": 5000}, value=2))
    assert e.on_event({"temp": 1}, 0) == []
    assert e.on_event({"temp": "x"}, 4000) == []  # no number: activity, like a missing field
    (match,) = e.on_event({"temp": 2}, 8000)
    assert match.details["count"] == 2


def test_convert_v1_reaches_a_window_inside_a_composite() -> None:
    (snap,) = [f for f in V2_1_SNAPSHOTS if f.name == "any_of"]
    data = snap.snapshot
    (slot,) = data["partitions"]["r-any"]
    slot["state"]["children"][1]["buckets"][0][1].insert(1, [2000, None])
    converted = convert_v1(data)
    assert (
        converted["partitions"]["r-any"][0]["state"]
        == snap.data["snapshot"]["partitions"]["r-any"][0]["state"]
    )


def test_a_window_left_empty_by_the_conversion_is_dropped() -> None:
    later = Engine()
    later.restore(_v1_window({"type": "sliding", "size_ms": 10_000}, [[0, None], [500, None]]))
    assert later.snapshot()["partitions"] == {}


# --------------------------------------------------------------- footprint (R11, R30)

small_window = next(f for f in V2_1_SNAPSHOTS if f.name == "sliding")

FIXTURE_2_1 = {
    "small_window_bytes": len(
        json.dumps(small_window.data["snapshot"]["partitions"]["r-slide"][0], sort_keys=True)
    )
}
"""The size of the state of one key, as the 2.1.0 engine wrote it."""


def estimate(fixture: Fixture) -> int:
    """The size of the same key's state as 3.0 writes it, after the same events."""
    e = Engine()
    e.add_rule(upgrade(fixture.data["rule"]))
    for n, item in enumerate(fixture.data["events_before"]):
        e.on_event(item["event"], item["ts_ms"], item["stream"], f"t:0:{n}")
    (slot,) = e.snapshot()["partitions"]["r-slide"]
    return len(json.dumps(slot, sort_keys=True))


def _slot_after(window: dict[str, Any], values: list[Any]) -> dict[str, Any]:
    e = Engine()
    e.add_rule(_rule(window))
    for i, value in enumerate(values):
        e.on_event({"temp": value}, i * 1000)
    (slot,) = e.snapshot()["partitions"]["w"]
    result: dict[str, Any] = slot
    return result


def _bytes(slot: dict[str, Any]) -> int:
    return len(json.dumps(slot, sort_keys=True))


TEXTS = [1, "x", 2, "y", 3, "z"]


def _as_2_1(slot: dict[str, Any], values: list[Any]) -> dict[str, Any]:
    """The same slot with the history of 2.1: ``[ts, None]`` for each value that is no number."""
    history = [[i * 1000, float(v) if isinstance(v, int) else None] for i, v in enumerate(values)]
    return slot | {"state": slot["state"] | {"history": history}}


def test_footprint_per_key_not_above_2_1() -> None:
    assert estimate(small_window) <= FIXTURE_2_1["small_window_bytes"]
    sliding = _slot_after({"type": "sliding", "size_ms": 100_000}, TEXTS)
    assert sliding["state"]["history"] == [[0, 1.0], [2000, 2.0], [4000, 3.0]]
    assert _bytes(sliding) < _bytes(_as_2_1(sliding, TEXTS))


def test_a_session_is_at_most_one_item_per_mark_larger_than_2_1() -> None:
    session = _slot_after({"type": "session", "gap_ms": 5000}, TEXTS)
    marks = sum(len(h) > 2 for h in session["state"]["history"])
    assert _bytes(session) <= _bytes(_as_2_1(session, TEXTS)) + 2 * marks


def test_a_version_2_entry_without_a_number_is_refused() -> None:
    snap = convert_v1(_v1_window({"type": "sliding", "size_ms": 10_000}, [[0, 1.0]]))
    snap["partitions"]["w"][0]["state"]["history"].append([500, None])
    with pytest.raises(ValueError, match="window entry without a number"):
        Engine().restore(snap)

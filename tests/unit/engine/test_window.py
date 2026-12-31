import json
from typing import Any

import pytest

from patternstudio.engine.engine import Engine
from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule
from tests.rules import window as window_rule


def _rule(
    window: dict[str, Any], agg: str = "count", op: str = ">=", value: Any = 2, **extra: Any
) -> Rule:
    data: dict[str, Any] = {
        "id": "w",
        "name": "W",
        "pattern": {
            "kind": "window",
            "window": window,
            "field": "temp",
            "agg": agg,
            "op": op,
            "value": value,
            "emit": "every_event",  # the 2.1 meaning; on_close: test_window_close.py
            **extra,
        },
        "partition_by": ["sensor_id"],
    }
    return Rule.model_validate(data)


def _feed(engine: Engine, events: list[tuple[int, Any]], sensor: str = "s1") -> list[list[Match]]:
    return [engine.on_event({"sensor_id": sensor, "temp": v}, ts) for ts, v in events]


def test_evaluates_on_every_event_not_on_close() -> None:
    e = Engine()
    e.add_rule(_rule({"type": "tumbling", "size_ms": 10_000}, agg="sum", op=">", value=10))
    out = _feed(e, [(1000, 6), (2000, 6), (3000, 1)])
    assert [len(m) for m in out] == [0, 1, 1]
    m = out[1][0]
    assert m.details == {"agg": "sum", "value": 12.0, "count": 2}
    assert m.events["_"][0]["temp"] == 6
    assert m.ts_ms == 2000


def test_tumbling_resets_each_bucket() -> None:
    e = Engine()
    e.add_rule(_rule({"type": "tumbling", "size_ms": 10_000}))
    out = _feed(e, [(9000, 1), (9500, 1), (10_000, 1), (11_000, 1)])
    assert [len(m) for m in out] == [0, 1, 0, 1]  # 10_000 starts a fresh bucket


def test_tumbling_drops_old_buckets() -> None:
    e = Engine()
    e.add_rule(_rule({"type": "tumbling", "size_ms": 1000}))
    for i in range(50):
        _feed(e, [(i * 1000, 1)])
    snap = e.snapshot()
    (slot,) = snap["partitions"]["w"]
    assert len(slot["state"]["buckets"]) <= 2


def test_sliding_drops_old_events() -> None:
    e = Engine()
    e.add_rule(_rule({"type": "sliding", "size_ms": 10_000}))
    out = _feed(e, [(1000, 1), (5000, 1), (11_000, 1), (21_000, 1)])
    # 11_000: cutoff 1000 exclusive -> {5000, 11000}; 21_000: cutoff 11000 -> {21000}
    assert [len(m) for m in out] == [0, 1, 1, 0]


def test_session_gap_resets() -> None:
    e = Engine()
    e.add_rule(_rule({"type": "session", "gap_ms": 5000}))
    out = _feed(e, [(1000, 1), (6000, 1), (11_001, 1), (12_000, 1)])
    # gap exactly 5000 is not a reset; 5001 is
    assert [len(m) for m in out] == [0, 1, 0, 1]


def test_window_where_filters_events() -> None:
    e = Engine()
    where = {"kind": "cmp", "field": "temp", "op": ">", "value": 0}
    e.add_rule(_rule({"type": "sliding", "size_ms": 10_000}, where=where))
    out = _feed(e, [(1000, 1), (2000, -5), (3000, 1)])
    assert [len(m) for m in out] == [0, 0, 1]


def test_other_stream_ignored() -> None:
    e = Engine()
    e.add_rule(_rule({"type": "sliding", "size_ms": 10_000}, stream="a"))
    assert e.on_event({"sensor_id": "s", "temp": 1}, 1000, "b") == []
    assert e.state_size() == 0


def test_non_numeric_values_ignored_never_raise() -> None:
    e = Engine()
    e.add_rule(_rule({"type": "sliding", "size_ms": 10_000}, agg="avg", op=">=", value=0))
    out = _feed(e, [(1000, "abc"), (2000, [1]), (3000, {"a": 1}), (3500, True), (3600, None)])
    assert all(m == [] for m in out)
    out = _feed(e, [(4000, 4), (5000, "6"), (6000, 6)])
    assert out[0][0].details["value"] == 4.0
    assert out[1][0].details == {"agg": "avg", "value": 4.0, "count": 1}  # "6" is text (R9)
    assert out[2][0].details == {"agg": "avg", "value": 5.0, "count": 2}


def test_missing_field_evaluates_existing_history_only() -> None:
    e = Engine()
    e.add_rule(_rule({"type": "sliding", "size_ms": 10_000}, op=">=", value=1))
    assert e.on_event({"sensor_id": "s1"}, 1000) == []  # empty history
    assert len(e.on_event({"sensor_id": "s1", "temp": 1}, 2000)) == 1
    assert len(e.on_event({"sensor_id": "s1"}, 3000)) == 1  # history non-empty


def test_rate_spans_the_numeric_entries_only() -> None:
    e = Engine()
    e.add_rule(_rule({"type": "sliding", "size_ms": 100_000}, agg="rate", op=">", value=0))
    _feed(e, [(0, "x")])
    out = _feed(e, [(2000, 1), (4000, 1)])
    # 2 values over 2000 -> 4000 ms = 1.0/s; 2.1 also spanned the "x" at 0 (0.5/s), R11 of 3.0
    assert out[1][0].details["value"] == 1.0


def test_partitions_isolated() -> None:
    e = Engine()
    e.add_rule(_rule({"type": "sliding", "size_ms": 10_000}))
    _feed(e, [(1000, 1)], "a")
    assert _feed(e, [(2000, 1)], "b") == [[]]


def test_window_has_no_deadline_and_state_is_json() -> None:
    e = Engine()
    e.add_rule(_rule({"type": "session", "gap_ms": 5000}))
    _feed(e, [(1000, 1)])
    assert e.on_watermark(10**9) == []
    json.dumps(e.snapshot())


def test_snapshot_roundtrip_with_real_window_state() -> None:
    def build() -> Engine:
        eng = Engine()
        eng.add_rule(_rule({"type": "sliding", "size_ms": 10_000}, agg="avg", op=">", value=5))
        return eng

    live = build()
    _feed(live, [(1000, 2), (2000, 4), (3000, "x"), (4000, 8)])
    snap = json.loads(json.dumps(live.snapshot()))
    restored = Engine()
    restored.restore(snap)
    for ts, v in [(5000, 20), (12_000, 9), (30_000, 1)]:
        a = live.on_event({"sensor_id": "s1", "temp": v}, ts)
        b = restored.on_event({"sensor_id": "s1", "temp": v}, ts)
        assert a == b
    assert _feed(live, [(31_000, 50)]) == _feed(restored, [(31_000, 50)])
    assert live.on_event({"sensor_id": "s1", "temp": 6}, 32_000)  # sanity: still matching


def test_snapshot_roundtrip_tumbling_and_session() -> None:
    for window in ({"type": "tumbling", "size_ms": 10_000}, {"type": "session", "gap_ms": 5000}):
        live = Engine()
        live.add_rule(_rule(window))
        _feed(live, [(1000, 1)])
        restored = Engine()
        restored.restore(json.loads(json.dumps(live.snapshot())))
        assert _feed(live, [(2000, 1)]) == _feed(restored, [(2000, 1)])
        assert len(_feed(restored, [(3000, 1)])[0]) == 1


# --- final review fix A: aggregate overflow on finite input -------------------


def test_aggregate_overflow_is_no_match_and_partition_keeps_working() -> None:
    for agg, values in (("avg", [1e308, 1e308]), ("variance", [1e308, 1e308, -1e308])):
        e = Engine()
        e.add_rule(_rule({"type": "sliding", "size_ms": 60_000}, agg=agg, op=">", value=0))
        count = _rule({"type": "sliding", "size_ms": 60_000}, agg="count", value=1)
        e.add_rule(count.model_copy(update={"id": "c"}))
        out = _feed(e, [(i, v) for i, v in enumerate(values)])
        # the overflowing aggregate never raises nor matches; the other rule is unaffected
        assert [m.rule_id for m in out[-1]] == ["c"]
        assert e.stats["rule_errors"] == 0
        # once the huge values left the window, the same partition matches again
        later = _feed(e, [(100_000, 1), (100_001, 3)])
        assert [m.rule_id for m in later[-1]] == ["w", "c"]
        json.dumps(e.snapshot(), allow_nan=False)


def test_sum_overflow_to_inf_is_no_match() -> None:
    e = Engine()
    e.add_rule(_rule({"type": "sliding", "size_ms": 60_000}, agg="sum", op=">", value=0))
    out = _feed(e, [(0, 1e308), (1, 1e308)])
    assert [m.details["value"] for m in out[0]] == [1e308]
    assert out[1] == []  # sum is inf: never emitted (details must stay strict JSON)


# ------------------------------------------------- order and values that a window leaves out
T0 = 1_700_000_000_000  # ms


def _matches(body: dict[str, Any], events: list[tuple[int, Any]]) -> list[int]:
    """The times of the matches of ``body`` on ``(ms after T0, value)`` events of one sensor, each
    after the watermark of the moment before it, and after a last watermark far ahead (closes)."""
    e = Engine()
    e.add_rule(Rule.model_validate(body | {"partition_by": ["sensor_id"]}))
    found = []
    for ts, v in events:
        found += e.on_watermark(ts - 1)
        found += e.on_event({"sensor_id": "s1", "value": v}, ts)
    found += e.on_watermark(max(ts for ts, _ in events) + 3_600_000)
    return [m.ts_ms for m in found]


EMITS = pytest.mark.parametrize("emit", ["every_event", "on_close"])


def test_non_finite_values_are_not_counted() -> None:
    body = window_rule("sliding", "value", "count", ">=", 2, size_ms=60_000)
    assert _matches(body, [(T0, 10), (T0 + 1000, "nan"), (T0 + 2000, "inf")]) == []
    assert _matches(body, [(T0, 10), (T0 + 1000, float("nan")), (T0 + 2000, 10**400)]) == []


def test_a_tumbling_window_forgets_older_buckets() -> None:
    """At every event: an event out of order, older than the last two, opens a fresh bucket."""
    body = window_rule("tumbling", "value", "sum", ">=", 10, size_ms=10_000, emit="every_event")
    events = [(T0, 5), (T0 + 25_000, 1), (T0 + 26_000, 1), (T0 + 3000, 5)]
    assert _matches(body, events) == []


def test_a_closed_bucket_opened_again_by_a_step_back_starts_empty() -> None:
    """At close: the bucket of 0 s closed (sum 5, no alert) and kept nothing, so the event of 3 s
    after the clock went back opens it again with its own value only; it closes again at 10 s."""
    body = window_rule("tumbling", "value", "sum", ">=", 10, size_ms=10_000, emit="on_close")
    events = [(T0, 5), (T0 + 25_000, 1), (T0 + 26_000, 1)]
    assert _matches(body, events + [(T0 + 3000, 5)]) == []  # not 5 + 5
    assert _matches(body, events + [(T0 + 3000, 10)]) == [T0 + 10_000]
    assert _matches(body, [(T0, 5), (T0 + 3000, 5)]) == [T0 + 10_000]  # without the close: 5 + 5


@EMITS
def test_a_session_from_time_zero_is_an_ordinary_session(emit: str) -> None:
    body = window_rule("session", "value", "count", ">=", 2, gap_ms=10_000, emit=emit)
    assert _matches(body, [(0, 1), (100_000, 1)]) == []  # the gap closed the first session
    assert _matches(body, [(0, 1), (5000, 1)]) == [5000 if emit == "every_event" else 15_000]


@pytest.mark.parametrize(
    ("kind", "emit"),
    [("sliding", "every_event"), ("session", "every_event"), ("session", "on_close")],
)
def test_an_event_older_than_the_window_is_left_out(kind: str, emit: str) -> None:
    size = {"size_ms": 10_000} if kind == "sliding" else {"gap_ms": 10_000}
    body = window_rule(kind, "value", "count", ">=", 2, **size, emit=emit)
    assert _matches(body, [(T0 + 100_000, 5), (T0, 5)]) == []

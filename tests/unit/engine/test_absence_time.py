"""Task 8: `not` steps (absence), event time, lateness and state TTL."""

import json
from typing import Any

from patternstudio.engine.engine import Engine
from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule


def _is(t: str) -> dict[str, Any]:
    return {"kind": "cmp", "field": "t", "op": "==", "value": t}


def _step(
    t: str,
    alias: str | None = None,
    mode: str = "match",
    where: dict[str, Any] | None = None,
) -> dict[str, Any]:
    event: dict[str, Any] = {"kind": "event", "where": where or _is(t)}
    if alias is not None:
        event["alias"] = alias
    return {"event": event, "mode": mode}


def _seq(
    steps: list[dict[str, Any]],
    within: int | None = None,
    partition_by: list[str] | None = None,
    **extra: Any,
) -> Rule:
    data: dict[str, Any] = {
        "id": "seq",
        "name": "Seq",
        "pattern": {"kind": "sequence", "steps": steps, "within_ms": within},
        "partition_by": partition_by or [],
    }
    data.update(extra)
    return Rule.model_validate(data)


def _hot(**extra: Any) -> Rule:
    data: dict[str, Any] = {
        "id": "hot",
        "name": "Hot",
        "pattern": {
            "kind": "event",
            "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80},
        },
        "partition_by": ["k"],
    }
    data.update(extra)
    return Rule.model_validate(data)


def _count_rule(**extra: Any) -> Rule:
    data: dict[str, Any] = {
        "id": "cnt",
        "name": "Count",
        "pattern": {
            "kind": "window",
            "window": {"type": "sliding", "size_ms": 1_000_000},
            "field": "v",
            "agg": "count",
            "op": ">=",
            "value": 1_000_000,
        },
        "partition_by": ["k"],
    }
    data.update(extra)
    return Rule.model_validate(data)


def _engine(rule: Rule, **kw: Any) -> Engine:
    e = Engine(**kw)
    e.add_rule(rule)
    return e


def _feed(e: Engine, items: list[tuple[int, str]], **fields: Any) -> list[Match]:
    return [m for ts, t in items for m in e.on_event({"t": t, **fields}, ts)]


# ------------------------------------------------------------ not between
def test_not_between_steps_kills_run() -> None:
    rule = _seq([_step("A"), _step("X", mode="not"), _step("B")])
    assert _feed(_engine(rule), [(0, "A"), (1000, "X"), (2000, "B")]) == []
    (m,) = _feed(_engine(rule), [(0, "A"), (1000, "N"), (2000, "B")])
    assert m.event_ts == {"step_0": [0], "step_2": [2000]}  # aliases keep step indexes
    # the run killed by X does not prevent a later A from matching
    (m,) = _feed(_engine(rule), [(0, "A"), (1000, "X"), (2000, "A"), (3000, "B")])
    assert m.event_ts == {"step_0": [2000], "step_2": [3000]}


def test_not_between_ignores_event_bound_by_the_run() -> None:
    # an event the run binds is never "between": B with v > 100 also satisfies the not step
    big = {"kind": "cmp", "field": "v", "op": ">", "value": 100}
    rule = _seq([_step("A"), _step("", mode="not", where=big), _step("B")])
    e = _engine(rule)
    assert e.on_event({"t": "A", "v": 0}, 0) == []
    assert len(e.on_event({"t": "B", "v": 200}, 1000)) == 1


def test_not_between_after_optional_step() -> None:
    # A, B?, not X, C: X between A and C kills the run even when B was skipped
    rule = Rule.model_validate(
        {
            "id": "seq",
            "name": "Seq",
            "pattern": {
                "kind": "sequence",
                "steps": [
                    _step("A"),
                    {**_step("B"), "quantifier": {"min": 0, "max": 1}},
                    _step("X", mode="not"),
                    _step("C"),
                ],
            },
        }
    )
    assert _feed(_engine(rule), [(0, "A"), (1, "X"), (2, "C")]) == []
    assert len(_feed(_engine(rule), [(0, "A"), (1, "B"), (2, "C")])) == 1


# ------------------------------------------------------------ trailing not
def _absent_rule(**extra: Any) -> Rule:
    return _seq([_step("A", alias="a"), _step("B", mode="not")], within=10_000, **extra)


def test_trailing_not_fires_on_watermark() -> None:
    e = _engine(_absent_rule())
    assert e.on_event({"t": "A"}, 1000) == []
    assert e.on_watermark(10_999) == []
    (m,) = e.on_watermark(11_000)  # start_ts + within_ms reached
    assert m.details == {"duration_ms": 10_000, "absent": True}
    assert m.details["absent"] is True
    assert m.ts_ms == 11_000
    assert m.events == {"a": [{"t": "A"}]}
    assert m.event_ts == {"a": [1000]}
    assert e.on_watermark(50_000) == []  # fires once
    assert e.state_size() == 0


def test_trailing_not_cancelled_by_event() -> None:
    e = _engine(_absent_rule())
    e.on_event({"t": "A"}, 1000)
    e.on_event({"t": "B"}, 11_000)  # boundary: ts - start_ts == within_ms still cancels
    assert e.on_watermark(30_000) == []
    # a B after the window does not cancel: the absence already held
    e.on_event({"t": "A"}, 40_000)
    e.on_event({"t": "B"}, 50_001)
    (m,) = e.on_watermark(50_001)
    assert m.event_ts == {"a": [40_000]}
    assert m.ts_ms == 50_000


def test_heartbeat_absent_per_device() -> None:
    hb = _step("heartbeat", alias="hb")
    rule = _seq([hb, _step("heartbeat", mode="not")], within=30_000, partition_by=["device"])
    e = _engine(rule)
    beats = [(0, "d1"), (0, "d2"), (10_000, "d1"), (20_000, "d1"), (25_000, "d2")]
    for ts, dev in beats:
        # each heartbeat cancels the device's previous run, then starts its own
        assert e.on_event({"t": "heartbeat", "device": dev}, ts) == []
    assert e.state_size() == 2
    assert e.on_watermark(49_999) == []
    (m1,) = e.on_watermark(50_000)
    assert m1.partition_key == ("d1",)
    assert m1.event_ts == {"hb": [20_000]}
    assert m1.details["absent"] is True
    (m2,) = e.on_watermark(55_000)
    assert m2.partition_key == ("d2",)
    assert m2.event_ts == {"hb": [25_000]}
    assert e.on_watermark(1_000_000) == []
    assert e.state_size() == 0


def test_order_created_without_payment() -> None:
    created = _step("order_created", alias="o")
    paid = {
        "kind": "and",
        "items": [
            _is("payment"),
            {"kind": "cmp", "field": "order_id", "op": "==", "value": {"ref": "o.order_id"}},
        ],
    }
    ten_min = 600_000
    for extra in ({"partition_by": ["order_id"]}, {"skip": "no_skip"}):  # keyed / Ref-correlated
        rule = _seq([created, _step("", mode="not", where=paid)], within=ten_min, **extra)
        e = _engine(rule)
        e.on_event({"t": "order_created", "order_id": 1}, 0)
        e.on_event({"t": "order_created", "order_id": 2}, 1000)
        e.on_event({"t": "payment", "order_id": 1}, 300_000)
        assert e.on_watermark(600_999) == []
        (m,) = e.on_watermark(601_000)
        assert m.events == {"o": [{"t": "order_created", "order_id": 2}]}
        assert m.details == {"duration_ms": ten_min, "absent": True}


def _orders_rule(**extra: Any) -> Rule:
    return _seq([_step("oc", alias="o"), _step("pay", mode="not")], within=600_000, **extra)


def test_skip_past_last_absence_keeps_runs_started_after_fired_run() -> None:
    # fix round 1 (I1): the skip cut is the fired run's last bound event, not its deadline
    e = _engine(_orders_rule())  # unpartitioned, default skip_past_last
    for i, ts in enumerate([0, 1000, 500_000], start=1):
        e.on_event({"t": "oc", "n": i}, ts)
    out = e.on_watermark(2_000_000)
    assert [m.events["o"][0]["n"] for m in out] == [1, 2, 3]
    assert [m.ts_ms for m in out] == [600_000, 601_000, 1_100_000]
    # same, with a run that is not yet due when the others fire: it must survive the cut
    e = _engine(_orders_rule())
    for i, ts in enumerate([0, 1000, 500_000], start=1):
        e.on_event({"t": "oc", "n": i}, ts)
    assert [m.events["o"][0]["n"] for m in e.on_watermark(700_000)] == [1, 2]
    assert [m.events["o"][0]["n"] for m in e.on_watermark(1_100_000)] == [3]


def test_skip_past_last_absence_drops_runs_started_before_last_event() -> None:
    # A1 A2 B: both runs are pending; the first fires and ends at B, so the run started at A2
    # (before B) overlaps it and is dropped under skip_past_last, kept under no_skip
    steps = [_step("A", alias="a"), _step("B", alias="b"), _step("X", mode="not")]
    for skip, expected in (("skip_past_last", [[0]]), ("no_skip", [[0], [1000]])):
        e = _engine(_seq(steps, within=10_000, skip=skip))
        _feed(e, [(0, "A"), (1000, "A"), (2000, "B")])
        out = e.on_watermark(100_000)
        assert [m.event_ts["a"] for m in out] == expected


def test_event_time_absence_waits_for_allowed_lateness() -> None:
    # fix round 1 (I2): event time fires at start + within + allowed_lateness
    rule = _orders_rule(time_semantics="event", allowed_lateness_ms=400_000)
    e = _engine(rule)
    e.on_event({"t": "oc"}, 0)
    assert e.on_watermark(601_000) == []  # deadline passed, lateness not yet
    assert e.on_event({"t": "pay"}, 300_000) == []  # late but accepted: cancels
    assert e.on_watermark(2_000_000) == []
    assert e.state_size() == 0

    e = _engine(rule)
    e.on_event({"t": "oc"}, 0)
    assert e.on_watermark(999_999) == []
    (m,) = e.on_watermark(1_000_000)
    assert m.ts_ms == 600_000  # the absence's own deadline, not the firing time
    assert m.details == {"duration_ms": 600_000, "absent": True}


# ------------------------------------------------------------ event time
def test_late_event_dropped() -> None:
    e = Engine()
    e.add_rule(_hot(time_semantics="event", allowed_lateness_ms=1000))
    e.add_rule(_hot(id="hot2", name="Hot 2", time_semantics="event"))
    e.on_watermark(10_000)
    assert e.on_event({"k": "s1", "temp": 90}, 8_999) == []  # < 10_000 - 1000 for both rules
    assert e.stats["late_dropped"] == 2  # once per rule that drops it
    assert e.stats["events"] == 1
    assert e.state_size() == 0


def test_late_within_allowed_lateness_kept() -> None:
    e = Engine()
    e.add_rule(_hot(time_semantics="event", allowed_lateness_ms=1000))
    e.on_watermark(10_000)
    assert len(e.on_event({"k": "s1", "temp": 90}, 9_000)) == 1  # boundary kept
    assert len(e.on_event({"k": "s1", "temp": 90}, 9_500)) == 1
    assert e.stats["late_dropped"] == 0


def test_processing_time_rule_not_subject_to_lateness() -> None:
    e = Engine()
    e.add_rule(_hot())  # processing time (default)
    e.add_rule(_hot(id="ev", name="Ev", time_semantics="event"))
    e.on_watermark(10_000)
    matches = e.on_event({"k": "s1", "temp": 90}, 0)
    assert [m.rule_id for m in matches] == ["hot"]
    assert e.stats["late_dropped"] == 1  # only the event-time rule dropped it


def test_out_of_order_event_time_sequence() -> None:
    # arrival order drives the NFA, but a run never binds (and a not step never sees) an
    # event whose ts is before the run's last bound event
    rule = _seq(
        [_step("A"), _step("X", mode="not"), _step("B")],
        within=10_000,
        time_semantics="event",
        allowed_lateness_ms=5000,
    )
    e = _engine(rule)
    e.on_watermark(10_000)
    assert e.on_event({"t": "A"}, 9000) == []
    assert e.on_event({"t": "B"}, 8000) == []  # late but allowed; happened before A
    assert e.on_event({"t": "X"}, 8500) == []  # happened before A: not "between"
    (m,) = e.on_event({"t": "B"}, 9500)
    assert m.event_ts == {"step_0": [9000], "step_2": [9500]}
    assert m.details == {"duration_ms": 500}
    assert e.on_event({"t": "A"}, 4999) == []  # beyond lateness: dropped
    assert e.stats["late_dropped"] == 1


def test_event_time_out_of_order_arrival_is_not_reordered_known_limitation() -> None:
    # KNOWN LIMITATION (spec section 9): event-time rules match in arrival order;
    # allowed_lateness only bounds dropping, it does not reorder. A true A(1000) -> B(2000)
    # arriving as B then A is missed. A reorder buffer must change this test deliberately.
    rule = _seq(
        [_step("A"), _step("B")], within=10_000, time_semantics="event", allowed_lateness_ms=5000
    )
    e = _engine(rule)
    assert e.on_event({"t": "B"}, 2000) == []
    assert e.on_event({"t": "A"}, 1000) == []
    assert e.on_watermark(100_000) == []
    assert e.stats["matches"] == 0


def test_deadline_heap_bounded_without_watermarks() -> None:
    # fix round 1 (M4): each heartbeat moves the deadline; stale heap entries are compacted
    rule = _seq([_step("hb", alias="hb"), _step("hb", mode="not")], within=30_000)
    e = _engine(rule)
    for i in range(1000):
        e.on_event({"t": "hb"}, i * 1000)
    assert len(e._deadlines["seq"]) <= 2 * e.state_size() + 64 + 1
    assert e.on_watermark(1_028_999) == []
    (m,) = e.on_watermark(1_029_000)
    assert m.event_ts == {"hb": [999_000]}


def test_non_monotonic_watermark_ignored() -> None:
    e = _engine(_hot(time_semantics="event"))
    e.on_watermark(10_000)
    assert e.on_watermark(5_000) == []
    assert e._watermark == 10_000
    assert e.on_event({"k": "s1", "temp": 90}, 7_000) == []  # still late vs 10_000
    assert e.stats["late_dropped"] == 1


# ------------------------------------------------------------ deadlines / expiry
def test_within_runs_expire_on_watermark() -> None:
    e = _engine(_seq([_step("A"), _step("B")], within=1000, skip="no_skip"))
    _feed(e, [(0, "A"), (100, "A")])
    assert e.state_size() == 1
    assert e.on_watermark(1099) == []
    assert e.stats["runs_expired"] == 1  # the run started at 0 (deadline 1000)
    assert e.on_watermark(1100) == []
    assert e.stats["runs_expired"] == 2
    assert e.state_size() == 0
    # lazy pruning in on_event is counted too
    _feed(e, [(5000, "A"), (7000, "B")])
    assert e.stats["runs_expired"] == 3


def test_non_matching_events_create_no_state() -> None:
    e = Engine()
    e.add_rule(_seq([_step("A"), _step("B")]))
    e.add_rule(_hot())
    e.add_rule(_count_rule())
    for i in range(100):
        e.on_event({"t": "noise", "k": i}, i)  # no rule retains anything for these
    assert e.state_size() == 0
    assert e._partitions == {}
    e.on_event({"t": "A", "k": 1, "v": 1}, 200)  # a sequence run and a window entry
    assert e.state_size() == 2


# ------------------------------------------------------------ TTL
def test_idle_partition_evicted() -> None:
    e = _engine(_count_rule(), state_ttl_ms=60_000)
    for i in range(10_000):
        e.on_event({"k": f"key{i}", "v": 1}, i)
    assert e.state_size() == 10_000
    assert e.on_watermark(65_000) == []  # last_seen_ts < 5000 evicted
    assert e.state_size() == 5000
    assert e.stats["evicted_partitions"] == 5000
    e.on_watermark(70_000)
    assert e.state_size() == 0
    assert len(e._partitions) == 0
    assert e.stats["evicted_partitions"] == 10_000


def test_eviction_keeps_slot_with_pending_deadline() -> None:
    e = _engine(_absent_rule(), state_ttl_ms=1000)
    e.on_event({"t": "A"}, 0)
    assert e.on_watermark(5000) == []  # idle beyond TTL, but the absence is pending
    assert e.state_size() == 1
    assert e.stats["evicted_partitions"] == 0
    (m,) = e.on_watermark(10_000)
    assert m.details["absent"] is True
    assert e.state_size() == 0


def test_eviction_keeps_cooldown_memory() -> None:
    e = _engine(_hot(cooldown_ms=10_000), state_ttl_ms=1000)
    assert len(e.on_event({"k": "s1", "temp": 90}, 0)) == 1
    e.on_watermark(5000)
    assert e.state_size() == 1  # cooldown still running
    assert e.on_event({"k": "s1", "temp": 90}, 6000) == []
    e.on_watermark(20_000)
    assert e.state_size() == 0


# ------------------------------------------------------------ snapshot
def test_snapshot_keeps_pending_absence() -> None:
    live = _engine(_absent_rule(partition_by=["k"]))
    live.on_event({"t": "A", "k": "x"}, 1000)
    live.on_event({"t": "A", "k": "y"}, 2000)
    live.on_watermark(5000)
    restored = Engine()
    restored.restore(json.loads(json.dumps(live.snapshot())))
    assert restored._watermark == 5000
    assert restored.on_watermark(4000) == []  # monotonic after restore
    a = live.on_watermark(11_000)
    b = restored.on_watermark(11_000)
    assert len(a) == 1
    assert a == b
    assert [m.partition_key for m in live.on_watermark(12_000)] == [("y",)]
    assert [m.partition_key for m in restored.on_watermark(12_000)] == [("y",)]

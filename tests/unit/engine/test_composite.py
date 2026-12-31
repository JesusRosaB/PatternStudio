"""Task 9: all_of / any_of composite patterns."""

import json
from typing import Any

import pytest

from patternstudio.engine.engine import Engine
from patternstudio.engine.match import Match, make_match_id
from patternstudio.ir.models import Rule


def _is(t: str) -> dict[str, Any]:
    return {"kind": "cmp", "field": "t", "op": "==", "value": t}


def _ev(t: str, alias: str | None = None, stream: str = "default") -> dict[str, Any]:
    node: dict[str, Any] = {"kind": "event", "where": _is(t), "stream": stream}
    if alias is not None:
        node["alias"] = alias
    return node


def _rule(pattern: dict[str, Any], **extra: Any) -> Rule:
    data: dict[str, Any] = {
        "id": "comp",
        "name": "Comp",
        "pattern": pattern,
        "partition_by": ["k"],
    }
    data.update(extra)
    return Rule.model_validate(data)


def _all(items: list[dict[str, Any]], within: int | None = None, **extra: Any) -> Rule:
    return _rule({"kind": "all_of", "items": items, "within_ms": within}, **extra)


def _any(items: list[dict[str, Any]], **extra: Any) -> Rule:
    return _rule({"kind": "any_of", "items": items}, **extra)


def _feed(engine: Engine, seq: list[tuple[str, int]], k: str = "x") -> list[Match]:
    out: list[Match] = []
    for t, ts in seq:
        out += engine.on_event({"k": k, "t": t}, ts)
    return out


def _engine(rule: Rule) -> Engine:
    e = Engine()
    e.add_rule(rule)
    return e


def test_any_of_either() -> None:
    e = _engine(_any([_ev("A", "a"), _ev("B", "b")]))
    [m1] = _feed(e, [("A", 100)])
    assert set(m1.events) == {"a"} and m1.details["branch"] == 0
    assert _feed(e, [("C", 150)]) == []
    [m2] = _feed(e, [("B", 200)])
    assert set(m2.events) == {"b"} and m2.details["branch"] == 1 and m2.ts_ms == 200


def test_any_of_emits_one_match_per_matching_child() -> None:
    both = {
        "kind": "event",
        "alias": "p",
        "where": {"kind": "cmp", "field": "v", "op": ">", "value": 1},
    }
    other = {
        "kind": "event",
        "alias": "q",
        "where": {"kind": "cmp", "field": "v", "op": ">", "value": 5},
    }
    e = _engine(_any([both, other]))
    ms = e.on_event({"k": "x", "v": 9}, 10)
    assert sorted(m.details["branch"] for m in ms) == [0, 1]
    assert {a for m in ms for a in m.events} == {"p", "q"}


def test_all_of_any_order() -> None:
    e = _engine(_all([_ev("A", "a"), _ev("B", "b")], within=1000))
    assert _feed(e, [("B", 100)]) == []
    [m] = _feed(e, [("A", 400)])
    assert set(m.events) == {"a", "b"}
    assert m.ts_ms == 400
    assert m.details == {"duration_ms": 300, "branches": 2}
    # memory reset: needs both again
    assert _feed(e, [("A", 500)]) == []
    [m2] = _feed(e, [("B", 600)])
    assert m2.details["duration_ms"] == 100


def test_all_of_within_expired() -> None:
    e = _engine(_all([_ev("A", "a"), _ev("B", "b")], within=1000))
    assert _feed(e, [("A", 0), ("B", 1001)]) == []
    # the stale A was discarded, B at 1001 remains; a fresh A completes
    [m] = _feed(e, [("A", 1500)])
    assert m.details["duration_ms"] == 499
    # exactly within_ms is kept
    e2 = _engine(_all([_ev("A", "a"), _ev("B", "b")], within=1000))
    assert len(_feed(e2, [("A", 0), ("B", 1000)])) == 1


def test_all_of_without_within_has_no_time_bound() -> None:
    e = _engine(_all([_ev("A", "a"), _ev("B", "b")]))
    assert _feed(e, [("A", 0)]) == []
    assert len(_feed(e, [("B", 10_000_000)])) == 1


def test_all_of_children_on_different_streams() -> None:
    e = _engine(_all([_ev("A", "a", stream="s1"), _ev("B", "b", stream="s2")], within=1000))
    assert e.on_event({"k": "x", "t": "A"}, 10, "s1") == []
    assert e.on_event({"k": "x", "t": "A"}, 20, "s2") == []  # wrong stream for A
    [m] = e.on_event({"k": "x", "t": "B"}, 30, "s2")
    assert set(m.events) == {"a", "b"}


def test_nested_sequence_in_all_of() -> None:
    seq = {
        "kind": "sequence",
        "within_ms": 500,
        "steps": [
            {"event": _ev("A", "a"), "mode": "match"},
            {"event": _ev("B", "b"), "mode": "match"},
        ],
    }
    e = _engine(_all([seq, _ev("C", "c")], within=2000))
    assert _feed(e, [("C", 0), ("A", 100), ("B", 300)]) != []
    e2 = _engine(_all([seq, _ev("C", "c")], within=2000))
    assert _feed(e2, [("B", 50), ("A", 100), ("C", 200)]) == []  # sequence not completed
    [m] = _feed(e2, [("B", 250)])
    assert set(m.events) == {"a", "b", "c"} and m.ts_ms == 250


def test_nested_composites_and_window_child() -> None:
    inner = {"kind": "any_of", "items": [_ev("A", "a"), _ev("B", "b")]}
    win = {
        "kind": "window",
        "window": {"type": "sliding", "size_ms": 10_000},
        "field": "v",
        "agg": "count",
        "op": ">=",
        "value": 2,
    }
    e = _engine(_all([inner, _ev("C", "c")], within=1000))
    [m] = _feed(e, [("B", 0), ("C", 5)])
    assert m.details["branches"] == 2 and set(m.events) == {"b", "c"}
    e2 = _engine(_all([win, _ev("C", "c")], within=1000))
    assert e2.on_event({"k": "x", "t": "A", "v": 1}, 0) == []
    ms = e2.on_event({"k": "x", "t": "C", "v": 1}, 10)
    assert len(ms) == 1 and "c" in ms[0].events


def test_next_deadline_min_propagation() -> None:
    seq = {
        "kind": "sequence",
        "within_ms": 1000,
        "steps": [
            {"event": _ev("A", "a"), "mode": "match"},
            {"event": _ev("X"), "mode": "not"},
        ],
    }
    rule = _all([seq, _ev("C", "c")], within=5000)
    e = _engine(rule)
    m = e._matchers["comp"]
    st = m.new_state()
    assert m.next_deadline(st) is None and m.is_empty(st)
    from patternstudio.engine.matcher import MatchContext

    ctx = MatchContext(stats={})
    assert m.on_event(st, {"k": "x", "t": "C"}, 100, "default", ctx) == []
    assert (
        m.next_deadline(st) == 5101
    )  # all_of deadline only (+1: prune when wm is strictly beyond)
    assert not m.is_empty(st)
    m.on_event(st, {"k": "x", "t": "A"}, 200, "default", ctx)
    assert m.next_deadline(st) == 1200  # trailing-not child deadline is earlier


def test_absence_child_match_propagates_on_watermark() -> None:
    seq = {
        "kind": "sequence",
        "within_ms": 1000,
        "steps": [
            {"event": _ev("A", "a"), "mode": "match"},
            {"event": _ev("X"), "mode": "not"},
        ],
    }
    e = _engine(_all([seq, _ev("C", "c")], within=5000))
    assert _feed(e, [("C", 100), ("A", 200)]) == []
    [m] = e.on_watermark(1200)
    assert set(m.events) == {"a", "c"} and m.ts_ms == 1200
    any_rule = _any([seq])
    e2 = _engine(any_rule)
    _feed(e2, [("A", 0)])
    [m2] = e2.on_watermark(1000)
    assert m2.details["branch"] == 0 and m2.details["absent"] is True


def test_all_of_memory_pruned_on_watermark_and_is_empty() -> None:
    e = _engine(_all([_ev("A", "a"), _ev("B", "b")], within=1000))
    _feed(e, [("A", 0)])
    assert e.state_size() == 1
    assert e.on_watermark(1000) == []
    assert e.state_size() == 1  # B at exactly +within could still arrive
    assert e.on_watermark(1001) == []
    assert e.state_size() == 0  # stale child match pruned, slot dropped
    _feed(e, [("B", 1500)])
    assert _feed(e, [("A", 1600)]) != []
    assert e.state_size() == 0  # reset after firing


def test_snapshot_round_trip_mid_state() -> None:
    e = _engine(_all([_ev("A", "a"), _ev("B", "b")], within=1000))
    _feed(e, [("A", 100)])
    snap = json.loads(json.dumps(e.snapshot()))
    e2 = Engine()
    e2.add_rule(_all([_ev("A", "a"), _ev("B", "b")], within=1000))
    e2.restore(snap)
    [m] = _feed(e2, [("B", 300)])
    assert set(m.events) == {"a", "b"} and m.details["duration_ms"] == 200
    [live] = _feed(e, [("B", 300)])
    assert live.match_id == m.match_id


def test_partition_isolation() -> None:
    e = _engine(_all([_ev("A", "a"), _ev("B", "b")], within=1000))
    assert _feed(e, [("A", 0)], k="p1") == []
    assert _feed(e, [("B", 10)], k="p2") == []
    assert len(_feed(e, [("B", 20)], k="p1")) == 1


def test_all_of_through_engine_with_cooldown() -> None:
    e = _engine(_all([_ev("A", "a"), _ev("B", "b")], within=1000, cooldown_ms=5000))
    assert len(_feed(e, [("A", 0), ("B", 10)])) == 1
    assert _feed(e, [("A", 100), ("B", 110)]) == []  # inside cooldown
    assert len(_feed(e, [("A", 6000), ("B", 6010)])) == 1


def test_empty_items_rejected_by_validation() -> None:
    with pytest.raises(ValueError):
        _all([])
    with pytest.raises(ValueError):
        _any([])


def test_unknown_node_kind_raises_at_add_rule(monkeypatch: pytest.MonkeyPatch) -> None:
    import patternstudio.engine.matcher as matcher_mod

    monkeypatch.delitem(matcher_mod._REGISTRY, "all_of")
    with pytest.raises(NotImplementedError, match="all_of: planned"):
        Engine().add_rule(_all([_ev("A", "a")]))


def test_all_of_event_time_grace_accepts_late_child() -> None:
    e = _engine(
        _all(
            [_ev("A", "a"), _ev("B", "b")],
            within=1000,
            allowed_lateness_ms=500,
            time_semantics="event",
        )
    )
    _feed(e, [("A", 0)])
    assert e.on_watermark(1000) == []
    assert e.state_size() == 1  # kept through the grace period
    [m] = _feed(e, [("B", 900)])  # late but accepted (900 >= 1000 - 500)
    assert m.details["duration_ms"] == 900
    e.on_watermark(5000)
    assert e.state_size() == 0


def test_all_of_event_time_memory_pruned_after_grace() -> None:
    e = _engine(
        _all(
            [_ev("A", "a"), _ev("B", "b")],
            within=1000,
            allowed_lateness_ms=500,
            time_semantics="event",
        )
    )
    _feed(e, [("A", 0)])
    e.on_watermark(1500)
    assert e.state_size() == 1
    e.on_watermark(1501)
    assert e.state_size() == 0


def test_all_of_processing_time_has_no_grace() -> None:
    e = _engine(_all([_ev("A", "a"), _ev("B", "b")], within=1000, allowed_lateness_ms=500))
    _feed(e, [("A", 0)])
    e.on_watermark(1001)
    assert e.state_size() == 0


def test_all_of_watermark_boundary_keeps_valid_pair() -> None:
    e = _engine(_all([_ev("A", "a"), _ev("B", "b")], within=1000, time_semantics="event"))
    _feed(e, [("A", 0)])
    e.on_watermark(1000)
    [m] = _feed(e, [("B", 1000)])
    assert m.details["duration_ms"] == 1000


def test_all_of_late_match_beyond_within_is_ignored() -> None:
    e = _engine(_all([_ev("A", "a"), _ev("B", "b")], within=1000))
    _feed(e, [("A", 5000)])
    assert _feed(e, [("B", 3000)]) == []  # 2000 earlier than A: must not fire
    [m] = _feed(e, [("B", 5500)])
    assert m.details["duration_ms"] == 500


def test_snapshot_is_deep_copied() -> None:
    e = _engine(_all([_ev("A", "a"), _ev("B", "b")], within=1000))
    _feed(e, [("A", 100)])
    m = e._matchers["comp"]
    state = m.new_state()
    from patternstudio.engine.matcher import MatchContext

    m.on_event(state, {"k": "x", "t": "A"}, 100, "default", MatchContext(stats={}))
    snap = m.snapshot_state(state)
    snap["last"][0]["events"]["a"][0]["t"] = "MUTATED"
    snap["last"][0]["ts"] = -1
    assert state["last"][0]["events"]["a"][0]["t"] == "A"
    assert state["last"][0]["ts"] == 100


# ------------------------------------------------------- match ids of any_of branches
def _gt(field: str, value: int, alias: str) -> dict[str, Any]:
    where = {"kind": "cmp", "field": field, "op": ">", "value": value}
    return {"kind": "event", "alias": alias, "where": where}


def test_any_of_branches_on_one_event_have_distinct_match_ids() -> None:
    e = _engine(_any([_gt("cpu", 90, "cpu"), _gt("mem", 95, "mem")]))
    cpu, mem = e.on_event({"k": "x", "cpu": 99, "mem": 99}, 10, event_id="t:0:0")
    assert (cpu.details["branch"], mem.details["branch"]) == (0, 1)
    assert cpu.event_ids == mem.event_ids
    assert cpu.match_id != mem.match_id
    # deterministic: a replay gives the same ids
    again = _engine(_any([_gt("cpu", 90, "cpu"), _gt("mem", 95, "mem")]))
    replayed = again.on_event({"k": "x", "cpu": 99, "mem": 99}, 10, event_id="t:0:0")
    assert [m.match_id for m in replayed] == [cpu.match_id, mem.match_id]


def test_nested_any_of_branches_have_distinct_match_ids() -> None:
    inner = {"kind": "any_of", "items": [_gt("a", 1, "a"), _gt("b", 1, "b")]}
    e = _engine(_any([inner, _gt("c", 1, "c")]))
    ms = e.on_event({"k": "x", "a": 9, "b": 9, "c": 9}, 10, event_id=1)
    assert [m.details["branch"] for m in ms] == [0, 0, 1]
    assert len({m.match_id for m in ms}) == 3


def test_any_of_inside_all_of_keeps_the_branch_through_a_snapshot() -> None:
    either = {"kind": "any_of", "items": [_gt("a", 1, "a"), _gt("b", 1, "b")]}

    def run(first: dict[str, Any], restore: bool) -> str:
        e = _engine(_all([either, _ev("Z", "z")]))
        assert e.on_event({"k": "x", **first}, 10, event_id=1) == []
        if restore:
            snap = json.loads(json.dumps(e.snapshot()))
            e = Engine()
            e.restore(snap)
        [m] = e.on_event({"k": "x", "t": "Z"}, 20, event_id=2)
        return m.match_id

    assert run({"a": 9}, False) == run({"a": 9}, True)
    assert run({"a": 9}, False) != run({"b": 9}, False)


def test_match_ids_without_any_of_do_not_depend_on_the_branch() -> None:
    e = _engine(_all([_ev("A", "a"), _ev("B", "b")]))
    [m] = _feed(e, [("A", 100), ("B", 200)])
    assert m.branch == ""
    assert m.match_id == make_match_id("comp", ("x",), {"a": [100], "b": [200]})

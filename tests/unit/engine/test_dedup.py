"""Predicate deduplication across stateless rules (Plan 2, Task 4)."""

import random
from typing import Any

import pytest

import patternstudio.engine.matcher as matcher_mod
from patternstudio.engine.engine import Engine, PredicateGroup, ThresholdGroup
from patternstudio.engine.match import Match
from patternstudio.engine.predicates import predicate_key
from patternstudio.ir.models import Rule

P1: dict[str, Any] = {"kind": "cmp", "field": "temp", "op": ">", "value": 80}
P2: dict[str, Any] = {"kind": "cmp", "field": "hum", "op": "<", "value": 50}


def _rule(
    rule_id: str, where: dict[str, Any] | None = None, alias: str | None = None, **kw: Any
) -> Rule:
    pattern: dict[str, Any] = {"kind": "event", "where": P1 if where is None else where}
    if alias is not None:
        pattern["alias"] = alias
    data: dict[str, Any] = {
        "id": rule_id,
        "name": rule_id,
        "pattern": pattern,
        "partition_by": ["sensor_id"],
    }
    data.update(kw)
    return Rule.model_validate(data)


def _window_rule(rule_id: str, size_ms: int = 1000, n: int = 2) -> Rule:
    return Rule.model_validate(
        {
            "id": rule_id,
            "name": rule_id,
            "pattern": {
                "kind": "window",
                "window": {"type": "sliding", "size_ms": size_ms},
                "field": "temp",
                "agg": "count",
                "op": ">=",
                "value": n,
            },
            "partition_by": ["sensor_id"],
        }
    )


def _count_compiles(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Wrap every predicate the event matcher compiles; returns a shared call counter."""
    calls = [0]
    real = matcher_mod.compile_predicate

    def counting(pred: Any) -> Any:
        inner = real(pred)

        def wrapped(event: dict[str, Any], bindings: Any) -> bool:
            calls[0] += 1
            return inner(event, bindings)

        return wrapped

    monkeypatch.setattr(matcher_mod, "compile_predicate", counting)
    return calls


def _where(where: dict[str, Any]) -> Any:
    return _rule("x", where).pattern.where  # type: ignore[union-attr]


def test_predicate_key_is_canonical() -> None:
    assert predicate_key(_where(P1)) == predicate_key(_where(dict(reversed(P1.items()))))
    assert predicate_key(None) == predicate_key(None)
    assert predicate_key(None) != predicate_key(_where(P1))
    # values that behave differently never share a key (dict order changes ``str(target)``)
    values = (1, 1.0, True, "1", [1], (1,), None, float("nan"), {"a": 1, "b": 2}, {"b": 2, "a": 1})
    keys = {
        predicate_key(_where({"kind": "cmp", "field": "f", "op": "in", "value": v})) for v in values
    }
    assert len(keys) == len(values)


def test_250_identical_predicates_evaluate_once(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = _count_compiles(monkeypatch)
    engine = Engine()
    for i in range(250):
        engine.add_rule(_rule(f"r{i:03d}"))
    assert engine.on_event({"sensor_id": "s1", "temp": 10}, 1) == []
    assert calls[0] == 1
    out = engine.on_event({"sensor_id": "s1", "temp": 90}, 2)
    assert calls[0] == 2
    assert [m.rule_id for m in out] == [f"r{i:03d}" for i in range(250)]
    assert engine.stats["matches"] == 250
    assert engine.state_size() == 0
    # every match owns its event copy
    assert len({id(m.events["_"][0]) for m in out}) == 250


def test_group_matches_keep_insertion_order_with_interleaved_rules(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _count_compiles(monkeypatch)
    engine = Engine()
    engine.add_rule(_rule("A", P1))
    engine.add_rule(_rule("B", P2))
    engine.add_rule(_rule("C", P1, alias="x"))
    engine.add_rule(_window_rule("W", n=1))
    engine.add_rule(_rule("D", P2))
    engine.add_rule(_rule("E", P1))
    ev = {"sensor_id": "s1", "temp": 90, "hum": 10}
    out = engine.on_event(ev, 1)
    assert [m.rule_id for m in out] == ["A", "B", "C", "W", "D", "E"]
    assert calls[0] == 2  # one evaluation per distinct predicate
    by_id = {m.rule_id: m for m in out}
    assert by_id["C"].events == {"x": [ev]} and by_id["C"].event_ts == {"x": [1]}
    assert by_id["A"].events == {"_": [ev]}
    assert by_id["A"].match_id != by_id["E"].match_id
    # only the P2 group matches
    out = engine.on_event({"sensor_id": "s1", "temp": 10, "hum": 10}, 2)
    assert [m.rule_id for m in out] == ["B", "W", "D"]


def test_dedup_does_not_merge_different_lateness_or_partition_by(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _count_compiles(monkeypatch)
    engine = Engine()
    engine.add_rule(_rule("late0", time_semantics="event", allowed_lateness_ms=0))
    engine.add_rule(_rule("late500", time_semantics="event", allowed_lateness_ms=500))
    engine.add_rule(_rule("proc", time_semantics="processing", allowed_lateness_ms=0))
    engine.add_rule(_rule("by_site", partition_by=["site"], time_semantics="event"))
    engine.on_watermark(1000)
    ev = {"sensor_id": "s1", "site": "north", "temp": 90}
    out = engine.on_event(ev, 800)  # late for late0 and by_site, accepted by late500 and proc
    assert [m.rule_id for m in out] == ["late500", "proc"]
    assert engine.stats["late_dropped"] == 2
    assert calls[0] == 2
    out = engine.on_event(ev, 1000)
    assert [m.rule_id for m in out] == ["late0", "late500", "proc", "by_site"]
    assert [m.partition_key for m in out] == [("s1",), ("s1",), ("s1",), ("north",)]
    assert calls[0] == 2 + 4


def test_dedup_group_survives_upsert_of_one_member(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = _count_compiles(monkeypatch)
    engine = Engine()
    for rid in "ABC":
        engine.add_rule(_rule(rid, P1))
    hot = {"sensor_id": "s1", "temp": 90, "hum": 90}
    assert [m.rule_id for m in engine.on_event(hot, 1)] == ["A", "B", "C"]
    engine.add_rule(_rule("B", P2))  # B leaves the group, keeps its position
    calls[0] = 0
    assert [m.rule_id for m in engine.on_event(hot, 2)] == ["A", "C"]
    assert calls[0] == 2
    engine.add_rule(_rule("B", P1))  # back in the group, still between A and C
    assert [m.rule_id for m in engine.on_event(hot, 3)] == ["A", "B", "C"]
    engine.add_rule(_rule("B", P1).model_copy(update={"enabled": False}))
    assert [m.rule_id for m in engine.on_event(hot, 4)] == ["A", "C"]
    engine.remove_rule("A")
    engine.add_rule(_rule("B", P1, cooldown_ms=10))  # stateful now: out of the group
    calls[0] = 0
    assert [m.rule_id for m in engine.on_event(hot, 5)] == ["B", "C"]
    assert calls[0] == 2
    engine.remove_rule("C")
    assert engine.on_event(hot, 6) == []  # B cools down until 15
    assert [m.rule_id for m in engine.on_event(hot, 15)] == ["B"]


def test_group_counts_errors_per_rule(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(pred: Any) -> Any:
        def raising(event: dict[str, Any], bindings: Any) -> bool:
            raise RuntimeError("boom")

        return raising

    engine = Engine()
    monkeypatch.setattr(matcher_mod, "compile_predicate", boom)
    engine.add_rule(_rule("A"))
    engine.add_rule(_rule("B"))  # same group as A: one failing evaluation, two rule errors
    monkeypatch.undo()
    engine.add_rule(_rule("C", P2))
    out = engine.on_event({"sensor_id": "s1", "temp": 90, "hum": 10}, 1)
    assert [m.rule_id for m in out] == ["C"]
    assert engine.stats["rule_errors"] == 2
    assert engine.stats["matches"] == 1


# ------------------------------------------------------------------ differential check
_PREDICATES: list[dict[str, Any]] = [
    P1,
    P2,
    {"kind": "cmp", "field": "temp", "op": ">", "value": 80.0},  # behaves like P1, own key
    {"kind": "cmp", "field": "site", "op": "in", "value": ["north", "east"]},
    {"kind": "and", "items": [P1, {"kind": "cmp", "field": "site", "op": "==", "value": "north"}]},
    {"kind": "not", "item": P2},
]


def _random_rule(rng: random.Random, rule_id: str) -> Rule:
    if rng.random() < 0.15:
        return _window_rule(rule_id, size_ms=rng.choice([50, 200]), n=rng.choice([1, 2]))
    kw: dict[str, Any] = {}
    if rng.random() < 0.3:
        kw["time_semantics"] = "event"
        kw["allowed_lateness_ms"] = rng.choice([0, 20])
    if rng.random() < 0.1:
        kw["cooldown_ms"] = 30
    if rng.random() < 0.2:
        kw["partition_by"] = ["site"]
    if rng.random() < 0.05:
        kw["enabled"] = False
    alias = rng.choice([None, None, "x"])
    return _rule(rule_id, rng.choice(_PREDICATES), alias=alias, **kw)


@pytest.mark.parametrize("seed", range(10))
def test_dedup_matches_one_engine_per_rule(seed: int) -> None:
    """The deduplicating engine equals, event by event, one isolated engine per rule."""
    rng = random.Random(seed)
    engine = Engine()
    ref: dict[str, Engine] = {}  # insertion order mirrors engine._rules
    counted = ("matches", "late_dropped", "rule_errors")
    retired = dict.fromkeys(counted, 0)  # stats of reference engines of removed rules
    ids = [f"r{i}" for i in range(30)]
    for rid in rng.sample(ids, 20):
        rule = _random_rule(rng, rid)
        engine.add_rule(rule)
        ref[rid] = Engine()
        ref[rid].add_rule(rule)
    sizes = [
        len(step.members)
        for steps in engine._dispatch.values()
        for _, step in steps
        if isinstance(step, (PredicateGroup, ThresholdGroup))  # both share one evaluation
    ]
    assert max(sizes) > 1  # the scenario really exercises shared predicates
    ts = 0
    wm: int | None = None
    for _ in range(300):
        roll = rng.random()
        if roll < 0.03:  # upsert (keeps position) or add (goes last)
            rid = rng.choice(ids)
            rule = _random_rule(rng, rid)
            engine.add_rule(rule)
            if rid not in ref:
                ref[rid] = Engine()
                if wm is not None:
                    ref[rid].on_watermark(wm)  # same time as the engine under test
            ref[rid].add_rule(rule)
            continue
        if roll < 0.05:
            rid = rng.choice(ids)
            engine.remove_rule(rid)
            gone = ref.pop(rid, None)
            if gone is not None:
                for name in counted:
                    retired[name] += gone.stats[name]
            continue
        if roll < 0.12:
            ts += rng.randint(0, 40)
            wm = ts
            got = engine.on_watermark(ts)
            want: list[Match] = []
            for e in ref.values():
                want.extend(e.on_watermark(ts))
            assert got == want
            continue
        ev_ts = ts - rng.randint(0, 40)  # some events are late for event-time rules
        ev = {
            "sensor_id": rng.choice(["s1", "s2"]),
            "site": rng.choice(["north", "south", "east"]),
            "temp": rng.choice([10, 80, 85, 99]),
            "hum": rng.choice([20, 60]),
        }
        got = engine.on_event(dict(ev), ev_ts)
        want = []
        for e in ref.values():
            want.extend(e.on_event(dict(ev), ev_ts))
        assert got == want
        ts += 1
    for name in counted:
        assert engine.stats[name] == retired[name] + sum(e.stats[name] for e in ref.values())
    assert engine.state_size() == sum(e.state_size() for e in ref.values())

"""Numeric threshold index for single-comparison stateless rules (Plan 2, Task 5)."""

from __future__ import annotations

import random
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

import patternstudio.engine.engine as engine_mod
import patternstudio.engine.matcher as matcher_mod
import patternstudio.engine.threshold_index as ti
from patternstudio.engine.engine import Engine, ThresholdGroup
from patternstudio.engine.match import Match
from patternstudio.engine.predicates import compare
from patternstudio.engine.threshold_index import INDEX_OPS, ThresholdIndex, event_number
from patternstudio.ir.models import Rule

OPS = sorted(INDEX_OPS)
HUGE = 10**400  # float() overflows
BOUNDARIES = [0.0, -0.0, 1.0, -1.0, 1e-9, -1e-9, 5e-324, 1.7976931348623157e308, 0.5, 2.0, 80.0]

thresholds = st.one_of(
    st.sampled_from(BOUNDARIES),
    st.integers(min_value=-5, max_value=5).map(float),
    st.floats(allow_nan=False, allow_infinity=False),
)
values = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(min_value=-6, max_value=6),
    st.integers(),
    st.sampled_from([HUGE, -HUGE, 2**53 + 1, 10**20]),
    st.floats(),  # NaN and +/-inf included
    st.sampled_from(BOUNDARIES),
    st.sampled_from(
        ["5", " 1e3 ", "nan", "-inf", "inf", "1_000", "abc", "", "0x10", "1e400", "-0", "True"]
    ),
    st.text(max_size=4),
    st.sampled_from([[1], {"a": 1}, (1,), Decimal("1e5000"), Decimal("nan"), object()]),
)


def _linear(entries: list[tuple[int, str, float]], value: Any) -> list[int]:
    return sorted(i for i, op, t in entries if compare(value, op, t))


def _indexed(index: ThresholdIndex, value: Any) -> list[int]:
    number = event_number(value)
    return [] if number is None else index.matching(number)


@settings(max_examples=400, deadline=None)
@given(
    terms=st.lists(st.tuples(st.sampled_from(OPS), thresholds), max_size=30),
    probes=st.lists(values, min_size=1, max_size=10),
    seed=st.integers(0, 2**16),
)
def test_index_equals_linear_scan_hypothesis(
    terms: list[tuple[str, float]], probes: list[Any], seed: int
) -> None:
    rng = random.Random(seed)
    ids = rng.sample(range(10 * len(terms) + 1), len(terms))  # arbitrary, not sorted
    entries = [(i, op, t) for i, (op, t) in zip(ids, terms, strict=True)]
    if entries and rng.random() < 0.5:  # many exact duplicates / ties
        entries += [(max(ids) + 1 + k, op, t) for k, (_, op, t) in enumerate(entries)]
    index = ThresholdIndex(entries)
    thresholds_seen = [t for _, _, t in entries]
    for value in [*probes, *thresholds_seen, *(str(t) for t in thresholds_seen)]:
        assert _indexed(index, value) == _linear(entries, value), value


def test_index_ties_and_boundaries() -> None:
    entries = [(0, ">", 1.0), (1, ">=", 1.0), (2, "<", 1.0), (3, "<=", 1.0), (4, ">", 1.0)]
    index = ThresholdIndex(entries)
    assert index.matching(1.0) == [1, 3]
    assert index.matching(1.0 + 1e-15) == [0, 1, 4]
    assert index.matching(0.0) == [2, 3]
    assert index.matching(float("inf")) == [0, 1, 4]
    assert index.matching(float("-inf")) == [2, 3]
    assert index.matching(float("nan")) == []
    assert ThresholdIndex([]).matching(3.0) == []


# ------------------------------------------------------------------ engine level
def _rule(rule_id: str, where: dict[str, Any] | None, **kw: Any) -> Rule:
    data: dict[str, Any] = {
        "id": rule_id,
        "name": rule_id,
        "pattern": {"kind": "event", "where": where},
        "partition_by": ["sensor_id"],
    }
    data.update(kw)
    return Rule.model_validate(data)


def _cmp(field: str, op: str, value: Any) -> dict[str, Any]:
    return {"kind": "cmp", "field": field, "op": op, "value": value}


def _window_rule(rule_id: str) -> Rule:
    return Rule.model_validate(
        {
            "id": rule_id,
            "name": rule_id,
            "pattern": {
                "kind": "window",
                "window": {"type": "sliding", "size_ms": 100},
                "field": "temp",
                "agg": "count",
                "op": ">=",
                "value": 2,
            },
            "partition_by": ["sensor_id"],
        }
    )


def _threshold_groups(engine: Engine) -> list[ThresholdGroup]:
    return [
        step
        for steps in engine._dispatch.values()
        for _, step in steps
        if isinstance(step, ThresholdGroup)
    ]


def _linear_engine(monkeypatch: pytest.MonkeyPatch) -> Engine:
    with monkeypatch.context() as m:
        m.setattr(ti, "INDEX_ENABLED", False)
        return Engine()


def test_index_updates_on_upsert_remove() -> None:
    engine = Engine()
    engine.add_rule(_rule("a", _cmp("temp", ">", 10)))
    engine.add_rule(_rule("b", _cmp("temp", ">", 20)))
    engine.add_rule(_rule("c", _cmp("temp", "<", 5)))
    ev = {"sensor_id": "s1", "temp": 15}
    assert [m.rule_id for m in engine.on_event(ev, 1)] == ["a"]
    [group] = _threshold_groups(engine)
    assert [rule.id for _, rule, _ in group.members] == ["a", "b", "c"]
    engine.add_rule(_rule("b", _cmp("temp", ">", 12)))  # replaced threshold, same position
    assert [m.rule_id for m in engine.on_event(ev, 2)] == ["a", "b"]
    engine.add_rule(_rule("c", _cmp("temp", ">=", 15)))  # replaced operator
    assert [m.rule_id for m in engine.on_event(ev, 3)] == ["a", "b", "c"]
    engine.add_rule(_rule("a", _cmp("temp", ">", 10), enabled=False))  # disabled: out
    assert [m.rule_id for m in engine.on_event(ev, 4)] == ["b", "c"]
    engine.add_rule(_rule("a", _cmp("temp", ">", 10)))  # re-enabled at its old position
    assert [m.rule_id for m in engine.on_event(ev, 5)] == ["a", "b", "c"]
    engine.remove_rule("b")
    assert [m.rule_id for m in engine.on_event(ev, 6)] == ["a", "c"]
    engine.add_rule(_rule("b", _cmp("temp", ">", 0)))  # re-added: now last
    assert [m.rule_id for m in engine.on_event(ev, 7)] == ["a", "c", "b"]
    engine.add_rule(_rule("c", _cmp("temp", ">=", 15), cooldown_ms=5))  # stateful: out
    [group] = _threshold_groups(engine)
    assert [rule.id for _, rule, _ in group.members] == ["a", "b"]
    assert [m.rule_id for m in engine.on_event(ev, 8)] == ["a", "c", "b"]
    engine.remove_rule("a")  # one predicate left: plain predicate group, no index
    assert _threshold_groups(engine) == []
    assert [m.rule_id for m in engine.on_event(ev, 20)] == ["c", "b"]  # c cooled down
    assert engine.stats["matches"] == 1 + 2 + 3 + 2 + 3 + 2 + 3 + 3 + 2
    assert engine.state_size() == 1  # only the cooldown rule keeps a slot


def test_index_respects_lateness_errors_and_alias(monkeypatch: pytest.MonkeyPatch) -> None:
    engine = Engine()
    late = {"time_semantics": "event", "allowed_lateness_ms": 0}
    engine.add_rule(_rule("a", _cmp("temp", ">", 10), **late))
    engine.add_rule(_rule("b", _cmp("temp", ">", 20), **late))
    engine.add_rule(
        Rule.model_validate(
            {
                "id": "c",
                "name": "c",
                "pattern": {"kind": "event", "alias": "x", "where": _cmp("temp", "<", 50)},
                "partition_by": ["sensor_id"],
                **late,
            }
        )
    )
    assert len(_threshold_groups(engine)) == 1
    engine.on_watermark(100)
    ev = {"sensor_id": "s1", "temp": 30}
    assert engine.on_event(ev, 99) == []
    assert engine.stats["late_dropped"] == 3
    out = engine.on_event(ev, 100)
    assert [m.rule_id for m in out] == ["a", "b", "c"]
    assert out[2].events == {"x": [ev]} and out[0].events == {"_": [ev]}
    assert len({m.match_id for m in out}) == 3

    def boom(self: Any, event: dict[str, Any], ts_ms: int) -> Any:
        if self.alias == "x":
            raise RuntimeError("boom")
        return real_bind(self, event, ts_ms)

    real_bind = matcher_mod.EventMatcher.bind
    monkeypatch.setattr(matcher_mod.EventMatcher, "bind", boom)
    assert [m.rule_id for m in engine.on_event(ev, 101)] == ["a", "b"]
    assert engine.stats["rule_errors"] == 1


class _BadFloat(float):  # a number (R9 reads no other type as one) whose conversion fails
    def __float__(self) -> float:
        raise RuntimeError("boom")


def test_index_counts_unexpected_conversion_errors_per_rule(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rules = [_rule(f"r{i}", _cmp("temp", ">", i)) for i in range(4)]
    indexed, linear = Engine(), _linear_engine(monkeypatch)
    for rule in rules:
        indexed.add_rule(rule)
        linear.add_rule(rule)
    assert _threshold_groups(indexed) and not _threshold_groups(linear)
    for engine in (indexed, linear):
        assert engine.on_event({"sensor_id": "s", "temp": _BadFloat(1.0)}, 1) == []
        assert engine.stats["rule_errors"] == 4


_FIELDS = ["temp", "hum"]
_THRESHOLDS = [-1, 0, 0.0, 1, 2.5, 10, 10.0, 50, 80, 99, 1e-9, -0.0]


def _random_rule(rng: random.Random, rule_id: str) -> Rule:
    kw: dict[str, Any] = {}
    if rng.random() < 0.2:
        kw["time_semantics"] = "event"
        kw["allowed_lateness_ms"] = rng.choice([0, 20])
    if rng.random() < 0.1:
        kw["partition_by"] = ["site"]
    if rng.random() < 0.02:
        kw["enabled"] = False
    roll = rng.random()
    if roll < 0.9:
        where = _cmp(rng.choice(_FIELDS), rng.choice(OPS), rng.choice(_THRESHOLDS))
        if rng.random() < 0.03:
            kw["cooldown_ms"] = 30
        if rng.random() < 0.1:
            kw["pattern"] = {"kind": "event", "alias": "x", "where": where}
        return _rule(rule_id, where, **kw)
    if roll < 0.93:
        return _window_rule(rule_id)
    odd = rng.choice(
        [
            _cmp("temp", "==", 10),
            # a text, boolean or infinite target is refused by validation since 3.0 (R10)
            _cmp("temp", ">", HUGE),  # float() overflows: never matches
            _cmp("temp", "between", [0, 50]),
            {"kind": "and", "items": [_cmp("temp", ">", 10), _cmp("hum", "<", 50)]},
            None,
        ]
    )
    return _rule(rule_id, odd, **kw)


_EVENT_VALUES: list[Any] = [
    None, -5, 0, 0.0, -0.0, 1, 2.5, 10, 10.0, 49.9, 50, 80, 99, 100, 1e-9,
    True, False, "50", " 10 ", "abc", "nan", "inf", float("nan"), float("inf"),
    float("-inf"), HUGE, [1], {"a": 1},
]  # fmt: skip


def _dump(matches: list[Match]) -> list[tuple[Any, ...]]:
    return [(m.rule_id, m.match_id, m.ts_ms, m.partition_key, repr(m.events)) for m in matches]


@pytest.mark.parametrize("seed", range(2))
def test_engine_with_1000_threshold_rules_matches_linear_engine(
    seed: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    rng = random.Random(seed)
    indexed, linear = Engine(), _linear_engine(monkeypatch)
    ids = [f"r{i:04d}" for i in range(1100)]
    for rid in ids[:1000]:
        rule = _random_rule(rng, rid)
        indexed.add_rule(rule)
        linear.add_rule(rule)
    sizes = [len(g.members) for g in _threshold_groups(indexed)]
    assert sizes and max(sizes) > 100
    assert _threshold_groups(linear) == []
    ts = 0
    total = 0
    for _ in range(150):
        roll = rng.random()
        if roll < 0.08:  # upsert (keeps position) or add (goes last)
            rule = _random_rule(rng, rng.choice(ids))
            indexed.add_rule(rule)
            linear.add_rule(rule)
            continue
        if roll < 0.12:
            rid = rng.choice(ids)
            indexed.remove_rule(rid)
            linear.remove_rule(rid)
            continue
        if roll < 0.16:
            ts += rng.randint(0, 40)
            assert _dump(indexed.on_watermark(ts)) == _dump(linear.on_watermark(ts))
            continue
        ev: dict[str, Any] = {
            "sensor_id": rng.choice(["s1", "s2"]),
            "site": rng.choice(["north", "south"]),
        }
        for field in _FIELDS:
            if rng.random() < 0.9:
                ev[field] = rng.choice(_EVENT_VALUES)
        ev_ts = ts - rng.randint(0, 40)  # some events are late for event-time rules
        got = indexed.on_event(dict(ev), ev_ts)
        want = linear.on_event(dict(ev), ev_ts)
        assert _dump(got) == _dump(want)
        assert got == want
        total += len(got)
        ts += 1
    assert total > 1000
    assert indexed.stats == linear.stats
    assert indexed.snapshot() == linear.snapshot()


# ------------------------------------------------------------------ lazy dispatch rebuild
def test_bulk_add_rule_rebuilds_dispatch_lazily(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = [0]
    real = engine_mod._build_dispatch

    def counting(*args: Any) -> Any:
        calls[0] += 1
        return real(*args)

    monkeypatch.setattr(engine_mod, "_build_dispatch", counting)
    rules = [_rule(f"r{i:04d}", _cmp("temp", ">", i % 97)) for i in range(1000)]
    engine = Engine()
    for rule in rules:
        engine.add_rule(rule)
    assert calls[0] == 0  # no rebuild per add_rule
    out = engine.on_event({"sensor_id": "s", "temp": 50}, 1)
    assert calls[0] == 1
    assert [m.rule_id for m in out] == [r.id for r in rules if r.id and int(r.id[1:]) % 97 < 50]
    engine.on_event({"sensor_id": "s", "temp": 50}, 2)
    engine.on_watermark(5)
    assert calls[0] == 1  # clean table reused
    engine.remove_rule("r0000")
    engine.on_watermark(6)  # watermark also sees the rebuilt table
    assert calls[0] == 2


def test_add_rule_still_raises_at_add_time(monkeypatch: pytest.MonkeyPatch) -> None:
    engine = Engine()
    engine.add_rule(_rule("ok", _cmp("temp", ">", 1)))

    def broken(rule: Rule, node: Any) -> Any:
        raise ValueError("bad rule")

    monkeypatch.setitem(matcher_mod._REGISTRY, "event", broken)
    with pytest.raises(ValueError, match="bad rule"):
        engine.add_rule(_rule("bad", _cmp("temp", ">", 1)))
    monkeypatch.undo()
    assert [m.rule_id for m in engine.on_event({"sensor_id": "s", "temp": 5}, 1)] == ["ok"]
    assert "bad" not in engine.snapshot()["partitions"]
    assert [r["id"] for r in engine.snapshot()["rules"]] == ["ok"]


class _Float(float):
    pass


class _Int(int):
    pass


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (2.5, 2.5),
        (7, 7.0),
        (10**400, None),  # float() overflows
        (True, None),
        (None, None),
        ("5", None),
        (_Float(1.5), 1.5),
        (_Int(3), 3.0),
    ],
)
def test_event_number_of_every_kind_of_value(value: Any, expected: float | None) -> None:
    number = event_number(value)
    assert number == expected and (number is None or type(number) is float)

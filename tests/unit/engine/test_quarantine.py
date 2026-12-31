"""Plan 3 Task 6: engine strict mode, slot quarantine and guarded TTL eviction."""

import json
from dataclasses import dataclass, field
from typing import Any

import pytest

import patternstudio.engine.matcher as matcher_mod
from patternstudio.engine.engine import STAT_NAMES, Engine
from patternstudio.engine.match import RawMatch
from patternstudio.engine.matcher import MatchContext
from patternstudio.ir.models import Rule


def _rule(rule_id: str = "stub", threshold: int = 80) -> Rule:
    return Rule.model_validate(
        {
            "id": rule_id,
            "name": rule_id,
            "pattern": {
                "kind": "event",
                "where": {"kind": "cmp", "field": "temp", "op": ">", "value": threshold},
            },
            "partition_by": ["sensor_id"],
        }
    )


@dataclass
class _Control:
    """Shared switches of the stub matcher (``raise_on`` holds the failing methods)."""

    raise_on: set[str] = field(default_factory=set)
    wm_calls: int = 0
    arms: bool = True  # whether an event sets a deadline


@dataclass(frozen=True)
class _StubMatcher:
    """Each event arms a deadline 100 ms later; ``on_watermark`` either raises or succeeds
    without touching the state (so the slot is re-armed with the same deadline)."""

    control: _Control

    @property
    def streams(self) -> frozenset[str]:
        return frozenset({"default"})

    def new_state(self) -> dict[str, Any]:
        return {"deadline": None}

    def on_event(
        self,
        state: dict[str, Any],
        event: dict[str, Any],
        ts_ms: int,
        stream: str,
        ctx: MatchContext,
    ) -> list[RawMatch]:
        if "on_event" in self.control.raise_on:
            raise RuntimeError("on_event boom")
        state["deadline"] = ts_ms + 100 if self.control.arms else None
        return []

    def on_watermark(self, state: dict[str, Any], ts_ms: int, ctx: MatchContext) -> list[RawMatch]:
        self.control.wm_calls += 1
        if "on_watermark" in self.control.raise_on:
            raise RuntimeError("on_watermark boom")
        return []

    def next_deadline(self, state: dict[str, Any]) -> int | None:
        if "next_deadline" in self.control.raise_on:
            raise RuntimeError("next_deadline boom")
        deadline: int | None = state["deadline"]
        return deadline

    def is_empty(self, state: dict[str, Any]) -> bool:
        return False

    def snapshot_state(self, state: dict[str, Any]) -> dict[str, Any]:
        return dict(state)

    def restore_state(self, data: dict[str, Any]) -> dict[str, Any]:
        return dict(data)


@pytest.fixture
def control(monkeypatch: pytest.MonkeyPatch) -> _Control:
    ctl = _Control()
    monkeypatch.setitem(matcher_mod._REGISTRY, "event", lambda rule, node: _StubMatcher(ctl))
    return ctl


def _armed_engine(control: _Control, **kwargs: Any) -> Engine:
    engine = Engine(**kwargs)
    engine.add_rule(_rule())
    engine.on_event({"sensor_id": "s1", "temp": 90}, 0)  # deadline 100
    assert engine.state_size() == 1
    return engine


def test_quarantine_after_three_consecutive_watermark_failures(control: _Control) -> None:
    engine = _armed_engine(control)
    control.raise_on.add("on_watermark")
    for i, wm in enumerate((100, 101, 102), start=1):
        assert engine.on_watermark(wm) == []
        assert engine.stats["rule_errors"] == i
    assert control.wm_calls == 3
    assert engine.state_size() == 0  # dropped
    assert engine.stats["quarantined_slots"] == 1
    # never re-armed: later watermarks do not call the matcher again
    engine.on_watermark(10_000)
    assert control.wm_calls == 3
    assert engine.stats["rule_errors"] == 3
    # survives a snapshot round trip (unknown counters are kept by restore)
    restored = Engine()
    restored.restore(json.loads(json.dumps(engine.snapshot())))
    assert restored.stats["quarantined_slots"] == 1


def test_quarantine_counter_reset_on_success(control: _Control) -> None:
    engine = _armed_engine(control)
    wm = 100
    for raising in (True, True, False, True, True):
        if raising:
            control.raise_on.add("on_watermark")
        else:
            control.raise_on.discard("on_watermark")
        engine.on_watermark(wm)
        wm += 1
    assert engine.state_size() == 1  # never three failures in a row
    assert "quarantined_slots" not in engine.stats
    control.raise_on.add("on_watermark")
    engine.on_watermark(wm)
    assert engine.state_size() == 0
    assert engine.stats["quarantined_slots"] == 1


def test_quarantine_after_is_configurable(control: _Control) -> None:
    engine = _armed_engine(control, quarantine_after=1)
    control.raise_on.add("on_watermark")
    engine.on_watermark(100)
    assert engine.state_size() == 0
    assert engine.stats["quarantined_slots"] == 1
    for bad in (0, -1, True, 1.5):
        with pytest.raises(ValueError, match="quarantine_after"):
            Engine(quarantine_after=bad)


def test_evict_survives_raising_next_deadline(control: _Control) -> None:
    control.arms = False  # a slot with a deadline is not looked at before it
    engine = Engine(state_ttl_ms=10)
    engine.add_rule(_rule())
    engine.on_event({"sensor_id": "s1", "temp": 90}, 0)
    control.raise_on.add("next_deadline")
    engine.on_watermark(50)  # the TTL pass (cutoff 40) asks it
    assert engine.state_size() == 0  # dropped, not crashed
    assert engine.stats["rule_errors"] == 1
    assert engine.stats["evicted_partitions"] == 0

    strict = Engine(state_ttl_ms=10, strict=True)
    control.raise_on.clear()
    strict.add_rule(_rule())
    strict.on_event({"sensor_id": "s1", "temp": 90}, 0)
    control.raise_on.add("next_deadline")
    with pytest.raises(RuntimeError, match="next_deadline boom"):
        strict.on_watermark(50)


def test_strict_mode_raises_engine_errors(control: _Control) -> None:
    lax = Engine()
    lax.add_rule(_rule())
    control.raise_on.add("on_event")
    assert lax.on_event({"sensor_id": "s1", "temp": 90}, 0) == []
    assert lax.stats["rule_errors"] == 1

    strict = Engine(strict=True)
    assert strict.strict is True
    strict.add_rule(_rule())
    with pytest.raises(RuntimeError, match="on_event boom"):
        strict.on_event({"sensor_id": "s1", "temp": 90}, 0)

    control.raise_on.clear()
    strict.on_event({"sensor_id": "s1", "temp": 90}, 0)
    control.raise_on.add("on_watermark")
    with pytest.raises(RuntimeError, match="on_watermark boom"):
        strict.on_watermark(100)


def test_strict_mode_raises_on_stateless_rules(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(self: Any, event: dict[str, Any], ts_ms: int) -> list[RawMatch]:
        raise RuntimeError("bind boom")

    lax, strict = Engine(), Engine(strict=True)
    for engine in (lax, strict):
        engine.add_rule(_rule())  # real stateless event matcher (predicate group path)
    monkeypatch.setattr(matcher_mod.EventMatcher, "bind", boom)
    assert lax.on_event({"sensor_id": "s1", "temp": 90}, 0) == []
    assert lax.stats["rule_errors"] == 1
    with pytest.raises(RuntimeError, match="bind boom"):
        strict.on_event({"sensor_id": "s1", "temp": 90}, 0)


def test_default_engine_behaviour_unchanged(control: _Control) -> None:
    engine = Engine()
    assert engine.strict is False
    engine.add_rule(_rule("stub"))
    control.raise_on.add("on_event")
    for ts in (1, 2):
        assert engine.on_event({"sensor_id": "s1", "temp": 90}, ts) == []
    # the stats keys are exactly the historical ones: nothing new appears by default
    assert set(engine.stats) == set(STAT_NAMES)
    assert engine.stats["rule_errors"] == 2
    assert engine.stats["events"] == 2
    snap = engine.snapshot()
    assert set(snap["stats"]) == set(STAT_NAMES)
    # a raising on_watermark below the threshold isolates, never raises
    control.raise_on = {"on_watermark"}
    control.raise_on.discard("on_event")
    engine.on_event({"sensor_id": "s2", "temp": 90}, 3)  # arms deadline 103
    assert engine.on_watermark(103) == []
    assert engine.stats["rule_errors"] == 3
    assert engine.state_size() >= 1

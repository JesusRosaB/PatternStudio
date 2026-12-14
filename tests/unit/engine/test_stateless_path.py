"""Per-stream dispatch table and the stateless fast path (Plan 2, Task 3)."""

import json
from dataclasses import dataclass
from typing import Any, ClassVar

import pytest

import patternstudio.engine.matcher as matcher_mod
from patternstudio.engine.engine import Engine
from patternstudio.engine.match import RawMatch
from patternstudio.engine.matcher import EventMatcher, MatchContext
from patternstudio.ir.models import Rule


def _rule(rule_id: str = "hot", threshold: int = 80, **overrides: Any) -> Rule:
    data: dict[str, Any] = {
        "id": rule_id,
        "name": rule_id,
        "pattern": {
            "kind": "event",
            "where": {"kind": "cmp", "field": "temp", "op": ">", "value": threshold},
        },
        "partition_by": ["sensor_id"],
    }
    data.update(overrides)
    return Rule.model_validate(data)


def _window_rule(rule_id: str = "win") -> Rule:
    return Rule.model_validate(
        {
            "id": rule_id,
            "name": rule_id,
            "pattern": {
                "kind": "window",
                "window": {"type": "sliding", "size_ms": 10_000},
                "field": "temp",
                "agg": "count",
                "op": ">=",
                "value": 1,
            },
            "partition_by": ["sensor_id"],
        }
    )


def test_event_matcher_is_stateless() -> None:
    m = matcher_mod.build_matcher(_rule())
    assert isinstance(m, EventMatcher)
    assert m.stateless is True
    [r] = m.match_stateless({"sensor_id": "s1", "temp": 90}, 5, "default")
    assert r.ts_ms == 5 and r.events == {"_": [{"sensor_id": "s1", "temp": 90}]}
    assert m.match_stateless({"temp": 10}, 5, "default") == []


def test_stateless_rule_creates_no_slot() -> None:
    engine = Engine()
    engine.add_rule(_rule())
    assert len(engine.on_event({"sensor_id": "s1", "temp": 90}, 1)) == 1
    assert engine.on_event({"sensor_id": "s2", "temp": 10}, 2) == []
    assert engine.state_size() == 0
    assert engine._partitions == {}
    assert engine.stats["events"] == 2
    assert engine.stats["matches"] == 1


def test_stateless_snapshot_has_no_partitions() -> None:
    engine = Engine()
    engine.add_rule(_rule())
    engine.on_event({"sensor_id": "s1", "temp": 90}, 1)
    snap = json.loads(json.dumps(engine.snapshot()))
    assert snap["partitions"] == {}
    restored = Engine()
    restored.restore(snap)
    assert restored.stats == engine.stats
    assert restored.state_size() == 0
    ev = {"sensor_id": "s1", "temp": 95}
    [a] = engine.on_event(ev, 2)
    [b] = restored.on_event(ev, 2)
    assert a == b
    assert restored.snapshot() == engine.snapshot()


def test_cooldown_rule_stays_stateful() -> None:
    engine = Engine()
    engine.add_rule(_rule(cooldown_ms=1000))
    ev = {"sensor_id": "s1", "temp": 90}
    assert len(engine.on_event(ev, 1000)) == 1
    assert engine.state_size() == 1
    assert engine.on_event(ev, 1500) == []
    assert engine.on_event(ev, 1999) == []
    assert len(engine.on_event(ev, 2000)) == 1
    assert engine.stats["matches"] == 2
    assert engine.snapshot()["partitions"]["hot"][0]["last_match_ts"] == 2000


def test_stateless_respects_event_time_lateness() -> None:
    engine = Engine()
    engine.add_rule(_rule(time_semantics="event", allowed_lateness_ms=100))
    engine.on_watermark(1000)
    ev = {"sensor_id": "s1", "temp": 90}
    assert engine.on_event(ev, 899) == []  # 899 < 1000 - 100: late
    assert engine.stats["late_dropped"] == 1
    assert len(engine.on_event(ev, 900)) == 1  # boundary: accepted
    assert engine.stats["late_dropped"] == 1
    assert engine.stats["events"] == 2
    # processing-time rules skip the check
    proc = Engine()
    proc.add_rule(_rule())
    proc.on_watermark(1000)
    assert len(proc.on_event(ev, 0)) == 1
    assert proc.stats["late_dropped"] == 0


@dataclass(frozen=True)
class _RaisingStateless:
    """Test-only stateless matcher whose ``match_stateless`` always raises."""

    stateless: ClassVar[bool] = True

    @property
    def streams(self) -> frozenset[str]:
        return frozenset({"default"})

    def match_stateless(self, event: dict[str, Any], ts_ms: int, stream: str) -> list[RawMatch]:
        raise RuntimeError("boom")

    def new_state(self) -> dict[str, Any]:
        return {}

    def on_event(
        self,
        state: dict[str, Any],
        event: dict[str, Any],
        ts_ms: int,
        stream: str,
        ctx: MatchContext,
    ) -> list[RawMatch]:
        raise RuntimeError("boom")

    def next_deadline(self, state: dict[str, Any]) -> int | None:
        return None

    def on_watermark(self, state: dict[str, Any], ts_ms: int, ctx: MatchContext) -> list[RawMatch]:
        return []

    def is_empty(self, state: dict[str, Any]) -> bool:
        return True

    def snapshot_state(self, state: dict[str, Any]) -> dict[str, Any]:
        return {}

    def restore_state(self, data: dict[str, Any]) -> dict[str, Any]:
        return {}


def test_stateless_matcher_error_isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    engine = Engine()
    monkeypatch.setitem(matcher_mod._REGISTRY, "event", lambda rule, node: _RaisingStateless())
    engine.add_rule(_rule("broken"))
    monkeypatch.undo()
    engine.add_rule(_rule("ok"))
    [m] = engine.on_event({"sensor_id": "s1", "temp": 90}, 1)
    assert m.rule_id == "ok"
    assert engine.stats["rule_errors"] == 1
    assert engine.stats["matches"] == 1
    assert engine.state_size() == 0


def test_partition_key_only_computed_for_matches(monkeypatch: pytest.MonkeyPatch) -> None:
    import patternstudio.engine.engine as engine_mod

    calls: list[Any] = []
    real = engine_mod.partition_key

    def spy(event: dict[str, Any], fields: Any) -> Any:
        calls.append(event)
        return real(event, fields)

    monkeypatch.setattr(engine_mod, "partition_key", spy)
    engine = Engine()
    engine.add_rule(_rule())
    engine.on_event({"sensor_id": "s1", "temp": 10}, 1)
    assert calls == []
    [m] = engine.on_event({"sensor_id": "s1", "temp": 90}, 2)
    assert m.partition_key == ("s1",)
    assert len(calls) == 1


def test_dispatch_updates_on_upsert_remove_disable() -> None:
    engine = Engine()
    engine.add_rule(_rule(threshold=80))
    ev = {"sensor_id": "s1", "temp": 50}
    assert engine.on_event(ev, 1) == []
    engine.add_rule(_rule(threshold=40))  # replaced threshold takes effect on the next event
    assert [m.rule_id for m in engine.on_event(ev, 2)] == ["hot"]
    rule = _rule(threshold=40)
    engine.add_rule(rule.model_copy(update={"enabled": False}))  # disabled copy never fires
    assert engine.on_event(ev, 3) == []
    engine.add_rule(rule)  # re-enabled
    assert len(engine.on_event(ev, 4)) == 1
    engine.remove_rule("hot")  # removed rule never fires
    assert engine.on_event(ev, 5) == []
    assert engine._dispatch == {}
    # a rule moved to another stream by upsert leaves the old stream
    engine.add_rule(_rule(threshold=40))
    engine.add_rule(
        _rule(
            pattern={
                "kind": "event",
                "stream": "other",
                "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 40},
            }
        )
    )
    assert engine.on_event(ev, 6) == []
    assert len(engine.on_event(ev, 7, stream="other")) == 1
    assert engine.stats["events"] == 7


def test_match_order_is_insertion_order_mixed_stateless_and_stateful() -> None:
    engine = Engine()
    engine.add_rule(_rule("a"))
    engine.add_rule(_window_rule("b"))
    engine.add_rule(_rule("c", cooldown_ms=10))
    engine.add_rule(_rule("d"))
    engine.add_rule(_window_rule("e"))
    ev = {"sensor_id": "s1", "temp": 90}
    assert [m.rule_id for m in engine.on_event(ev, 1)] == ["a", "b", "c", "d", "e"]
    engine.add_rule(_rule("a"))  # upsert keeps the original position (dict order)
    assert [m.rule_id for m in engine.on_event(ev, 100)] == ["a", "b", "c", "d", "e"]
    engine.remove_rule("a")
    engine.add_rule(_rule("a"))  # re-added: now last
    assert [m.rule_id for m in engine.on_event(ev, 200)] == ["b", "c", "d", "e", "a"]


def test_restore_rebuilds_dispatch() -> None:
    src = Engine()
    src.add_rule(_rule("x", threshold=10))
    src.add_rule(_rule("y", enabled=False))
    good = json.loads(json.dumps(src.snapshot()))

    engine = Engine()
    engine.add_rule(_rule("live"))
    dispatch_before = engine._dispatch
    bad = json.loads(json.dumps(good))
    bad["stats"]["events"] = "x"
    with pytest.raises(ValueError, match="invalid snapshot"):
        engine.restore(bad)
    assert engine._dispatch is dispatch_before
    assert [m.rule_id for m in engine.on_event({"sensor_id": "s", "temp": 90}, 1)] == ["live"]

    engine.restore(good)
    ev = {"sensor_id": "s", "temp": 50}
    assert [m.rule_id for m in engine.on_event(ev, 2)] == ["x"]  # y disabled, live gone
    assert engine.state_size() == 0

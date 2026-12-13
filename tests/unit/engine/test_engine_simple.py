import json
from typing import Any

import pytest

from patternstudio.engine.engine import Engine
from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule


def _rule(**overrides: Any) -> Rule:
    data: dict[str, Any] = {
        "id": "hot",
        "name": "Hot sensor",
        "severity": "warning",
        "pattern": {
            "kind": "event",
            "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80},
        },
        "partition_by": ["sensor_id"],
    }
    data.update(overrides)
    return Rule.model_validate(data)


def _window_rule(**overrides: Any) -> Rule:
    data: dict[str, Any] = {
        "id": "avg_hot",
        "name": "Average hot",
        "pattern": {
            "kind": "window",
            "window": {"type": "sliding", "size_ms": 10_000},
            "field": "temp",
            "agg": "count",
            "op": ">=",
            "value": 2,
        },
        "partition_by": ["sensor_id"],
    }
    data.update(overrides)
    return Rule.model_validate(data)


def test_simple_rule_matches() -> None:
    engine = Engine()
    engine.add_rule(_rule())
    ev = {"sensor_id": "s1", "temp": 90}
    matches = engine.on_event(ev, 1000)
    assert len(matches) == 1
    m = matches[0]
    assert isinstance(m, Match)
    assert m.rule_id == "hot"
    assert m.rule_name == "Hot sensor"
    assert m.severity == "warning"
    assert m.ts_ms == 1000
    assert m.partition_key == ("s1",)
    assert m.events == {"_": [ev]}
    assert m.event_ts == {"_": [1000]}
    assert engine.stats["events"] == 1
    assert engine.stats["matches"] == 1


def test_alias_used_when_present() -> None:
    engine = Engine()
    engine.add_rule(
        _rule(
            pattern={
                "kind": "event",
                "alias": "a",
                "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80},
            }
        )
    )
    [m] = engine.on_event({"sensor_id": "s1", "temp": 90}, 1)
    assert list(m.events) == ["a"]


def test_no_match() -> None:
    engine = Engine()
    engine.add_rule(_rule())
    assert engine.on_event({"sensor_id": "s1", "temp": 70}, 1000) == []
    assert engine.stats["matches"] == 0


def test_stream_filter() -> None:
    engine = Engine()
    engine.add_rule(
        _rule(
            pattern={
                "kind": "event",
                "stream": "temps",
                "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80},
            }
        )
    )
    assert engine.on_event({"sensor_id": "s1", "temp": 90}, 1) == []
    assert len(engine.on_event({"sensor_id": "s1", "temp": 90}, 2, stream="temps")) == 1


def test_partitioning_isolated() -> None:
    engine = Engine()
    engine.add_rule(_rule(cooldown_ms=10_000))
    assert len(engine.on_event({"sensor_id": "s1", "temp": 90}, 1000)) == 1
    # s2 is not affected by s1's cooldown
    [m] = engine.on_event({"sensor_id": "s2", "temp": 95}, 1001)
    assert m.partition_key == ("s2",)
    assert engine.on_event({"sensor_id": "s1", "temp": 90}, 1002) == []
    assert engine.state_size() == 2


def test_missing_partition_field_uses_none() -> None:
    engine = Engine()
    engine.add_rule(_rule())
    [m] = engine.on_event({"temp": 90}, 1)
    assert m.partition_key == (None,)


def test_disabled_rule_skipped() -> None:
    engine = Engine()
    engine.add_rule(_rule(enabled=False))
    assert engine.on_event({"sensor_id": "s1", "temp": 90}, 1000) == []
    assert engine.state_size() == 0


def test_cooldown_suppresses() -> None:
    engine = Engine()
    engine.add_rule(_rule(cooldown_ms=1000))
    ev = {"sensor_id": "s1", "temp": 90}
    assert len(engine.on_event(ev, 1000)) == 1
    assert engine.on_event(ev, 1500) == []
    assert engine.on_event(ev, 1999) == []
    assert len(engine.on_event(ev, 2000)) == 1  # boundary: ts >= last + cooldown allowed
    assert engine.stats["matches"] == 2


def test_matches_from_all_rules() -> None:
    engine = Engine()
    engine.add_rule(_rule())
    engine.add_rule(_rule(id="hot2", name="Hot 2"))
    matches = engine.on_event({"sensor_id": "s1", "temp": 90}, 1)
    assert sorted(m.rule_id for m in matches) == ["hot", "hot2"]


def test_match_id_deterministic() -> None:
    ids = []
    for _ in range(2):
        engine = Engine()
        engine.add_rule(_rule())
        [m] = engine.on_event({"sensor_id": "s1", "temp": 90}, 1234)
        ids.append(m.match_id)
    assert ids[0] == ids[1]
    assert len(ids[0]) == 40
    engine = Engine()
    engine.add_rule(_rule())
    [other] = engine.on_event({"sensor_id": "s1", "temp": 90}, 1235)
    assert other.match_id != ids[0]


def test_unimplemented_node_kind_raises_at_add_rule() -> None:
    engine = Engine()
    seq = _rule(
        pattern={
            "kind": "sequence",
            "steps": [{"event": {"alias": "a"}}, {"event": {"alias": "b"}}],
        }
    )
    with pytest.raises(NotImplementedError, match="sequence: planned"):
        engine.add_rule(seq)


def test_upsert_discards_cooldown_state() -> None:
    engine = Engine()
    engine.add_rule(_rule(cooldown_ms=10_000))
    ev = {"sensor_id": "s1", "temp": 90}
    assert len(engine.on_event(ev, 1000)) == 1
    assert engine.on_event(ev, 2000) == []
    engine.add_rule(_rule(cooldown_ms=10_000))  # upsert -> cooldown memory gone
    assert engine.state_size() == 0
    assert len(engine.on_event(ev, 3000)) == 1


def test_remove_rule_frees_cooldown_state() -> None:
    engine = Engine()
    engine.add_rule(_rule(cooldown_ms=10_000))
    for i in range(5):
        engine.on_event({"sensor_id": f"s{i}", "temp": 90}, 1000 + i)
    assert engine.state_size() == 5
    engine.remove_rule("hot")
    assert engine.state_size() == 0
    assert "hot" not in engine._partitions
    assert engine.on_event({"sensor_id": "s1", "temp": 90}, 2000) == []
    engine.remove_rule("unknown")  # no-op


@pytest.mark.xfail(strict=False, reason="needs window matcher (Task 6)")
def test_upsert_discards_old_state() -> None:
    engine = Engine()
    engine.add_rule(_window_rule())
    assert engine.on_event({"sensor_id": "s1", "temp": 1}, 1000) == []
    engine.add_rule(_window_rule())  # old window contents must be gone
    assert engine.on_event({"sensor_id": "s1", "temp": 1}, 2000) == []
    assert len(engine.on_event({"sensor_id": "s1", "temp": 1}, 3000)) == 1


@pytest.mark.xfail(strict=False, reason="needs window matcher (Task 6)")
def test_remove_rule_frees_state() -> None:
    engine = Engine()
    engine.add_rule(_window_rule())
    for i in range(100):
        engine.on_event({"sensor_id": f"s{i}", "temp": 1}, 1000 + i)
    assert engine.state_size() == 100
    engine.remove_rule("avg_hot")
    assert engine.state_size() == 0
    assert engine._partitions == {}


def test_snapshot_restore_roundtrip() -> None:
    engine = Engine()
    engine.add_rule(_rule(cooldown_ms=1000))
    ev = {"sensor_id": "s1", "temp": 90}
    engine.on_event(ev, 1000)
    snap = json.loads(json.dumps(engine.snapshot()))

    restored = Engine()
    restored.restore(snap)
    assert restored.stats == engine.stats
    assert restored.state_size() == engine.state_size()
    # cooldown memory survived the roundtrip
    assert restored.on_event(ev, 1500) == []
    assert engine.on_event(ev, 1500) == []
    [a] = engine.on_event(ev, 2000)
    [b] = restored.on_event(ev, 2000)
    assert a == b


def test_on_watermark_no_matches_for_event_rules() -> None:
    engine = Engine()
    engine.add_rule(_rule())
    engine.on_event({"sensor_id": "s1", "temp": 90}, 1)
    assert engine.on_watermark(10_000) == []
    assert engine.stats == {"events": 1, "matches": 1, "late_dropped": 0, "evicted_partitions": 0}

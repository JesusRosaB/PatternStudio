import json
from dataclasses import dataclass
from typing import Any

import pytest

import patternstudio.engine.matcher as matcher_mod
from patternstudio.engine.engine import Engine
from patternstudio.engine.match import Match, RawMatch
from patternstudio.engine.matcher import MatchContext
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


def test_unregistered_node_kind_raises_at_add_rule(monkeypatch: pytest.MonkeyPatch) -> None:
    # every IR kind is implemented now; simulate a kind without a factory
    monkeypatch.delitem(matcher_mod._REGISTRY, "all_of")
    composite = _rule(
        pattern={
            "kind": "all_of",
            "items": [{"kind": "event", "alias": "a"}, {"kind": "event", "alias": "b"}],
        }
    )
    with pytest.raises(NotImplementedError, match="all_of: planned"):
        Engine().add_rule(composite)


def test_upsert_discards_cooldown_state() -> None:
    engine = Engine()
    engine.add_rule(_rule(cooldown_ms=10_000))
    ev = {"sensor_id": "s1", "temp": 90}
    assert len(engine.on_event(ev, 1000)) == 1
    assert engine.on_event(ev, 2000) == []
    assert engine.add_rule(_rule(cooldown_ms=10_000)) == "kept"  # equal: the cooldown stays
    assert engine.state_size() == 1 and engine.on_event(ev, 2500) == []
    changed = _rule(cooldown_ms=10_000, name="Hot")
    assert engine.add_rule(changed) == "replaced"  # upsert -> cooldown memory gone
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


def test_upsert_discards_old_state() -> None:
    engine = Engine()
    engine.add_rule(_window_rule())
    assert engine.on_event({"sensor_id": "s1", "temp": 1}, 1000) == []
    changed = _window_rule().model_copy(update={"name": "renamed"})
    assert engine.add_rule(changed) == "replaced"  # old window contents must be gone
    assert engine.on_event({"sensor_id": "s1", "temp": 1}, 2000) == []
    assert len(engine.on_event({"sensor_id": "s1", "temp": 1}, 3000)) == 1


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


def test_restore_fills_missing_stats_and_keeps_unknown_ones() -> None:
    engine = Engine()
    engine.add_rule(_rule())
    snap = json.loads(json.dumps(engine.snapshot()))
    snap["stats"] = {"matches": 7, "custom_counter": 3}  # "events" etc. missing

    restored = Engine()
    restored.restore(snap)
    assert restored.stats == {
        "events": 0,
        "matches": 7,
        "late_dropped": 0,
        "evicted_partitions": 0,
        "rule_errors": 0,
        "custom_counter": 3,
    }
    assert len(restored.on_event({"sensor_id": "s1", "temp": 90}, 1)) == 1  # no KeyError
    restored.on_watermark(5)
    assert restored.stats["events"] == 1
    assert restored.stats["matches"] == 8


def test_on_watermark_no_matches_for_event_rules() -> None:
    engine = Engine()
    engine.add_rule(_rule())
    engine.on_event({"sensor_id": "s1", "temp": 90}, 1)
    assert engine.on_watermark(10_000) == []
    assert engine.stats == {
        "events": 1,
        "matches": 1,
        "late_dropped": 0,
        "evicted_partitions": 0,
        "rule_errors": 0,
    }


# --- fix round 1: non-scalar partition values -------------------------------


@pytest.mark.parametrize("value", [["a", "b"], {"z": 1, "a": [1, 2]}])
def test_non_scalar_partition_value_matches(value: Any) -> None:
    engine = Engine()
    # cooldown keeps the slot alive (an event rule's state is empty; Task 8 drops such slots)
    engine.add_rule(_rule(cooldown_ms=1))
    engine.add_rule(_rule(id="hot2", name="Hot 2", partition_by=[]))
    matches = engine.on_event({"sensor_id": value, "temp": 90}, 1000)
    assert sorted(m.rule_id for m in matches) == ["hot", "hot2"]
    [m] = [m for m in matches if m.rule_id == "hot"]
    assert m.partition_key == (json.dumps(value, sort_keys=True, separators=(",", ":")),)
    # equal values (dict key order irrelevant) land in the same partition
    engine.on_event({"sensor_id": json.loads(json.dumps(value)), "temp": 90}, 1001)
    assert len(engine._partitions["hot"]) == 1


@pytest.mark.parametrize("value", [["a", "b"], {"z": 1, "a": [1, 2]}])
def test_non_scalar_partition_value_survives_snapshot(value: Any) -> None:
    engine = Engine()
    engine.add_rule(_rule(cooldown_ms=1000))
    ev = {"sensor_id": value, "temp": 90}
    engine.on_event(ev, 1000)
    restored = Engine()
    restored.restore(json.loads(json.dumps(engine.snapshot())))
    assert restored.state_size() == 1
    assert restored.on_event(ev, 1500) == []  # same partition -> cooldown kept
    [a] = engine.on_event(ev, 2000)
    [b] = restored.on_event(ev, 2000)
    assert a.match_id == b.match_id
    assert a.partition_key == b.partition_key


def test_restore_rejects_partitions_of_unknown_rule() -> None:
    engine = Engine()
    engine.add_rule(_rule(cooldown_ms=1000))  # cooldown memory keeps a slot to snapshot
    engine.on_event({"sensor_id": "s1", "temp": 90}, 1)
    snap = engine.snapshot()
    assert snap["partitions"]["hot"]
    snap["rules"] = []
    with pytest.raises(ValueError, match="unknown rule"):
        Engine().restore(snap)


def test_emitted_match_not_affected_by_caller_mutation() -> None:
    engine = Engine()
    engine.add_rule(_rule())
    ev = {"sensor_id": "s1", "temp": 90}
    [m] = engine.on_event(ev, 1)
    ev["temp"] = 0
    assert m.events["_"][0]["temp"] == 90


# --- fix round 1: matcher protocol (context counters, deadlines) ------------


@dataclass(frozen=True)
class _DeadlineMatcher:
    """Test-only matcher: each event arms a deadline 100 ms later; fires on watermark."""

    @property
    def streams(self) -> frozenset[str]:
        return frozenset({"default"})

    def new_state(self) -> dict[str, Any]:
        return {"deadline": None, "wm_calls": 0}

    def on_event(
        self,
        state: dict[str, Any],
        event: dict[str, Any],
        ts_ms: int,
        stream: str,
        ctx: MatchContext,
    ) -> list[RawMatch]:
        state["deadline"] = ts_ms + 100
        ctx.incr("test_armed")
        return []

    def on_watermark(self, state: dict[str, Any], ts_ms: int, ctx: MatchContext) -> list[RawMatch]:
        state["wm_calls"] += 1
        state["deadline"] = None
        ctx.incr("test_fired")
        return [RawMatch(ts_ms=ts_ms, events={}, event_ts={}, details={"absent": True})]

    def next_deadline(self, state: dict[str, Any]) -> int | None:
        deadline: int | None = state["deadline"]
        return deadline

    def is_empty(self, state: dict[str, Any]) -> bool:
        return False  # keep the slot: tests read wm_calls from it

    def snapshot_state(self, state: dict[str, Any]) -> dict[str, Any]:
        return dict(state)

    def restore_state(self, data: dict[str, Any]) -> dict[str, Any]:
        return dict(data)


@pytest.fixture
def deadline_engine(monkeypatch: pytest.MonkeyPatch) -> Engine:
    # monkeypatch restores the real "event" factory after the test: no leaking registration
    monkeypatch.setitem(matcher_mod._REGISTRY, "event", lambda rule, node: _DeadlineMatcher())
    engine = Engine()
    engine.add_rule(_rule())
    return engine


def _wm_calls(engine: Engine) -> int:
    return sum(slot.state["wm_calls"] for slot in engine._partitions["hot"].values())


def test_matcher_counters_go_to_engine_stats(deadline_engine: Engine) -> None:
    deadline_engine.on_event({"sensor_id": "s1"}, 1000)
    deadline_engine.on_event({"sensor_id": "s2"}, 1000)
    assert deadline_engine.stats["test_armed"] == 2


def test_on_watermark_only_called_when_deadline_due(deadline_engine: Engine) -> None:
    engine = deadline_engine
    engine.on_event({"sensor_id": "s1"}, 1000)  # deadline 1100
    engine.on_event({"sensor_id": "s2"}, 1050)  # deadline 1150
    assert engine.on_watermark(1099) == []
    assert _wm_calls(engine) == 0
    [m] = engine.on_watermark(1100)  # deadline reached (equal fires)
    assert m.partition_key == ("s1",)
    assert m.details == {"absent": True}
    assert _wm_calls(engine) == 1
    assert [x.partition_key for x in engine.on_watermark(10_000)] == [("s2",)]
    assert engine.on_watermark(20_000) == []  # no deadlines left -> no calls
    assert _wm_calls(engine) == 2
    assert engine.stats["test_fired"] == 2


def test_context_counters_after_restore(deadline_engine: Engine) -> None:
    deadline_engine.on_event({"sensor_id": "s1"}, 1000)
    restored = Engine()
    restored.restore(json.loads(json.dumps(deadline_engine.snapshot())))
    assert restored.stats["test_armed"] == 1
    restored.on_event({"sensor_id": "s1"}, 2000)
    assert restored.stats["test_armed"] == 2
    assert len(restored.on_watermark(2100)) == 1


def test_event_matcher_has_no_deadline() -> None:
    m = matcher_mod.build_matcher(_rule())
    state = m.new_state()
    ctx = MatchContext({})
    m.on_event(state, {"temp": 90}, 1, "default", ctx)
    assert m.next_deadline(state) is None


# --- final review fix A: per-rule exception isolation ------------------------


@dataclass(frozen=True)
class _RaisingMatcher(_DeadlineMatcher):
    """Test-only matcher whose ``on_event`` always raises."""

    def on_event(
        self,
        state: dict[str, Any],
        event: dict[str, Any],
        ts_ms: int,
        stream: str,
        ctx: MatchContext,
    ) -> list[RawMatch]:
        raise RuntimeError("boom")


def test_raising_matcher_does_not_break_other_rules(monkeypatch: pytest.MonkeyPatch) -> None:
    engine = Engine()
    monkeypatch.setitem(matcher_mod._REGISTRY, "event", lambda rule, node: _RaisingMatcher())
    engine.add_rule(_rule(id="broken"))  # built with the raising matcher
    monkeypatch.undo()  # real event matcher for the next rule
    engine.add_rule(_rule(id="ok"))
    for ts in (1, 2):
        [m] = engine.on_event({"sensor_id": "s1", "temp": 90}, ts)
        assert m.rule_id == "ok"
    assert engine.stats["rule_errors"] == 2
    assert engine.stats["matches"] == 2
    # the broken rule's slot was settled (kept: is_empty is False), not left half-processed
    assert list(engine._partitions["broken"]) == [("s1",)]
    assert engine.on_watermark(10_000) == []  # nothing armed by the failed calls


# --- final review fix B: atomic, validating restore --------------------------


def _seq_rule(rule_id: str) -> Rule:
    return Rule.model_validate(
        {
            "id": rule_id,
            "name": rule_id,
            "pattern": {
                "kind": "sequence",
                "within_ms": 1000,
                "steps": [
                    {
                        "event": {
                            "alias": "a",
                            "where": {"kind": "cmp", "field": "t", "op": ">", "value": 1},
                        }
                    },
                    {
                        "event": {
                            "alias": "b",
                            "where": {"kind": "cmp", "field": "t", "op": "<", "value": 0},
                        }
                    },
                ],
            },
            "partition_by": ["k"],
        }
    )


def _foreign_snapshot() -> dict[str, Any]:
    other = Engine()
    other.add_rule(_seq_rule("s"))
    other.on_event({"k": "a", "t": 5}, 0)
    snap: dict[str, Any] = json.loads(json.dumps(other.snapshot()))
    return snap


def _corrupt(path: str) -> dict[str, Any]:
    snap = _foreign_snapshot()
    part = snap["partitions"]["s"][0]
    if path == "stats":
        snap["stats"]["events"] = "x"
    elif path == "stats_bool":
        snap["stats"]["events"] = True
    elif path == "run_missing_start_ts":
        part["state"]["runs"][0].pop("start_ts")
    elif path == "runs_str":
        part["state"]["runs"] = "abc"
    elif path == "watermark":
        snap["watermark"] = "x"
    elif path == "last_seen_ts":
        part["last_seen_ts"] = "x"
    elif path == "last_match_ts":
        part["last_match_ts"] = 1.5
    elif path == "duplicate_rule":
        snap["rules"].append(snap["rules"][0])
    elif path == "missing_stats":
        del snap["stats"]
    return snap


@pytest.mark.parametrize(
    "path",
    [
        "stats",
        "stats_bool",
        "run_missing_start_ts",
        "runs_str",
        "watermark",
        "last_seen_ts",
        "last_match_ts",
        "duplicate_rule",
        "missing_stats",
    ],
)
def test_failed_restore_leaves_engine_unchanged(path: str) -> None:
    live = Engine()
    live.add_rule(_seq_rule("live"))
    live.on_event({"k": "z", "t": 5}, 0)
    live.on_watermark(10)
    before = live.snapshot()
    twin = Engine()
    twin.restore(json.loads(json.dumps(before)))
    with pytest.raises(ValueError, match="invalid snapshot"):
        live.restore(_corrupt(path))
    assert live.snapshot() == before
    # behaviour unchanged too: same match, same deadlines as an untouched copy
    [m] = live.on_event({"k": "z", "t": -1}, 20)
    assert m.rule_id == "live"
    assert live.on_event({"k": "y", "t": 5}, 30) == twin.on_event({"k": "y", "t": 5}, 30) == []
    assert [x.match_id for x in twin.on_event({"k": "z", "t": -1}, 20)] == [m.match_id]
    assert live.on_watermark(5000) == twin.on_watermark(5000)
    assert live.snapshot() == twin.snapshot()


def test_restore_of_valid_foreign_snapshot_still_works() -> None:
    e = Engine()
    e.add_rule(_seq_rule("live"))
    e.restore(_foreign_snapshot())
    assert [m.rule_id for m in e.on_event({"k": "a", "t": -1}, 10)] == ["s"]


# --- final review fix E: last_match_ts never moves backwards ----------------


def test_absence_match_does_not_move_last_match_ts_backwards() -> None:
    def is_t(t: str) -> dict[str, Any]:
        return {"kind": "cmp", "field": "t", "op": "==", "value": t}

    rule = Rule.model_validate(
        {
            "id": "mix",
            "name": "mix",
            "pattern": {
                "kind": "any_of",
                "items": [
                    {"kind": "event", "alias": "b", "where": is_t("B")},
                    {
                        "kind": "sequence",
                        "within_ms": 1000,
                        "steps": [
                            {"event": {"alias": "a", "where": is_t("A")}},
                            {"event": {"where": is_t("X")}, "mode": "not"},
                        ],
                    },
                ],
            },
        }
    )
    engine = Engine()
    engine.add_rule(rule)
    assert engine.on_event({"t": "A"}, 0) == []  # absence armed: fires at 0 + 1000
    assert engine.on_event({"t": "A"}, 3000) == []  # second run keeps the slot alive
    [b] = engine.on_event({"t": "B"}, 5000)
    [absent] = engine.on_watermark(1000)
    assert (b.ts_ms, absent.ts_ms) == (5000, 1000)
    assert engine._partitions["mix"][()].last_match_ts == 5000
    assert engine.snapshot()["partitions"]["mix"][0]["last_match_ts"] == 5000


def test_reads_the_streams_of_enabled_rules() -> None:
    engine = Engine()
    assert not engine.reads("default")
    engine.add_rule(_rule())
    assert engine.reads("default")
    assert not engine.reads("doors")
    engine.add_rule(_rule(enabled=False))
    assert not engine.reads("default")

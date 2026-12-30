"""Task 2 (Plan 3): per-partition engine runtime and snapshot stores."""

import json
import os
from pathlib import Path
from typing import Any

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule
from patternstudio.runtime import (
    FileSnapshotStore,
    MemorySnapshotStore,
    PartitionRuntime,
    RuleUpdate,
    SnapshotStore,
)

from ..timing import within

TOPIC = "t"
PART = 3


# ------------------------------------------------------------------ rules
def _is(t: str) -> dict[str, Any]:
    return {"kind": "cmp", "field": "t", "op": "==", "value": t}


def _step(t: str, mode: str = "match") -> dict[str, Any]:
    return {"event": {"kind": "event", "where": _is(t)}, "mode": mode}


def _seq_rule(rule_id: str = "seq", within: int = 5000) -> Rule:
    return Rule.model_validate(
        {
            "id": rule_id,
            "name": rule_id,
            "pattern": {
                "kind": "sequence",
                "steps": [_step("A"), _step("B")],
                "within_ms": within,
            },
            "partition_by": ["k"],
        }
    )


def _absent_rule() -> Rule:
    return Rule.model_validate(
        {
            "id": "absent",
            "name": "absent",
            "pattern": {
                "kind": "sequence",
                "steps": [_step("A"), _step("B", mode="not")],
                "within_ms": 3000,
            },
            "partition_by": ["k"],
        }
    )


def _window_rule() -> Rule:
    return Rule.model_validate(
        {
            "id": "win",
            "name": "win",
            "pattern": {
                "kind": "window",
                "window": {"type": "sliding", "size_ms": 2000},
                "field": "v",
                "agg": "avg",
                "op": ">",
                "value": 0.5,
            },
            "partition_by": ["k"],
        }
    )


def _hot_rule(rule_id: str = "hot", threshold: float = 0.9) -> Rule:
    return Rule.model_validate(
        {
            "id": rule_id,
            "name": rule_id,
            "pattern": {
                "kind": "event",
                "where": {"kind": "cmp", "field": "v", "op": ">", "value": threshold},
            },
            "partition_by": ["k"],
        }
    )


def _all_rules() -> dict[str, Rule]:
    rules = [_seq_rule(), _absent_rule(), _window_rule(), _hot_rule()]
    return {r.id: r for r in rules}


# ------------------------------------------------------------------ driving
Item = tuple[str, int, dict[str, Any]]  # ("event"|"wm", ts, event)


def _drive(rt: PartitionRuntime, items: list[Item]) -> list[Match]:
    out: list[Match] = []
    for kind, ts, event in items:
        if kind == "wm":
            out.extend(rt.advance_watermark(ts))  # as the worker does (Task 5)
            continue
        event_id = f"{rt.topic}:{rt.partition}:{rt.next_offset}"
        out.extend(rt.engine.on_event(event, ts, "default", event_id=event_id))
        rt.next_offset += 1
    return out


def _drive_items(rt: PartitionRuntime, items: list[Item]) -> list[list[tuple[Any, ...]]]:
    """Like :func:`_drive`, but one sorted view per item (event or watermark call)."""
    return [sorted(_view(_drive(rt, [item]))) for item in items]


def _view(matches: list[Match]) -> list[tuple[Any, ...]]:
    return [
        (
            m.match_id,
            m.rule_id,
            m.ts_ms,
            m.partition_key,
            m.event_ids,
            json.dumps(m.events, sort_keys=True),
            json.dumps(m.details, sort_keys=True),
        )
        for m in matches
    ]


def _json_roundtrip(data: dict[str, Any]) -> Any:
    return json.loads(json.dumps(data, allow_nan=False))


# ------------------------------------------------------------------ partition runtime
def test_snapshot_roundtrip_preserves_open_sequence_run_and_next_offset() -> None:
    rt = PartitionRuntime(TOPIC, PART, {"seq": _seq_rule()}, None)
    assert _drive(rt, [("event", 1000, {"t": "A", "k": "x"})]) == []
    assert rt.next_offset == 1
    snap = _json_roundtrip(rt.snapshot())
    assert snap["v"] == 1
    assert (snap["topic"], snap["partition"], snap["next_offset"]) == (TOPIC, PART, 1)
    assert snap["rules_version"] == {"seq": 0}

    restored = PartitionRuntime.restore(snap, {"seq": _seq_rule()}, None)
    assert (restored.topic, restored.partition, restored.next_offset) == (TOPIC, PART, 1)
    assert restored.engine.state_size() == 1  # the open A run survived
    a = _drive(rt, [("event", 2000, {"t": "B", "k": "x"})])
    b = _drive(restored, [("event", 2000, {"t": "B", "k": "x"})])
    assert len(a) == 1
    assert _view(a) == _view(b)
    assert b[0].event_ids == (f"{TOPIC}:{PART}:0", f"{TOPIC}:{PART}:1")


_events = st.lists(
    st.one_of(
        st.tuples(
            st.just("event"),
            st.integers(0, 1500),
            st.fixed_dictionaries(
                {
                    "t": st.sampled_from(["A", "B", "C"]),
                    "k": st.sampled_from(["x", "y"]),
                    "v": st.floats(0, 1, allow_nan=False, allow_infinity=False),
                }
            ),
        ),
        st.tuples(st.just("wm"), st.integers(0, 4000), st.just({})),
    ),
    max_size=40,
)


def _absolute(items: list[tuple[str, int, dict[str, Any]]]) -> list[Item]:
    """Turn ``(kind, delta, event)`` into increasing absolute timestamps."""
    ts = 0
    out: list[Item] = []
    for kind, delta, event in items:
        ts += delta
        out.append((kind, ts, event))
    return out


@settings(max_examples=150, deadline=None)
@given(items=_events, split=st.integers(0, 40), ttl=st.sampled_from([None, 2500]))
def test_restore_then_continue_equals_uninterrupted_run(
    items: list[tuple[str, int, dict[str, Any]]], split: int, ttl: int | None
) -> None:
    stream = _absolute(items)
    split = min(split, len(stream))
    versions = {"seq": 2, "absent": 1, "win": 7, "hot": 0}
    tail: list[Item] = [("wm", (stream[-1][1] if stream else 0) + 10_000, {})]

    live = PartitionRuntime(TOPIC, PART, _all_rules(), ttl, versions=versions)
    expected = _drive_items(live, stream + tail)

    first = PartitionRuntime(TOPIC, PART, _all_rules(), ttl, versions=versions)
    got = _drive_items(first, stream[:split])
    snap = _json_roundtrip(first.snapshot())
    second = PartitionRuntime.restore(snap, _all_rules(), ttl, versions=versions)
    assert second.next_offset == sum(kind == "event" for kind, _, _ in stream[:split])
    got += _drive_items(second, stream[split:] + tail)

    # sorted within each call: slots of one rule with the same deadline fire in heap push
    # order, which a restore cannot reproduce (it rebuilds the heaps in slot order); every
    # event/watermark call still yields the same matches
    assert got == expected
    assert second.engine.stats == live.engine.stats
    assert second.snapshot() == live.snapshot()


def test_old_version_update_ignored() -> None:
    rt = PartitionRuntime(TOPIC, PART, {}, None)
    rt.apply_rule(RuleUpdate("seq", _seq_rule(within=5000), version=5))
    _drive(rt, [("event", 1000, {"t": "A", "k": "x"})])
    # replays of the same or an older version do not touch the rule nor its state
    rt.apply_rule(RuleUpdate("seq", _seq_rule(within=5000), version=5))
    rt.apply_rule(RuleUpdate("seq", _seq_rule(within=99), version=4))
    assert rt.engine.state_size() == 1
    assert rt.rules_version == {"seq": 5}
    (m,) = _drive(rt, [("event", 2000, {"t": "B", "k": "x"})])
    assert m.rule_id == "seq"
    # an older tombstone is ignored too
    rt.apply_rule(RuleUpdate("seq", None, version=3))
    assert [r["id"] for r in rt.snapshot()["engine"]["rules"]] == ["seq"]
    # a newer tombstone deletes and a stale upsert cannot resurrect the rule
    rt.apply_rule(RuleUpdate("seq", None, version=6))
    rt.apply_rule(RuleUpdate("seq", _seq_rule(), version=5))
    assert rt.snapshot()["engine"]["rules"] == []
    assert rt.rules_version == {"seq": 6}
    # a newer upsert brings it back
    rt.apply_rule(RuleUpdate("seq", _seq_rule(), version=7))
    assert [r["id"] for r in rt.snapshot()["engine"]["rules"]] == ["seq"]


def test_newer_version_replaces_rule_and_discards_its_state() -> None:
    rt = PartitionRuntime(TOPIC, PART, {"seq": _seq_rule()}, None, versions={"seq": 1})
    _drive(rt, [("event", 1000, {"t": "A", "k": "x"})])
    rt.apply_rule(RuleUpdate("seq", _seq_rule(within=6000), version=2))
    assert rt.engine.state_size() == 0
    assert rt.rules_version == {"seq": 2}


def test_same_version_different_rule_replaces_it() -> None:
    rt = PartitionRuntime(TOPIC, PART, {"hot": _hot_rule(threshold=0.5)}, None, versions={"hot": 3})
    assert len(_drive(rt, [("event", 1000, {"k": "x", "v": 0.7})])) == 1
    rt.apply_rule(RuleUpdate("hot", _hot_rule(threshold=0.9), version=3))
    assert _drive(rt, [("event", 1100, {"k": "x", "v": 0.7})]) == []
    assert len(_drive(rt, [("event", 1200, {"k": "x", "v": 0.95})])) == 1
    assert rt.rules_version == {"hot": 3}
    # a stateful rule edited at the same version loses its state, like a newer version
    rt.apply_rule(RuleUpdate("seq", _seq_rule(), version=1))
    _drive(rt, [("event", 1300, {"t": "A", "k": "x"})])
    assert rt.engine.state_size() == 1
    rt.apply_rule(RuleUpdate("seq", _seq_rule(within=7000), version=1))
    assert rt.engine.state_size() == 0
    # an older version with different content is still ignored
    rt.apply_rule(RuleUpdate("hot", _hot_rule(threshold=0.1), version=2))
    assert _drive(rt, [("event", 1400, {"k": "x", "v": 0.7})]) == []


def test_identical_replay_at_same_version_is_noop() -> None:
    rt = PartitionRuntime(TOPIC, PART, {"seq": _seq_rule()}, None, versions={"seq": 4})
    _drive(rt, [("event", 1000, {"t": "A", "k": "x"})])
    for _ in range(3):
        rt.apply_rule(RuleUpdate("seq", _seq_rule(), version=4))  # equal, not identical object
    assert rt.engine.state_size() == 1
    (m,) = _drive(rt, [("event", 2000, {"t": "B", "k": "x"})])
    assert m.rule_id == "seq"


def test_newer_identical_version_keeps_state_for_every_rule_kind() -> None:
    """Re-publishing the same rules (new rules-topic offsets) must not discard open runs."""
    rt = PartitionRuntime(TOPIC, PART, _all_rules(), None, versions={r: 1 for r in _all_rules()})
    _drive(rt, [("event", 1000, {"t": "A", "k": "x", "v": 0.9})])
    size = rt.engine.state_size()
    assert size > 0
    for rule_id, rule in _all_rules().items():  # equal content, fresh objects, newer version
        rt.apply_rule(RuleUpdate(rule_id, rule, version=9))
    assert rt.engine.state_size() == size
    assert rt.rules_version == {r: 9 for r in _all_rules()}
    matches = _drive(rt, [("event", 2000, {"t": "B", "k": "x", "v": 0.95})])
    assert {m.rule_id for m in matches} >= {"seq", "hot"}  # seq run survived; hot stateless
    # a replay of the old version is now ignored
    rt.apply_rule(RuleUpdate("hot", _hot_rule(threshold=0.1), version=1))
    assert rt.rules_version["hot"] == 9


def test_newer_changed_content_and_tombstone_readd_still_reset() -> None:
    rt = PartitionRuntime(TOPIC, PART, {"seq": _seq_rule()}, None, versions={"seq": 1})
    _drive(rt, [("event", 1000, {"t": "A", "k": "x"})])
    rt.apply_rule(RuleUpdate("seq", _seq_rule(), version=2))  # identical: kept
    assert rt.engine.state_size() == 1
    rt.apply_rule(RuleUpdate("seq", _seq_rule(within=6000), version=3))  # changed: reset
    assert rt.engine.state_size() == 0
    _drive(rt, [("event", 1100, {"t": "A", "k": "x"})])
    assert rt.engine.state_size() == 1
    rt.apply_rule(RuleUpdate("seq", None, version=4))
    rt.apply_rule(RuleUpdate("seq", _seq_rule(within=6000), version=5))  # same body re-added
    assert rt.engine.state_size() == 0
    assert _drive(rt, [("event", 1200, {"t": "B", "k": "x"})]) == []
    assert rt.rules_version == {"seq": 5}


def test_restore_with_newer_identical_versions_keeps_state() -> None:
    versions = {"seq": 2, "absent": 1, "win": 7, "hot": 0}
    rt = PartitionRuntime(TOPIC, PART, _all_rules(), None, versions=versions)
    _drive(rt, [("event", 1000, {"t": "A", "k": "x", "v": 0.9})])
    size = rt.engine.state_size()
    snap = _json_roundtrip(rt.snapshot())
    newer = {r: v + 10 for r, v in versions.items()}
    same = PartitionRuntime.restore(snap, _all_rules(), None, versions=newer)
    assert same.engine.state_size() == size
    assert same.rules_version == newer
    (m,) = [m for m in _drive(same, [("event", 2000, {"t": "B", "k": "x"})]) if m.rule_id == "seq"]
    assert m.event_ids[0] == f"{TOPIC}:{PART}:0"
    # a newer version with changed content resets only that rule
    edited = dict(_all_rules(), seq=_seq_rule(within=6000))
    changed = PartitionRuntime.restore(snap, edited, None, versions=newer)
    assert changed.engine.state_size() < size
    assert [
        m for m in _drive(changed, [("event", 2000, {"t": "B", "k": "x"})]) if m.rule_id == "seq"
    ] == []


def test_negative_rule_version_rejected() -> None:
    rt = PartitionRuntime(TOPIC, PART, {}, None)
    with pytest.raises(ValueError):
        rt.apply_rule(RuleUpdate("hot", _hot_rule(), version=-1))
    with pytest.raises(ValueError):
        PartitionRuntime(TOPIC, PART, {"hot": _hot_rule()}, None, versions={"hot": -2})


def test_restore_without_versions_applies_edited_static_rules() -> None:
    rules = {"hot": _hot_rule(threshold=0.5), "seq": _seq_rule()}
    rt = PartitionRuntime(TOPIC, PART, rules, None)
    _drive(rt, [("event", 1000, {"t": "A", "k": "x", "v": 0.1})])
    snap = _json_roundtrip(rt.snapshot())

    same = PartitionRuntime.restore(snap, rules, None)
    assert same.engine.state_size() == 1  # identical static config: open run kept
    assert len(_drive(same, [("event", 1100, {"t": "C", "k": "x", "v": 0.7})])) == 1

    edited = PartitionRuntime.restore(
        snap, {"hot": _hot_rule(threshold=0.9), "seq": _seq_rule()}, None
    )
    assert edited.engine.state_size() == 1  # seq unchanged keeps its run
    assert _drive(edited, [("event", 1100, {"t": "C", "k": "x", "v": 0.7})]) == []
    assert len(_drive(edited, [("event", 1200, {"t": "C", "k": "x", "v": 0.95})])) == 1
    assert edited.rules_version == {"hot": 0, "seq": 0}


def test_restore_accepts_int64_bounds() -> None:
    rt = PartitionRuntime(TOPIC, 2**63 - 1, {}, None, next_offset=2**63 - 1)
    restored = PartitionRuntime.restore(_json_roundtrip(rt.snapshot()), {}, None)
    assert (restored.partition, restored.next_offset) == (2**63 - 1, 2**63 - 1)


def test_delete_unknown_rule_is_noop() -> None:
    rt = PartitionRuntime(TOPIC, PART, {"hot": _hot_rule()}, None)
    _drive(rt, [("event", 1000, {"t": "A", "k": "x", "v": 0.1})])
    before = rt.snapshot()["engine"]
    rt.apply_rule(RuleUpdate("nope", None, version=1))
    assert rt.snapshot()["engine"] == before
    # the tombstone is remembered so that a stale upsert cannot create the rule later
    rt.apply_rule(RuleUpdate("nope", _hot_rule("nope"), version=1))
    assert [r["id"] for r in rt.snapshot()["engine"]["rules"]] == ["hot"]


def test_restore_reconciles_with_current_rules_by_version() -> None:
    rt = PartitionRuntime(
        TOPIC, PART, {"seq": _seq_rule(), "hot": _hot_rule()}, None, versions={"seq": 2, "hot": 1}
    )
    _drive(rt, [("event", 1000, {"t": "A", "k": "x"})])
    snap = _json_roundtrip(rt.snapshot())

    # same versions: open runs kept; newer: replaced; rule unknown to the feed: kept;
    # new rule: added; tombstone newer than the snapshot: deleted
    same = PartitionRuntime.restore(snap, {"seq": _seq_rule()}, None, versions={"seq": 2})
    assert same.engine.state_size() == 1
    assert same.rules_version == {"seq": 2, "hot": 1}

    newer = PartitionRuntime.restore(
        snap,
        {"seq": _seq_rule(within=9000), "extra": _hot_rule("extra")},
        None,
        versions={"seq": 3, "extra": 1, "hot": 4},  # "hot" absent from rules: tombstone
    )
    assert newer.engine.state_size() == 0
    assert newer.rules_version == {"seq": 3, "hot": 4, "extra": 1}
    ids = [r["id"] for r in newer.snapshot()["engine"]["rules"]]
    assert sorted(ids) == ["extra", "seq"]
    assert newer.snapshot()["engine"]["rules"][ids.index("seq")]["pattern"]["within_ms"] == 9000

    older = PartitionRuntime.restore(snap, {"seq": _seq_rule(within=1)}, None, versions={"seq": 1})
    assert older.engine.state_size() == 1  # the snapshot's newer rule wins


@pytest.mark.parametrize(
    "mutate",
    [
        lambda s: s.update(v=2),
        lambda s: s.update(v=1.0),
        lambda s: s.update(v=True),
        lambda s: s.update(next_offset=2**63),
        lambda s: s.update(partition=2**63),
        lambda s: s.update(partition=-1),
        lambda s: s.update(rules_version={"seq": -1}),
        lambda s: s.update(rules_version={"seq": 0, "gone": -5}),
        lambda s: s.pop("next_offset"),
        lambda s: s.update(next_offset=-1),
        lambda s: s.update(next_offset=True),
        lambda s: s.update(partition="3"),
        lambda s: s.update(topic=None),
        lambda s: s.update(rules_version={"seq": "1"}),
        lambda s: s.update(rules_version={}),  # engine rule without a version
        lambda s: s.update(engine={"version": 99}),
        lambda s: s.update(engine=[]),
    ],
)
def test_restore_rejects_malformed_snapshot(mutate: Any) -> None:
    rt = PartitionRuntime(TOPIC, PART, {"seq": _seq_rule()}, None)
    snap = _json_roundtrip(rt.snapshot())
    mutate(snap)
    with pytest.raises(ValueError):
        PartitionRuntime.restore(snap, {}, None)


def test_restore_rejects_non_mapping() -> None:
    with pytest.raises(ValueError):
        PartitionRuntime.restore([], {}, None)  # type: ignore[arg-type]


def test_snapshot_is_json_serialisable_strict() -> None:
    rt = PartitionRuntime(TOPIC, PART, _all_rules(), 10_000)
    items: list[Item] = [
        ("event", 1000, {"t": "A", "k": "x", "v": 0.75}),
        ("event", 1100, {"t": "C", "k": "y", "v": 1e300, "nested": {"f": [1.5, None, True]}}),
        ("event", 1200, {"t": "C", "k": "x", "v": 0.95}),
        ("wm", 1300, {}),
    ]
    _drive(rt, items)
    text = json.dumps(rt.snapshot(), allow_nan=False)
    assert json.loads(text)["next_offset"] == 3


def test_save_rejects_non_finite_floats_and_keeps_previous_snapshot(tmp_path: Path) -> None:
    for store in (MemorySnapshotStore(), FileSnapshotStore(tmp_path)):
        store.save(TOPIC, PART, {"x": 1.0})
        with pytest.raises(ValueError):
            store.save(TOPIC, PART, {"x": float("nan")})
        assert store.load(TOPIC, PART) == {"x": 1.0}


# ------------------------------------------------------------------ snapshot stores
@pytest.fixture(params=["memory", "file"])
def store(request: pytest.FixtureRequest, tmp_path: Path) -> SnapshotStore:
    if request.param == "memory":
        return MemorySnapshotStore()
    return FileSnapshotStore(tmp_path)


@pytest.mark.parametrize(
    "bad", [{1: "a"}, {"a": {None: 1}}, {"a": [{"ok": 1}, {True: 2}]}, {"a": {1.5: 0}}]
)
def test_store_rejects_non_str_keys(store: SnapshotStore, bad: dict[Any, Any]) -> None:
    store.save(TOPIC, PART, {"gen": 1})
    with pytest.raises(ValueError, match="key must be a str"):
        store.save(TOPIC, PART, bad)
    assert store.load(TOPIC, PART) == {"gen": 1}


def test_store_rejects_cycles_promptly(store: SnapshotStore) -> None:
    store.save(TOPIC, PART, {"gen": 1})
    cyclic_dict: dict[str, Any] = {"a": 1}
    cyclic_dict["self"] = cyclic_dict
    cyclic_list: list[Any] = [1]
    cyclic_list.append(cyclic_list)
    for bad in (cyclic_dict, {"x": {"l": cyclic_list}}):
        with pytest.raises(ValueError):
            store.save(TOPIC, PART, bad)
    assert store.load(TOPIC, PART) == {"gen": 1}


def test_store_key_check_does_not_rewalk_shared_objects(store: SnapshotStore) -> None:
    import time

    # a DAG whose unfolded tree has 2**40 nodes: the key check must visit each object once
    node: Any = {"leaf": 1}
    for _ in range(40):
        node = {"l": node, "r": node}
    from patternstudio.runtime import snapshot

    start = time.perf_counter()
    snapshot._check_keys({"root": node})
    assert within(time.perf_counter() - start, 1.0)
    bad: Any = {1: "x"}
    for _ in range(40):
        bad = {"l": bad, "r": bad}
    with pytest.raises(ValueError, match="key must be a str"):
        store.save(TOPIC, PART, {"root": bad})
    # many shared references to one object serialise fine
    shared = {"v": [1, 2, 3]}
    store.save(TOPIC, PART, {"refs": [shared] * 5000})
    loaded = store.load(TOPIC, PART)
    assert loaded is not None and len(loaded["refs"]) == 5000


def test_store_roundtrip_delete_and_isolation(store: SnapshotStore) -> None:
    assert isinstance(store, SnapshotStore)
    assert store.load(TOPIC, PART) is None
    data: dict[str, Any] = {"a": [1, 2.5, None, "x"], "b": {"c": True}}
    store.save(TOPIC, PART, data)
    data["a"].append(99)  # mutating the saved mapping does not change the stored copy
    assert store.load(TOPIC, PART) == {"a": [1, 2.5, None, "x"], "b": {"c": True}}
    loaded = store.load(TOPIC, PART)
    assert loaded is not None
    loaded["b"] = 0
    assert store.load(TOPIC, PART) == {"a": [1, 2.5, None, "x"], "b": {"c": True}}
    assert store.load(TOPIC, PART + 1) is None
    store.save(TOPIC, PART, {"v": 2})
    assert store.load(TOPIC, PART) == {"v": 2}
    store.delete(TOPIC, PART)
    assert store.load(TOPIC, PART) is None
    store.delete(TOPIC, PART)  # deleting a missing snapshot is a no-op


def test_store_keeps_partition_runtime_snapshot(store: SnapshotStore) -> None:
    rt = PartitionRuntime(TOPIC, PART, _all_rules(), None)
    _drive(rt, [("event", 1000, {"t": "A", "k": "x", "v": 0.7})])
    store.save(TOPIC, PART, rt.snapshot())
    loaded = store.load(TOPIC, PART)
    assert loaded is not None
    restored = PartitionRuntime.restore(loaded, _all_rules(), None)
    assert restored.snapshot() == _json_roundtrip(rt.snapshot())


def test_file_store_topic_names_are_filesystem_safe_and_distinct(tmp_path: Path) -> None:
    store = FileSnapshotStore(tmp_path)
    topics = [
        "a/b",
        "a\\b",
        "..",
        "A",
        "a",
        "con",
        "CON",
        "nul",
        "aux",
        "com1",
        "LPT1",
        "prn",
        "a:b*?<>|",
        "é",
        "a-1",
        "x" * 249,
    ]
    for i, topic in enumerate(topics):
        store.save(topic, 1, {"i": i})
    store.save("a", 11, {"i": "a11"})
    for i, topic in enumerate(topics):
        assert store.load(topic, 1) == {"i": i}
    assert store.load("a", 11) == {"i": "a11"}
    assert store.load("a-1", 1) == {"i": topics.index("a-1")}
    # a fixed prefix keeps every stem clear of Windows device names and leading dots
    for topic in topics:
        assert FileSnapshotStore.file_name(topic, 1).startswith("s-")
    assert FileSnapshotStore.file_name("con", 0) == "s-con-0.json"
    assert len({FileSnapshotStore.file_name(t, 1) for t in topics}) == len(topics)
    # everything stays directly under root
    assert all(p.parent == tmp_path for p in tmp_path.rglob("*"))


def test_file_store_atomic_write_survives_crash_between_temp_and_replace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = FileSnapshotStore(tmp_path)
    store.save(TOPIC, PART, {"gen": 1})

    def crash(src: Any, dst: Any) -> None:
        raise OSError("simulated crash before replace")

    monkeypatch.setattr(os, "replace", crash)
    with pytest.raises(OSError, match="simulated crash"):
        store.save(TOPIC, PART, {"gen": 2})
    monkeypatch.undo()

    # simulate a process killed mid-write: a partial temp file is left in the directory
    leftover = tmp_path / f".{store.file_name(TOPIC, PART)}.crash.tmp"
    leftover.write_bytes(b'{"format": "patternstudio.snap')

    fresh = FileSnapshotStore(tmp_path)  # a restarted process
    assert fresh.load(TOPIC, PART) == {"gen": 1}
    assert fresh.corrupt_count == 0
    fresh.save(TOPIC, PART, {"gen": 3})
    assert fresh.load(TOPIC, PART) == {"gen": 3}

    # a temp file alone is never taken for a snapshot
    assert fresh.load("other", 0) is None
    (tmp_path / f".{store.file_name('other', 0)}.x.tmp").write_text('{"gen": 9}')
    assert fresh.load("other", 0) is None


@pytest.mark.parametrize(
    "content",
    [
        b"",
        b'{"format": "patternstudio.snapshot", "topic": "t", "parti',
        b"\xff\xfe\x00garbage",
        b"[1, 2, 3]",
        b'{"format": "patternstudio.snapshot", "topic": "t", "partition": 3, "data": [1]}',
        b'{"format": "patternstudio.snapshot", "topic": "u", "partition": 3, "data": {}}',
        b'{"format": "patternstudio.snapshot", "topic": "t", "partition": 4, "data": {}}',
        b'{"format": "other", "topic": "t", "partition": 3, "data": {}}',
        b'{"format": "patternstudio.snapshot", "topic": "t", "partition": 3, "data": {"x": NaN}}',
        b"[" * 100_000,
    ],
)
def test_corrupt_snapshot_file_returns_none_and_is_counted(tmp_path: Path, content: bytes) -> None:
    store = FileSnapshotStore(tmp_path)
    store.save(TOPIC, PART, {"ok": True})
    (tmp_path / store.file_name(TOPIC, PART)).write_bytes(content)
    assert store.corrupt_count == 0
    assert store.load(TOPIC, PART) is None
    assert store.corrupt_count == 1
    assert store.load(TOPIC, PART) is None
    assert store.corrupt_count == 2
    store.save(TOPIC, PART, {"ok": 2})  # a later save replaces the corrupt file
    assert store.load(TOPIC, PART) == {"ok": 2}
    assert store.corrupt_count == 2


def test_runtime_package_has_no_transport_imports() -> None:
    from patternstudio.runtime import partition, snapshot

    for mod in (partition, snapshot):
        source = Path(str(mod.__file__)).read_text(encoding="utf-8")
        for banned in ("kafka", "confluent", "fastapi", "requests"):
            assert f"import {banned}" not in source
            assert f"from {banned}" not in source


# ------------------------------------------------------------------ broker time
KEYS_2_0 = {
    "v",
    "topic",
    "partition",
    "next_offset",
    "engine",
    "rules_version",
    "watermark",
    "saved_at_ms",
}
FIVE_MIN = 300_000


def _absence(within_ms: int = 600) -> dict[str, Rule]:
    rule = _absent_rule().model_dump(mode="json")
    rule["pattern"]["within_ms"] = within_ms
    return {"absent": Rule.model_validate(rule)}


def _brokered(rules: dict[str, Rule], ttl: int | None = None) -> PartitionRuntime:
    rt = PartitionRuntime(TOPIC, PART, rules, ttl)
    rt.enter_broker_time(0, 0)
    return rt


def _feed(rt: PartitionRuntime, append_ms: int, t: str = "-", k: str = "x") -> list[Match]:
    """One record, as the worker takes it: what was due before it, then the event."""
    now, out = rt.advance_to(append_ms)
    event_id = f"{rt.topic}:{rt.partition}:{rt.next_offset}"
    out = out + rt.engine.on_event({"t": t, "k": k, "v": 1}, now, event_id=event_id, now_ms=now)
    rt.next_offset += 1
    return out


def _ev(t: str) -> dict[str, Any]:
    return {"t": t, "k": "x", "v": 1}


def _shifts(rt: PartitionRuntime, monkeypatch: pytest.MonkeyPatch) -> list[int]:
    shifts: list[int] = []
    real = rt.engine.shift_time

    def shift_time(ms: int, **options: bool) -> None:
        shifts.append(ms)
        real(ms, **options)

    monkeypatch.setattr(rt.engine, "shift_time", shift_time)
    return shifts


def _restore(rt: PartitionRuntime, now_ms: int, ttl: int | None = None) -> PartitionRuntime:
    return PartitionRuntime.restore(_json_roundtrip(rt.snapshot(now_ms)), {}, ttl)


def test_event_at_the_limit_cancels() -> None:
    rt = _brokered(_absence(600))
    _feed(rt, 1000, "A")
    assert rt.advance_to(1600) == (1600, [])
    assert _feed(rt, 1600, "B") == []
    assert rt.advance_to(10_000)[1] == []


def test_one_later_does_not() -> None:
    rt = _brokered(_absence(600))
    _feed(rt, 1000, "A")
    now, (match,) = rt.advance_to(1601)
    assert (now, match.ts_ms) == (1601, 1600)


def test_a_record_with_an_older_append_time_counts_at_the_partition_time() -> None:
    rt = _brokered(_absence(600))
    _feed(rt, 1000, "A")
    assert len(_feed(rt, 1700)) == 1
    assert rt.advance_to(1500) == (1700, [])
    assert rt.watermark == 1699


def test_what_is_due_fires_although_time_stands_still() -> None:
    """A restored state can be due at or before the saved watermark (``Engine.next_deadline``).
    The first record after the restore fires it, also when its append time moves nothing."""
    rt = _brokered(_absence(600))
    _feed(rt, 1000, "A")  # the absence is due at 1600
    snap = _json_roundtrip(rt.snapshot(0))
    snap["watermark"], snap["broker_time"] = 5000, {"t": 5001, "newest": 5001}
    back = PartitionRuntime.restore(snap, {}, None)
    now, (match,) = back.advance_to(4000)  # behind the clock: time stands still at 5001
    assert (now, back.watermark, match.ts_ms) == (5001, 5000, 1600)
    assert back.advance_to(5001) == (5001, [])


def test_advance_to_needs_broker_time() -> None:
    with pytest.raises(RuntimeError, match="broker time"):
        PartitionRuntime(TOPIC, PART, {}, None).advance_to(1)


def _advance_by_watermark(rt: PartitionRuntime, append_ms: int) -> tuple[int, list[Match]]:
    """What :meth:`PartitionRuntime.advance_to` did before it moved the watermark itself."""
    assert rt.clock is not None
    before = rt.clock.time_ms
    now = rt.clock.read(append_ms)
    first, rt._first_advance = rt._first_advance, False
    if now == before and not first:
        return now, []
    if rt.watermark is None or now - 1 > rt.watermark:
        return now, rt.advance_watermark(now - 1, every_event=True)
    return now, rt.engine.on_watermark(rt.watermark, evict=False)


# mostly steps within a tenth of the TTL, so that the eviction is held back between tenths, and
# some about as long as the TTL, so that states fall overdue
_STEPS = st.one_of(
    st.integers(0, 15), st.integers(0, 60), st.integers(150, 260), st.integers(-3000, 4000)
)
# a state of key x is overdue and not yet evicted when the next event of x comes
_HELD_BACK = [
    (5, "-", "x"), (198, "B", "y"), (15, "-", "y"), (1, "-", "y"), (25, "A", "x"),
    (10, "B", "x"), (42, "A", "x"), (12, "A", "y"), (2, "-", "y"),
]  # fmt: skip


@settings(max_examples=150, deadline=None)
@example(ttl=200, records=_HELD_BACK)
@given(
    ttl=st.sampled_from([None, 200, 700, 5000]),
    records=st.lists(st.tuples(_STEPS, st.sampled_from("AB-"), st.sampled_from("xy")), max_size=60),
)
def test_advance_to_moves_time_as_the_watermark_did(
    ttl: int | None, records: list[tuple[int, str, str]]
) -> None:
    """Same matches, state, evictions and snapshots, also for steps back and repeated times. The
    eviction of states past the TTL runs only when the watermark enters a new tenth of the TTL: a
    state that is overdue stays until then, and an event of its key meets it."""
    rules = {**_all_rules(), **_count_rule()}
    fast, slow = _brokered(rules, ttl), _brokered(rules, ttl)
    at = 10_000
    for step, t, key in records:
        at = max(0, at + step)
        got = []
        for rt, advance in ((fast, PartitionRuntime.advance_to), (slow, _advance_by_watermark)):
            now, out = advance(rt, at)
            event = {"t": t, "k": key, "v": 1}
            out = out + rt.engine.on_event(event, now, event_id=f"e{rt.next_offset}", now_ms=now)
            rt.next_offset += 1
            got.append((now, _view(out), rt.watermark, rt.engine.state_size()))
        assert got[0] == got[1]
    assert fast.snapshot(0) == slow.snapshot(0)


def test_snapshot_without_broker_time_has_the_keys_of_2_0() -> None:
    saved = json.loads(Path(__file__).with_name("snapshot_2_0_0.json").read_text("utf-8"))
    rt = PartitionRuntime(TOPIC, PART, _all_rules(), None)
    assert rt.clock is None
    assert set(rt.snapshot()) == KEYS_2_0 == set(saved["snapshot"])


def test_round_trip_in_broker_time() -> None:
    rt = _brokered(_absence())
    _feed(rt, 5000, "A")
    snap = _json_roundtrip(rt.snapshot(9000))
    assert snap["v"] == 1
    assert set(snap) == KEYS_2_0 | {"broker_time"}
    assert snap["broker_time"] == {"t": 5000, "newest": 5000}
    back = PartitionRuntime.restore(snap, {}, None)
    assert back.clock is not None
    assert back.clock.time_ms == 5000
    assert back.snapshot(9000) == snap


def test_broker_time_starts_at_the_first_record_with_an_open_order() -> None:
    """The order is ahead of it, so its payment counts at the time of the order."""
    rt = PartitionRuntime(TOPIC, PART, _absence(6000), None)
    _drive(rt, [("event", 9000, {"t": "A", "k": "x"}), ("wm", 10_000, {})])
    rt.enter_broker_time(9000, 4000)
    clock = rt.clock
    assert clock is not None
    assert (clock.time_ms, rt.watermark) == (4000, None)
    rt.enter_broker_time(20_000, 20_000)
    assert rt.clock is clock
    assert rt.advance_to(4000) == (4000, [])  # the worker was behind
    assert clock.steps_back == 0
    late = _restore(rt, 9000)
    for one in (rt, late):
        assert one.advance_to(15_000) == (15_000, [])
        assert [m.ts_ms for m in one.advance_to(15_001)[1]] == [15_000]


@pytest.mark.parametrize("restored", [False, True])
def test_a_payment_read_before_the_log_reaches_the_order(restored: bool) -> None:
    rt = PartitionRuntime(TOPIC, PART, _absence(6000), None)
    _drive(rt, [("event", 9000, {"t": "A", "k": "x"}), ("wm", 10_000, {})])
    rt.enter_broker_time(9000, 4000)
    rt.advance_to(4000)
    if restored:  # the snapshot holds what the order needs
        rt = _restore(rt, 9000)
    assert _feed(rt, 4100, "B") == []
    assert _feed(rt, 50_000) == []
    assert rt.engine.state_size() == 0


@pytest.mark.parametrize("asleep", [False, True])
@pytest.mark.parametrize("semantics", ["processing", "event"])
def test_without_open_state_time_starts_at_the_first_record(semantics: str, asleep: bool) -> None:
    """What the clock of the worker said before makes no record late and holds no state."""
    rule = _count_rule()["win"].model_dump(mode="json")
    rules = {"win": Rule.model_validate(rule | {"time_semantics": semantics})}
    event = {"t": "A", "k": "x", "v": 1}
    rt = PartitionRuntime(TOPIC, PART, rules, None)
    _drive(rt, [("event", 100_000, event), ("wm", 5_000_000, {})])
    assert rt.engine.state_size() == 0
    if asleep:
        rt = _restore(rt, 5_000_000)
    rt.enter_broker_time(9_000_000, 200_000)
    assert rt.clock is not None
    assert rt.clock.time_ms == 200_000
    assert [len(_feed(rt, ms)) for ms in (200_000, 210_000, 220_000)] == [0, 0, 1]
    assert (rt.watermark, rt.engine.stats["late_dropped"]) == (219_999, 0)
    rt.advance_to(400_000)
    assert rt.engine.state_size() == 0
    back = _restore(rt, 0)
    assert (back.clock.time_ms if back.clock else None, back.watermark) == (400_000, 399_999)


def test_snapshot_right_after_the_switch() -> None:
    rt = PartitionRuntime(TOPIC, PART, {}, None)
    rt.enter_broker_time(7, 5)
    assert rt.snapshot(8)["broker_time"] == {"t": 5, "newest": None}
    assert _restore(rt, 8).snapshot(8) == rt.snapshot(8)


def _asleep(rules: dict[str, Rule]) -> PartitionRuntime:
    """An order at 1000, saved at 2000, and the worker is down until 302 000."""
    old = PartitionRuntime(TOPIC, PART, rules, None)
    _drive(old, [("event", 1000, {"t": "A", "k": "x"}), ("wm", 2000, {})])
    rt = _restore(old, 2000)
    rt.enter_broker_time(302_000, 10_000)
    return rt


def test_a_payment_of_the_downtime_cancels_the_absence() -> None:
    rt = _asleep(_absence(600_000))
    assert _feed(rt, 10_000, "B") == []  # the order now stands at 301 000
    assert _feed(rt, 2_000_000) == []


def test_a_payment_of_the_downtime_completes_the_sequence() -> None:
    rt = _asleep({"seq": _seq_rule(within=600_000)})
    assert [m.rule_id for m in _feed(rt, 10_000, "B")] == ["seq"]


def test_a_payment_in_the_same_poll_as_the_switch_cancels_the_absence() -> None:
    """The watermark is the clock before the poll, so it is behind the events of that poll."""
    rt = PartitionRuntime(TOPIC, PART, _absence(600), None)
    _drive(rt, [("wm", 100_000, {}), ("event", 100_050, {"t": "A", "k": "x"})])
    rt.enter_broker_time(100_051, 100_020)
    assert _feed(rt, 100_020, "B") == []
    assert _feed(rt, 200_000) == []


@pytest.mark.parametrize(("paid", "alerts"), [(1590, []), (1600, []), (1601, [1600])])
def test_the_clock_of_the_worker_at_the_switch_makes_nothing_due(
    paid: int, alerts: list[int]
) -> None:
    """The log says whether a payment was in time, not when it is read (as it was in 2.0)."""
    old = PartitionRuntime(TOPIC, PART, _absence(600), None)
    _drive(old, [("event", 1000, {"t": "A", "k": "x"}), ("wm", 1500, {})])
    rt = _restore(old, 1500)
    rt.start_timers(1500)
    rt.enter_broker_time(1700, paid)
    assert [m.ts_ms for m in _feed(rt, paid, "B") + _feed(rt, 9000)] == alerts


def test_the_clock_of_the_new_host_is_behind_the_last_poll_of_the_old_one() -> None:
    old = PartitionRuntime(TOPIC, PART, _absence(6000), None)
    _drive(old, [("wm", 10_000, {}), ("event", 10_050, {"t": "A", "k": "x"})])
    rt = _restore(old, 10_100)
    rt.enter_broker_time(9100, 9500)
    assert _feed(rt, 9500, "B") == []
    assert _feed(rt, 50_000) == []


@settings(max_examples=300, deadline=None)
@given(
    steps=st.lists(
        st.tuples(st.sampled_from(["A", "-", "wm", "sleep", "restore"]), st.integers(-3000, 3000)),
        max_size=8,
    ),
    ahead=st.integers(-5000, 5000),
    restored=st.booleans(),
)
def test_no_open_order_misses_its_payment(
    steps: list[tuple[str, int]], ahead: int, restored: bool
) -> None:
    """Whatever the clock did before the switch, and whether time was left out or not."""
    pair = _seq_rule(within=600_000).model_dump(mode="json") | {"id": "pair"}
    rules = {**_absence(600_000), "pair": Rule.model_validate(pair)}
    rt = PartitionRuntime(TOPIC, PART, rules, None)
    clock = 100_000
    for what, ms in [("A", 0), *steps]:
        clock += ms
        if what == "sleep":
            rt.stop_timers(clock)
        elif what == "restore":
            rt = _restore(rt, clock)
        else:
            rt.start_timers(clock)
            _drive(rt, [("wm", clock, {}) if what == "wm" else ("event", clock, _ev(what))])
    rt.enter_broker_time(clock, clock - ahead)
    if restored:
        rt = _restore(rt, clock)
    assert "pair" in {m.rule_id for m in _feed(rt, clock - ahead, "B")}
    assert _feed(rt, 10_000_000) == []


def _count_rule() -> dict[str, Rule]:
    rule = _window_rule().model_dump(mode="json")
    rule["pattern"] |= {"agg": "count", "op": ">=", "value": 3}
    rule["pattern"]["window"]["size_ms"] = 60_000
    return {"win": Rule.model_validate(rule)}


def test_a_window_goes_on_over_the_switch() -> None:
    rt = PartitionRuntime(TOPIC, PART, _count_rule(), None)
    event = {"t": "A", "k": "x", "v": 1}
    assert _drive(rt, [("wm", 100_000, {}), *[("event", 100_050, event)] * 2]) == []
    rt.enter_broker_time(100_060, 100_020)
    assert len(_feed(rt, 100_020)) == 1


@pytest.mark.parametrize("restored", [False, True])
def test_the_clock_of_the_worker_was_set_back_before_the_switch(restored: bool) -> None:
    """Neither the watermark nor the clock covers the last events then, but each state does."""
    rt = PartitionRuntime(TOPIC, PART, _absence(600) | _count_rule(), None)
    event = {"t": "A", "k": "x", "v": 1}
    _drive(rt, [("wm", 100_000, {}), *[("event", 100_050, event)] * 2])
    if restored:
        rt = _restore(rt, 90_000)
        assert rt.stopped_ms == 90_000
    rt.enter_broker_time(90_000, 90_010)
    assert [m.rule_id for m in _feed(rt, 90_010, "B")] == ["win"]
    assert rt.clock is not None
    assert rt.clock.time_ms == 90_010
    assert _feed(rt, 200_000) == []


def test_runs_moved_by_an_earlier_pause_are_not_after_the_switch() -> None:
    old = PartitionRuntime(TOPIC, PART, _absence(6000), None)
    _drive(old, [("wm", 10_000, {}), ("event", 10_050, {"t": "A", "k": "x"})])
    rt = _restore(old, 9000)  # its clock had been set back
    rt.start_timers(12_000)  # the order now stands at 13 050
    rt.enter_broker_time(12_000, 11_000)
    assert _feed(rt, 11_000, "B") == []
    assert _feed(rt, 50_000) == []


def test_a_step_back_is_known_after_a_restart() -> None:
    rt = _brokered(_absence())
    _feed(rt, 4_000_000, "A")
    _feed(rt, 400_000)
    back = _restore(rt, 1)
    assert back.clock is not None
    assert (back.clock.time_ms, back.clock.newest_ms) == (4_000_000, 4_000_000)
    _feed(back, 401_000)
    assert (back.clock.steps_back, back.clock.behind_ms) == (1, 3_599_000)


def test_switch_after_a_2_0_snapshot_shifts_once_more(monkeypatch: pytest.MonkeyPatch) -> None:
    old = PartitionRuntime(TOPIC, PART, _absence(600_000), None)
    _drive(old, [("event", 1000, {"t": "A", "k": "x"}), ("wm", 2000, {})])
    rt = _restore(old, 2000)
    shifts = _shifts(rt, monkeypatch)
    awake = 2000 + FIVE_MIN
    rt.enter_broker_time(awake, awake)
    assert _feed(rt, awake) == []
    assert shifts == [FIVE_MIN]
    assert rt.stopped_since(awake) == awake - FIVE_MIN  # if it is restored from the old snapshot

    again = _restore(rt, awake)
    shifts = _shifts(again, monkeypatch)
    assert again.stopped_ms is None
    again.enter_broker_time(awake + FIVE_MIN, awake)
    again.stop_timers(awake)
    again.start_timers(awake + FIVE_MIN)
    assert again.stopped_ms is None
    assert shifts == []
    # the order had 599 s left when the worker went down, and has them from the switch on
    assert again.advance_to(601_000 + FIVE_MIN)[1] == []
    assert len(again.advance_to(601_001 + FIVE_MIN)[1]) == 1


def test_a_clock_that_is_behind_the_snapshot_takes_no_time_from_open_runs() -> None:
    """Partition time does not step back with it, so the runs must not either."""
    old = PartitionRuntime(TOPIC, PART, _absence(6000), None)
    _drive(old, [("event", 10_000, {"t": "A", "k": "x"}), ("wm", 14_000, {})])
    rt = _restore(old, 14_000)
    rt.enter_broker_time(11_000, 11_000)
    assert rt.shift_ms == 0
    assert _feed(rt, 11_000) == []
    assert _feed(rt, 16_000, "B") == []
    assert rt.advance_to(20_000)[1] == []


def test_a_deadline_before_the_saved_time_fires_with_the_first_record() -> None:
    """The runs were moved back by a clock that was behind, before the switch."""
    old = PartitionRuntime(TOPIC, PART, _absence(6000), None)
    _drive(old, [("event", 10_000, {"t": "A", "k": "x"}), ("wm", 14_000, {})])
    for restored in (False, True):
        rt = _restore(old, 14_000)
        rt.start_timers(11_000)  # the deadline is now 13_000
        rt.enter_broker_time(11_000, 13_500)
        if restored:
            rt = _restore(rt, 11_000)
        now, matches = rt.advance_to(13_500)
        assert (now, [m.ts_ms for m in matches]) == (13_500, [13_000])
        assert rt.advance_to(13_600) == (13_600, [])


def test_finished_windows_are_released_in_broker_time() -> None:
    """No rule has a deadline and there is no TTL: time alone frees the keys."""
    rt = _brokered({"win": _window_rule()})
    for i in range(500):
        _feed(rt, 1000 * i, k=f"k{i}")
    assert rt.engine.state_size() <= 6
    rt.advance_to(1_000_000)
    assert rt.engine.state_size() == 0


def test_the_ttl_evicts_in_broker_time() -> None:
    endless = _seq_rule().model_dump(mode="json")
    endless["pattern"]["within_ms"] = None
    rt = _brokered({"seq": Rule.model_validate(endless)}, ttl=10_000)
    _feed(rt, 1000, "A")
    rt.advance_to(11_000)
    assert rt.engine.state_size() == 1
    rt.advance_to(12_001)
    assert rt.engine.state_size() == 0
    assert rt.engine.stats["evicted_partitions"] == 1


@settings(max_examples=150, deadline=None)
@given(
    log=st.lists(
        st.tuples(st.integers(-15_000, 4000), st.sampled_from("ABC"), st.sampled_from("xyz")),
        max_size=40,
    ),
    split=st.integers(0, 40),
    ttl=st.sampled_from([None, 2500]),
)
def test_restore_in_broker_time_equals_uninterrupted_run(
    log: list[tuple[int, str, str]], split: int, ttl: int | None
) -> None:
    late = _seq_rule("late").model_dump(mode="json")
    late |= {"time_semantics": "event", "allowed_lateness_ms": 500}
    rules = _all_rules() | {"late": Rule.model_validate(late)}
    records, append = [], 100_000
    for step, t, k in [*log, (4000, "C", "x"), (30_000, "C", "x")]:
        append += step
        records.append((append, t, k))

    def run(rt: PartitionRuntime, part: list[tuple[int, str, str]]) -> list[Any]:
        return [sorted(_view(_feed(rt, *record))) for record in part]

    live = _brokered(rules, ttl)
    expected = run(live, records)
    first = _brokered(rules, ttl)
    got = run(first, records[:split])
    # the wall clock of the worker, far behind or ahead, changes nothing
    second = _restore(first, split * 50_000, ttl) if split else first
    got += run(second, records[split:])
    assert got == expected
    assert second.snapshot() == live.snapshot()


@pytest.mark.parametrize(
    "value",
    [
        None,
        5,
        [],
        {},
        {"t": 1},
        {"t": None, "newest": 1},
        {"t": True, "newest": 1},
        {"t": 1.0, "newest": 1},
        {"t": 2**63, "newest": 1},
        {"t": 1, "newest": "1"},
        {"t": 1, "newest": 2**63},
        {"t": 1, "newest": 1, "x": 1},
    ],
)
def test_restore_rejects_a_malformed_broker_time(value: Any) -> None:
    snap = _json_roundtrip(PartitionRuntime(TOPIC, PART, {}, None).snapshot())
    with pytest.raises(ValueError, match="broker_time"):
        PartitionRuntime.restore({**snap, "broker_time": value}, {}, None)


def test_restored_time_is_never_behind_the_watermark_or_the_newest_record() -> None:
    rt = _brokered({})
    rt.advance_to(5000)
    snap = _json_roundtrip(rt.snapshot())
    for newest, time in ((None, 5000), (6000, 6000)):
        broker_time = {"t": 10, "newest": newest}
        back = PartitionRuntime.restore({**snap, "broker_time": broker_time}, {}, None)
        assert back.advance_to(20) == (time, [])

"""Plan 2 Task 6: per-event ids in ``match_id`` and lazy ``match_id`` computation."""

import hashlib
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from patternstudio.engine.engine import Engine
from patternstudio.engine.match import Match, make_match_id
from patternstudio.ir.models import Rule

from ..envs import clean_env

ROOT = Path(__file__).resolve().parents[3]


def _cmp(field: str, op: str, value: Any) -> dict[str, Any]:
    return {"kind": "cmp", "field": field, "op": op, "value": value}


def _event_rule(rule_id: str = "hot", value: float = 80, **extra: Any) -> Rule:
    data: dict[str, Any] = {
        "id": rule_id,
        "name": rule_id,
        "pattern": {"kind": "event", "where": _cmp("temp", ">", value)},
        "partition_by": ["k"],
    }
    data.update(extra)
    return Rule.model_validate(data)


def _seq_rule(within: int | None = 1000, absence: bool = False) -> Rule:
    second: dict[str, Any] = {"kind": "event", "where": _cmp("t", "==", "B")}
    if not absence:
        second["alias"] = "b"  # a ``not`` step may not define an alias
    steps: list[dict[str, Any]] = [
        {"event": {"kind": "event", "alias": "a", "where": _cmp("t", "==", "A")}},
        {"event": second, "mode": "not" if absence else "match"},
    ]
    return Rule.model_validate(
        {
            "id": "seq_abs" if absence else "seq",
            "name": "Seq",
            "pattern": {"kind": "sequence", "steps": steps, "within_ms": within},
            "partition_by": ["k"],
        }
    )


def _window_rule() -> Rule:
    return Rule.model_validate(
        {
            "id": "win",
            "name": "Win",
            "pattern": {
                "kind": "window",
                "window": {"type": "sliding", "size_ms": 10_000},
                "field": "temp",
                "agg": "count",
                "op": ">=",
                "value": 2,
            },
            "partition_by": ["k"],
        }
    )


def _composite_rule(kind: str) -> Rule:
    items = [
        {"kind": "event", "alias": "a", "where": _cmp("t", "==", "A")},
        {"kind": "event", "alias": "b", "where": _cmp("t", "==", "B")},
    ]
    pattern: dict[str, Any] = {"kind": kind, "items": items}
    if kind == "all_of":
        pattern["within_ms"] = 1000
    return Rule.model_validate(
        {"id": kind, "name": kind, "pattern": pattern, "partition_by": ["k"]}
    )


def _engine(*rules: Rule) -> Engine:
    e = Engine()
    for rule in rules:
        e.add_rule(rule)
    return e


def _legacy_ids() -> list[str]:
    """match_ids of fixed scenarios fed WITHOUT event ids (runs on Plan 1 code as well)."""
    out: list[str] = []
    e = _engine(_event_rule())
    out += [m.match_id for m in e.on_event({"k": "s1", "temp": 90}, 1234)]
    out += [m.match_id for m in e.on_event({"k": 7, "temp": 90}, 1234)]
    out += [m.match_id for m in e.on_event({"k": 2.5, "temp": 90}, 1234)]
    out += [m.match_id for m in e.on_event({"k": None, "temp": 90}, 1234)]
    e = _engine(_event_rule(cooldown_ms=1000))  # stateful event path
    out += [m.match_id for m in e.on_event({"k": "s1", "temp": 90}, 5000)]
    e = _engine(_event_rule("t80", 80), _event_rule("t50", 50))  # threshold index
    out += [m.match_id for m in e.on_event({"k": "s1", "temp": 90}, 10)]
    e = _engine(_seq_rule())
    e.on_event({"k": "x", "t": "A"}, 0)
    out += [m.match_id for m in e.on_event({"k": "x", "t": "B"}, 10)]
    e = _engine(_seq_rule(100, absence=True))
    e.on_event({"k": "x", "t": "A"}, 0)
    out += [m.match_id for m in e.on_watermark(200)]
    e = _engine(_window_rule())
    e.on_event({"k": "x", "temp": 1}, 0)
    out += [m.match_id for m in e.on_event({"k": "x", "temp": 1}, 5)]
    for kind in ("all_of", "any_of"):
        e = _engine(_composite_rule(kind))
        out += [m.match_id for m in e.on_event({"k": "x", "t": "A"}, 0)]
        out += [m.match_id for m in e.on_event({"k": "x", "t": "B"}, 7)]
    return out


# Computed with the Plan 1 engine (commit 05befeb, before Task 6) from ``_legacy_ids``.
PLAN1_IDS = [
    "ca88de4bb48a6b0a211c698509566fa0ba065585",  # event, str key
    "edcfadfa000dac9e445d324f2aac4c00bbc8628f",  # event, int key
    "ae04aaf95c5961bed39d04aa69b02900f91d730f",  # event, non-integral float key
    "5e3c19cf26dc6ea02b5fc8279649b3577777eb8d",  # event, None key
    "7519a81ff05921654cdcd62aa4d034ce01a50e04",  # event, stateful (cooldown)
    "9dfdb099c7a1c34b98e350cce23adc08a04fae81",  # threshold index, t80
    "b26bdf3c0497c1c799fa2130e65e9afc2e8880a3",  # threshold index, t50
    "cb2f1ae8dae0542b5cff571dc6ac38df703c2b83",  # sequence
    "ab9093b1001657006fac9ba19d90e56e7a0cc8e5",  # absence
    "1667867381d21a73b8aaa14bc507bc56f9974f7d",  # window
    "3ac218a385e450d2097ead61bb43c43a5a99adb2",  # all_of
    # any_of ids changed on purpose after Plan 1: they include the branch that matched
    "ba211d98b1b745603798e13520b331a7016248a3",  # any_of, A
    "e8a303dbe8af395bfd549ce3c051797c14b5be19",  # any_of, B
]


def test_without_event_id_behaviour_unchanged() -> None:
    assert _legacy_ids() == PLAN1_IDS


def test_without_event_id_event_ids_are_none() -> None:
    [m] = _engine(_event_rule()).on_event({"k": "s1", "temp": 90}, 1)
    assert m.event_ids == (None,)


def test_same_ms_events_with_event_ids_get_distinct_ids() -> None:
    e = _engine(_event_rule())
    ev = {"k": "s1", "temp": 90}
    [a] = e.on_event(ev, 1000, event_id="t:0:1")
    [b] = e.on_event(ev, 1000, event_id="t:0:2")
    assert a.event_ids == ("t:0:1",) and b.event_ids == ("t:0:2",)
    assert a.match_id != b.match_id
    # documented: without event ids, same-ms events of one partition collide
    [c] = e.on_event(ev, 1000)
    [d] = e.on_event(ev, 1000)
    assert c.match_id == d.match_id


def test_event_id_int_and_str_differ() -> None:
    e = _engine(_event_rule())
    [a] = e.on_event({"k": "s1", "temp": 90}, 1, event_id=1)
    [b] = e.on_event({"k": "s1", "temp": 90}, 1, event_id="1")
    assert a.match_id != b.match_id


def test_ids_do_not_collide_with_timestamps() -> None:
    # event id 1 at ts 1 must not hash like the legacy (ts-based) id of the same match
    e = _engine(_event_rule())
    [a] = e.on_event({"k": "s1", "temp": 90}, 1, event_id=1)
    [b] = e.on_event({"k": "s1", "temp": 90}, 1)
    assert a.match_id != b.match_id


_SUBPROCESS = """
import sys
from patternstudio.engine.match import make_match_id
print(make_match_id("r", ("s1", 1.0, None), {"a": [5, 6]}, ("x:0:1", 42)))
print(make_match_id("r", ("s1", 2), {"a": [5]}))
"""


def test_ids_stable_across_processes() -> None:
    here = [
        make_match_id("r", ("s1", 1.0, None), {"a": [5, 6]}, ("x:0:1", 42)),
        make_match_id("r", ("s1", 2), {"a": [5]}),
    ]
    for seed in ("0", "12345"):
        proc = subprocess.run(
            [sys.executable, "-c", _SUBPROCESS],
            capture_output=True,
            text=True,
            check=True,
            timeout=60,
            cwd=ROOT,
            env=clean_env(PYTHONHASHSEED=seed),
        )
        assert proc.stdout.split() == here


def test_one_and_one_point_zero_same_id() -> None:
    e = _engine(_event_rule())
    [a] = e.on_event({"k": 1, "temp": 90}, 1000)
    [b] = e.on_event({"k": 1.0, "temp": 90}, 1000)
    assert a.match_id == b.match_id
    [c] = e.on_event({"k": 1.5, "temp": 90}, 1000)
    assert c.match_id != a.match_id
    assert make_match_id("r", (1,), {"_": [1]}) == make_match_id("r", (1.0,), {"_": [1]})
    assert make_match_id("r", (-0.0,), {"_": [1]}) == make_match_id("r", (0,), {"_": [1]})


def test_match_id_lazy_not_computed_until_read(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = 0
    real = hashlib.sha1

    def counting(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        return real(*args, **kwargs)

    monkeypatch.setattr(hashlib, "sha1", counting)
    e = _engine(_event_rule(), _seq_rule())
    matches = e.on_event({"k": "s1", "temp": 90, "t": "A"}, 1)
    matches += e.on_event({"k": "s1", "t": "B"}, 2)
    assert len(matches) == 2
    assert calls == 0
    first = matches[0].match_id
    assert calls == 1
    assert matches[0].match_id == first  # cached
    assert calls == 1
    assert len(first) == 40


def test_match_stays_immutable() -> None:
    [m] = _engine(_event_rule()).on_event({"k": "s1", "temp": 90}, 1, event_id="e1")
    with pytest.raises(AttributeError):
        m.match_id = "x"  # frozen dataclass: rejected at runtime
    with pytest.raises(AttributeError):
        m.event_ids = ()  # type: ignore[misc]
    assert m.match_id == m.match_id


def test_equal_matches_compare_equal_after_id_read() -> None:
    [a] = _engine(_event_rule()).on_event({"k": "s1", "temp": 90}, 1, event_id="e1")
    [b] = _engine(_event_rule()).on_event({"k": "s1", "temp": 90}, 1, event_id="e1")
    _ = a.match_id  # cached on a only: equality ignores the cache
    assert a == b
    assert repr(a) == repr(b)
    assert a.match_id == b.match_id


# ------------------------------------------------------------- every path
def test_event_ids_on_stateless_path() -> None:
    [m] = _engine(_event_rule()).on_event({"k": "s1", "temp": 90}, 1, event_id="e1")
    assert m.event_ids == ("e1",)
    assert m.match_id == make_match_id("hot", ("s1",), {"_": [1]}, ("e1",))


def test_event_ids_on_predicate_group_path() -> None:
    e = _engine(_event_rule("r1"), _event_rule("r2"))  # same predicate: one group
    out = e.on_event({"k": "s1", "temp": 90}, 1, event_id=9)
    assert [m.event_ids for m in out] == [(9,), (9,)]


def test_event_ids_on_threshold_path() -> None:
    e = _engine(_event_rule("t80", 80), _event_rule("t50", 50))
    assert e._dispatch  # threshold group built
    out = e.on_event({"k": "s1", "temp": 90}, 1, event_id="e1")
    assert [m.event_ids for m in out] == [("e1",), ("e1",)]


def test_event_ids_on_stateful_event_path() -> None:
    e = _engine(_event_rule(cooldown_ms=10))
    [m] = e.on_event({"k": "s1", "temp": 90}, 1, event_id="e1")
    assert m.event_ids == ("e1",)


def test_event_ids_on_window_path() -> None:
    e = _engine(_window_rule())
    e.on_event({"k": "x", "temp": 1}, 0, event_id="w1")
    [m] = e.on_event({"k": "x", "temp": 1}, 5, event_id="w2")
    assert m.event_ids == ("w2",)  # the window match binds the triggering event


def test_event_ids_on_all_of_path() -> None:
    e = _engine(_composite_rule("all_of"))
    assert e.on_event({"k": "x", "t": "A"}, 0, event_id="ea") == []
    [m] = e.on_event({"k": "x", "t": "B"}, 7, event_id="eb")
    assert m.event_ts == {"a": [0], "b": [7]}
    assert m.event_ids == ("ea", "eb")


def test_event_ids_on_any_of_path() -> None:
    e = _engine(_composite_rule("any_of"))
    [m] = e.on_event({"k": "x", "t": "B"}, 7, event_id="eb")
    assert m.event_ids == ("eb",)


def test_event_ids_on_sequence_path_align_with_event_ts() -> None:
    e = _engine(_seq_rule())
    e.on_event({"k": "x", "t": "A"}, 0, event_id="ea")
    e.on_event({"k": "x", "t": "C"}, 1, event_id="ec")  # not bound
    [m] = e.on_event({"k": "x", "t": "B"}, 10, event_id="eb")
    assert m.event_ts == {"a": [0], "b": [10]}
    assert m.event_ids == ("ea", "eb")


def test_partial_event_ids_fall_back_to_timestamps() -> None:
    e = _engine(_seq_rule())
    e.on_event({"k": "x", "t": "A"}, 0)  # no id
    [m] = e.on_event({"k": "x", "t": "B"}, 10, event_id="eb")
    assert m.event_ids == (None, "eb")
    assert m.match_id == make_match_id("seq", ("x",), {"a": [0], "b": [10]})


def test_absence_match_carries_event_ids() -> None:
    e = _engine(_seq_rule(100, absence=True))
    e.on_event({"k": "x", "t": "A"}, 0, event_id="ea")
    [m] = e.on_watermark(200)
    assert m.event_ids == ("ea",)


def test_sequence_snapshot_restore_round_trips_event_ids() -> None:
    e = _engine(_seq_rule())
    e.on_event({"k": "x", "t": "A"}, 0, event_id="ea")
    snap = json.loads(json.dumps(e.snapshot()))
    restored = Engine()
    restored.restore(snap)
    [a] = e.on_event({"k": "x", "t": "B"}, 10, event_id="eb")
    [b] = restored.on_event({"k": "x", "t": "B"}, 10, event_id="eb")
    assert a.event_ids == b.event_ids == ("ea", "eb")
    assert a.match_id == b.match_id
    assert a == b


def test_all_of_snapshot_restore_round_trips_event_ids() -> None:
    e = _engine(_composite_rule("all_of"))
    e.on_event({"k": "x", "t": "A"}, 0, event_id="ea")
    restored = Engine()
    restored.restore(json.loads(json.dumps(e.snapshot())))
    [m] = restored.on_event({"k": "x", "t": "B"}, 7, event_id="eb")
    assert m.event_ids == ("ea", "eb")


def test_old_snapshot_without_ids_still_restores() -> None:
    e = _engine(_seq_rule(), _composite_rule("all_of"))
    e.on_event({"k": "x", "t": "A"}, 0)
    snap = json.loads(json.dumps(e.snapshot()))
    # strip every trace of event ids, as in a snapshot taken before Task 6
    for run in snap["partitions"]["seq"][0]["state"]["runs"]:
        run.pop("ids", None)
    for rec in snap["partitions"]["all_of"][0]["state"]["last"]:
        if rec is not None:
            rec.pop("event_ids", None)
    restored = Engine()
    restored.restore(snap)
    out = restored.on_event({"k": "x", "t": "B"}, 10, event_id="eb")
    by_rule: dict[str, Match] = {m.rule_id: m for m in out}
    assert by_rule["seq"].event_ids == (None, "eb")
    assert by_rule["all_of"].event_ids == (None, "eb")
    # ids fall back to timestamps: same as a run that never had ids
    assert by_rule["seq"].match_id == make_match_id("seq", ("x",), {"a": [0], "b": [10]})


def test_on_event_default_stream_positional_still_works() -> None:
    e = _engine(_event_rule())
    [m] = e.on_event({"k": "s1", "temp": 90}, 1, "default", "e1")
    assert m.event_ids == ("e1",)


@pytest.mark.parametrize("bad", [b"e1", True, False, 1.5, ("t", 0), ["e1"], {"id": 1}])
def test_on_event_rejects_invalid_event_id(bad: Any) -> None:
    e = _engine(_event_rule(), _seq_rule())
    with pytest.raises(TypeError, match="event_id must be a str, an int or None"):
        e.on_event({"k": "s1", "temp": 90, "t": "A"}, 1, event_id=bad)
    assert e.stats["events"] == 0  # rejected before being counted or offered
    assert e.state_size() == 0
    json.dumps(e.snapshot())  # nothing unserializable was stored


@pytest.mark.parametrize("good", ["e1", "", 0, -3, 2**70, None])
def test_on_event_accepts_str_int_and_none_event_id(good: Any) -> None:
    [m] = _engine(_event_rule()).on_event({"k": "s1", "temp": 90}, 1, event_id=good)
    assert m.event_ids == (good,)
    assert len(m.match_id) == 40

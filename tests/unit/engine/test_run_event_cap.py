"""The number of events bound to one sequence run is capped."""

from __future__ import annotations

import json
from typing import Any

import pytest

from patternstudio.engine.engine import Engine
from patternstudio.engine.sequence import MAX_RUN_EVENTS
from patternstudio.ir.models import Rule
from patternstudio.runtime import (
    ManualClock,
    MemoryBroker,
    MemoryRuleFeed,
    MemorySink,
    MemorySnapshotStore,
    RuleUpdate,
    Worker,
    WorkerConfig,
)
from patternstudio.runtime.metrics import Metrics


def _step(t: str, **extra: Any) -> dict[str, Any]:
    where = {"kind": "cmp", "field": "t", "op": "==", "value": t}
    return {"event": {"kind": "event", "alias": t.lower(), "where": where}, **extra}


def _rule(steps: list[dict[str, Any]], skip: str = "no_skip") -> Rule:
    pattern = {"kind": "sequence", "steps": steps}
    return Rule.model_validate({"id": "r", "name": "r", "pattern": pattern, "skip": skip})


def _engine(rule: Rule, **options: Any) -> Engine:
    e = Engine(strict=True, **options)
    e.add_rule(rule)
    return e


def _runs(e: Engine) -> list[dict[str, Any]]:
    slots = e.snapshot()["partitions"].get("r", [])
    return [run for slot in slots for run in slot["state"]["runs"]]


LOOP = {"min": 1, "max": None}


def test_a_full_run_is_dropped_and_counted_and_the_others_go_on() -> None:
    e = _engine(_rule([_step("B", quantifier=LOOP)]), max_run_events=3)
    sizes = [
        sorted(len(m.event_ts["b"]) for m in e.on_event({"t": "B"}, ts, event_id=ts))
        for ts in range(6)
    ]
    assert sizes == [[1], [1, 2], [1, 2, 3], [1, 2, 3], [1, 2, 3], [1, 2, 3]]
    assert e.stats["runs_capped"] == 3
    assert e.stats["rule_errors"] == 0
    assert len(_runs(e)) == 3


def test_events_that_bind_nothing_do_not_count() -> None:
    e = _engine(_rule([_step("A"), _step("B", quantifier=LOOP), _step("C")]), max_run_events=3)
    for ts, t in enumerate("ABXXXXXB"):
        e.on_event({"t": t}, ts)
    assert "runs_capped" not in e.stats
    # A, B, B is full: the closing C would be the fourth event
    assert e.on_event({"t": "C"}, 9) == []
    assert e.stats["runs_capped"] == 1
    assert e.state_size() == 0


def test_the_cap_never_makes_a_rule_unmatchable() -> None:
    steps = [_step("A"), _step("B", quantifier={"min": 5, "max": 5})]
    e = _engine(_rule(steps, skip="skip_past_last"), max_run_events=3)
    out = [m for ts, t in enumerate("ABBBBB") for m in e.on_event({"t": t}, ts)]
    assert [len(m.event_ts["b"]) for m in out] == [5]


def test_state_and_snapshot_stay_bounded_with_the_default_cap() -> None:
    """One or more X, reported every time, for ever: the reported case."""
    e = _engine(_rule([_step("B", quantifier=LOOP)]))
    for ts in range(3 * MAX_RUN_EVENTS):
        e.on_event({"t": "B"}, ts, event_id=ts)
    runs = _runs(e)
    assert len(runs) == MAX_RUN_EVENTS
    assert max(len(r["ts"]["b"]) for r in runs) == MAX_RUN_EVENTS
    size = len(json.dumps(e.snapshot()))
    for ts in range(3 * MAX_RUN_EVENTS, 4 * MAX_RUN_EVENTS):
        e.on_event({"t": "B"}, ts, event_id=ts)
    assert len(json.dumps(e.snapshot())) <= size * 1.05


def test_option_is_kept_by_restore_and_validated() -> None:
    e = _engine(_rule([_step("B", quantifier=LOOP)]), max_run_events=2)
    e.restore(json.loads(json.dumps(e.snapshot())))
    for ts in range(5):
        e.on_event({"t": "B"}, ts)
    assert max(len(r["ts"]["b"]) for r in _runs(e)) == 2
    for bad in (0, -1, True, 1.5):
        with pytest.raises(ValueError, match="max_run_events"):
            Engine(max_run_events=bad)  # type: ignore[arg-type]


def test_worker_passes_the_cap_to_fresh_and_restored_engines() -> None:
    rule = _rule([_step("B", quantifier=LOOP)])
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("r", rule, 1))
    store = MemorySnapshotStore()
    for member in ("w1", "w2"):  # w2 restores the snapshot of w1
        source = broker.join("g", member)
        config = WorkerConfig(topics={"t": "default"}, max_run_events=2)
        worker = Worker(source, MemoryRuleFeed(broker), MemorySink(), store, ManualClock(), config)
        for _ in range(5):
            broker.produce("t", None, b'{"t": "B"}')
        worker.step()
        [rt] = worker.partition_runtimes.values()
        assert max(len(r["ts"]["b"]) for r in _runs(rt.engine)) == 2
        assert Metrics.from_worker(worker).snapshot()["engine_runs_capped"] > 0
        worker.stop()
        source.close()

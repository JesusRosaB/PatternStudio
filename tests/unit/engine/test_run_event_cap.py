"""Each rule states how many events a run of its repeating steps may hold (R26); an overflow drops
the run and is reported (P13), and a worker clamps a larger bound to its cap (P14)."""

from __future__ import annotations

import json
import logging
from typing import Any

import pytest

from patternstudio.api.app import create_app
from patternstudio.api.dryrun import run_dry
from patternstudio.api.settings import Settings
from patternstudio.engine.engine import Engine, Overflow, key_text
from patternstudio.engine.sequence import MAX_RUN_EVENTS_CAP
from patternstudio.ir.models import DEFAULT_MAX_RUN_EVENTS, Rule
from patternstudio.ir.validate import run_bounds
from patternstudio.runtime import (
    ManualClock,
    MemoryBroker,
    MemoryDeadLetter,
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


def _rule(
    steps: list[dict[str, Any]], skip: str = "no_skip", rule_id: str = "r", **extra: Any
) -> Rule:
    pattern = {"kind": "sequence", "steps": steps}
    doc = {"id": rule_id, "name": rule_id, "pattern": pattern, "skip": skip, **extra}
    return Rule.model_validate(doc)


def _engine(rule: Rule, **options: Any) -> Engine:
    e = Engine(strict=True, **options)
    e.add_rule(rule)
    return e


def _runs(e: Engine, rule_id: str = "r") -> list[dict[str, Any]]:
    slots = e.snapshot()["partitions"].get(rule_id, [])
    return [run for slot in slots for run in slot["state"]["runs"]]


def _loop(bound: int | None = None, **extra: Any) -> dict[str, Any]:
    q: dict[str, Any] = {"min": 1, "max": None, **extra}
    if bound is not None:
        q["max_run_events"] = bound
    return q


def _feed(e: Engine, text: str, start: int = 0) -> list[Any]:
    return [m for ts, t in enumerate(text, start) for m in e.on_event({"t": t, "k": "k"}, ts)]


# ----------------------------------------------------------------------- the bound of a rule
def test_a_run_holds_its_bound_and_one_more_is_an_overflow() -> None:
    """At exactly the bound the run matches; one more event drops it, once."""
    rule = _rule([_step("A"), _step("B", quantifier=_loop(3)), _step("C")], "skip_past_last")
    e = _engine(rule)
    assert [len(m.event_ts["b"]) for m in _feed(e, "ABBBC")] == [3]
    assert e.take_overflows() == []
    assert _feed(e, "ABBBBC", 10) == []
    assert e.take_overflows() == [Overflow("r", "", 14)]
    assert e.take_overflows() == []  # taken
    assert e.stats["runs_capped"] == 1 and e.runs_capped_by_rule == {"r": 1}


def test_the_bound_is_per_step_and_bounded_steps_never_overflow() -> None:
    steps = [_step("A", quantifier={"min": 1, "max": 5}), _step("B", quantifier=_loop(2))]
    rule = _rule([*steps, _step("C")], "skip_past_last")
    e = _engine(rule)
    assert [len(m.event_ts["a"]) for m in _feed(e, "AAAAABBC")] == [5]
    assert e.take_overflows() == []
    assert _feed(e, "ABBBC", 20) == []
    assert [o.ts_ms for o in e.take_overflows()] == [23]


def test_a_rule_without_a_stated_bound_gets_the_default() -> None:
    rule = _rule([_step("A"), _step("B", quantifier=_loop()), _step("C")], "skip_past_last")
    assert run_bounds(rule) == [("pattern.steps.1.quantifier.max_run_events", 1000)]
    assert DEFAULT_MAX_RUN_EVENTS == 1000
    e = _engine(rule)
    n = DEFAULT_MAX_RUN_EVENTS
    assert [len(m.event_ts["b"]) for m in _feed(e, "A" + "B" * n + "C")] == [n]
    assert _feed(e, "A" + "B" * (n + 1) + "C", 5000) == []
    assert [o.ts_ms for o in e.take_overflows()] == [5000 + n + 1]


def test_repeated_overflows_of_one_key_are_each_reported_once_per_event() -> None:
    """Two runs that overflow at one event are one overflow; another event is another one."""
    rule = _rule([_step("A"), _step("B", quantifier=_loop(2)), _step("C")], partition_by=["k"])
    e = _engine(rule)
    _feed(e, "AABBB")  # both runs hold A B B: the third B drops both
    assert e.take_overflows() == [Overflow("r", "k", 4)]
    assert e.stats["runs_capped"] == 2
    _feed(e, "ABBB", 10)
    assert e.take_overflows() == [Overflow("r", "k", 13)]


def test_the_time_of_an_overflow_is_that_of_the_event() -> None:
    rule = _rule([_step("A"), _step("B", quantifier=_loop(1)), _step("C")])
    e = _engine(rule)
    for t in "ABB":
        e.on_event({"t": t}, 7, now_ms=99)  # a processing-time rule runs at now_ms
    assert e.take_overflows() == [Overflow("r", "", 7)]


def test_the_key_of_an_overflow_is_text() -> None:
    assert key_text(()) == ""
    assert key_text(("k",)) == "k"
    assert key_text((1,)) == "[1]"
    assert key_text(("a", None)) == '["a",null]'
    assert len(key_text(("x" * 5000,))) <= 1000


def test_a_bound_below_min_is_refused() -> None:
    with pytest.raises(ValueError, match="max_run_events must be at least min"):
        _rule([_step("B", quantifier=_loop(2, min=3))])
    _rule([_step("B", quantifier=_loop(3, min=3))])


def test_run_bounds_names_every_repeating_step() -> None:
    inner = {"kind": "sequence", "steps": [_step("A"), _step("B", quantifier=_loop(7))]}
    doc = {
        "id": "r",
        "name": "r",
        "pattern": {"kind": "any_of", "items": [{"kind": "event"}, inner]},
    }
    assert run_bounds(Rule.model_validate(doc)) == [
        ("pattern.items.1.steps.1.quantifier.max_run_events", 7)
    ]


# ------------------------------------------------------------------ the cap of the engine
def test_the_cap_clamps_a_larger_bound() -> None:
    e = _engine(_rule([_step("B", quantifier=_loop(1000))]), max_run_events_cap=3)
    sizes = [sorted(len(m.event_ts["b"]) for m in e.on_event({"t": "B"}, ts)) for ts in range(5)]
    assert sizes == [[1], [1, 2], [1, 2, 3], [1, 2, 3], [1, 2, 3]]
    assert len(e.take_overflows()) == 2 and e.stats["rule_errors"] == 0


def test_the_cap_never_makes_a_rule_unmatchable() -> None:
    steps = [_step("A"), _step("B", quantifier=_loop(10, min=5))]
    e = _engine(_rule(steps, skip="skip_past_last"), max_run_events_cap=3)
    out = [m for ts, t in enumerate("ABBBBB") for m in e.on_event({"t": t}, ts)]
    assert [len(m.event_ts["b"]) for m in out] == [5]


def test_state_and_snapshot_stay_bounded() -> None:
    """One or more X, reported every time, for ever: the reported case."""
    bound = 50
    e = _engine(_rule([_step("B", quantifier=_loop(bound))]))
    for ts in range(3 * bound):
        e.on_event({"t": "B"}, ts, event_id=ts)
    runs = _runs(e)
    assert len(runs) == bound
    assert max(len(r["ts"]["b"]) for r in runs) == bound
    size = len(json.dumps(e.snapshot()))
    for ts in range(3 * bound, 4 * bound):
        e.on_event({"t": "B"}, ts, event_id=ts)
    assert len(json.dumps(e.snapshot())) <= size * 1.05


def test_option_is_kept_by_restore_and_validated() -> None:
    e = _engine(_rule([_step("B", quantifier=_loop())]), max_run_events_cap=2)
    e.restore(json.loads(json.dumps(e.snapshot())))
    for ts in range(5):
        e.on_event({"t": "B"}, ts)
    assert max(len(r["ts"]["b"]) for r in _runs(e)) == 2
    assert Engine().max_run_events_cap == MAX_RUN_EVENTS_CAP == 10_000
    for bad in (0, -1, True, 1.5):
        with pytest.raises(ValueError, match="max_run_events_cap"):
            Engine(max_run_events_cap=bad)  # type: ignore[arg-type]


def test_pending_overflows_are_bounded() -> None:
    e = _engine(_rule([_step("B", quantifier=_loop(1))], partition_by=["k"]))
    for ts in range(3000):
        e.on_event({"t": "B", "k": ts // 2}, ts)
    assert len(e.take_overflows()) == 1024


def test_a_sequence_may_not_ask_for_more_events_than_the_engine_can_hold() -> None:
    _rule([_step("A"), _step("B", quantifier={"min": 1, "max": 999})])
    for bounds in ({"min": 1, "max": 1000}, {"min": 1000, "max": None}):
        with pytest.raises(ValueError, match="at most 1000 events"):
            _rule([_step("A"), _step("B", quantifier=bounds)])


def test_dropped_runs_are_counted_per_rule_and_logged_once(
    caplog: pytest.LogCaptureFixture,
) -> None:
    e = Engine()
    loop = _rule([_step("B", quantifier=_loop(2))])
    for name in ("cap-log-1", "cap-log-2", "quiet"):
        rule = _rule([_step("Z")]) if name == "quiet" else loop
        e.add_rule(rule.model_copy(update={"id": name}))
    for ts in range(6):
        e.on_event({"t": "B"}, ts)
    assert e.runs_capped_by_rule == {"cap-log-1": 4, "cap-log-2": 4}
    assert e.stats["runs_capped"] == 8
    logged = [r.getMessage() for r in caplog.records if "cap-log" in r.getMessage()]
    assert len(logged) == 2
    assert "'cap-log-1'" in logged[0] and "2 events" in logged[0]
    e.remove_rule("cap-log-1")
    assert e.runs_capped_by_rule == {"cap-log-2": 4}


# ------------------------------------------------------------------------------ the worker
def _worker(
    broker: MemoryBroker,
    member: str = "w1",
    store: MemorySnapshotStore | None = None,
    cap: int = MAX_RUN_EVENTS_CAP,
) -> tuple[Worker, MemoryDeadLetter]:
    source = broker.join("g", member)
    config = WorkerConfig(topics={"t": "default"}, max_run_events_cap=cap)
    dead = MemoryDeadLetter()
    worker = Worker(
        source,
        MemoryRuleFeed(broker),
        MemorySink(),
        store or MemorySnapshotStore(),
        ManualClock(),
        config,
        dead,
    )
    return worker, dead


def _produce(broker: MemoryBroker, text: str, start: int = 1000) -> None:
    for i, t in enumerate(text):
        event = {"t": t, "k": "k", "timestamp": start + i}
        broker.produce("t", b"k", json.dumps(event).encode())


def test_overflow_is_reported() -> None:
    rule = _rule([_step("A"), _step("B", quantifier=_loop(3)), _step("C")], "skip_past_last")
    rule = rule.model_copy(update={"id": "r1", "partition_by": ["k"]})
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("r1", rule, 1))
    worker, dead = _worker(broker)
    _produce(broker, "ABBBB")
    worker.step()
    t = 1004
    assert dead.incidents == [{"kind": "overflow", "rule_id": "r1", "key": "k", "ts_ms": t}]
    counter = worker.run_overflows
    assert counter["r1"] == 1
    text = Metrics.from_worker(worker).render_prometheus()
    assert 'patternstudio_run_overflow_total{rule="r1"} 1' in text
    assert dead.records == []  # no event was refused


def test_an_overflow_without_a_dead_letter_topic_is_counted() -> None:
    rule = _rule([_step("A"), _step("B", quantifier=_loop(1)), _step("C")], rule_id="r1")
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("r1", rule, 1))
    source = broker.join("g", "w1")
    config = WorkerConfig(topics={"t": "default"})
    sink = MemorySink()
    worker = Worker(
        source, MemoryRuleFeed(broker), sink, MemorySnapshotStore(), ManualClock(), config
    )
    _produce(broker, "ABB")
    worker.step()
    assert worker.run_overflows == {"r1": 1}


def test_a_failing_dead_letter_is_counted_and_the_worker_goes_on() -> None:
    class Failing(MemoryDeadLetter):
        def incident(self, record: dict[str, Any]) -> None:
            raise RuntimeError("down")

    rule = _rule([_step("A"), _step("B", quantifier=_loop(1)), _step("C")], rule_id="r1")
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("r1", rule, 1))
    source = broker.join("g", "w1")
    worker = Worker(
        source,
        MemoryRuleFeed(broker),
        MemorySink(),
        MemorySnapshotStore(),
        ManualClock(),
        WorkerConfig(topics={"t": "default"}),
        Failing(),
    )
    _produce(broker, "ABBABB")
    worker.step()
    assert worker.run_overflows == {"r1": 2}
    assert worker.metrics["dead_letter_failures"] == 2


def test_worker_clamps_to_its_cap(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING)
    steps = [_step("A"), _step("B", quantifier=_loop(1000)), _step("C")]
    rule = _rule(steps, "skip_past_last", rule_id="r1", partition_by=["k"])
    broker = MemoryBroker({"t": 2})
    broker.publish_rule(RuleUpdate("r1", rule, 1))
    broker.publish_rule(RuleUpdate("r1", rule, 2))  # the same rule again: no second line
    worker, dead = _worker(broker, cap=500)
    _produce(broker, "A" + "B" * 600)  # A at 1000, the first B at 1001
    for _ in range(3):  # 500 records a step
        worker.step()
    [incident] = dead.incidents
    held_at_most = incident["ts_ms"] - 1001
    assert held_at_most == 500

    def lines(word: str) -> int:
        return sum(word in r.getMessage() for r in caplog.records)

    assert lines("clamped") == 1
    assert "'r1'" in next(r.getMessage() for r in caplog.records if "clamped" in r.getMessage())


def test_worker_passes_the_cap_to_fresh_and_restored_engines() -> None:
    rule = _rule([_step("B", quantifier=_loop())])
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("r", rule, 1))
    store = MemorySnapshotStore()
    for member in ("w1", "w2"):  # w2 restores the snapshot of w1
        worker, _ = _worker(broker, member, store, cap=2)
        for _ in range(5):
            broker.produce("t", None, b'{"t": "B"}')
        worker.step()
        [rt] = worker.partition_runtimes.values()
        assert max(len(r["ts"]["b"]) for r in _runs(rt.engine)) == 2
        metrics = Metrics.from_worker(worker).snapshot()
        assert metrics["engine_runs_capped"] > 0
        assert metrics['engine_rule_runs_capped{rule="r"}'] > 0
        worker.stop()
        worker.source.close()  # type: ignore[attr-defined]


# ------------------------------------------------------------------------ one server, dry run
def test_the_embedded_api_has_the_cap() -> None:
    name = "PATTERNSTUDIO_API_MAX_RUN_EVENTS_CAP"
    assert Settings().max_run_events_cap == Settings.from_env({}).max_run_events_cap == 10_000
    assert Settings.from_env({name: "50"}).max_run_events_cap == 50
    with pytest.raises(ValueError, match="max_run_events_cap"):
        Settings.from_env({name: "0"})
    with pytest.raises(ValueError, match="MAX_RUN_EVENTS_CAP"):  # the variable of 2.1 is gone
        Settings.from_env({"PATTERNSTUDIO_API_MAX_RUN_EVENTS": "50"})
    rule = _rule([_step("B", quantifier=_loop(1000))])
    events = [{"t": "B"}] * 5

    app = create_app(Settings(tokens=("x" * 32,), max_run_events_cap=2))
    backend = app.state.backend
    backend.apply_rule(rule)
    backend.ingest("default", events)
    assert backend.info()["runs_capped_by_rule"] == {"r": 3}
    assert backend.info()["run_overflow_by_rule"] == {"r": 3}
    count, last_ms = backend.incident_counts("r")
    assert count == 3 and last_ms is not None

    assert run_dry(rule, events, max_run_events_cap=2).stats["engine"]["runs_capped"] == 3

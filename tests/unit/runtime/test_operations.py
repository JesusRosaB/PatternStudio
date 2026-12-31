"""Task 6 (Plan 3): dead letter, poison input, backoff, metrics, strict mode."""

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

import patternstudio.engine.matcher as matcher_mod
from patternstudio.engine.match import Match, RawMatch
from patternstudio.engine.matcher import MatchContext
from patternstudio.ir.models import Rule
from patternstudio.runtime import (
    ManualClock,
    MemoryBroker,
    MemoryRuleFeed,
    MemorySink,
    MemorySnapshotStore,
    MemorySource,
    PartitionRuntime,
    ProcessingTimeWatermark,
    Record,
    RuleUpdate,
    Worker,
    WorkerConfig,
)
from patternstudio.runtime.deadletter import DeadLetterSink, MemoryDeadLetter
from patternstudio.runtime.metrics import Metrics
from patternstudio.runtime.worker import METRIC_NAMES

TP = ("t", 0)


# ------------------------------------------------------------------ helpers
def _event_rule(rule_id: str, t: str) -> Rule:
    return Rule.model_validate(
        {
            "id": rule_id,
            "name": rule_id,
            "pattern": {
                "kind": "event",
                "where": {"kind": "cmp", "field": "t", "op": "==", "value": t},
            },
        }
    )


def _where(t: str) -> dict[str, Any]:
    return {"kind": "cmp", "field": "t", "op": "==", "value": t}


def _val(**event: Any) -> bytes:
    return json.dumps(event).encode()


class _EndSource:
    """Delegates to a ``MemorySource`` and exposes the broker's log end offsets."""

    def __init__(self, inner: MemorySource, broker: MemoryBroker) -> None:
        self._inner = inner
        self._broker = broker

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def end_offset(self, topic: str, partition: int) -> int:
        return self._broker.end_offset(topic, partition)


class _HidingSource:
    """A ``MemorySource`` without some of its optional methods (``end_offset``, ``pause``...)."""

    def __init__(self, inner: MemorySource, *hidden: str) -> None:
        self._inner = inner
        self._hidden = frozenset(hidden)

    def __getattr__(self, name: str) -> Any:
        if name in self._hidden:
            raise AttributeError(name)
        return getattr(self._inner, name)


class _OutageSink(MemorySink):
    """Every ``emit`` (and ``flush`` when ``flush_down``) raises while ``down``."""

    def __init__(self) -> None:
        super().__init__()
        self.down = True
        self.flush_down = False

    def emit(self, match: Match) -> None:
        if self.down:
            raise ConnectionError("sink unreachable")
        super().emit(match)

    def flush(self) -> None:
        if self.flush_down:
            raise ConnectionError("flush failed")


class _FailingDeadLetter:
    def __init__(self) -> None:
        self.calls = 0

    def put(self, record: Record, reason: str) -> None:
        self.calls += 1
        raise OSError("dead letter topic unavailable")


def _worker(
    broker: MemoryBroker,
    *,
    sink: Any = None,
    dead_letter: Any = None,
    clock: ManualClock | None = None,
    store: Any = None,
    source: Any = None,
    **cfg: Any,
) -> Worker:
    cfg.setdefault("watermark", None)
    return Worker(
        broker.join("g", "w1") if source is None else source,
        MemoryRuleFeed(broker),
        MemorySink() if sink is None else sink,
        MemorySnapshotStore() if store is None else store,
        ManualClock() if clock is None else clock,
        WorkerConfig(topics={"t": "default"}, **cfg),
        dead_letter=dead_letter,
    )


def test_dead_letters_are_flushed_before_the_offset_is_committed() -> None:
    broker = MemoryBroker({"t": 1})
    broker.produce("t", None, b"not json")
    calls: list[str] = []

    class Dead(MemoryDeadLetter):
        def serve(self) -> None:
            calls.append("serve")

        def flush(self) -> None:
            calls.append("flush")
            raise OSError("down")  # counted, never blocks the checkpoint

    dead = Dead()
    source = broker.join("g", "w1")
    commit = source.commit
    source.commit = lambda offsets: (calls.append("commit"), commit(offsets))  # type: ignore
    worker = _worker(broker, dead_letter=dead, source=source, snapshot_every_events=1)
    worker.step()
    assert calls[0] == "serve" and calls[-2:] == ["flush", "commit"]
    assert len(dead) == 1 and worker.metrics["dead_letter_failures"] == 1
    assert broker.committed("g", "t", 0) == 1


def _drain(worker: Worker) -> int:
    total = 0
    while (n := worker.step()) > 0:
        total += n
    return total


def _poison_setup(
    rule: Rule, **cfg: Any
) -> tuple[MemoryBroker, Worker, MemorySink, MemoryDeadLetter, Any]:
    """A strict engine whose matcher raises on ``BAD``: offset 1 is an engine-side poison."""
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("r", rule, 1))
    broker.produce("t", None, _val(t="A", n=0))
    broker.produce("t", None, _val(t="BAD", n=1))
    broker.produce("t", None, _val(t="A", n=2))
    sink, dl, clock = MemorySink(), MemoryDeadLetter(), ManualClock(1000)
    cfg.setdefault("strict", True)
    worker = _worker(broker, sink=sink, dead_letter=dl, clock=clock, **cfg)
    return broker, worker, sink, dl, clock


def _ns(sink: MemorySink) -> set[int]:
    return {m.events["e"][0]["n"] for m in sink.matches}


@dataclass
class _Ctl:
    bad: str = "BAD"
    message: str = "matcher boom"


@dataclass(frozen=True)
class _RaisingMatcher:
    """Stateful test matcher: raises on events whose ``t`` equals ``ctl.bad``, matches ``A``."""

    ctl: _Ctl

    @property
    def streams(self) -> frozenset[str]:
        return frozenset({"default"})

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
        if event.get("t") == self.ctl.bad:
            raise RuntimeError(self.ctl.message)
        if event.get("t") != "A":
            return []
        return [RawMatch(ts_ms=ts_ms, events={"e": [event]}, event_ts={"e": [ts_ms]})]

    def on_watermark(self, state: dict[str, Any], ts_ms: int, ctx: MatchContext) -> list[RawMatch]:
        return []

    def next_deadline(self, state: dict[str, Any]) -> int | None:
        return None

    def is_empty(self, state: dict[str, Any]) -> bool:
        return True

    def snapshot_state(self, state: dict[str, Any]) -> dict[str, Any]:
        return dict(state)

    def restore_state(self, data: dict[str, Any]) -> dict[str, Any]:
        return dict(data)


@pytest.fixture
def ctl(monkeypatch: pytest.MonkeyPatch) -> _Ctl:
    control = _Ctl()
    monkeypatch.setitem(matcher_mod._REGISTRY, "event", lambda rule, node: _RaisingMatcher(control))
    return control


@pytest.fixture
def raising_rule(ctl: _Ctl) -> Rule:
    return _event_rule("r", "A")


# ------------------------------------------------------------------ dead letter
def test_dead_letter_contract_and_memory_sink() -> None:
    from patternstudio.runtime import sinks

    assert not hasattr(sinks, "DeadLetterSink")  # it lives in runtime.deadletter only
    dl = MemoryDeadLetter(capacity=2)
    assert isinstance(dl, DeadLetterSink)
    recs = [Record("t", 0, i, None, b"x", 0) for i in range(3)]
    for i, rec in enumerate(recs):
        dl.put(rec, f"r{i}")
    assert dl.records == [(recs[1], "r1"), (recs[2], "r2")]  # oldest dropped
    assert dl.dropped == 1
    assert len(dl) == 2
    assert MemoryDeadLetter().capacity == 10_000  # bounded by default
    assert MemoryDeadLetter(capacity=None).capacity is None
    for bad in (0, -1, True, 1.5):
        with pytest.raises(ValueError, match="capacity"):
            MemoryDeadLetter(capacity=bad)


def test_non_json_value_goes_to_dead_letter_and_worker_continues() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("a", _event_rule("a", "A"), 1))
    broker.produce("t", None, b"\xff not json")
    broker.produce("t", None, _val(t="A"))
    dl = MemoryDeadLetter()
    sink = MemorySink()
    worker = _worker(broker, sink=sink, dead_letter=dl)
    assert _drain(worker) == 2
    [(rec, reason)] = dl.records
    assert rec.offset == 0
    assert "UTF-8" in reason
    assert len(sink.matches) == 1
    assert worker.partition_runtimes[TP].next_offset == 2
    assert worker.metrics["dead_lettered"] == 1


def test_json_array_event_dead_lettered() -> None:
    broker = MemoryBroker({"t": 1})
    broker.produce("t", None, b"[1, 2]")
    broker.produce("t", None, b'{"t": NaN}')
    dl = MemoryDeadLetter()
    worker = _worker(broker, dead_letter=dl)
    _drain(worker)
    reasons = [reason for _, reason in dl.records]
    assert reasons[0] == "value must be a JSON object, got list"
    assert "non-finite" in reasons[1]
    assert worker.partition_runtimes[TP].next_offset == 2


def test_event_ts_non_numeric_dead_lettered() -> None:
    broker = MemoryBroker({"t": 1})
    broker.produce("t", None, _val(t="A", timestamp="yesterday"))
    broker.produce("t", None, _val(t="A", timestamp=True))
    dl = MemoryDeadLetter()
    worker = _worker(broker, dead_letter=dl)
    _drain(worker)
    assert [r.offset for r, _ in dl.records] == [0, 1]
    assert all("'timestamp' must be a number" in reason for _, reason in dl.records)
    assert worker.metrics["events"] == 0
    assert worker.partition_runtimes[TP].next_offset == 2


def test_dead_letter_put_raising_does_not_reset_the_partition(
    caplog: pytest.LogCaptureFixture,
) -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("a", _event_rule("a", "A"), 1))
    broker.produce("t", None, b"junk")
    broker.produce("t", None, b"junk again")
    broker.produce("t", None, _val(t="A"))
    dl = _FailingDeadLetter()
    sink = MemorySink()
    worker = _worker(broker, sink=sink, dead_letter=dl)
    assert _drain(worker) == 3
    assert dl.calls == 2
    assert worker.metrics["partition_resets"] == 0
    assert worker.metrics["dead_letter_failures"] == 2
    assert worker.metrics["dead_lettered"] == 2
    assert worker.partition_runtimes[TP].next_offset == 3  # consumed: loss accepted
    assert len(sink.matches) == 1
    logged = [r for r in caplog.records if "dead letter" in r.getMessage()]
    assert len(logged) == 1  # logged once, then only counted


def test_without_dead_letter_sink_bad_records_are_only_counted() -> None:
    broker = MemoryBroker({"t": 1})
    broker.produce("t", None, b"junk")
    worker = _worker(broker)
    _drain(worker)
    assert worker.metrics["dead_lettered"] == 1
    assert worker.metrics["dead_letter_failures"] == 0
    assert worker.partition_runtimes[TP].next_offset == 1


# ------------------------------------------------------------------ poison / backoff
def test_poison_record_quarantined_after_n_resets_and_written_to_dead_letter(
    raising_rule: Rule,
) -> None:
    broker, worker, sink, dl, clock = _poison_setup(raising_rule)
    for _ in range(40):
        worker.step()
        clock.advance(30_000)
    assert worker.metrics["partition_resets"] == 5
    assert worker.metrics["records_quarantined"] == 1
    [(rec, reason)] = dl.records
    assert (rec.topic, rec.partition, rec.offset) == ("t", 0, 1)
    assert reason == "poison: RuntimeError: 'matcher boom'"
    # the partition keeps processing later records
    assert _ns(sink) == {0, 2}
    assert worker.partition_runtimes[TP].next_offset == 3
    broker.produce("t", None, _val(t="A", n=3))
    _drain(worker)
    assert 3 in _ns(sink)
    worker.stop()
    assert broker.committed("g", "t", 0) == 4


def test_poison_reason_is_a_truncated_single_line_repr(ctl: _Ctl, raising_rule: Rule) -> None:
    ctl.message = "line one\nline two " + "x" * 2000
    _, worker, _, dl, clock = _poison_setup(raising_rule)
    for _ in range(40):
        worker.step()
        clock.advance(30_000)
    [(_, reason)] = dl.records
    assert "\n" not in reason
    assert len(reason) <= 500
    assert reason.startswith("poison: RuntimeError: 'line one\\nline two xxx")


def test_poison_quarantine_threshold_is_configurable_and_can_be_disabled(
    raising_rule: Rule,
) -> None:
    _, worker, _, dl, clock = _poison_setup(raising_rule, quarantine_after_resets=2)
    for _ in range(10):
        worker.step()
        clock.advance(30_000)
    assert worker.metrics["partition_resets"] == 2
    assert len(dl.records) == 1

    _, worker, _, dl, clock = _poison_setup(raising_rule, quarantine_after_resets=None)
    for _ in range(30):
        worker.step()
        clock.advance(30_000)
    assert dl.records == []
    assert worker.metrics["records_quarantined"] == 0
    assert worker.metrics["partition_resets"] >= 10  # blocked, but backed off
    with pytest.raises(ValueError, match="quarantine_after_resets"):
        WorkerConfig(topics={"t": "default"}, quarantine_after_resets=0)
    with pytest.raises(ValueError, match="backoff_max_ms"):
        WorkerConfig(topics={"t": "default"}, backoff_base_ms=100, backoff_max_ms=50)


def test_sink_outage_blocks_with_backoff_and_never_dead_letters() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("a", _event_rule("a", "A"), 1))
    for i in range(20):
        broker.produce("t", None, _val(t="A", n=i))
    sink, dl, clock = _OutageSink(), MemoryDeadLetter(), ManualClock(0)
    worker = _worker(broker, sink=sink, dead_letter=dl, clock=clock)
    for _ in range(600):  # 60 s outage: the emit fails every time
        worker.step()
        clock.advance(100)
    assert dl.records == []
    assert worker.metrics["records_quarantined"] == 0
    assert worker.metrics["partition_backoffs"] >= 5
    assert worker.metrics["partition_resets"] < 20  # backed off, not a reset storm
    assert sink.matches == []
    sink.down = False  # the sink recovers: every match is delivered
    for _ in range(10):
        worker.step()
        clock.advance(30_000)
    assert {m.event_ids for m in sink.matches} == {(f"t:0:{i}",) for i in range(20)}
    worker.stop()
    assert broker.committed("g", "t", 0) == 20


def test_flush_failure_counts_toward_backoff_never_poison() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("a", _event_rule("a", "A"), 1))
    broker.produce("t", None, _val(t="A"))
    sink, dl = _OutageSink(), MemoryDeadLetter()
    sink.down, sink.flush_down = False, True
    worker = _worker(broker, sink=sink, dead_letter=dl, snapshot_every_events=1)
    for _ in range(50):  # frozen clock
        worker.step()
    assert worker.metrics["checkpoint_failures"] == 2
    assert worker.metrics["partition_resets"] == 2  # 1st at once, 2nd backed off
    assert worker.metrics["partition_backoffs"] == 1
    assert dl.records == []


def test_alternating_record_and_watermark_failures_back_off() -> None:
    absent = Rule.model_validate(
        {
            "id": "abs",
            "name": "abs",
            "pattern": {
                "kind": "sequence",
                "steps": [
                    {"event": {"kind": "event", "where": _where("A")}},
                    {"event": {"kind": "event", "where": _where("B")}, "mode": "not"},
                ],
                "within_ms": 100,
            },
            "partition_by": ["k"],
        }
    )
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("abs", absent, 1))
    broker.publish_rule(RuleUpdate("x", _event_rule("x", "X"), 1))
    sink, clock = _OutageSink(), ManualClock(1000)
    sink.down = False
    worker = _worker(
        broker,
        sink=sink,
        clock=clock,
        snapshot_every_events=1,
        watermark=ProcessingTimeWatermark(tick_ms=1),
    )
    broker.produce("t", None, _val(t="A", k=1, timestamp=1000))
    worker.step()  # A saved with its pending absence deadline
    broker.produce("t", None, _val(t="X", k=2, timestamp=1001))
    clock.advance(500)
    sink.down = True  # the X match (record) and the absence match (watermark) both fail
    returned = [worker.step() for _ in range(200)]
    assert worker.metrics["partition_backoffs"] >= 1
    assert worker.metrics["partition_resets"] <= 3
    assert sum(1 for n in returned if n > 0) <= 3


def test_backoff_uses_manual_clock(raising_rule: Rule) -> None:
    broker, worker, _, _, clock = _poison_setup(raising_rule)
    assert worker.step() == 3  # failure 1: rebuilt at once
    assert worker.metrics["partition_resets"] == 1
    assert TP in worker.partition_runtimes
    worker.step()  # failure 2: backoff of backoff_base_ms (100)
    assert worker.metrics["partition_resets"] == 2
    assert worker.metrics["partition_backoffs"] == 1
    assert TP not in worker.partition_runtimes
    assert worker.backing_off() == {TP: 100}
    broker.produce("t", None, _val(t="A", n=3))
    assert worker.step() == 0  # the polled record is discarded: nothing processed
    clock.advance(99)
    assert worker.step() == 0
    assert worker.metrics["partition_resets"] == 2
    assert TP not in worker.partition_runtimes
    clock.advance(1)
    worker.step()  # rebuilt, replays, failure 3: backoff 200
    assert worker.metrics["partition_resets"] == 3
    assert worker.backing_off() == {TP: 200}
    clock.advance(199)
    worker.step()
    assert worker.metrics["partition_resets"] == 3
    clock.advance(1)
    worker.step()
    assert worker.metrics["partition_resets"] == 4
    assert worker.backing_off() == {TP: 400}


def test_step_counts_no_record_of_a_backing_off_partition() -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("a", _event_rule("a", "A"), 1))
    broker.produce("t", None, _val(t="A"))
    source = _HidingSource(broker.join("g", "w1"), "pause", "resume")  # no pause support
    worker = _worker(broker, source=source, sink=_OutageSink(), clock=ManualClock(0))
    worker.step()
    worker.step()  # second failure: backing off
    assert worker.backing_off()
    for i in range(10):
        broker.produce("t", None, _val(t="A", n=i))
    discarded = worker.metrics["records_discarded"]
    assert worker.step() == 0  # 10 records polled, all of a backing-off partition
    assert worker.metrics["records_discarded"] == discarded + 10


def test_backoff_is_capped(raising_rule: Rule) -> None:
    _, worker, _, _, clock = _poison_setup(
        raising_rule, quarantine_after_resets=None, backoff_base_ms=100, backoff_max_ms=250
    )
    delays = []
    for _ in range(12):
        worker.step()
        delays.extend(worker.backing_off().values())
        clock.advance(1000)
    assert max(delays) == 250
    assert 200 in delays


def test_run_sleeps_while_backing_off(raising_rule: Rule) -> None:
    _, worker, _, _, _ = _poison_setup(raising_rule)
    sleeps: list[float] = []
    calls = iter([False] * 20 + [True])
    worker.run(lambda: next(calls), idle_sleep=sleeps.append)
    assert worker.metrics["partition_resets"] == 2  # no reset storm with a frozen clock
    assert len(sleeps) >= 17


def test_failed_snapshot_load_retries_back_off() -> None:
    class _FlakyStore(MemorySnapshotStore):
        def __init__(self) -> None:
            super().__init__()
            self.loads = 0
            self.fail = True

        def load(self, topic: str, partition: int) -> dict[str, Any] | None:
            self.loads += 1
            if self.fail:
                raise OSError("locked")
            return super().load(topic, partition)

    broker = MemoryBroker({"t": 1})
    broker.produce("t", None, _val(t="A"))
    store = _FlakyStore()
    clock = ManualClock(1000)
    worker = _worker(broker, store=store, clock=clock)
    worker.step()  # assignment delivered: load fails (1)
    worker.step()  # immediate retry: fails (2), now backing off 100 ms
    assert store.loads == 2
    for _ in range(5):
        assert worker.step() == 0
    assert store.loads == 2
    clock.advance(100)
    worker.step()
    assert store.loads == 3  # fails again: 200 ms
    clock.advance(150)
    worker.step()
    assert store.loads == 3
    store.fail = False
    clock.advance(50)
    _drain(worker)
    assert store.loads == 4
    assert worker.partition_runtimes[TP].next_offset == 1
    assert worker.metrics["assign_failures"] == 3


def test_a_store_that_says_when_to_try_again_is_asked_then() -> None:
    """The backoff would double up to half a minute while the broker needs a known time."""

    class _Soon(OSError):
        retry_ms = 1000

    class _Busy(MemorySnapshotStore):
        loads = 0

        def load(self, topic: str, partition: int) -> dict[str, Any] | None:
            self.loads += 1
            raise _Soon("not yet")

    broker = MemoryBroker({"t": 1})
    broker.produce("t", None, _val(t="A"))
    store, clock = _Busy(), ManualClock(1000)
    worker = _worker(broker, store=store, clock=clock)
    worker.step()
    for n in range(1, 20):
        assert store.loads == n
        clock.advance(900)
        worker.step()
        assert store.loads == n
        clock.advance(100)
        worker.step()


# ------------------------------------------------------------------ engine errors, strict
def test_engine_rule_errors_exported_as_metric_and_not_fatal(raising_rule: Rule) -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("r", raising_rule, 1))
    broker.produce("t", None, _val(t="BAD"))
    broker.produce("t", None, _val(t="A"))
    sink = MemorySink()
    worker = _worker(broker, sink=sink)
    assert _drain(worker) == 2
    assert worker.metrics["rule_errors"] == 1
    assert worker.metrics["partition_resets"] == 0
    assert len(sink.matches) == 1
    snap = Metrics.from_worker(worker).snapshot()
    assert snap["rule_errors"] == 1
    assert snap["engine_rule_errors"] == 1
    text = Metrics.from_worker(worker).render_prometheus()
    assert "patternstudio_rule_errors_total 1" in text.splitlines()


def test_strict_mode_raises_engine_errors(raising_rule: Rule) -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("r", raising_rule, 1))
    broker.produce("t", None, _val(t="BAD"))
    broker.produce("t", None, _val(t="A"))
    sink, dl, clock = MemorySink(), MemoryDeadLetter(), ManualClock(0)
    worker = _worker(broker, sink=sink, dead_letter=dl, clock=clock, strict=True)
    worker.step()
    assert worker.partition_runtimes[TP].engine.strict is True
    assert worker.metrics["partition_resets"] == 1
    assert worker.metrics["rule_errors"] == 0  # raised, not isolated
    for _ in range(20):
        worker.step()
        clock.advance(30_000)
    [(rec, reason)] = dl.records
    assert rec.offset == 0
    assert reason == "poison: RuntimeError: 'matcher boom'"
    assert len(sink.matches) == 1  # the A record after the quarantined one
    assert worker.partition_runtimes[TP].next_offset == 2


@dataclass(frozen=True)
class _DeadlineRaisingMatcher:
    """Each ``A`` opens a deadline 10 ms later; firing it (``on_watermark``) raises."""

    @property
    def streams(self) -> frozenset[str]:
        return frozenset({"default"})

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
        if event.get("t") == "A":
            state["d"] = ts_ms + 10
        return []

    def on_watermark(self, state: dict[str, Any], ts_ms: int, ctx: MatchContext) -> list[RawMatch]:
        raise RuntimeError("deadline boom")

    def next_deadline(self, state: dict[str, Any]) -> int | None:
        deadline = state.get("d")
        return deadline if isinstance(deadline, int) else None

    def is_empty(self, state: dict[str, Any]) -> bool:
        return "d" not in state

    def snapshot_state(self, state: dict[str, Any]) -> dict[str, Any]:
        return dict(state)

    def restore_state(self, data: dict[str, Any]) -> dict[str, Any]:
        return dict(data)


def test_strict_deadline_error_blocks_the_partition_with_backoff_never_poison(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Final review I4: a strict error while firing deadlines is not tied to a record, so it
    is never quarantined; the partition keeps failing with growing backoff (visible in the
    metrics) instead of spinning."""
    monkeypatch.setitem(
        matcher_mod._REGISTRY, "event", lambda rule, node: _DeadlineRaisingMatcher()
    )
    broker = MemoryBroker({"t": 1})
    # event time: the replayed event keeps its deadline, so every retry fails at once
    rule = _event_rule("r", "A").model_copy(update={"time_semantics": "event"})
    broker.publish_rule(RuleUpdate("r", rule, 1))
    broker.produce("t", None, _val(t="A", timestamp=1000))
    dl, clock = MemoryDeadLetter(), ManualClock(1000)
    worker = _worker(
        broker,
        dead_letter=dl,
        clock=clock,
        strict=True,
        watermark=ProcessingTimeWatermark(tick_ms=1),
    )
    for _ in range(300):
        worker.step()
        clock.advance(10)  # 3 s of clock time
    resets = worker.metrics["partition_resets"]
    assert worker.metrics["partition_backoffs"] >= 3
    assert 3 <= resets <= 20  # backoff (100 ms doubling) bounds the retries
    assert worker.metrics["records_quarantined"] == 0
    assert dl.records == []
    snap = Metrics.from_worker(worker).snapshot()
    assert snap["partition_backoffs"] == worker.metrics["partition_backoffs"]
    assert snap["partition_resets"] == resets


def test_flush_failure_keeps_a_pending_record_failure_kind() -> None:
    """Final review M5: a flush (or load) failure after a record failure must not let a
    later successful flush clear the record failure's backoff count."""
    broker = MemoryBroker({"t": 1})
    worker = _worker(broker)
    worker._note_failure(TP, "record", 5)
    worker._note_failure(TP, "flush")
    worker._note_failure(TP, "load")
    failures = worker._failures[TP]
    assert (failures.kind, failures.offset, failures.count) == ("record", 5, 3)
    worker._progress(TP, "flush")
    assert worker._failures[TP].count == 3  # a good flush is not progress past offset 5
    worker._progress(TP, "record", 5)
    assert TP not in worker._failures
    worker._note_failure(TP, "flush")  # no pending failure: the flush kind is recorded
    assert worker._failures[TP].kind == "flush"


def test_strict_preserved_across_restore(raising_rule: Rule) -> None:
    rt = PartitionRuntime("t", 0, {"r": raising_rule}, None, strict=True)
    assert rt.engine.strict is True
    snap = json.loads(json.dumps(rt.snapshot()))
    assert "strict" not in json.dumps(snap)  # construction parameter, not state
    assert PartitionRuntime.restore(snap, {}, None, strict=True).engine.strict is True
    assert PartitionRuntime.restore(snap, {}, None).engine.strict is False

    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("r", raising_rule, 1))
    broker.produce("t", None, _val(t="A"))
    store = MemorySnapshotStore()
    first = _worker(broker, store=store, strict=True)
    _drain(first)
    first.stop()
    broker.leave("g", "w1")
    second = _worker(broker, store=store, strict=True)
    _drain(second)
    assert second.metrics["snapshots_restored"] == 1
    assert second.partition_runtimes[TP].engine.strict is True


# ------------------------------------------------------------------ metrics
_SAMPLE = re.compile(
    r"^(?P<name>[a-zA-Z_:][a-zA-Z0-9_:]*)"
    r"(?:\{(?P<labels>[a-zA-Z_][a-zA-Z0-9_]*=\"(?:[^\"\\\n]|\\[\\\"n])*\""
    r"(?:,[a-zA-Z_][a-zA-Z0-9_]*=\"(?:[^\"\\\n]|\\[\\\"n])*\")*)\})?"
    r" (?P<value>[-+]?(?:\d+(?:\.\d*)?(?:[eE][-+]?\d+)?|NaN|[-+]?Inf))$"
)
_TYPE = re.compile(r"^# TYPE (?P<name>[a-zA-Z_:][a-zA-Z0-9_:]*) (?P<kind>counter|gauge)$")
_HELP = re.compile(r"^# HELP (?P<name>[a-zA-Z_:][a-zA-Z0-9_:]*) .*$")


def _parse_prometheus(text: str) -> dict[str, float]:
    """Validate the text exposition format (0.0.4) and return ``sample -> value``.

    Every sample belongs to a family declared by a preceding ``# TYPE`` line, the samples of
    a family are contiguous, a family is declared once, counters end in ``_total``."""
    assert text.endswith("\n")
    samples: dict[str, float] = {}
    declared: dict[str, str] = {}
    current: str | None = None
    for line in text.splitlines():
        assert line, "no blank lines"
        if m := _HELP.match(line):
            continue
        if m := _TYPE.match(line):
            name = m["name"]
            assert name not in declared, f"family {name} declared twice"
            declared[name] = m["kind"]
            if m["kind"] == "counter":
                assert name.endswith("_total")
            current = name
            continue
        m = _SAMPLE.match(line)
        assert m is not None, f"invalid sample line: {line!r}"
        assert m["name"] == current, f"sample {line!r} outside its family"
        key = line.rsplit(" ", 1)[0]
        assert key not in samples, f"duplicate sample {key}"
        samples[key] = float(m["value"])
    return samples


def test_prometheus_text_has_expected_counters_and_lag_gauge() -> None:
    broker = MemoryBroker({"t": 2})
    broker.publish_rule(RuleUpdate("a", _event_rule("a", "A"), 1))
    for _ in range(5):
        broker.produce("t", None, _val(t="A"))  # round robin: p0 gets 3, p1 gets 2
    broker.produce("t", None, b"junk")  # p0
    source = _EndSource(broker.join("g", "w1"), broker)
    worker = _worker(broker, source=source, poll_max=2)
    worker.step()  # rule feed caught up, first batch
    text = Metrics.from_worker(worker).render_prometheus()
    samples = _parse_prometheus(text)
    for counter in (
        "events",
        "matches",
        "rule_updates",
        "dead_lettered",
        "unknown_topic",
        "checkpoint_failures",
        "commit_failures",
        "partition_resets",
        "snapshot_corrupt",
        "assign_failures",
        "watermarks",
        "watermark_errors",
        "semantics_mismatch",
        "rule_rejected",
        "rule_errors",
        "dead_letter_failures",
        "records_quarantined",
    ):
        assert f"patternstudio_{counter}_total" in samples, counter
    for gauge in (
        "engine_late_dropped",
        "engine_rule_errors",
        "engine_evicted_partitions",
        "engine_quarantined_slots",
        "engine_runs_evicted",
        "engine_runs_capped",
        "engine_state_size",
        "partitions_owned",
        "partitions_backing_off",
    ):
        assert f"patternstudio_{gauge}" in samples, gauge
    lag = {p: samples[f'patternstudio_partition_lag{{topic="t",partition="{p}"}}'] for p in (0, 1)}
    rts = worker.partition_runtimes
    assert lag == {p: broker.end_offset("t", p) - rts[("t", p)].next_offset for p in (0, 1)}
    assert sum(lag.values()) == 6 - samples["patternstudio_events_total"]
    _drain(worker)
    samples = _parse_prometheus(Metrics.from_worker(worker).render_prometheus())
    assert samples['patternstudio_partition_lag{topic="t",partition="0"}'] == 0
    assert samples["patternstudio_dead_lettered_total"] == 1
    assert samples["patternstudio_matches_total"] == 5
    assert samples["patternstudio_partitions_owned"] == 2


def test_lag_gauge_omitted_without_end_offset() -> None:
    broker = MemoryBroker({"t": 1})
    broker.produce("t", None, _val(t="A"))
    worker = _worker(broker, source=_HidingSource(broker.join("g", "w1"), "end_offset"))
    _drain(worker)
    metrics = Metrics.from_worker(worker)
    assert not any(k.startswith("partition_lag") for k in metrics.snapshot())
    assert "partition_lag" not in metrics.render_prometheus()
    assert metrics.snapshot()['partition_next_offset{topic="t",partition="0"}'] == 1


def test_metrics_api_and_label_escaping() -> None:
    m = Metrics()
    m.inc("events")
    m.inc("events", 2)
    m.set_counter("matches", 7)
    m.set_gauge("lag", 3, {"topic": 'we"ird\\t\nopic', "partition": 0})
    m.set_gauge("ratio", 0.5)
    snap = m.snapshot()
    assert snap["events"] == 3
    assert snap["matches"] == 7
    assert snap["ratio"] == 0.5
    samples = _parse_prometheus(m.render_prometheus())
    assert samples["patternstudio_events_total"] == 3
    assert samples['patternstudio_lag{topic="we\\"ird\\\\t\\nopic",partition="0"}'] == 3
    with pytest.raises(ValueError, match="metric name"):
        m.inc("bad name")
    with pytest.raises(ValueError, match="label name"):
        m.set_gauge("x", 1, {"0bad": "v"})
    with pytest.raises(ValueError, match="counter"):
        m.inc("events", -1)


# ------------------------------------------------------------------ rule rejections, cosmetics
def test_rule_rejection_reason_recorded(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("v", _event_rule("v", "A"), -3))

    def no_compile(rule: Any, node: Any) -> Any:
        raise ValueError("cannot compile this")

    worker = _worker(broker)
    monkeypatch.setitem(matcher_mod._REGISTRY, "event", no_compile)
    broker.publish_rule(RuleUpdate("c", _event_rule("c", "A"), 1))
    worker.step()
    rejected = worker.rejected_rules()
    assert "version" in rejected["v"]
    assert rejected["c"] == "ValueError: cannot compile this"
    assert worker.metrics["rule_rejected"] == 2
    assert any("rule update 'c' rejected" in r.getMessage() for r in caplog.records)
    monkeypatch.undo()
    broker.publish_rule(RuleUpdate("c", _event_rule("c", "A"), 2))
    worker.step()
    assert "c" not in worker.rejected_rules()  # accepted since
    assert "c" in worker.rules


def test_checkpoint_skipped_counted_once_for_a_partition_lost_without_callback() -> None:
    broker = MemoryBroker({"t": 1})
    broker.produce("t", None, _val(t="A"))
    clock = ManualClock(0)
    worker = _worker(broker, clock=clock)
    _drain(worker)
    broker.leave("g", "w1", graceful=False)  # lost: no revoke callback
    for _ in range(5):
        clock.advance(10_000)
        worker.step()
    worker.stop()
    assert worker.metrics["checkpoint_skipped"] == 1
    assert worker.metrics["checkpoints"] == 0


# ------------------------------------------------------------------ corrupt snapshots, end offsets
class _NegEndSource(_EndSource):
    def end_offset(self, topic: str, partition: int) -> int:
        return -1001  # confluent: unknown


def _foreign_snapshot_store() -> MemorySnapshotStore:
    store = MemorySnapshotStore()
    store.save("t", 0, PartitionRuntime("other", 0, {}, None).snapshot())  # wrong partition
    return store


def test_fail_on_corrupt_snapshot_fails_the_assignment() -> None:
    broker = MemoryBroker({"t": 1})
    broker.produce("t", None, _val(t="A"))
    store, clock = _foreign_snapshot_store(), ManualClock(0)
    worker = _worker(broker, store=store, clock=clock, fail_on_corrupt_snapshot=True)
    for _ in range(3):
        worker.step()
    assert worker.partition_runtimes == {}  # never started fresh
    assert worker.metrics["snapshot_corrupt"] >= 1
    assert worker.metrics["assign_failures"] >= 1
    assert worker.metrics["events"] == 0
    store.delete("t", 0)  # the operator removes the bad snapshot
    clock.advance(30_000)
    _drain(worker)
    assert worker.partition_runtimes[TP].next_offset == 1

    broker2 = MemoryBroker({"t": 1})
    broker2.produce("t", None, _val(t="A"))
    lenient = _worker(broker2, store=_foreign_snapshot_store())  # default: start fresh
    _drain(lenient)
    assert lenient.metrics["snapshot_corrupt"] == 1
    assert lenient.metrics["assign_failures"] == 0
    assert lenient.partition_runtimes[TP].next_offset == 1
    with pytest.raises(TypeError, match="fail_on_corrupt_snapshot"):
        WorkerConfig(topics={"t": "default"}, fail_on_corrupt_snapshot=1)  # type: ignore[arg-type]


def test_negative_end_offset_is_unknown() -> None:
    broker = MemoryBroker({"t": 1})
    broker.produce("t", None, _val(t="A"))
    store = MemorySnapshotStore()
    first = _worker(broker, store=store)
    _drain(first)
    first.stop()
    broker.leave("g", "w1")
    second = _worker(broker, store=store, source=_NegEndSource(broker.join("g", "w1"), broker))
    _drain(second)
    assert second.metrics["snapshots_restored"] == 1
    assert second.metrics["snapshot_corrupt"] == 0
    assert second.partition_lag() == {}
    assert "partition_lag" not in Metrics.from_worker(second).render_prometheus()


def test_lag_covers_partitions_without_runtime() -> None:
    class _LockedStore(MemorySnapshotStore):
        def load(self, topic: str, partition: int) -> dict[str, Any] | None:
            raise OSError("locked")

    broker = MemoryBroker({"t": 1})
    for _ in range(4):
        broker.produce("t", None, _val(t="A"))
    source = _EndSource(broker.join("g", "w1"), broker)
    worker = _worker(broker, store=_LockedStore(), source=source)
    worker.step()
    assert worker.partition_runtimes == {}
    assert worker.partition_lag() == {TP: 4}  # committed offset: none -> 0
    samples = _parse_prometheus(Metrics.from_worker(worker).render_prometheus())
    assert samples['patternstudio_partition_lag{topic="t",partition="0"}'] == 4


def test_the_guide_lists_every_worker_counter() -> None:
    guide = (Path(__file__).parents[3] / "docs" / "runtime.md").read_text(encoding="utf-8")
    counters = guide.split("- Counters:")[1].split("- Gauges:")[0]
    assert [name for name in METRIC_NAMES if f"`{name}`" not in counters] == []

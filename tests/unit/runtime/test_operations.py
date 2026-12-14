"""Task 6 (Plan 3): dead letter, poison input, backoff, metrics, strict mode."""

import json
import re
from dataclasses import dataclass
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
    Record,
    RuleUpdate,
    Worker,
    WorkerConfig,
)
from patternstudio.runtime.deadletter import DeadLetterSink, MemoryDeadLetter
from patternstudio.runtime.metrics import Metrics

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


class _PoisonSink(MemorySink):
    """Rejects every match of rule ``p`` (a record-specific, persistent sink failure)."""

    def emit(self, match: Match) -> None:
        if match.rule_id == "p":
            raise RuntimeError("sink rejects P")
        super().emit(match)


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


def _drain(worker: Worker) -> int:
    total = 0
    while (n := worker.step()) > 0:
        total += n
    return total


def _poison_setup(**cfg: Any) -> tuple[MemoryBroker, Worker, _PoisonSink, MemoryDeadLetter, Any]:
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("a", _event_rule("a", "A"), 1))
    broker.publish_rule(RuleUpdate("p", _event_rule("p", "P"), 1))
    broker.produce("t", None, _val(t="A", n=0))
    broker.produce("t", None, _val(t="P", n=1))
    broker.produce("t", None, _val(t="A", n=2))
    sink, dl, clock = _PoisonSink(), MemoryDeadLetter(), ManualClock(1000)
    worker = _worker(broker, sink=sink, dead_letter=dl, clock=clock, **cfg)
    return broker, worker, sink, dl, clock


@dataclass
class _Ctl:
    bad: str = "BAD"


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
            raise RuntimeError("matcher boom")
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
def raising_rule(monkeypatch: pytest.MonkeyPatch) -> Rule:
    ctl = _Ctl()
    monkeypatch.setitem(matcher_mod._REGISTRY, "event", lambda rule, node: _RaisingMatcher(ctl))
    return _event_rule("r", "A")


# ------------------------------------------------------------------ dead letter
def test_dead_letter_contract_and_memory_sink() -> None:
    from patternstudio.runtime import sinks

    assert sinks.DeadLetterSink is DeadLetterSink  # backward-compatible re-export
    dl = MemoryDeadLetter(capacity=2)
    assert isinstance(dl, DeadLetterSink)
    recs = [Record("t", 0, i, None, b"x", 0) for i in range(3)]
    for i, rec in enumerate(recs):
        dl.put(rec, f"r{i}")
    assert dl.records == [(recs[1], "r1"), (recs[2], "r2")]  # oldest dropped
    assert dl.dropped == 1
    assert len(dl) == 2
    assert MemoryDeadLetter().capacity is None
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
def test_poison_record_quarantined_after_n_resets_and_written_to_dead_letter() -> None:
    broker, worker, sink, dl, clock = _poison_setup()
    for _ in range(40):
        worker.step()
        clock.advance(30_000)
    assert worker.metrics["partition_resets"] == 5
    assert worker.metrics["records_quarantined"] == 1
    [(rec, reason)] = dl.records
    assert (rec.topic, rec.partition, rec.offset) == ("t", 0, 1)
    assert reason == "poison: RuntimeError: sink rejects P"
    # the partition keeps processing later records
    assert {m.event_ids for m in sink.matches} == {("t:0:0",), ("t:0:2",)}
    assert worker.partition_runtimes[TP].next_offset == 3
    broker.produce("t", None, _val(t="A", n=3))
    _drain(worker)
    assert ("t:0:3",) in {m.event_ids for m in sink.matches}
    worker.stop()
    assert broker.committed("g", "t", 0) == 4


def test_poison_quarantine_threshold_is_configurable_and_can_be_disabled() -> None:
    _, worker, _, dl, clock = _poison_setup(quarantine_after_resets=2)
    for _ in range(10):
        worker.step()
        clock.advance(30_000)
    assert worker.metrics["partition_resets"] == 2
    assert len(dl.records) == 1

    _, worker, _, dl, clock = _poison_setup(quarantine_after_resets=None)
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


def test_backoff_uses_manual_clock() -> None:
    broker, worker, _, _, clock = _poison_setup()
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


def test_backoff_is_capped(monkeypatch: pytest.MonkeyPatch) -> None:
    _, worker, _, _, clock = _poison_setup(
        quarantine_after_resets=None, backoff_base_ms=100, backoff_max_ms=250
    )
    delays = []
    for _ in range(12):
        worker.step()
        delays.extend(worker.backing_off().values())
        clock.advance(1000)
    assert max(delays) == 250
    assert 200 in delays


def test_run_sleeps_while_backing_off() -> None:
    _, worker, _, _, _ = _poison_setup()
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
    assert reason == "poison: RuntimeError: matcher boom"
    assert len(sink.matches) == 1  # the A record after the quarantined one
    assert worker.partition_runtimes[TP].next_offset == 2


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
    worker = _worker(broker)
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

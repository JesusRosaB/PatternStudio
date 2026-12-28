"""Saving the state must leave time for the events, however much state there is."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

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
from patternstudio.runtime.worker import MAX_CKPT_PAUSE_MS


class _SlowStore(MemorySnapshotStore):
    def __init__(self, clock: ManualClock, took_ms: int) -> None:
        super().__init__()
        self.clock, self.took_ms, self.at = clock, took_ms, []  # type: ignore[var-annotated]

    def save(self, topic: str, partition: int, data: Mapping[str, Any]) -> None:
        self.at.append((partition, self.clock.now_ms()))
        self.clock.advance(self.took_ms)
        super().save(topic, partition, data)


class _SlowSink(MemorySink):
    def __init__(self, clock: ManualClock) -> None:
        super().__init__()
        self.clock, self.next_ms = clock, 0

    def flush(self) -> None:
        took, self.next_ms = self.next_ms, 0
        self.clock.advance(took)


def _run(
    took_ms: int, seconds: int, partitions: int = 1, flush_ms: int = 0
) -> tuple[_SlowStore, Worker]:
    """500 events a second, until ``seconds`` have passed. The first flush takes ``flush_ms``."""
    where = {"kind": "cmp", "field": "t", "op": "==", "value": "A"}
    event = {"kind": "event", "where": where}
    pattern = {"kind": "sequence", "within_ms": 10_000, "steps": [{"event": event}] * 2}
    rule = Rule.model_validate({"id": "r", "name": "r", "pattern": pattern, "partition_by": ["k"]})
    broker, clock = MemoryBroker({"t": partitions}), ManualClock(1_000_000)
    broker.publish_rule(RuleUpdate("r", rule, 1))
    store = _SlowStore(clock, took_ms)
    config = WorkerConfig({"t": "default"}, snapshot_every_events=1000, snapshot_every_ms=5000)
    sink = _SlowSink(clock)
    sink.next_ms = flush_ms
    worker = Worker(broker.join("g", "w"), MemoryRuleFeed(broker), sink, store, clock, config)
    worker._cpu = lambda: clock.now_ms() / 1000
    value = json.dumps({"t": "A", "k": 1}).encode()
    end = clock.now_ms() + seconds * 1000
    while clock.now_ms() < end:
        for _ in range(50):
            broker.produce("t", None, value)
        clock.advance(100)
        worker.step()
    return store, worker


def test_a_small_state_is_saved_as_often_as_configured() -> None:
    store, worker = _run(took_ms=0, seconds=20)
    assert len(store.at) == 10
    assert worker.checkpoint_pause_ms() == 0


def test_a_broker_that_was_away_does_not_delay_the_next_saves() -> None:
    store, worker = _run(took_ms=0, seconds=60, flush_ms=8000)
    assert worker.checkpoint_pause_ms() == 0
    gaps = [b - a for (_, a), (_, b) in zip(store.at, store.at[1:], strict=False)]
    assert max(gaps) <= 5100


def test_only_work_counts_and_not_the_wait_for_the_store() -> None:
    store, worker = _run(took_ms=0, seconds=20)
    worker._cpu = lambda: 5.0  # it does not go on while the thread waits
    store.took_ms = 8000
    worker.stop()
    assert worker.checkpoint_pause_ms() == 0


def test_a_large_state_is_saved_less_often() -> None:
    store, worker = _run(took_ms=700, seconds=100, partitions=2)
    assert 700 * len(store.at) <= 0.13 * 100_000
    assert {p for p, _ in store.at} == {0, 1}
    assert worker.checkpoint_pause_ms() == 14_000
    assert worker.metrics["checkpoint_ms"] == 700 * len(store.at)
    assert (
        "patternstudio_checkpoint_pause_ms 14000" in Metrics.from_worker(worker).render_prometheus()
    )


def test_the_pause_has_an_end_and_a_stop_does_not_wait_for_it() -> None:
    store, worker = _run(took_ms=4000, seconds=300)
    assert worker.checkpoint_pause_ms() == MAX_CKPT_PAUSE_MS
    gaps = [b - a for (_, a), (_, b) in zip(store.at, store.at[1:], strict=False)]
    assert gaps and max(gaps) <= MAX_CKPT_PAUSE_MS + 1000
    n = len(store.at)
    worker.stop()
    assert len(store.at) == n + 1


def test_half_of_the_time_is_left_for_events_however_large_the_state_is() -> None:
    store, worker = _run(took_ms=60_000, seconds=1000)
    assert worker.checkpoint_pause_ms() == 120_000
    assert 7 <= len(store.at) <= 9

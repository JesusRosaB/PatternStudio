"""R25 of 3.0: a worker drops a resent event by its ``patternstudio-event-id``.

The header is ``<key>/<position>`` (the API) or any text (a direct producer). The worker keeps the
ids it saw in the partition state, so that a takeover or a replay decides the same way, and counts
the keys in one budget for all its partitions.
"""

from __future__ import annotations

import json
import urllib.request
from collections.abc import Iterable
from typing import Any

import pytest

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
from patternstudio.runtime.__main__ import build_config, build_parser
from patternstudio.runtime.event_dedup import EVENT_ID_HEADER, EventDedup
from patternstudio.runtime.kafka_state import MAX_SNAPSHOT_BYTES
from patternstudio.runtime.metrics import Metrics
from patternstudio.runtime.metrics_http import MetricsServer
from patternstudio.runtime.partition import PartitionRuntime
from patternstudio.runtime.snapshot import _dumps

WINDOW_MS = 600_000
V8_LIMIT = MAX_SNAPSHOT_BYTES // 4
"""Spike V8: the dedup state is checked against a quarter of ``--max-snapshot-bytes``; the engine
state of the partition comes on top (tests/benchmarks/dedup_snapshot_bench.py)."""


def _every_event() -> Rule:
    return Rule.model_validate(
        {
            "id": "every",
            "name": "every",
            "pattern": {
                "kind": "event",
                "where": {"kind": "cmp", "field": "t", "op": "==", "value": "A"},
            },
        }
    )


def _broker(partitions: int = 1) -> MemoryBroker:
    broker = MemoryBroker({"t": partitions})
    broker.publish_rule(RuleUpdate("every", _every_event(), 1))
    return broker


def _send(
    broker: MemoryBroker,
    name: str,
    event_id: str | bytes | None,
    append_ms: int = 1_000_000,
    *,
    partition: int = 0,
) -> None:
    """An event ``name`` with the header ``event_id`` (none for ``None``), appended at
    ``append_ms``."""
    if event_id is None:
        headers: tuple[tuple[str, bytes | None], ...] = ()
    else:
        value = event_id.encode() if isinstance(event_id, str) else event_id
        headers = ((EVENT_ID_HEADER, value),)
    broker.produce(
        "t",
        None,
        json.dumps({"t": "A", "name": name}).encode(),
        append_ms,
        partition=partition,
        append_time=True,
        headers=headers,
    )


def _worker(
    broker: MemoryBroker,
    member: str = "w1",
    *,
    store: Any = None,
    sink: MemorySink | None = None,
    clock: ManualClock | None = None,
    **config: Any,
) -> tuple[Worker, MemorySink]:
    sink = MemorySink() if sink is None else sink
    worker = Worker(
        broker.join("g", member),
        MemoryRuleFeed(broker),
        sink,
        MemorySnapshotStore() if store is None else store,
        ManualClock() if clock is None else clock,
        WorkerConfig(topics={"t": "default"}, **config),
    )
    return worker, sink


def _drain(*workers: Worker) -> None:
    for _ in range(10_000):
        if sum(w.step() for w in workers) == 0 and sum(w.step() for w in workers) == 0:
            return
    raise AssertionError("workers did not go idle")


def _saw(sink: MemorySink) -> list[str]:
    """The names of the events that the engine matched, in order."""
    return [m.events["_"][0]["name"] for m in sink.matches]


@pytest.fixture
def fake_state() -> MemorySnapshotStore:
    return MemorySnapshotStore()


# ------------------------------------------------------------------ the rule
def test_repeat_within_the_window_by_append_time_is_dropped() -> None:
    broker = _broker()
    _send(broker, "k/0", "k/0", 1_000_000)
    _send(broker, "k/1", "k/1", 1_000_000)
    clock = ManualClock(1_000_000)
    worker, sink = _worker(broker, clock=clock)
    _drain(worker)
    clock.advance(3 * WINDOW_MS)  # the worker reads the copies late: its clock does not count
    _send(broker, "k/0 again", "k/0", 1_000_000 + WINDOW_MS)  # at the edge: still a repeat
    _send(broker, "k/1 again", "k/1", 1_000_000 + WINDOW_MS)
    _drain(worker)
    engine_saw = _saw(sink)
    assert engine_saw == ["k/0", "k/1"]
    assert worker.metrics["event_repeats_dropped"] == 2
    assert worker.metrics["events"] == 2 and worker.metrics["records"] == 4


def test_a_copy_appended_after_the_window_counts_again() -> None:
    """The window is measured between append times: the clock of the worker plays no part."""
    broker = _broker()
    _send(broker, "first", "k/0", 1_000_000)
    _send(broker, "late copy", "k/0", 1_000_001 + WINDOW_MS)
    worker, sink = _worker(broker)
    _drain(worker)
    assert _saw(sink) == ["first", "late copy"]
    assert worker.metrics["event_repeats_dropped"] == 0


def test_a_copy_keeps_its_key_in_the_window() -> None:
    """Each copy counts as seen at its own append time."""
    broker = _broker()
    _send(broker, "first", "k/0", 1_000_000)
    _send(broker, "copy", "k/0", 1_000_000 + WINDOW_MS)
    _send(broker, "second copy", "k/0", 1_000_000 + 2 * WINDOW_MS)
    worker, sink = _worker(broker)
    _drain(worker)
    assert _saw(sink) == ["first"]


def test_events_without_an_id_are_never_dropped() -> None:
    broker = _broker()
    for name in ("a", "a", "a"):
        _send(broker, name, None)
    worker, sink = _worker(broker)
    _drain(worker)
    assert _saw(sink) == ["a", "a", "a"]
    assert worker.metrics["event_repeats_dropped"] == 0


def test_a_copy_in_the_same_fetch_batch_is_dropped() -> None:
    broker = _broker()
    _send(broker, "one", "batch/0")
    _send(broker, "copy", "batch/0")
    _send(broker, "two", "batch/1")
    worker, sink = _worker(broker, poll_max=500)
    _drain(worker)
    assert _saw(sink) == ["one", "two"]


def test_ids_are_per_partition() -> None:
    """The same id in another partition is another event (the spec: "in the same partition")."""
    broker = _broker(2)
    _send(broker, "p0", "k/0", partition=0)
    _send(broker, "p1", "k/0", partition=1)
    worker, sink = _worker(broker)
    _drain(worker)
    assert sorted(_saw(sink)) == ["p0", "p1"]


def test_an_id_without_a_position_is_one_id() -> None:
    broker = _broker()
    _send(broker, "order", "order-42")
    _send(broker, "copy", "order-42")
    _send(broker, "other", "order-42/x")  # no position after the last slash: another id
    worker, sink = _worker(broker)
    _drain(worker)
    assert _saw(sink) == ["order", "other"]


@pytest.mark.parametrize(
    "value",
    [
        "x" * 129,  # longer than an Idempotency-Key may be
        "x" * 129 + "/0",
        "/0",  # no key
        "",
    ],
)
def test_an_id_that_is_too_long_or_empty_is_no_id(value: str, caplog: Any) -> None:
    broker = _broker()
    _send(broker, "one", value)
    _send(broker, "two", value)
    worker, sink = _worker(broker)
    _drain(worker)
    assert _saw(sink) == ["one", "two"]
    assert worker.metrics["event_ids_invalid"] == 2
    assert len([r for r in caplog.records if EVENT_ID_HEADER in r.getMessage()]) == 1


def test_an_id_of_a_router_is_no_id_and_not_invalid() -> None:
    # the copies of a router are exact already; each route: id would take a key
    broker = _broker()
    _send(broker, "one", "route:payments:0:7")
    _send(broker, "two", "route:payments:0:7")
    worker, sink = _worker(broker)
    _drain(worker)
    assert _saw(sink) == ["one", "two"]
    assert worker.metrics["event_ids_invalid"] == 0
    assert "route:payments:0:7" not in worker.partition_runtimes["t", 0].event_dedup


def test_an_id_of_128_characters_counts() -> None:
    broker = _broker()
    _send(broker, "one", "x" * 128 + "/0")
    _send(broker, "copy", "x" * 128 + "/0")
    _send(broker, "bare", "y" * 128)
    _send(broker, "bare copy", "y" * 128)
    worker, sink = _worker(broker)
    _drain(worker)
    assert _saw(sink) == ["one", "bare"]
    assert worker.metrics["event_ids_invalid"] == 0


def test_a_header_without_a_value_is_no_id() -> None:
    broker = _broker()
    for name in ("one", "two"):
        broker.produce(
            "t",
            None,
            json.dumps({"t": "A", "name": name}).encode(),
            1000,
            partition=0,
            append_time=True,
            headers=((EVENT_ID_HEADER, None),),
        )
    worker, sink = _worker(broker)
    _drain(worker)
    assert _saw(sink) == ["one", "two"]


def test_an_invalid_event_is_not_seen() -> None:
    """A record that goes to the dead-letter path does not mark its id: a good copy runs."""
    broker = _broker()
    broker.produce(
        "t", None, b"not json", 1000, partition=0, append_time=True,
        headers=((EVENT_ID_HEADER, b"k/0"),),
    )  # fmt: skip
    _send(broker, "good copy", "k/0", 1000)
    worker, sink = _worker(broker)
    _drain(worker)
    assert _saw(sink) == ["good copy"]


# ------------------------------------------------------------------ partition state
def test_seen_state_survives_a_takeover(fake_state: MemorySnapshotStore) -> None:
    broker = _broker()
    for n in range(3):
        _send(broker, f"k/{n}", f"k/{n}")
    worker_a, sink_a = _worker(broker, "A", store=fake_state)
    _drain(worker_a)
    worker_a.stop()  # saves the partition
    broker.leave("g", "A")
    assert _saw(sink_a) == ["k/0", "k/1", "k/2"]
    for n in range(3):  # the client did not hear from the first send: it sends the batch again
        _send(broker, f"k/{n} again", f"k/{n}", 1_060_000)
    worker_b, sink_b = _worker(broker, "B", store=fake_state)
    _drain(worker_b)
    engine_of_B_saw = _saw(sink_b)
    assert engine_of_B_saw == []
    assert worker_b.metrics["snapshots_restored"] == 1
    assert worker_b.metrics["event_repeats_dropped"] == 3


def test_takeover_after_a_resend_that_the_dead_worker_dropped(
    fake_state: MemorySnapshotStore,
) -> None:
    """A saved after the first copy, dropped the second one and died before the next save: B
    reads the second copy again, and drops it too."""
    broker = _broker()
    _send(broker, "first", "k/0")
    worker_a, sink_a = _worker(broker, "A", store=fake_state, snapshot_every_events=1000)
    _drain(worker_a)
    worker_a.stop()  # saves; the worker goes on
    _send(broker, "copy", "k/0", 1_000_500)
    _drain(worker_a)
    assert worker_a.metrics["event_repeats_dropped"] == 1
    broker.leave("g", "A", graceful=False)  # killed: no last save
    worker_b, sink_b = _worker(broker, "B", store=fake_state)
    _drain(worker_b)
    assert _saw(sink_a) == ["first"] and _saw(sink_b) == []
    assert worker_b.metrics["event_repeats_dropped"] == 1


def test_a_replay_from_the_restore_point_decides_the_same(fake_state: MemorySnapshotStore) -> None:
    """The records after the snapshot are read again: an event that the snapshot does not hold is
    run again (its effect was lost with the memory), a copy of one that it holds is dropped."""
    broker = _broker()
    _send(broker, "first", "k/0")
    worker_a, _ = _worker(broker, "A", store=fake_state)
    _drain(worker_a)
    worker_a.stop()
    broker.leave("g", "A", graceful=False)
    _send(broker, "copy of first", "k/0", 1_000_100)
    _send(broker, "second", "k/1", 1_000_100)
    worker_b, sink_b = _worker(broker, "B", store=fake_state, snapshot_every_events=1000)
    _drain(worker_b)  # runs "second" and drops the copy, but does not save
    broker.leave("g", "B", graceful=False)
    worker_c, sink_c = _worker(broker, "C", store=fake_state)
    _drain(worker_c)
    assert _saw(sink_b) == ["second"] and _saw(sink_c) == ["second"]
    assert worker_c.metrics["event_repeats_dropped"] == 1


def test_the_snapshot_holds_the_seen_state_in_event_seen() -> None:
    broker = _broker()
    _send(broker, "a", "k/0")
    _send(broker, "b", "k/1")
    _send(broker, "c", "k/3")
    worker, _ = _worker(broker)
    _drain(worker)
    data = worker.partition_runtimes["t", 0].snapshot(0)
    assert data["engine"]["event_seen"] == {"keys": [["k", 1_000_000, [[0, 2], [3, 4]], False]]}


def test_a_snapshot_without_event_seen_restores_empty() -> None:
    """A snapshot of 2.x (engine version 1) or of a worker that saw no id has none."""
    rt = PartitionRuntime("t", 0, {}, None)
    data = rt.snapshot(0)
    assert data["engine"]["event_seen"] == {}  # nothing seen: written as before
    del data["engine"]["event_seen"]
    restored = PartitionRuntime.restore(data, {}, None)
    assert len(restored.event_dedup) == 0 and restored.event_seen_error is None


def test_an_unreadable_event_seen_keeps_the_engine_state() -> None:
    rt = PartitionRuntime("t", 0, {"every": _every_event()}, None, versions={"every": 1})
    data = rt.snapshot(0)
    data["engine"]["event_seen"] = {"keys": [["SECRET", "x", [], False]]}
    restored = PartitionRuntime.restore(data, {}, None)
    assert len(restored.event_dedup) == 0
    assert restored.event_seen_error is not None and "SECRET" not in restored.event_seen_error
    assert restored.rules_version == {"every": 1}


def test_snapshot_size_matches_v8() -> None:
    """120 000 keys of 32 hex characters, batches of 500 events: the JSON of the partition
    snapshot stays within the share of ``--max-snapshot-bytes`` that spike V8 gave the state."""
    dedup = EventDedup(WINDOW_MS, 200_000)
    for n in range(120_000):
        key = f"{n:032x}"
        dedup.seen((key, 0), 1_700_000_000_000 + n)
        dedup.seen((key, 499), 1_700_000_000_000 + n)  # a gap: two ranges
    rt = PartitionRuntime("events", 0, {}, None)
    rt.event_dedup = dedup
    snapshot_bytes = _dumps(rt.snapshot(1_700_000_000_000)).encode()
    assert len(json.loads(snapshot_bytes)["engine"]["event_seen"]["keys"]) == 120_000
    assert len(snapshot_bytes) <= V8_LIMIT
    assert len(snapshot_bytes) < 12 * 1024 * 1024  # about 90 bytes per key


# ------------------------------------------------------------------ budget
def _seen_data(keys: Iterable[str], at_ms: int) -> dict[str, Any]:
    return {"keys": [[key, at_ms, [[0, 1]], False] for key in keys]}


def _saved_with_keys(store: MemorySnapshotStore, partition: int, keys: list[str], at: int) -> None:
    rt = PartitionRuntime("t", partition, {"every": _every_event()}, None, versions={"every": 1})
    data = rt.snapshot(0)
    data["engine"]["event_seen"] = _seen_data(keys, at)
    store.save("t", partition, data)


def test_budget_is_per_worker(fake_state: MemorySnapshotStore) -> None:
    """200 000 keys over 3 partitions fill the budget of one worker: one more key sheds one."""
    broker = _broker(3)
    for partition, count in enumerate((66_667, 66_667, 66_666)):
        keys = [f"p{partition}-{n}" for n in range(count)]
        _saved_with_keys(fake_state, partition, keys, 1_000_000 + partition)
    worker, sink = _worker(broker, store=fake_state)
    _drain(worker)
    assert worker.metrics["event_dedup_keys_shed"] == 0
    assert sum(len(rt.event_dedup) for rt in worker.partition_runtimes.values()) == 200_000
    _send(broker, "new", "new-key/0", 1_000_010, partition=2)
    _drain(worker)
    shed_total = worker.metrics["event_dedup_keys_shed"]
    assert shed_total == 1
    assert _saw(sink) == ["new"]
    # the key seen longest ago of the worker went, in partition 0
    assert "p0-0" not in worker.partition_runtimes["t", 0].event_dedup
    assert "p2-0" in worker.partition_runtimes["t", 2].event_dedup
    assert worker.warnings() == ["event_dedup_shedding"]


def test_shedding_across_partitions_forgets_the_oldest_key(caplog: Any) -> None:
    broker = _broker(2)
    _send(broker, "old", "old/0", 1_000_000, partition=0)
    worker, sink = _worker(broker, event_dedup_max_keys=2)
    _drain(worker)
    _send(broker, "b", "b/0", 1_000_100, partition=1)
    _send(broker, "c", "c/0", 1_000_200, partition=1)
    _drain(worker)
    assert worker.metrics["event_dedup_keys_shed"] == 1
    assert "old" not in worker.partition_runtimes["t", 0].event_dedup
    assert len([r for r in caplog.records if "event_dedup_shedding" in r.getMessage()]) == 1
    _send(broker, "old copy", "old/0", 1_000_300, partition=0)  # forgotten: counts again
    _send(broker, "c copy", "c/0", 1_000_300, partition=1)
    _drain(worker)
    assert sorted(_saw(sink)) == ["b", "c", "old", "old copy"]
    assert worker.metrics["event_repeats_dropped"] == 1
    text = Metrics.from_worker(worker).render_prometheus()
    assert "\npatternstudio_event_dedup_keys_shed_total 2\n" in text
    assert "\npatternstudio_event_repeats_dropped_total 1\n" in text
    assert "\npatternstudio_event_ids_invalid_total 0\n" in text


def test_a_key_in_several_partitions_counts_once() -> None:
    """A batch whose events have different partition keys is in several partitions: ruling R-D
    counts the bound in different keys, and sheds a key in all of them at once."""
    broker = _broker(3)
    for partition in range(3):
        _send(broker, f"a{partition}", f"a/{partition}", 1_000_000, partition=partition)
    worker, _ = _worker(broker, event_dedup_max_keys=2)
    _drain(worker)
    _send(broker, "b", "b/0", 1_000_100, partition=0)
    _drain(worker)
    assert worker.metrics["event_dedup_keys_shed"] == 0  # a and b: two keys, in four entries
    _send(broker, "c", "c/0", 1_000_200, partition=1)
    _drain(worker)
    assert worker.metrics["event_dedup_keys_shed"] == 1
    runtimes = worker.partition_runtimes
    assert not any("a" in runtimes["t", p].event_dedup for p in range(3))
    assert "b" in runtimes["t", 0].event_dedup and "c" in runtimes["t", 1].event_dedup


def test_a_revoked_partition_takes_its_keys_out_of_the_budget(
    fake_state: MemorySnapshotStore,
) -> None:
    broker = _broker(2)
    _send(broker, "a", "a/0", 1_000_000, partition=0)
    _send(broker, "b", "b/0", 1_000_000, partition=1)
    worker_a, _ = _worker(broker, "A", store=fake_state, event_dedup_max_keys=2)
    _drain(worker_a)
    worker_b, _ = _worker(broker, "B", store=fake_state, event_dedup_max_keys=2)
    _drain(worker_a, worker_b)
    assert len(worker_a.partition_runtimes) == 1 and len(worker_b.partition_runtimes) == 1
    mine = next(iter(worker_a.partition_runtimes))[1]
    _send(broker, "c", "c/0", 1_000_100, partition=mine)
    _drain(worker_a, worker_b)
    # A holds two keys now, the one of the partition that went to B no longer counts
    assert worker_a.metrics["event_dedup_keys_shed"] == 0
    assert worker_b.metrics["event_dedup_keys_shed"] == 0


def test_a_restored_state_over_the_budget_is_shed_at_once(fake_state: MemorySnapshotStore) -> None:
    broker = _broker()
    _saved_with_keys(fake_state, 0, ["a", "b", "c"], 1000)
    worker, _ = _worker(broker, store=fake_state, event_dedup_max_keys=2)
    _drain(worker)
    assert worker.metrics["event_dedup_keys_shed"] == 1
    assert list(worker.partition_runtimes["t", 0].event_dedup.keys()) == ["b", "c"]


def test_no_warning_without_shedding() -> None:
    broker = _broker()
    _send(broker, "a", "a/0")
    worker, _ = _worker(broker)
    _drain(worker)
    assert worker.warnings() == []


# ------------------------------------------------------------------ options and health
def test_worker_options() -> None:
    base = ["worker", "--bootstrap", "b:1", "--state-dir", "s", "--events", "t=default"]
    config = build_config(build_parser().parse_args(base))
    assert (config.event_dedup_window_ms, config.event_dedup_max_keys) == (600_000, 200_000)
    more = [*base, "--event-dedup-window-ms", "60000", "--event-dedup-max-keys", "5000"]
    config = build_config(build_parser().parse_args(more))
    assert (config.event_dedup_window_ms, config.event_dedup_max_keys) == (60_000, 5000)
    for option in ("--event-dedup-window-ms", "--event-dedup-max-keys"):
        with pytest.raises(SystemExit):
            build_parser().parse_args([*base, option, "0"])
    with pytest.raises(ValueError, match="event_dedup_max_keys"):
        WorkerConfig(topics={"t": "default"}, event_dedup_max_keys=0)


def test_healthz_gives_the_warnings_with_the_token() -> None:
    server = MetricsServer(
        lambda: "",
        "127.0.0.1",
        0,
        health=lambda: "ok",
        warnings=lambda: ["event_dedup_shedding"],
        token="secret",
    )
    server.start()
    try:
        url = f"http://127.0.0.1:{server.port}/healthz"
        with urllib.request.urlopen(url, timeout=10) as answer:
            assert (answer.status, json.loads(answer.read())) == (200, {"status": "ok"})
        request = urllib.request.Request(url, headers={"Authorization": "Bearer secret"})
        with urllib.request.urlopen(request, timeout=10) as answer:
            body = json.loads(answer.read())
        assert answer.status == 200
        assert body == {"status": "ok", "reasons": [], "warnings": ["event_dedup_shedding"]}
    finally:
        server.stop()

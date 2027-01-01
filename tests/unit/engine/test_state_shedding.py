"""State is bounded and visible (R30): past the memory limit the keys updated longest ago are shed,
each one counted, recorded as a dead letter and shown as a health warning; the limit is compared
with an estimate that stays within 20 % of the memory the process really takes."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from patternstudio.api.embedded import EmbeddedBackend
from patternstudio.api.metrics import Metrics as ApiMetrics
from patternstudio.engine.engine import SHEDDING_WINDOW_S, Engine, Shed, StateBudget
from patternstudio.ir.models import Rule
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
from tests.skips import skip_for

ROOT = Path(__file__).resolve().parents[3]


def _window_rule(rule_id: str = "r1") -> Rule:
    """A sliding window that never alerts: every event of a key adds an entry to its state."""
    pattern = {
        "kind": "window",
        "window": {"type": "sliding", "size_ms": 1_000_000},
        "field": "v",
        "agg": "count",
        "op": ">=",
        "value": 1_000_000,
    }
    return Rule.model_validate(
        {"id": rule_id, "name": rule_id, "pattern": pattern, "partition_by": ["k"]}
    )


def _event(key: str) -> dict[str, Any]:
    return {"k": key, "v": 1.5}


class _Clock:
    def __init__(self) -> None:
        self.s = 1000.0

    def __call__(self) -> float:
        return self.s


# ------------------------------------------------------------------------------ the engine
def test_least_recently_updated_keys_go_first() -> None:
    budget = StateBudget(None)
    engine = Engine(state_budget=budget)
    engine.add_rule(_window_rule())
    engine.on_event(_event("k3"), 1)  # k3 comes first ...
    engine.on_event(_event("k1"), 2)
    one = budget.used  # one key with one entry
    engine.on_event(_event("k2"), 3)
    engine.on_event(_event("k3"), 4)  # ... and is touched last: k1, k2, k3 from the oldest
    used = budget.used
    # room for k3 and a new key: k1 and k2 must both go, k3 must stay
    budget.limit = used - one // 2
    engine.on_event(_event("k4"), 5)
    shed_keys = [s.key for s in budget.take_shed()]
    assert shed_keys == ["k1", "k2"]  # k3 touched last
    kept = sorted(p["key"][0] for p in engine.snapshot()["partitions"]["r1"])
    assert kept == ["k3", "k4"]
    assert budget.used <= budget.limit
    assert budget.used == engine.state_bytes()


def test_a_shed_key_starts_fresh_and_is_not_saved() -> None:
    budget = StateBudget(None)
    engine = Engine(state_budget=budget)
    engine.add_rule(_window_rule())
    for ts, key in enumerate(("k1", "k1", "k2")):
        engine.on_event(_event(key), ts)
    budget.limit = budget.used - 1
    engine.on_event(_event("k2"), 10)
    assert budget.take_shed() == [Shed("r1", "k1", 10)]
    snap = engine.snapshot()
    assert [p["key"] for p in snap["partitions"]["r1"]] == [["k2"]]
    restored = Engine(state_budget=StateBudget(None))
    restored.restore(snap)
    assert restored.state_budget is not None
    assert restored.state_budget.used == restored.state_bytes() > 0
    restored.on_event(_event("k1"), 11)
    k1 = next(p for p in restored.snapshot()["partitions"]["r1"] if p["key"] == ["k1"])
    assert len(k1["state"]["history"]) == 1  # not the two entries it had before it was shed


def test_the_budget_follows_drops_and_rule_changes() -> None:
    budget = StateBudget(None)
    engine = Engine(state_budget=budget)
    engine.add_rule(_window_rule("r1"))
    engine.add_rule(_window_rule("r2"))
    for ts, key in enumerate(("a", "b", "c")):
        engine.on_event(_event(key), ts)
    assert budget.used == engine.state_bytes() > 0
    engine.remove_rule("r1")
    assert budget.used == engine.state_bytes() > 0
    budget.leave(engine)
    assert budget.used == 0 and engine.state_budget is None


def test_records_are_limited_but_every_key_counts() -> None:
    clock = _Clock()
    budget = StateBudget(None, monotonic=clock, records_per_minute=2)
    engine = Engine(state_budget=budget)
    engine.add_rule(_window_rule())
    engine.on_event(_event("k0"), 0)
    budget.limit = budget.used  # one key fits
    for i in range(1, 5):
        engine.on_event(_event(f"k{i}"), i)
    assert budget.shed_by_rule == {"r1": 4} and budget.keys_shed == 4
    assert [s.key for s in budget.take_shed()] == ["k0", "k1"]
    assert budget.records_omitted == 2
    clock.s += 60
    engine.on_event(_event("k9"), 9)
    assert [s.key for s in budget.take_shed()] == ["k4"]


# ------------------------------------------------------------------------------ the worker
def _produce(broker: MemoryBroker, partition: int, *keys: str, start: int = 1000) -> None:
    for i, key in enumerate(keys):
        event = {"k": key, "v": 1.5, "timestamp": start + i}
        broker.produce("t", key.encode(), json.dumps(event).encode(), partition=partition)


def _shedding_worker() -> tuple[Worker, ManualClock, MemoryDeadLetter]:
    """Keys k1, k2, k3 in partition 0, all saved; then room for two keys and k4 in partition 1,
    which sheds k1 and k2 of partition 0."""
    broker = MemoryBroker({"t": 2})
    broker.publish_rule(RuleUpdate("r1", _window_rule(), 1))
    dead = MemoryDeadLetter()
    clock = ManualClock()
    config = WorkerConfig(topics={"t": "default"}, max_state_bytes=10**9)
    worker = Worker(
        broker.join("g", "w1"),
        MemoryRuleFeed(broker),
        MemorySink(),
        MemorySnapshotStore(),
        clock,
        config,
        dead,
    )
    _produce(broker, 0, "k1", "k2", "k3")
    worker.step()
    clock.advance(config.snapshot_every_ms)
    worker.step()  # partition 0 is saved with its three keys
    budget = worker.state_budget
    assert budget is not None
    one = budget.used // 3
    budget.limit = budget.used - one // 2  # room for two keys
    _produce(broker, 1, "k4", start=2000)
    worker.step()
    return worker, clock, dead


def test_each_shed_key_is_counted_and_recorded() -> None:
    worker, _, dead = _shedding_worker()
    assert worker.state_budget is not None
    counter = worker.state_budget.shed_by_rule
    kinds = [i["kind"] for i in dead.incidents]
    assert counter["r1"] == 2 and kinds == ["state_shed", "state_shed"]
    assert dead.incidents == [
        {"kind": "state_shed", "rule_id": "r1", "key": "k1", "ts_ms": 2000},
        {"kind": "state_shed", "rule_id": "r1", "key": "k2", "ts_ms": 2000},
    ]
    text = Metrics.from_worker(worker).render_prometheus()
    assert 'patternstudio_state_keys_shed_total{rule="r1"} 2' in text
    assert "patternstudio_state_shed_records_omitted_total 0" in text
    assert f"patternstudio_state_bytes_limit {worker.state_budget.limit}" in text
    assert f"patternstudio_state_bytes {worker.state_budget.used}" in text


def test_a_shed_key_is_left_out_of_the_next_checkpoint() -> None:
    worker, clock, _ = _shedding_worker()
    clock.advance(worker.config.snapshot_every_ms)
    worker.step()  # partition 0 had no record since its save, but it lost two keys
    data = worker.store.load("t", 0)
    assert data is not None
    keys = sorted(p["key"][0] for p in data["engine"]["partitions"]["r1"])
    assert keys == ["k3"]


def test_health_warns_while_shedding() -> None:
    worker, _, _ = _shedding_worker()
    assert "state_shedding" in worker.warnings()
    worker._monotonic = lambda: 10**9  # type: ignore[method-assign]
    assert "state_shedding" not in worker.warnings()


def test_the_window_of_the_warning() -> None:
    clock = _Clock()
    budget = StateBudget(1, monotonic=clock)
    assert not budget.shedding()
    engine = Engine(state_budget=budget)
    engine.add_rule(_window_rule())
    engine.on_event(_event("k1"), 0)
    assert budget.shedding()
    clock.s += SHEDDING_WINDOW_S - 1
    assert budget.shedding()
    clock.s += 1
    assert not budget.shedding()


# ------------------------------------------------------------------------------ one server
def test_one_server_sheds_counts_and_keeps_the_incidents() -> None:
    backend = EmbeddedBackend(max_state_bytes=10**9)
    backend.apply_rule(_window_rule())
    backend.ingest("default", [_event("k1"), _event("k2"), _event("k3")])
    budget = backend.state_budget
    one = budget.used // 3
    budget.limit = budget.used - one // 2
    backend.ingest("default", [_event("k4")])
    info = backend.info()
    assert info["state_keys_shed_by_rule"] == {"r1": 2}
    assert info["state_shedding"] is True
    count, last = backend.incident_counts("r1", "state_shed")
    assert count == 2 and last is not None
    text = ApiMetrics().render(backend=info, rules_by_status=None, webhooks={}, sse={})
    assert 'patternstudio_state_keys_shed_total{rule="r1"} 2' in text


# ------------------------------------------------------------------------------ the estimate
RSS_TEST_BYTES = 1536 * 1024 * 1024
"""Free memory that the measurement of the estimate needs (it takes some 600 MB)."""


def test_estimate_within_20_percent_of_rss() -> None:
    import psutil

    if psutil.virtual_memory().available < RSS_TEST_BYTES:
        skip_for("platform", "less than 1.5 GB of free memory for 100 000 keys")
    bench = ROOT / "tests" / "benchmarks" / "memory_estimate_bench.py"
    done = subprocess.run(
        [sys.executable, str(bench), "--keys", "100000", "--json"],
        capture_output=True,
        text=True,
        timeout=300,
        check=True,
    )
    row = json.loads(done.stdout.strip().splitlines()[-1])
    estimate, rss_growth = row["estimate_bytes"], row["rss_growth_bytes"]
    assert row["states"] == 200_000  # 100 000 keys, small window and open sequences
    assert abs(estimate - rss_growth) / rss_growth <= 0.20


@pytest.mark.parametrize("limit", [0, -1, 1.5, True])
def test_a_limit_must_be_a_positive_int(limit: Any) -> None:
    with pytest.raises(ValueError, match="limit"):
        StateBudget(limit)


# ------------------------------------------------------------------------------ the options
def test_the_worker_option_and_its_default(monkeypatch: pytest.MonkeyPatch) -> None:
    from patternstudio.runtime import __main__ as cli

    base = ["worker", "--bootstrap", "kafka:9092", "--state-dir", "state", "--events", "t=s"]
    given = cli.build_config(cli.build_parser().parse_args([*base, "--max-state-bytes", "5000"]))
    assert given.max_state_bytes == 5000
    monkeypatch.setattr(cli, "default_state_limit", lambda: 644245094)
    assert cli.build_config(cli.build_parser().parse_args(base)).max_state_bytes == 644245094
    monkeypatch.setattr(cli, "default_state_limit", lambda: None)
    assert cli.build_config(cli.build_parser().parse_args(base)).max_state_bytes is None
    with pytest.raises(ValueError, match="max_state_bytes"):
        WorkerConfig(topics={"t": "default"}, max_state_bytes=0)


def test_the_variable_of_one_server() -> None:
    from patternstudio.api.settings import Settings

    assert Settings.from_env({}).max_state_bytes is None  # the default of the container
    env = {"PATTERNSTUDIO_API_MAX_STATE_BYTES": "123456"}
    assert Settings.from_env(env).max_state_bytes == 123456
    with pytest.raises(ValueError, match="MAX_STATE_BYTES"):
        Settings.from_env({"PATTERNSTUDIO_API_MAX_STATE_BYTES": "0"})


def test_one_server_takes_the_default_of_the_container(monkeypatch: pytest.MonkeyPatch) -> None:
    from patternstudio.api import app as app_module
    from patternstudio.api.settings import Settings

    monkeypatch.setattr(app_module, "default_state_limit", lambda: 777_777)
    app = app_module.create_app(Settings(auth_disabled=True))
    assert app.state.backend.state_budget.limit == 777_777
    app = app_module.create_app(Settings(auth_disabled=True, max_state_bytes=4096))
    assert app.state.backend.state_budget.limit == 4096


def test_the_serve_option_is_for_one_server() -> None:
    from patternstudio.api.__main__ import build_parser

    args = build_parser().parse_args(["serve", "--embedded", "--max-state-bytes", "4096"])
    assert args.max_state_bytes == 4096


def test_the_reader_of_the_dead_letter_topic_counts_sheds() -> None:
    from patternstudio.api.incidents import IncidentReader
    from patternstudio.runtime.deadletter import encode_incident, incident_record

    reader = IncidentReader("kafka:9092", "dead", consumer_factory=lambda conf: None)
    value, headers = encode_incident(incident_record("state_shed", "r1", "k1", 2000))
    assert reader.take(value, headers)
    assert not reader.take(value, headers)  # written again after a takeover: counted once
    assert reader.counts("r1", "state_shed") == (1, 2000)
    assert reader.counts("r1") == (0, None)


# ------------------------------------------------------------------------------ what shedding costs
def test_a_shed_key_can_alert_again_within_its_cooldown() -> None:
    """Pins the documented cost of shedding: the cooldown of a key goes with its state."""
    rule = Rule.model_validate(
        {
            "id": "hot",
            "name": "hot",
            "pattern": {
                "kind": "event",
                "where": {"kind": "cmp", "field": "v", "op": ">", "value": 0},
            },
            "partition_by": ["k"],
            "cooldown_ms": 60_000,
        }
    )
    budget = StateBudget(None)
    engine = Engine(state_budget=budget)
    engine.add_rule(rule)
    assert len(engine.on_event(_event("k1"), 0)) == 1
    assert engine.on_event(_event("k1"), 10) == []  # within the cooldown
    budget.limit = budget.used  # room for one key: the next key sheds k1
    engine.on_event(_event("k2"), 20)
    assert [s.key for s in budget.take_shed()] == ["k1"]
    budget.limit = None
    assert len(engine.on_event(_event("k1"), 30)) == 1  # again, still within its cooldown


class _OrderedDeadLetter(MemoryDeadLetter):
    """Notes how many incidents there were at each flush (the worker flushes before it commits)."""

    def __init__(self) -> None:
        super().__init__()
        self.at_flush: list[int] = []

    def flush(self) -> None:
        self.at_flush.append(len(self.incidents))


def test_a_shed_of_a_watermark_is_flushed_before_the_commit() -> None:
    from patternstudio.runtime import EventTimeWatermark

    broker = MemoryBroker({"t": 1, "u": 1})
    broker.publish_rule(RuleUpdate("r1", _window_rule(), 1))
    dead = _OrderedDeadLetter()
    config = WorkerConfig(
        topics={"t": "default", "u": "other"},  # no rule reads "other": only its watermark moves
        watermark=EventTimeWatermark(max_out_of_orderness_ms=0),
        snapshot_every_events=1,
        max_state_bytes=10**9,
    )
    worker = Worker(
        broker.join("g", "w1"),
        MemoryRuleFeed(broker),
        MemorySink(),
        MemorySnapshotStore(),
        ManualClock(),
        config,
        dead,
    )
    _produce(broker, 0, "k1")
    worker.step()
    budget = worker.state_budget
    budget.limit = budget.used - 1
    dead.at_flush.clear()
    broker.produce("u", None, json.dumps({"k": "x", "v": 1.0, "timestamp": 5000}).encode())
    worker.step()
    assert [i["kind"] for i in dead.incidents] == ["state_shed"]
    assert dead.at_flush and dead.at_flush[0] == 1  # in the flush of the first commit after it


def test_one_server_writes_a_shed_to_its_alert_log(tmp_path: Path) -> None:
    from patternstudio.api.sqlite_alert_log import SqliteAlertLog, connect

    log = SqliteAlertLog(connect(str(tmp_path / "a.db")))
    backend = EmbeddedBackend(max_state_bytes=10**9, alert_log=log)
    backend.start()
    try:
        backend.apply_rule(_window_rule())
        backend.ingest("default", [_event("k1")])
        backend.state_budget.limit = backend.state_budget.used
        backend.ingest("default", [_event("k2")])
        backend.flush()
        assert log.incident_counts("state_shed", "r1")[0] == 1
        rows = log._conn.execute("SELECT record_json FROM incident_log").fetchall()
        assert [json.loads(r[0])["key"] for r in rows] == ["k1"]
    finally:
        backend.stop()
        log.close()

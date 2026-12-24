"""The time of processing-time rules: fixed per event, whatever the batches, pauses and restarts."""

from __future__ import annotations

import json
import random
from typing import Any

import pytest

from patternstudio.ir.models import Rule
from patternstudio.runtime import (
    EventTimeWatermark,
    ManualClock,
    MemoryBroker,
    MemoryRuleFeed,
    MemorySink,
    MemorySnapshotStore,
    RuleUpdate,
    Worker,
    WorkerConfig,
)

T0 = 1_700_000_000_000
HOUR = 3_600_000


def _step(t: str, **extra: Any) -> dict[str, Any]:
    where = {"kind": "cmp", "field": "t", "op": "==", "value": t}
    return {"event": {"kind": "event", "where": where}, **extra}


def _seq(within_ms: int, *steps: dict[str, Any]) -> dict[str, Any]:
    return {"kind": "sequence", "within_ms": within_ms, "steps": list(steps)}


def _window(agg: str, op: str, value: float, kind: str = "sliding") -> dict[str, Any]:
    window = {"type": kind, "gap_ms": 60_000} if kind == "session" else {"type": kind}
    window.setdefault("size_ms", 60_000)
    if kind == "session":
        del window["size_ms"]
    return {
        "kind": "window",
        "window": window,
        "field": "v",
        "agg": agg,
        "op": op,
        "value": value,
    }


class _Deployment:
    """One topic whose worker can be stopped, killed and started again."""

    def __init__(self, pattern: dict[str, Any], **extra: Any) -> None:
        rule = Rule.model_validate({"id": "r", "name": "r", "pattern": pattern, **extra})
        self.broker = MemoryBroker({"t": 1})
        self.broker.publish_rule(RuleUpdate("r", rule, 1))
        self.sink, self.store = MemorySink(), MemorySnapshotStore()
        self.clock = ManualClock(T0)
        self.lives = 0

    def start(self, **config: Any) -> Worker:
        self.lives += 1
        self.source = self.broker.join("g", f"w{self.lives}")
        cfg = WorkerConfig(topics={"t": "default"}, **config)
        feed = MemoryRuleFeed(self.broker)
        self.worker = Worker(self.source, feed, self.sink, self.store, self.clock, cfg)
        return self.worker

    def stop(self) -> None:
        self.worker.stop()
        self.source.close()

    def produce(self, at: int, **event: Any) -> None:
        """An event the broker received ``at`` ms after T0."""
        self.broker.produce("t", None, json.dumps(event).encode(), ts_ms=T0 + at)

    def run(self) -> None:
        while self.worker.step():
            pass
        self.worker.step()

    @property
    def alerts(self) -> list[int]:
        return [m.ts_ms - T0 for m in self.sink.matches]


ABSENCE = _seq(10_000, _step("A"), _step("B", mode="not"))
PAIR = _seq(10_000, _step("A"), _step("B"))


# ------------------------------------------------------------------------ restarts and backlogs
@pytest.mark.parametrize("poll_max", [1, 500])
@pytest.mark.parametrize("downtime", [5000, 20_000, HOUR])
@pytest.mark.parametrize(("pattern", "alerts"), [(ABSENCE, []), (PAIR, [2000])])
def test_an_event_that_waited_for_the_worker_keeps_its_time(
    pattern: dict[str, Any], alerts: list[int], downtime: int, poll_max: int
) -> None:
    d = _Deployment(pattern)
    d.start()
    d.produce(0, t="A")
    d.worker.step()
    d.stop()
    d.produce(1000, t="X")
    d.produce(2000, t="B")
    d.clock.set(T0 + downtime)
    d.start(poll_max=poll_max)
    d.run()
    assert d.alerts == alerts
    d.clock.advance(60_000)
    d.run()
    assert d.alerts == alerts


@pytest.mark.parametrize("poll_max", [1, 2, 500])
def test_heartbeats_that_waited_are_not_an_absence(poll_max: int) -> None:
    d = _Deployment(_seq(30_000, _step("hb"), _step("hb", mode="not")))
    d.start()
    d.produce(0, t="hb")
    d.worker.step()
    d.stop()
    for at in range(10_000, 60_001, 10_000):
        d.produce(at, t="hb")
    d.clock.set(T0 + 120_000)
    d.start(poll_max=poll_max)
    d.run()
    assert d.alerts == [90_000]


def test_a_real_absence_during_a_pause_still_alerts_once() -> None:
    d = _Deployment(ABSENCE)
    d.start()
    d.produce(0, t="A")
    d.worker.step()
    d.stop()
    d.produce(11_000, t="B")
    d.clock.set(T0 + 20_000)
    d.start(poll_max=1)
    d.run()
    assert d.alerts == [10_000]


def test_a_backlog_without_a_snapshot_gives_the_same_alerts() -> None:
    d = _Deployment(ABSENCE)
    for at, t in ((0, "A"), (3000, "B"), (20_000, "A"), (40_000, "X"), (41_000, "A")):
        d.produce(at, t=t)
    d.clock.set(T0 + 42_000)
    d.start(poll_max=1)
    d.run()
    assert d.alerts == [30_000]
    d.clock.set(T0 + 60_000)
    d.run()
    assert d.alerts == [30_000, 51_000]


def test_a_kill_and_redelivery_do_not_move_the_time_of_an_event() -> None:
    d = _Deployment(ABSENCE)
    d.start()
    d.produce(0, t="A")
    d.worker.step()  # processed, never checkpointed
    d.broker.leave("g", "w1", graceful=False)
    d.clock.set(T0 + 9000)
    d.start()
    d.run()
    d.clock.set(T0 + 10_000)
    d.run()
    assert d.alerts == [10_000]


def test_a_worker_that_lags_does_not_run_deadlines_ahead_of_its_events() -> None:
    d = _Deployment(ABSENCE)
    d.start(poll_max=1)
    d.produce(0, t="A")
    d.worker.step()
    d.produce(1000, t="X")
    d.produce(2000, t="B")
    d.clock.set(T0 + 30_000)  # the worker was stuck
    d.run()
    assert d.alerts == []


def test_offsets_that_never_arrive_delay_deadlines_only_for_a_while() -> None:
    """Transaction markers count in the log end but are never delivered."""
    d = _Deployment(_seq(3000, _step("A"), _step("B", mode="not")))
    d.start()
    end = d.source.end_offset
    d.source.end_offset = lambda t, p: end(t, p) + 1  # type: ignore[method-assign]
    d.source.cached_end_offset = d.source.end_offset  # type: ignore[method-assign]
    d.produce(0, t="A")
    d.run()
    d.clock.set(T0 + 4000)
    d.run()
    assert d.alerts == []
    d.clock.set(T0 + 10_000)
    d.run()
    assert d.alerts == [3000]


# ------------------------------------------------------------------- what the time of an event is
def test_the_broker_timestamp_wins_over_the_device_and_the_clock() -> None:
    d = _Deployment(PAIR)
    d.start()
    d.produce(0, t="A", timestamp=T0 - 300_000)
    d.produce(2000, t="B", timestamp=T0 + 300_000)
    d.clock.set(T0 + 100_000)
    d.run()
    assert d.alerts == [2000]


@pytest.mark.parametrize("ts_ms", [0, 1000 * (T0 + 1)])
def test_an_unusable_broker_timestamp_falls_back_to_the_clock(ts_ms: int) -> None:
    """None at all, or beyond the skew limit (microseconds sent as milliseconds)."""
    d = _Deployment(PAIR)
    d.start()
    for t in "AB":
        d.clock.advance(1000)
        value = json.dumps({"t": t, "timestamp": T0}).encode()
        d.broker.produce("t", None, value, ts_ms=ts_ms)
        d.worker.step()
    assert d.alerts == [2000]


@pytest.mark.parametrize("poll_max", [1, 7, 500])
def test_rate_does_not_depend_on_the_poll_size(poll_max: int) -> None:
    d = _Deployment(_window("rate", ">", 5))
    for i in range(100):
        d.produce(100 * i, v=1)
    d.clock.set(T0 + 10_000)
    d.start(poll_max=poll_max)
    d.run()
    assert len(d.alerts) == 99


# ------------------------------------------------------------------------------ time steps back
@pytest.mark.parametrize("kind", ["sliding", "tumbling", "session"])
@pytest.mark.parametrize("back", [90_000, HOUR])
def test_windows_go_on_after_the_clock_is_corrected_backwards(kind: str, back: int) -> None:
    d = _Deployment(_window("count", ">=", 3, kind))
    d.start()
    d.produce(0, v=1)
    d.run()
    for i in range(28):
        d.clock.set(T0 - back + 1000 * i)
        d.produce(-back + 1000 * i, v=1)
        d.worker.step()
        if i == 14:
            d.stop()
            d.start()
    # a minute boundary may split the tumbling window once
    assert len(d.alerts) >= (24 if kind == "tumbling" else 26)


@pytest.mark.parametrize("kind", ["sliding", "tumbling", "session"])
def test_one_event_ahead_does_not_blind_the_windows_of_an_event_time_worker(kind: str) -> None:
    def alerts(ahead: bool) -> list[int]:
        d = _Deployment(_window("count", ">=", 2, kind))
        d.start(watermark=EventTimeWatermark())
        d.clock.set(T0 + 20_000)
        for i in range(20):
            if ahead and i == 10:
                d.broker.produce(
                    "t", None, json.dumps({"v": 1, "timestamp": T0 + 3_000_000}).encode()
                )
            event = {"v": 1, "timestamp": T0 + 1000 * i}
            d.broker.produce("t", None, json.dumps(event).encode())
        d.run()
        return d.alerts

    assert alerts(True) == alerts(False)
    assert len(alerts(True)) >= 18


def test_a_cooldown_does_not_outlast_a_clock_correction() -> None:
    d = _Deployment({"kind": "event"}, cooldown_ms=5000)
    d.start()
    d.produce(0, v=1)
    for i in range(12):
        d.produce(-HOUR + 1000 * i, v=1)
    d.run()
    assert d.alerts == [0, -HOUR + 5000, -HOUR + 10_000]


def test_all_of_goes_on_after_a_clock_correction() -> None:
    items = [_step(t)["event"] | {"alias": t} for t in "AB"]
    d = _Deployment({"kind": "all_of", "within_ms": 10_000, "items": items})
    d.start()
    d.produce(0, t="A")
    d.produce(-HOUR, t="A")
    d.produce(-HOUR + 1000, t="B")
    d.produce(0, t="B")
    d.produce(-HOUR + 2000, t="A")
    d.produce(-HOUR + 3000, t="B")
    d.run()
    assert d.alerts == [-HOUR + 1000, -HOUR + 3000]


def test_backlog_matches_do_not_depend_on_batches_or_crashes() -> None:
    window = _window("count", ">=", 4)
    window["window"]["size_ms"] = 1500
    patterns = {"absence": _seq(2000, _step("A"), _step("B", mode="not")), "window": window}
    patterns["pair"] = _seq(2000, _step("A"), _step("B"))

    def ids(log: list[tuple[int, str]], poll_max: int, crashes: tuple[int, ...] = ()) -> set[str]:
        d = _Deployment(patterns["pair"])
        for name, pattern in patterns.items():
            rule = Rule.model_validate({"id": name, "name": name, "pattern": pattern})
            d.broker.publish_rule(RuleUpdate(name, rule, 1))
        for at, t in log:
            d.produce(at, t=t, v=1)
        d.clock.set(T0 + HOUR)
        for steps in crashes:
            d.start(poll_max=poll_max, snapshot_every_events=7)
            for _ in range(steps):
                d.worker.step()
            d.broker.leave("g", f"w{d.lives}", graceful=False)
            d.clock.advance(30_000)
        d.start(poll_max=poll_max, snapshot_every_events=7)
        d.run()
        return {m.match_id for m in d.sink.matches}

    rng = random.Random(1)
    for _ in range(20):
        now, log = 0, []
        for _ in range(60):
            now += rng.choice([0, 100, 300, 900, 2500])
            log.append((now, rng.choice("AABX")))
        reference = ids(log, 1)
        assert len(reference) > 20
        assert ids(log, 7) == ids(log, 500) == reference
        assert ids(log, 5, crashes=(4, 3)) == reference


# ------------------------------------------------------- refused rules and records are reported
def _with_refused_rule(d: _Deployment) -> None:
    """Edit the stored snapshot: add a rule that validation refuses now, with open state."""
    [(key, doc)] = d.store._docs.items()
    snap = json.loads(doc)
    bad = json.loads(json.dumps(snap["engine"]["rules"][0]))
    bad["id"] = "old"
    bad["pattern"]["steps"][0]["event"]["where"] = {"kind": "or", "items": []}
    snap["engine"]["rules"].insert(0, bad)
    snap["engine"]["partitions"]["old"] = snap["engine"]["partitions"]["r"]
    snap["rules_version"]["old"] = 1
    d.store._docs[key] = json.dumps(snap)


def test_a_refused_rule_does_not_cost_the_other_rules_their_runs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    d = _Deployment(PAIR)
    d.start()
    d.produce(0, t="A")
    d.worker.step()
    d.stop()
    _with_refused_rule(d)
    d.produce(2000, t="B")
    d.start()
    d.run()
    assert d.alerts == [2000]
    assert d.worker.metrics["snapshot_corrupt"] == 0
    assert d.worker.metrics["snapshot_rules_skipped"] == 1
    [text] = [r.getMessage() for r in caplog.records if "'old'" in r.getMessage()]
    assert "at least one condition" in text
    [rt] = d.worker.partition_runtimes.values()
    assert set(rt.rules_version) == {"r"}


def test_skipped_records_are_logged_once_per_partition_and_reason(
    caplog: pytest.LogCaptureFixture,
) -> None:
    d = _Deployment(PAIR)
    d.start()
    for _ in range(3):
        d.produce(0, timestamp=T0 + 2 * HOUR)
        d.broker.produce("t", None, b"not json", ts_ms=T0)
    d.run()
    texts = [r.getMessage() for r in caplog.records if "skipped" in r.getMessage()]
    assert len(texts) == 2
    assert "ahead of the clock" in texts[0] and "offset 0" in texts[0]
    assert "not JSON" in texts[1]
    assert d.worker.metrics["dead_lettered"] == 6

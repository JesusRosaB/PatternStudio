"""Processing time is the worker's clock, for events and deadlines, without its downtime."""

from __future__ import annotations

import json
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
from patternstudio.runtime.memory import MemorySource, partition_for_key

T0 = 1_700_000_000_000
HOUR = 3_600_000


def _step(t: str, **extra: Any) -> dict[str, Any]:
    where = {"kind": "cmp", "field": "t", "op": "==", "value": t}
    return {"event": {"kind": "event", "where": where}, **extra}


def _seq(within_ms: int, *steps: dict[str, Any]) -> dict[str, Any]:
    return {"kind": "sequence", "within_ms": within_ms, "steps": list(steps)}


def _window(
    agg: str, op: str, value: float, kind: str = "sliding", emit: str | None = None
) -> dict[str, Any]:
    """``emit`` left out: the default of the window type (``on_close`` for tumbling and session)."""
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
        **({} if emit is None else {"emit": emit}),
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
        """An event whose record is dated ``at`` ms after T0 (which must not matter)."""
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


# ------------------------------------------------------------ one clock for events and deadlines
@pytest.mark.parametrize("skew", [0, -9000, -30_000, 3000, 300_000, None])
def test_record_timestamps_do_not_matter(skew: int | None) -> None:
    """Five orders, each paid after 2 s; the producer's clock is wrong, or not sent at all."""
    d = _Deployment(ABSENCE, partition_by=["o"])
    d.start()
    for order in range(5):
        for t, wait in (("A", 2000), ("B", 18_000)):
            ts_ms = 0 if skew is None else d.clock.now_ms() + skew
            value = json.dumps({"t": t, "o": order, "timestamp": T0 - 300_000}).encode()
            d.broker.produce("t", None, value, ts_ms=ts_ms)
            for _ in range(wait // 1000):
                d.worker.step()
                d.clock.advance(1000)
    assert d.alerts == []
    d.produce(0, t="A", o=9)
    d.run()
    at = d.clock.now_ms() - T0
    for _ in range(11):
        d.clock.advance(1000)
        d.run()
    assert d.alerts == [at + 10_000]


class _Ticking(ManualClock):
    """Each reading takes ``step`` ms: the clock moves while a batch is processed."""

    step = 0

    def now_ms(self) -> int:
        self._now += self.step
        return self._now


def test_a_batch_reads_the_clock_for_every_event() -> None:
    d = _Deployment(_window("rate", ">", 5))
    d.clock = clock = _Ticking(T0)
    d.start()
    d.worker.step()
    for _ in range(100):
        d.produce(0, v=1)
    clock.step = 100
    d.worker.step()
    assert len(d.alerts) == 99
    values = [m.details["value"] for m in d.sink.matches]
    assert max(values) <= 20  # ten events per second, not a burst


def test_a_backlog_counts_as_happening_when_it_is_read() -> None:
    d = _Deployment(_window("count", ">=", 3))
    for i in range(3):
        d.produce(HOUR * i, v=1)
    d.clock.set(T0 + 10 * HOUR)
    d.start(poll_max=1)
    d.run()
    assert d.alerts == [10 * HOUR]


# -------------------------------------------------------------------------- restarts: downtime
def _open_run(d: _Deployment, age: int = 4000) -> None:
    """An ``A``, then a clean stop ``age`` ms later."""
    d.start()
    d.produce(0, t="A")
    d.worker.step()
    d.clock.advance(age)
    d.stop()


@pytest.mark.parametrize("poll_max", [1, 500])
@pytest.mark.parametrize("downtime", [0, 5000, 20_000, HOUR])
@pytest.mark.parametrize("pattern", [ABSENCE, PAIR])
def test_downtime_does_not_count_against_within(
    pattern: dict[str, Any], downtime: int, poll_max: int
) -> None:
    d = _Deployment(pattern)
    _open_run(d)
    d.produce(1000, t="X")
    d.produce(2000, t="B")
    d.clock.advance(downtime)
    d.start(poll_max=poll_max)
    d.run()
    assert d.alerts == ([] if pattern is ABSENCE else [4000 + downtime])
    if pattern is PAIR:
        assert d.sink.matches[0].details["duration_ms"] == 4000
        assert d.sink.matches[0].event_ts["step_0"] == [T0]  # when it really arrived
    d.clock.advance(60_000)
    d.run()
    assert len(d.alerts) == (pattern is PAIR)


def test_an_absence_waits_for_the_rest_of_its_time_after_a_restart() -> None:
    d = _Deployment(ABSENCE)
    _open_run(d)
    d.clock.advance(HOUR)
    d.start()
    for _ in range(5):
        d.run()
        d.clock.advance(1000)
    assert d.alerts == []
    for _ in range(3):
        d.clock.advance(1000)
        d.run()
    assert d.alerts == [HOUR + 10_000]


def test_repeated_restarts_add_up() -> None:
    d = _Deployment(ABSENCE)
    _open_run(d, 2000)
    for _ in range(3):  # 2 s up, one hour down
        d.clock.advance(HOUR)
        d.start()
        d.run()
        d.clock.advance(2000)
        d.run()
        d.stop()
    d.produce(0, t="B")
    d.clock.advance(HOUR)
    d.start()
    d.run()
    d.clock.advance(HOUR)
    d.run()
    assert d.alerts == []


def test_a_stop_before_the_partition_was_heard_keeps_its_downtime() -> None:
    d = _Deployment(ABSENCE)
    _open_run(d)
    d.clock.advance(HOUR)
    d.start()  # no step: a rebalance takes the partition away at once
    d.clock.advance(30_000)
    d.stop()
    d.start()
    d.produce(0, t="B")
    d.run()
    d.clock.advance(60_000)
    d.run()
    assert d.alerts == []


def test_the_parts_of_an_all_of_wait_too() -> None:
    items = [_step(t)["event"] | {"alias": t} for t in "AB"]
    d = _Deployment({"kind": "all_of", "within_ms": 10_000, "items": items})
    _open_run(d)
    d.produce(0, t="B")
    d.clock.advance(HOUR)
    d.start()
    d.run()
    assert d.alerts == [HOUR + 4000]


def test_state_is_not_evicted_for_the_time_the_worker_was_down() -> None:
    d = _Deployment(_seq(10_000, _step("A"), _step("B")) | {"within_ms": None})
    d.start(state_ttl_ms=60_000)
    d.produce(0, t="A")
    d.worker.step()
    d.stop()
    d.clock.advance(HOUR)
    d.start(state_ttl_ms=60_000)
    d.run()
    d.produce(0, t="B")
    d.run()
    assert d.alerts == [HOUR]


def test_windows_do_not_stretch_over_downtime() -> None:
    d = _Deployment(_window("count", ">=", 2))
    d.start()
    d.produce(0, v=1)
    d.worker.step()
    d.stop()
    d.clock.advance(HOUR)
    d.start()
    d.produce(0, v=1)
    d.run()
    assert d.alerts == []


@pytest.mark.parametrize("behind", [0, 500, 1000, 3000, 5000, HOUR])
@pytest.mark.parametrize("pattern", [ABSENCE, PAIR])
def test_a_partition_that_moves_to_a_host_whose_clock_is_behind(
    pattern: dict[str, Any], behind: int
) -> None:
    """The move takes 1 s, and ``B`` comes 2 s after ``A``."""
    d = _Deployment(pattern)
    _open_run(d, 0)
    d.clock.set(T0 + 1000 - behind)
    d.start()
    d.run()
    d.clock.advance(1000)
    d.produce(0, t="B")
    d.run()
    assert d.alerts == ([] if pattern is ABSENCE else [2000 - behind])
    for _ in range(3):  # past every deadline and every earlier watermark
        d.clock.advance(HOUR)
        d.run()
    assert len(d.alerts) == (pattern is PAIR)


def test_the_parts_of_an_all_of_follow_a_clock_that_is_behind() -> None:
    items = [_step(t)["event"] | {"alias": t} for t in "AB"]
    d = _Deployment({"kind": "all_of", "within_ms": 10_000, "items": items})
    _open_run(d)
    d.clock.set(T0 - HOUR)
    d.start()
    d.produce(0, t="B")
    d.run()
    assert d.alerts == [-HOUR]
    assert d.sink.matches[0].details["duration_ms"] == 4000


def test_an_absence_after_a_restart_with_the_clock_set_back_waits_for_the_rest() -> None:
    d = _Deployment(ABSENCE)
    _open_run(d)
    d.clock.set(T0 + 1000)
    d.start()
    d.run()
    d.clock.set(T0 + 6999)  # 4 s had passed at the stop
    d.run()
    assert d.alerts == []
    d.clock.set(T0 + 8000)
    d.run()
    assert d.alerts == [7000]


def test_event_time_state_is_not_shifted() -> None:
    d = _Deployment(ABSENCE)
    d.start(watermark=EventTimeWatermark())
    d.produce(0, t="A", timestamp=T0)
    d.worker.step()
    d.stop()
    d.clock.advance(HOUR)
    d.start(watermark=EventTimeWatermark())
    d.produce(0, t="X", timestamp=T0 + 11_000)
    d.run()
    assert d.alerts == [10_000]


def test_a_snapshot_without_its_time_counts_no_downtime(caplog: pytest.LogCaptureFixture) -> None:
    d = _Deployment(ABSENCE)
    _open_run(d)
    [(key, doc)] = d.store._docs.items()
    snap = json.loads(doc)
    del snap["saved_at_ms"]
    d.store._docs[key] = json.dumps(snap)
    d.clock.advance(HOUR)
    d.start()
    d.run()
    assert d.alerts == [10_000]
    texts = [r.getMessage() for r in caplog.records if "older release" in r.getMessage()]
    assert len(texts) == 1


# ------------------------------------------------------- restarts: the other partitions come first
KEYS = {partition_for_key(k, 2): k for k in (b"a", b"b", b"c", b"d", b"e")}


def _two_partitions(ahead: int) -> tuple[_Deployment, _Ticking]:
    """Partition 1 holds an ``A`` and, unread, its ``B``; ``ahead`` records of partition 0 are
    delivered before it. The worker was down for a minute."""
    d = _Deployment(ABSENCE)
    d.broker = MemoryBroker({"t": 2})
    [rule] = [Rule.model_validate({"id": "r", "name": "r", "pattern": ABSENCE})]
    d.broker.publish_rule(RuleUpdate("r", rule, 1))
    d.clock = clock = _Ticking(T0)
    d.start()
    d.broker.produce("t", KEYS[1], b'{"t": "A"}')
    d.worker.step()
    d.stop()
    for _ in range(ahead):
        d.broker.produce("t", KEYS[0], b'{"t": "X"}')
    if ahead:
        d.broker.produce("t", KEYS[1], b'{"t": "B"}')
    clock.advance(60_000)
    return d, clock


def _partition_0_first(d: _Deployment) -> None:
    poll, held = d.source.poll, []

    def ordered(max_records: int = 500) -> list[Any]:
        held.extend(poll(100_000))
        held.sort(key=lambda r: (r.partition, r.offset))
        out = held[:max_records]
        del held[:max_records]
        return out

    d.source.poll = ordered  # type: ignore[method-assign]


@pytest.mark.parametrize("cost_ms", [1, 5, 10])
def test_a_long_backlog_of_another_partition_is_downtime_too(cost_ms: int) -> None:
    d, clock = _two_partitions(5000)
    d.start()
    _partition_0_first(d)
    clock.step = cost_ms
    d.run()
    clock.step = 0
    clock.advance(60_000)
    d.run()
    assert d.alerts == []


def test_a_busy_partition_does_not_hold_the_alerts_of_a_quiet_one_for_ever() -> None:
    d, clock = _two_partitions(0)
    d.start(poll_max=1)
    for _ in range(90):  # every poll is full: the worker never catches up
        d.broker.produce("t", KEYS[0], b'{"t": "X"}')
        d.worker.step()
        clock.advance(1000)
    assert len(d.alerts) == 1
    assert 70_000 <= d.alerts[0] <= 131_000


@pytest.mark.parametrize("end", [None, -1001])
@pytest.mark.parametrize(("fetch_ms", "alerts"), [(2500, []), (HOUR, [20_000])])
def test_an_unknown_log_end_counts_as_records_waiting(
    monkeypatch: pytest.MonkeyPatch, end: int | None, fetch_ms: int, alerts: list[int]
) -> None:
    """1 s is left for the ``A``. Its ``B`` comes with the first fetch, or never: then the alert
    comes 10 s later."""
    monkeypatch.setattr(MemorySource, "end_offset", lambda self, t, p: end)
    d = _Deployment(ABSENCE)
    _open_run(d, 9000)
    d.start()
    for ms in range(0, 20_000, 500):
        if ms == fetch_ms:
            d.produce(0, t="B")
        d.worker.step()
        d.clock.advance(500)
    assert d.alerts == alerts


def test_an_unknown_log_end_and_empty_polls_after_a_restart() -> None:
    d, clock = _two_partitions(1)
    d.start()
    d.source.end_offset = lambda t, p: None  # type: ignore[method-assign,assignment,return-value]
    poll, empty = d.source.poll, [1, 2]
    d.source.poll = (  # type: ignore[method-assign]
        lambda n=500: [] if empty and empty.pop() else poll(n)
    )
    for _ in range(4):
        clock.advance(1000)
        d.worker.step()
    clock.advance(60_000)
    d.run()
    assert d.alerts == []


@pytest.mark.parametrize("fetch_ms, alerts", [(5000, []), (HOUR, [20_000])])
@pytest.mark.parametrize("downtime", [100, HOUR])
def test_empty_polls_before_the_first_fetch_do_not_start_the_timers(
    downtime: int, fetch_ms: int, alerts: list[int]
) -> None:
    """A real consumer answers "nothing" until its first fetch arrives. The log end says that
    records are waiting; if they never come the timers start after a while all the same."""
    d = _Deployment(ABSENCE)
    _open_run(d, 9000)  # one second left
    d.produce(9050, t="B")
    d.clock.advance(downtime)
    back = d.clock.now_ms()
    d.start()
    poll, fetched = d.source.poll, []

    def slow(max_records: int = 500) -> list[Any]:
        fetched.extend(poll(max_records))  # the assignment happens in here
        if d.clock.now_ms() < back + fetch_ms:
            return []
        out = fetched[:]
        fetched.clear()
        return out

    d.source.poll = slow  # type: ignore[method-assign]
    for _ in range(30):
        d.worker.step()
        d.clock.advance(1000)
    assert [at - downtime for at in d.alerts] == alerts


def test_a_crash_delays_the_alert_of_a_quiet_partition_by_a_minute_at_most() -> None:
    d = _Deployment(_seq(HOUR, _step("A"), _step("B", mode="not")))
    d.start()
    d.produce(0, t="A")
    for _ in range(59 * 60):
        d.worker.step()
        d.clock.advance(1000)
    assert d.worker.metrics["checkpoints"] <= 64
    d.broker.leave("g", "w1", graceful=False)
    d.start()
    while not d.alerts and d.clock.now_ms() < T0 + 3 * HOUR:
        d.worker.step()
        d.clock.advance(1000)
    assert HOUR <= d.alerts[0] <= HOUR + 61_000
    d.clock.advance(HOUR)
    d.run()
    saved = d.worker.metrics["checkpoints"]
    d.clock.advance(HOUR)
    d.run()
    assert d.worker.metrics["checkpoints"] == saved  # nothing pending: not saved again


@pytest.mark.parametrize("life", [7, 20, 45])
@pytest.mark.parametrize("cancelled", [False, True])
def test_a_worker_that_keeps_crashing_still_gets_to_its_absences(
    life: int, cancelled: bool
) -> None:
    d = _Deployment(_seq(120_000, _step("A"), _step("B", mode="not")))
    d.start()
    d.produce(0, t="A")
    for second in range(1, 1200):
        d.worker.step()
        d.clock.advance(1000)
        if second % life == 0:  # no life is as long as the longest time between two saves
            d.broker.leave("g", f"w{d.lives}", graceful=False)
            d.start()
        if cancelled and second == 100:
            d.produce(0, t="B")
    if cancelled:
        assert d.alerts == []
    else:  # the lost ends of the lives are left out of ``within_ms``, so it is late
        assert len(d.alerts) == 1 and 120_000 <= d.alerts[0] <= 400_000


# ----------------------------------------------------------------- partitions rebuilt in process
class _FlakySink(MemorySink):
    failures = 0

    def emit(self, match: Any) -> None:
        if self.failures:
            self.failures -= 1
            raise OSError("sink down")
        super().emit(match)


def test_a_sink_failure_does_not_postpone_an_absence_by_its_whole_window() -> None:
    d = _Deployment(ABSENCE)
    d.sink = sink = _FlakySink()
    d.start()
    d.produce(0, t="A")
    d.worker.step()
    d.clock.advance(6000)
    d.run()  # saved; the partition is quiet from here on
    sink.failures = 3
    for _ in range(10):
        d.clock.advance(1000)
        d.run()
    assert len(d.alerts) == 1
    assert d.clock.now_ms() == T0 + 16_000


def test_events_replayed_after_a_sink_outage_still_cancel() -> None:
    d = _Deployment(ABSENCE)
    rule = Rule.model_validate({"id": "c", "name": "c", "pattern": _step("C")["event"]})
    d.broker.publish_rule(RuleUpdate("c", rule, 1))
    d.sink = sink = _FlakySink()
    d.start(snapshot_every_events=1)
    d.produce(0, t="A")
    d.worker.step()
    d.worker.config = WorkerConfig(topics={"t": "default"}, snapshot_every_ms=HOUR)
    d.clock.advance(8000)
    d.produce(0, t="B")
    d.worker.step()
    d.clock.advance(4000)
    sink.failures = 8
    d.produce(0, t="C")
    for _ in range(100):
        d.worker.step()
        d.clock.advance(1000)
    assert [m.rule_id for m in d.sink.matches] == ["c"]


# ------------------------------------------------------------------------------ time steps back
@pytest.mark.parametrize("kind", ["sliding", "tumbling", "session"])
@pytest.mark.parametrize("back", [90_000, HOUR])
def test_windows_go_on_after_the_clock_is_corrected_backwards(kind: str, back: int) -> None:
    d = _Deployment(_window("count", ">=", 3, kind, "every_event"))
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


@pytest.mark.parametrize(
    ("kind", "emit"),
    [
        ("sliding", "every_event"),
        ("tumbling", "every_event"),
        ("session", "every_event"),
        ("tumbling", "on_close"),
        ("session", "on_close"),
    ],
)
def test_one_event_ahead_does_not_blind_the_windows_of_an_event_time_worker(
    kind: str, emit: str
) -> None:
    def alerts(ahead: bool) -> list[int]:
        d = _Deployment(_window("count", ">=", 2, kind, emit))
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

    if emit == "every_event":
        assert alerts(True) == alerts(False)
        assert len(alerts(True)) >= 18
        return
    # A close is a deadline: the watermark that the event ahead moved closes the window of the
    # first ten events, as it would fire an absence. Without it the 20 s stay open.
    assert alerts(False) == []
    assert alerts(True) == [-T0 % 60_000 if kind == "tumbling" else 9000 + 60_000]


def test_a_cooldown_does_not_outlast_a_clock_correction() -> None:
    d = _Deployment({"kind": "event"}, cooldown_ms=5000)
    d.start()
    d.produce(0, v=1)
    d.run()
    for i in range(12):
        d.clock.set(T0 - HOUR + 1000 * i)
        d.produce(0, v=1)
        d.run()
    assert d.alerts == [0, -HOUR + 5000, -HOUR + 10_000]


def test_all_of_goes_on_after_a_clock_correction() -> None:
    items = [_step(t)["event"] | {"alias": t} for t in "AB"]
    d = _Deployment({"kind": "all_of", "within_ms": 10_000, "items": items})
    d.start()
    times = ((0, "A"), (-HOUR, "A"), (-HOUR + 1000, "B"))
    for at, t in (*times, (0, "B"), (-HOUR + 2000, "A"), (-HOUR + 3000, "B")):
        d.clock.set(T0 + at)
        d.produce(0, t=t)
        d.run()
    assert d.alerts == [-HOUR + 1000, -HOUR + 3000]


# ------------------------------------------------------- refused rules and records are reported
def _with_refused_rule(d: _Deployment, where: dict[str, Any]) -> None:
    """Edit the stored snapshot: add a rule that validation refuses now, with open state."""
    [(key, doc)] = d.store._docs.items()
    snap = json.loads(doc)
    bad = json.loads(json.dumps(snap["engine"]["rules"][0]))
    bad["id"] = "old"
    bad["pattern"]["steps"][0]["event"]["where"] = where
    snap["engine"]["rules"].insert(0, bad)
    snap["engine"]["partitions"]["old"] = snap["engine"]["partitions"]["r"]
    snap["rules_version"]["old"] = 1
    d.store._docs[key] = json.dumps(snap)


@pytest.mark.parametrize(
    ("where", "reason"),
    [
        ({"kind": "or", "items": []}, "at least one condition"),
        ({"kind": "cmp", "field": "t", "op": "regex", "value": "("}, "invalid regex"),
    ],
)
def test_a_refused_rule_does_not_cost_the_other_rules_their_runs(
    where: dict[str, Any], reason: str, caplog: pytest.LogCaptureFixture
) -> None:
    d = _Deployment(PAIR)
    d.start()
    d.produce(0, t="A")
    d.worker.step()
    d.stop()
    _with_refused_rule(d, where)
    d.produce(2000, t="B")
    d.clock.advance(2000)
    d.start()
    d.run()
    assert d.alerts == [2000]
    assert d.worker.metrics["snapshot_corrupt"] == 0
    assert d.worker.metrics["snapshot_rules_skipped"] == 1
    [text] = [r.getMessage() for r in caplog.records if "'old'" in r.getMessage()]
    assert reason in text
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

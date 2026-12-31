"""The worker takes the time from the log: append times, not its own clock."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable, Sequence
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from patternstudio.engine.match import Match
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
from patternstudio.runtime.contracts import TIME_HEADER, Record, TransientSinkError
from patternstudio.runtime.metrics import Metrics

from .test_processing_time import ABSENCE, PAIR, T0, _seq, _step, _window
from .test_stalls import STALL_MS, _Member

TP = ("t", 0)
MINUTE = 60_000
HOUR = 60 * MINUTE
MARKER = ((TIME_HEADER, b"1"),)
WARNING = "message.timestamp.type"

Entry = tuple[int, dict[str, Any] | None]  # append time after T0, event (None: a time marker)


def _rule(rule_id: str, pattern: dict[str, Any], **extra: Any) -> Rule:
    return Rule.model_validate({"id": rule_id, "name": rule_id, "pattern": pattern, **extra})


EMITS = ["on_close", "every_event"]
"""The tests of 2.1 design 4.7 run with windows that alert at their close (the default of 3.0) and
with windows that alert at every event (2.1 rules after the upgrade)."""


def _mixed(emit: str = "on_close") -> list[Rule]:
    """Everything that depends on time, for each ``o``; ``emit`` of the tumbling and session
    windows."""
    session = _window("count", ">=", 3, "session", emit)
    return [
        _rule("absence", ABSENCE, partition_by=["o"]),
        _rule("pair", PAIR, partition_by=["o"], cooldown_ms=15_000),
        _rule("tumbling", _window("count", ">=", 4, "tumbling", emit)),
        _rule("rate", _window("rate", ">", 0.6)),
        _rule("session", session, partition_by=["o"]),
    ]


class _DeadLetters:
    def __init__(self) -> None:
        self.records: list[tuple[int, str]] = []

    def put(self, record: Record, reason: str) -> None:
        self.records.append((record.offset, reason))


class _World:
    """One partition, whose worker can be stopped, killed and started again."""

    def __init__(self, *rules: Rule, sink: MemorySink | None = None) -> None:
        self.broker = MemoryBroker({"t": 1})
        for i, rule in enumerate(rules):
            self.broker.publish_rule(RuleUpdate(rule.id, rule, i + 1))
        self.sink, self.store = sink or MemorySink(), MemorySnapshotStore()
        self.dead_letters = _DeadLetters()
        self.clock = ManualClock(T0)
        self.lives = 0

    def start(self, **config: Any) -> Worker:
        self.lives += 1
        self.source = _Member(self.broker.join("g", f"w{self.lives}"))
        self.worker = Worker(
            self.source,  # type: ignore[arg-type]
            MemoryRuleFeed(self.broker),
            self.sink,
            self.store,
            self.clock,
            WorkerConfig(topics={"t": "default"}, **config),
            self.dead_letters,
        )
        return self.worker

    def stop(self) -> None:
        self.worker.stop()
        self.source.close()

    def kill(self) -> None:
        self.broker.leave("g", f"w{self.lives}", graceful=False)

    def at(self, ms: int) -> None:
        self.clock.set(T0 + ms)

    def append(self, at: int, event: dict[str, Any] | None = None) -> None:
        """A record that the broker appended ``at`` ms after T0."""
        value = b"" if event is None else json.dumps(event).encode()
        headers = MARKER if event is None else ()
        self.broker.produce("t", None, value, T0 + at, append_time=True, headers=headers)

    def live(self, at: int, event: dict[str, Any] | None = None) -> None:
        """The same, read at once."""
        self.at(at)
        self.append(at, event)
        self.worker.step()

    def create(self, **event: Any) -> None:
        """A record dated by its producer, whose clock is wrong."""
        self.broker.produce("t", None, json.dumps(event).encode(), T0 - 5_000_000)

    def run(self) -> None:
        while self.worker.step():
            pass

    @property
    def runtime(self) -> Any:
        return self.worker.partition_runtimes[TP]

    @property
    def alerts(self) -> list[int]:
        return [m.ts_ms - T0 for m in self.sink.matches]


def _ids(matches: Iterable[Match]) -> list[tuple[str, int]]:
    """In the order of the first time each was sent."""
    return list(dict.fromkeys((m.match_id, m.ts_ms) for m in matches))


# ------------------------------------------------------------ stalls and downtime
def _traffic(minutes: int) -> list[Entry]:
    """An event every 2.5 s: orders, half of them paid in time, and a busy minute now and then."""
    log: list[Entry] = []
    for i in range(minutes * 24):
        order = i // 6
        kind = {0: "A", 2: "B" if order % 2 else "x"}.get(i % 6, "x")
        log.append((i * 2500, {"t": kind, "o": order, "v": 1}))
        if i % 48 < 6:
            log.append((i * 2500 + 700, {"t": "x", "o": -1, "v": 1}))
    return log


def _paused(
    log: Sequence[Entry], pause: int, *, down: bool = False, emit: str = "on_close"
) -> _World:
    """The worker stands still, or is stopped, from 33 s on; the log goes on."""
    world = _World(*_mixed(emit))
    world.start()
    todo = list(log)
    end = max(log[-1][0], 33_000 + pause) + 5000
    for now in range(0, end, 1000):
        world.at(now)
        while todo and todo[0][0] <= now:
            world.append(*todo.pop(0))
        if down and pause and now == 33_000:
            world.stop()
        if down and pause and now == 33_000 + pause:
            world.start()
        if not 33_000 <= now < 33_000 + pause:
            world.worker.step()
    world.run()
    return world


@pytest.mark.parametrize("emit", EMITS)
@pytest.mark.parametrize("down", [False, True], ids=["stalled", "restarted"])
@pytest.mark.parametrize("pause_ms", [10_000, 60_000, 600_000])
def test_a_pause_changes_nothing(pause_ms: int, down: bool, emit: str) -> None:
    log = _traffic(12)
    without = _paused(log, 0, emit=emit)
    paused = _paused(log, pause_ms, down=down, emit=emit)
    assert _ids(paused.sink.matches) == _ids(without.sink.matches)
    assert {m.rule_id for m in without.sink.matches} == {r.id for r in _mixed(emit)}
    if not down:
        assert paused.worker.metrics["stalls"] == 1
        assert paused.source.confirmations == 1


def test_absence_after_downtime() -> None:
    """2.0 left the downtime out of the limit, and a payment 20 minutes later cancelled it."""
    absence = _seq(10 * MINUTE, _step("A"), _step("B", mode="not"))
    world = _World(_rule("r", absence))
    world.start()
    world.live(0, {"t": "A"})
    world.stop()
    world.at(15 * MINUTE)
    world.start()
    world.run()
    world.live(20 * MINUTE, {"t": "B"})
    assert world.alerts == [10 * MINUTE]


def test_a_payment_of_the_downtime_cancels_when_it_was_in_time() -> None:
    world = _World(_rule("r", ABSENCE))
    world.start()
    world.live(0, {"t": "A"})
    world.stop()
    world.append(10_000, {"t": "B"})  # exactly at the limit
    world.at(MINUTE)
    world.start()
    world.run()
    world.live(2 * MINUTE)
    assert world.alerts == []


def test_a_stall_asks_for_the_ownership_and_puts_no_partition_to_sleep() -> None:
    world = _World(_rule("r", ABSENCE))
    world.start()
    world.live(0, {"t": "A"})
    world.append(9000, {"t": "B"})
    world.source.lost, world.source.notice = True, 100
    world.at(STALL_MS)
    world.run()
    assert world.runtime.next_offset == 1  # not confirmed: nothing is processed
    world.source.lost = False
    world.run()
    assert world.runtime.next_offset == 2
    assert world.runtime.stopped_ms is None
    assert world.runtime.shift_ms == 0
    world.live(2 * STALL_MS)
    assert world.alerts == []


def test_wall_clock_moves_no_partition_in_broker_time() -> None:
    world = _World(_rule("r", ABSENCE))
    world.start()
    world.live(0, {"t": "A"})
    watermark = world.runtime.watermark
    world.clock.advance(3_600_000)
    for _ in range(3):
        world.worker.step()
    assert world.sink.matches == []
    assert world.runtime.watermark == watermark
    world.append(10_001)
    world.worker.step()
    assert world.alerts == [10_000]


def test_a_quiet_partition_is_not_saved_again() -> None:
    """Without a clock that runs, a new save would say the same as the last."""
    world = _World(_rule("r", ABSENCE))
    world.start(snapshot_every_ms=1000)
    world.live(0, {"t": "A"})
    for i in range(1, 100):
        world.at(i * 2000)
        world.worker.step()
    assert world.worker.metrics["checkpoints"] == 1


# ------------------------------------------------------------ the switch
def test_create_time_records_behave_as_2_0() -> None:
    world = _World(_rule("r", ABSENCE))
    world.start()
    world.create(t="A")
    world.run()
    assert world.runtime.clock is None
    assert "broker_time" not in world.runtime.snapshot()
    for ms in range(1000, 12_000, 1000):
        world.at(ms)
        world.run()  # no record: the clock of the worker is enough
    assert world.alerts == [10_000]


@pytest.mark.parametrize("own", [True, False], ids=["own timestamp", "no timestamp"])
def test_a_rule_without_state_alerts_with_the_time_of_the_event(own: bool) -> None:
    """A rule of one event and no cooldown: its alert has the event's own ``timestamp``, not the append
    time, and the append time when the event has none (docs/runtime.md, "broker time")."""
    world = _World(_rule("one", _step("A")["event"]))
    world.start()
    world.live(0, {"t": "x"})  # switches the partition to append times
    event: dict[str, Any] = {"t": "A"}
    if own:
        event["timestamp"] = T0 - 7 * MINUTE  # it happened long before it was stored
    world.live(3 * MINUTE, event)
    world.run()
    assert world.runtime.clock is not None  # in broker time
    assert world.alerts == [-7 * MINUTE if own else 3 * MINUTE]


def test_first_append_time_record_switches_for_good(caplog: pytest.LogCaptureFixture) -> None:
    world = _World(_rule("r", ABSENCE))
    worker = world.start()
    world.create(t="x")
    world.worker.step()
    assert world.runtime.clock is None
    world.live(1000, {"t": "A"})
    assert world.runtime.clock.time_ms == T0 + 1000
    world.at(5000)
    for _ in range(3):  # the topic was set back
        world.create(t="x")
        world.worker.step()
    assert world.runtime.clock.time_ms == T0 + 1000  # neither clock counts
    assert [r.levelno for r in caplog.records if WARNING in r.getMessage()] == [logging.WARNING]
    world.at(MINUTE)
    world.create(t="B")  # so it is in time
    worker.step()
    world.live(2 * MINUTE)
    assert world.alerts == []


def _late(case: str, *rules: Rule) -> _World:
    """A worker an hour late, whose partition holds no open state for one of four reasons."""
    world = _World(*rules)
    world.start()
    world.at(60 * MINUTE)
    if case == "corrupt":
        world.stop()
        world.store.save("t", 0, {"topic": "t", "partition": 0})
        world.start()
    if case == "over":
        world.create(t="x", v=1)
        world.run()
        for i in range(200):
            world.at(60 * MINUTE + i * 1000)
            world.worker.step()
        assert world.runtime.engine.state_size() == 0
    for _ in range(3):
        world.worker.step()  # the first fetch has not arrived
    assert world.runtime.watermark is not None
    return world


CASES = ["new", "corrupt", "killed", "over"]


def _read_late(world: _World, case: str) -> None:
    world.run()
    if case == "killed":  # before the first save
        assert world.store.load(*TP) is None
        first = _ids(world.sink.matches)
        world.kill()
        world.clock.advance(MINUTE)
        world.start()
        world.run()
        assert _ids(world.sink.matches) == first
        world.sink.matches = world.sink.matches[len(first) :]


def _window_alerts(emit: str, start: int, at: list[int]) -> list[int]:
    """The alerts of three windows of a minute from ``start`` that hold the events ``at``, three
    each: at every third event, or at the ends of the first two (no record follows the third)."""
    return at[2::3] if emit == "every_event" else [start + MINUTE, start + 2 * MINUTE]


@pytest.mark.parametrize("emit", EMITS)
@pytest.mark.parametrize("case", CASES)
def test_a_backlog_of_three_windows_without_open_state(case: str, emit: str) -> None:
    world = _late(case, _rule("r", _window("count", ">=", 3, "tumbling", emit)))
    start = -T0 % MINUTE
    at = [start + w * MINUTE + i * 1000 for w in range(3) for i in range(3)]
    for ms in at:
        world.append(ms, {"v": 1})
    _read_late(world, case)
    assert world.alerts == _window_alerts(emit, start, at)


@pytest.mark.parametrize("case", CASES)
def test_an_absence_is_cancelled_inside_the_backlog(case: str) -> None:
    world = _late(case, _rule("r", ABSENCE, partition_by=["o"]))
    world.append(0, {"t": "A", "o": 1})
    world.append(9000, {"t": "B", "o": 1})
    world.append(20_000, {"t": "A", "o": 2})
    world.append(31_000, {"t": "B", "o": 2})  # too late
    _read_late(world, case)
    assert world.alerts == [30_000]


def _pause(world: _World, how: str, until: int) -> None:
    """The worker does nothing from now until ``until``."""
    if how == "stopped":
        world.stop()
    elif how == "killed":
        world.kill()
    world.at(until)
    if how in ("stopped", "killed"):
        world.start()


@pytest.mark.parametrize("how", ["stopped", "killed", "stalled"])
@pytest.mark.parametrize(
    ("rule", "alerts"),
    [
        (_rule("r", _window("count", ">=", 3, "tumbling")), 0),
        (_rule("r", {"kind": "event"}, cooldown_ms=30_000), 20),
    ],
    ids=["window", "cooldown"],
)
def test_what_ended_before_the_switch_is_no_open_state(rule: Rule, alerts: int, how: str) -> None:
    """A sleeping partition gets no watermark that would have dropped it."""
    world = _World(rule)
    start = -T0 % MINUTE
    world.at(start)
    world.start(snapshot_every_ms=1000)
    world.create(v=1)
    for i in range(4):
        world.at(start + i * 1000)
        world.worker.step()
    assert world.runtime.engine.state_size() == 1
    before = len(world.sink.matches)
    for minute in range(20, 40):  # never three in a window, and never two in a cooldown
        world.append(start + minute * MINUTE + 5, {"v": 1})
    _pause(world, how, start + 60 * MINUTE)
    world.run()
    assert len(world.sink.matches) - before == alerts


@pytest.mark.parametrize("how", ["stopped", "killed", "stalled"])
def test_an_open_order_keeps_its_time_next_to_a_window_that_ended(how: str) -> None:
    window = _rule("w", _window("count", ">=", 3, "tumbling"))
    world = _World(_rule("r", ABSENCE), window)
    world.start(snapshot_every_ms=1000)
    world.create(t="A", v=1)
    for i in range(4):
        world.at(i * 1000)
        world.worker.step()
    world.append(20 * MINUTE, {"t": "B"})
    _pause(world, how, 60 * MINUTE)
    world.run()
    world.live(70 * MINUTE)
    assert world.alerts == []


@pytest.mark.parametrize("how", ["stopped", "killed", "stalled"])
@pytest.mark.parametrize("wait", [1, 30, 59, 61])
@pytest.mark.parametrize(
    ("rule", "alerts"),
    [
        (_rule("r", _window("count", ">=", 3, "tumbling")), 0),
        (_rule("r", _window("count", ">=", 3)), 0),
        (_rule("r", _window("count", ">=", 25, "session")), 0),
        (_rule("r", {"kind": "event"}, cooldown_ms=50_000), 20),
        (_rule("r", {"kind": "event"}, cooldown_ms=110_000), 10),
    ],
    ids=["tumbling", "sliding", "session", "short cooldown", "long cooldown"],
)
def test_a_backlog_after_an_open_window_or_cooldown(
    rule: Rule, alerts: int, wait: int, how: str
) -> None:
    """One event a minute, the first one ``wait`` s after the end of the minute before."""
    world = _World(rule)
    start = -T0 % MINUTE
    world.at(start)
    world.start(snapshot_every_ms=1000)
    world.create(v=1)
    for i in range(4):
        world.at(start + i * 1000)
        world.worker.step()
    assert world.runtime.engine.state_size() == 1
    before = len(world.sink.matches)
    for minute in range(1, 21):
        world.append(start + minute * MINUTE + wait * 1000, {"v": 1})
    _pause(world, how, start + 60 * MINUTE)
    world.run()
    if rule.cooldown_ms == 110_000 and wait >= 50:
        assert world.alerts[1] == start + MINUTE + wait * 1000  # the old cooldown is over
    assert len(world.sink.matches) - before == alerts


@pytest.mark.parametrize("emit", EMITS)
@pytest.mark.parametrize("how", ["stopped", "killed", "stalled"])
def test_an_open_order_holds_back_only_its_own_key(how: str, emit: str) -> None:
    """It keeps its time, and its payment is not before it; all else is as if read at once."""
    world = _World(
        _rule("orders", ABSENCE, partition_by=["o"]),
        _rule("window", _window("count", ">=", 3, "tumbling", emit)),
    )
    start = -T0 % MINUTE
    world.at(start)
    world.start(snapshot_every_ms=1000)
    world.create(t="A", o=1, v=1)
    for i in range(4):
        world.at(start + i * 1000)
        world.worker.step()
    for minute in range(1, 21):
        world.append(start + minute * MINUTE, {"t": "x", "o": 0, "v": 1})
    at = start + 21 * MINUTE
    world.append(at, {"t": "A", "o": 2, "v": 1})
    world.append(at + 9000, {"t": "B", "o": 2, "v": 1})
    world.append(at + 30_000, {"t": "A", "o": 3, "v": 1})
    world.append(at + 50_000, {"t": "B", "o": 3})  # too late
    world.append(at + 55_000, {"t": "B", "o": 1})
    _pause(world, how, start + 60 * MINUTE)
    world.run()
    world.live(70 * MINUTE)
    expected = [
        ("window", at + 30_000),
        ("orders", at + 40_000),
        ("window", at + 50_000),
        ("window", at + 55_000),
    ]
    if emit == "on_close":  # the minute from ``at`` closes when the record at 70 min is read
        expected = [("orders", at + 40_000), ("window", at + MINUTE)]
    assert [(m.rule_id, m.ts_ms - T0) for m in world.sink.matches] == expected


@pytest.mark.parametrize("emit", EMITS)
@pytest.mark.parametrize("change", ["removed", "replaced", "added"])
def test_a_rule_that_changed_at_the_switch_holds_nothing_back(change: str, emit: str) -> None:
    order = _rule("order", ABSENCE)
    window = _rule("window", _window("count", ">=", 3, "tumbling", emit))
    world = _World(*([order] if change == "added" else [order, window]))
    start = -T0 % MINUTE
    world.at(start)
    world.start()
    world.create(t="A", v=1)
    world.run()
    world.stop()
    at = [start + w * MINUTE + i * 1000 for w in range(1, 4) for i in range(3)]
    for ms in at:
        world.append(ms, {"t": "x", "v": 1})
    world.at(60 * MINUTE)
    update = {
        "removed": RuleUpdate("order", None, 9),
        "replaced": RuleUpdate("order", _rule("order", ABSENCE, severity="critical"), 9),
        "added": RuleUpdate("window", window, 9),
    }[change]
    world.broker.publish_rule(update)
    world.start()
    world.run()
    found = [m.ts_ms - T0 for m in world.sink.matches if m.rule_id == "window"]
    assert found == _window_alerts(emit, start + MINUTE, at)


def test_a_worker_that_waited_awake_reads_the_backlog_as_if_at_once() -> None:
    """It got no records for a while, so its watermark is after their append times."""
    world = _World(_rule("r", ABSENCE), _rule("w", _window("count", ">=", 3, "tumbling")))
    world.start()
    world.create(t="A", v=1)
    for ms in range(0, 9000, 1000):
        world.at(ms)
        world.worker.step()
    world.append(1000, {"t": "B"})
    world.append(2000, {"t": "A"})  # due at 12 s
    world.append(11_000, {"t": "x"})
    world.append(12_500, {"t": "B"})
    world.at(13_000)
    world.run()
    assert world.alerts == [12_000]


def test_an_alert_by_time_keeps_its_cooldown_over_the_switch() -> None:
    """Its time is that of the limit, which can be after the next append time."""
    world = _World(_rule("r", ABSENCE, cooldown_ms=20_000))
    world.start()
    world.create(t="A")
    for ms in range(0, 12_000, 1000):
        world.at(ms)
        world.worker.step()
    assert world.alerts == [10_000]
    world.append(3000, {"t": "A"})  # due at 13 s
    world.append(18_000, {"t": "A"})  # due at 28 s: 25 s after 3 s, but 18 s after 10 s
    world.append(29_000)
    world.at(30_000)
    world.run()
    assert world.alerts == [10_000]


@pytest.mark.parametrize("killed", [False, True])
def test_a_crash_after_the_switch_does_not_repeat_it(killed: bool) -> None:
    """An open order would be moved by the downtime, which is longer the next time."""
    world = _World(_rule("r", ABSENCE))
    world.start()
    world.create(t="A")
    world.run()
    world.worker.stop()
    saves = world.worker.metrics["checkpoints"]
    world.live(2000, {"t": "x"})
    world.live(2500, {"t": "x"})
    assert world.worker.metrics["checkpoints"] == saves + 1
    assert world.store.load(*TP)["next_offset"] == 2  # type: ignore[index]
    world.append(13_000, {"t": "B"})
    if killed:
        world.kill()
    world.at(MINUTE)
    if killed:
        world.start()
    world.run()
    assert world.alerts == [10_000]


def test_a_save_that_fails_at_the_switch_is_tried_again() -> None:
    world = _World(_rule("r", ABSENCE))
    world.start(snapshot_every_ms=1000)
    world.create(t="A")
    world.run()
    save = world.store.save

    def fail(*_: Any) -> None:
        raise OSError("disk full")

    world.store.save = fail  # type: ignore[method-assign]
    world.live(100, {"t": "x"})
    assert world.runtime.next_offset == 2
    assert world.worker.metrics["checkpoint_failures"] == 1
    world.store.save = save  # type: ignore[method-assign]
    world.at(1200)
    world.worker.step()
    assert world.store.load(*TP)["broker_time"]["newest"] == T0 + 100  # type: ignore[index]


def test_a_sleeping_partition_switches() -> None:
    """Restored, and its first record is the first one with an append time: the downtime is left
    out of the limit once more, as 2.0 promised."""
    world = _World(_rule("r", ABSENCE))
    world.start()
    world.create(t="A")
    world.run()
    world.stop()
    world.at(5 * MINUTE)
    world.start()
    world.append(5 * MINUTE, {"t": "x"})
    world.run()
    world.append(5 * MINUTE + 10_000, {"t": "B"})
    world.run()
    world.append(9 * MINUTE)
    world.run()
    assert world.alerts == []


def test_a_restart_in_broker_time_says_nothing_of_an_older_release(
    caplog: pytest.LogCaptureFixture,
) -> None:
    world = _World(_rule("r", ABSENCE))
    world.start()
    world.live(0, {"t": "A"})
    world.stop()
    world.start()
    world.run()
    assert world.runtime.clock.time_ms == T0
    assert "older release" not in caplog.text


@pytest.mark.parametrize(("ahead", "level"), [(0, logging.INFO), (3_600_000, logging.WARNING)])
def test_the_switch_says_from_when_time_goes_on(
    ahead: int, level: int, caplog: pytest.LogCaptureFixture
) -> None:
    """A worker whose clock was ahead, or that was behind: time stands still until then."""
    caplog.set_level(logging.INFO)
    world = _World(_rule("r", ABSENCE))
    world.start()
    world.at(ahead)
    world.create(t="A")  # open, at that time
    world.append(0, {"t": "x"})
    world.append(1, {"t": "x"})
    world.run()
    logged = [r for r in caplog.records if "takes the time from the log" in r.getMessage()]
    assert [r.levelno for r in logged] == [level]
    assert ("3600 s" in logged[0].getMessage()) == bool(ahead)


@pytest.mark.parametrize("restarted", [False, True])
def test_the_clock_was_set_back_before_the_switch(restarted: bool) -> None:
    """The payment counts at the time of the newest event, which is neither the last one nor covered
    by the watermark, by the clock or by the time of the snapshot."""
    world = _World(_rule("r", ABSENCE))
    world.start()
    for at, kind in ((50_000, "x"), (50_500, "A"), (1000, "x")):
        world.at(at)
        world.create(t=kind)
        world.worker.step()
    assert world.runtime.watermark == T0 + 50_000
    if restarted:
        world.stop()
        world.start()
    world.append(900, {"t": "B"})
    world.run()
    assert world.runtime.clock.time_ms == T0 + 900
    world.live(200_000)
    assert world.alerts == []


# ------------------------------------------------------------ what a record does
@pytest.mark.parametrize("event_time", [False, True])
@pytest.mark.parametrize("append_time", [False, True])
def test_markers_reach_no_rule_and_no_dead_letter(event_time: bool, append_time: bool) -> None:
    world = _World(_rule("any", {"kind": "event"}))
    world.start(**({"watermark": EventTimeWatermark()} if event_time else {}))
    world.broker.produce("t", None, b"", T0, append_time=append_time, headers=MARKER)
    world.run()
    assert world.dead_letters.records == []
    assert world.worker.metrics["dead_lettered"] == world.worker.metrics["events"] == 0
    assert world.sink.matches == []
    assert world.runtime.next_offset == 1
    # the clock that wrote a marker without an append time is a worker's
    assert (world.runtime.clock is not None) == (append_time and not event_time)


def test_a_record_that_is_no_event_moves_the_time_too() -> None:
    world = _World(_rule("r", ABSENCE))
    world.start()
    world.live(0, {"t": "A"})
    world.broker.produce("t", None, b"not JSON", T0 + 10_001, append_time=True)
    world.run()
    assert world.alerts == [10_000]
    assert [offset for offset, _ in world.dead_letters.records] == [1]


def test_event_time_mode() -> None:
    append = 7000
    world = _World(_rule("r", PAIR))
    world.start(watermark=EventTimeWatermark())
    world.append(0, {"t": "A"})
    world.append(3000)  # a marker says nothing about event time
    world.run()
    assert world.runtime.watermark == T0 - 1
    world.append(append, {"t": "B"})
    world.at(MINUTE)
    world.run()
    assert world.alerts == [append]
    assert "broker_time" not in world.runtime.snapshot()


def test_event_time_mode_after_broker_time() -> None:
    world = _World(_rule("r", PAIR))
    world.start()
    world.live(0, {"t": "x"})
    world.stop()
    world.start(watermark=EventTimeWatermark())
    world.append(1000, {"t": "A"})
    world.append(9000, {"t": "B"})
    world.run()
    assert world.alerts == [9000]
    assert "broker_time" not in world.runtime.snapshot()


@pytest.mark.parametrize("event_time", [False, True])
@pytest.mark.parametrize("read_at", [0, HOUR, 48 * HOUR, -2 * HOUR])
def test_skew_is_measured_against_the_append_time(read_at: int, event_time: bool) -> None:
    """Whenever the record is read, and whatever the clock of the worker says."""
    world = _World(_rule("r", {"kind": "event"}))
    world.start(**({"watermark": EventTimeWatermark()} if event_time else {}))
    world.append(1000, {"n": 1, "timestamp": T0 + 1000 + HOUR})
    world.append(1000, {"n": 2, "timestamp": T0 + 1000 + HOUR + 1})
    world.append(1000, {"n": 3})
    world.at(read_at)
    world.run()
    assert [offset for offset, _ in world.dead_letters.records] == [1]
    assert "is 3600001 ms ahead of the append time (" in world.dead_letters.records[0][1]
    assert world.worker.metrics["future_timestamps"] == 1
    assert len(world.sink.matches) == 2


def test_skew_after_the_clock_of_the_broker_went_back() -> None:
    """The largest append time counts, as for the time of the partition: a broker whose clock is
    hours behind must not make the payment disappear."""
    world = _World(_rule("r", ABSENCE, partition_by=["o"]))
    world.start()
    world.live(0, {"t": "A", "o": 1})
    world.append(-2 * HOUR, {"t": "B", "o": 1, "timestamp": T0 + 5000})
    world.append(60_000, {"t": "x"})
    world.run()
    assert world.dead_letters.records == []
    assert world.alerts == []


def _far_back(world: _World) -> None:
    """A good event, stored by a broker whose clock is two hours behind that of the last one."""
    world.live(1000, {"n": 1, "timestamp": T0 + 1000})
    world.append(1000 - 2 * HOUR, {"n": 2, "timestamp": T0 + 2000})
    world.run()


def test_skew_with_event_time_after_the_clock_of_the_broker_went_back() -> None:
    world = _World(_rule("r", {"kind": "event"}))
    world.start(watermark=EventTimeWatermark())
    _far_back(world)
    assert world.dead_letters.records == []
    assert len(world.sink.matches) == 2


def test_with_event_time_a_new_owner_does_not_know_the_largest_append_time() -> None:
    """Nothing saves it. Until a broker with the right clock stores a record, good events are
    refused, as when the clock is wrong from the first record on."""
    world = _World(_rule("r", {"kind": "event"}))
    world.start(watermark=EventTimeWatermark())
    _far_back(world)
    world.stop()
    world.start(watermark=EventTimeWatermark())
    world.append(2000 - 2 * HOUR, {"n": 3, "timestamp": T0 + 3000})
    world.append(4000, {"n": 4, "timestamp": T0 + 4000})
    world.append(5000 - 2 * HOUR, {"n": 5, "timestamp": T0 + 5000})
    world.run()
    assert [offset for offset, _ in world.dead_letters.records] == [2]


def test_the_clock_of_the_worker_does_not_accept_what_the_append_time_refuses() -> None:
    """Read late, an event from the future would look good, and move the watermark ahead of the
    events that were stored after it: they would be dropped as late, but not if read at once."""
    world = _World(_rule("r", PAIR, partition_by=["o"], time_semantics="event"))
    world.start(watermark=EventTimeWatermark())
    world.append(0, {"t": "A", "o": 1, "timestamp": T0 + 2 * HOUR})
    world.append(1000, {"t": "A", "o": 2, "timestamp": T0 + 1000})
    world.append(2000, {"t": "B", "o": 2, "timestamp": T0 + 2000})
    world.at(3 * HOUR)
    world.run()
    assert [offset for offset, _ in world.dead_letters.records] == [0]
    assert len(world.sink.matches) == 1


def test_skew_of_create_time_records_is_measured_against_the_clock_of_the_worker() -> None:
    world = _World(_rule("r", {"kind": "event"}))
    world.start()
    world.create(n=1, timestamp=T0 + HOUR)
    world.create(n=2, timestamp=T0 + HOUR + 1)
    world.run()
    assert [offset for offset, _ in world.dead_letters.records] == [1]


@pytest.mark.parametrize("emit", EMITS)
def test_window_boundaries_by_append_time(emit: str) -> None:
    world = _World(_rule("r", _window("count", ">=", 3, "tumbling", emit)))
    world.start()
    world.live(0, {"v": 1})
    start = -T0 % MINUTE
    at = [start + w * MINUTE + i * 1000 for w in range(3) for i in range(3)]
    for ms in at:
        world.append(ms, {"v": 1})
    world.at(60 * MINUTE)
    world.worker.step()  # a backlog of three windows in one poll
    assert world.alerts == _window_alerts(emit, start, at)


def test_without_watermarks_no_deadline_fires() -> None:
    world = _World(_rule("r", ABSENCE))
    world.start(watermark=None)
    world.live(0, {"t": "A"})
    world.live(MINUTE, {"t": "x"})
    assert world.runtime.clock.time_ms == T0 + MINUTE
    assert world.sink.matches == []


def test_without_watermarks_the_switch_releases_nothing() -> None:
    world = _World(_rule("r", _window("count", ">=", 3, "tumbling")))
    world.start(watermark=None)
    world.create(v=1)
    world.run()
    world.stop()
    world.start(watermark=None)
    world.live(60 * MINUTE, {"t": "x"})  # no "v": it is in no window
    assert world.runtime.clock is not None
    assert world.runtime.engine.state_size() == 1


def test_a_sink_that_fails_at_a_deadline_gets_the_alert_later() -> None:
    class _Down(MemorySink):
        down = True
        tries = 0

        def emit(self, match: Match) -> None:
            self.tries += 1
            if self.down:
                raise TransientSinkError("no broker")
            super().emit(match)

    sink = _Down()
    world = _World(_rule("r", ABSENCE), sink=sink)
    world.start()
    world.live(0, {"t": "A"})
    world.worker.stop()
    world.append(5000, {"t": "x"})
    world.append(20_000, {"t": "B"})
    world.at(20_000)
    for _ in range(200):
        world.clock.advance(100)
        world.worker.step()
    assert sink.tries < 15  # the records before it are replayed, but that is no progress
    assert world.dead_letters.records == []
    sink.down = False
    for _ in range(400):
        world.clock.advance(100)
        world.worker.step()
    assert world.alerts == [10_000]
    assert world.runtime.next_offset == 3


# ------------------------------------------------------------ a broker clock that went back
def _gauges(world: _World) -> tuple[Any, Any]:
    values = Metrics.from_worker(world.worker).snapshot()
    return values["partitions_broker_time"], values["partitions_create_time"]


def test_metrics_of_the_time() -> None:
    world = _World()
    world.start()
    world.worker.step()
    assert _gauges(world) == (0, 0)  # an empty partition says nothing
    world.create(t="x")
    world.worker.step()
    assert _gauges(world) == (0, 1)
    world.live(1000)
    assert _gauges(world) == (1, 0)
    world.create(t="x")
    world.worker.step()
    assert _gauges(world) == (1, 1)  # set back: time stands still
    world.live(2000)
    assert _gauges(world) == (1, 0)
    world.stop()
    assert _gauges(world) == (0, 0)


def test_event_time_mode_does_not_count_the_time_of_partitions() -> None:
    world = _World()
    world.start(watermark=EventTimeWatermark())
    world.create(t="x")
    world.append(0, {"t": "x"})
    world.run()
    assert _gauges(world) == (0, 0)


def test_a_broker_clock_that_went_back_is_counted_and_reported(
    caplog: pytest.LogCaptureFixture,
) -> None:
    world = _World(_rule("r", ABSENCE))
    worker = world.start()
    seconds = 0.0
    worker._monotonic = lambda: seconds
    world.live(100_000, {"t": "x"})
    for i in range(61):
        seconds = float(i)
        world.append(70_000, {"t": "x"})
        world.at(100_000 + i * 1000)
        worker.step()
        assert worker.troubles() == {}  # it has a minute to go away
    seconds = 61.0
    world.append(75_000, {"t": "x"})
    worker.step()
    assert worker.troubles() == {TP: (61_000, "broker clock went back 30 s")}
    assert worker.metrics["append_time_steps_back"] == 1
    assert len([r for r in caplog.records if "went back 30 s" in r.getMessage()]) == 1
    assert world.runtime.clock.time_ms == T0 + 100_000
    world.live(170_000)
    assert worker.troubles() == {}


def test_a_small_step_back_is_not_counted() -> None:
    world = _World(_rule("r", ABSENCE))
    world.start()
    world.live(10_000, {"t": "A"})
    world.append(7000, {"t": "x"})
    world.append(20_000, {"t": "B"})
    world.run()
    world.live(MINUTE)
    assert world.alerts == []  # the order counts at 10 s, and so does what came 3 s "before"
    assert world.worker.metrics["append_time_steps_back"] == 0


def test_a_partition_that_moved_away_has_no_trouble_here() -> None:
    world = _World()
    worker = world.start()
    seconds = 0.0
    worker._monotonic = lambda: seconds
    world.live(100_000, {"t": "x"})
    for seconds in (0.0, 61.0):
        world.append(20_000, {"t": "x"})
        worker.step()
    assert list(worker.troubles()) == [TP]
    world.source.close()
    assert worker.troubles() == {}


# ------------------------------------------------------------ replay
def _event(orders: int = 1) -> st.SearchStrategy[dict[str, Any]]:
    return st.fixed_dictionaries(
        {"t": st.sampled_from("ABx"), "o": st.integers(0, orders), "v": st.just(1)}
    )


def _logs(orders: int = 1) -> st.SearchStrategy[list[Entry]]:
    event = st.none() | _event(orders)
    gap = st.integers(-12_000, 12_000) | st.integers(0, 90_000)

    def add(entries: list[Entry]) -> list[Entry]:
        now, log = 0, [(0, {"t": "x", "o": 0})]
        for wait, what in entries:
            now += wait
            log.append((now, what))
        return log

    return st.lists(st.tuples(gap, event), min_size=1, max_size=40).map(add)


def _before() -> st.SearchStrategy[list[tuple[int, dict[str, Any]]]]:
    """CreateTime records from before the switch: ms since the one before, and the event."""
    return st.lists(st.tuples(st.integers(0, 4000), _event()), max_size=6)


def _poll_sizes() -> st.SearchStrategy[list[tuple[int, bool]]]:
    """How many records each poll returns, and whether the worker is killed after it."""
    return st.lists(st.tuples(st.integers(1, 9), st.booleans()), max_size=20)


def _event_time_rules(emit: str = "on_close") -> list[Rule]:
    late: dict[str, Any] = {"time_semantics": "event", "allowed_lateness_ms": 5000}
    return [
        _rule("late-absence", ABSENCE, partition_by=["o"], **late),
        _rule("late-window", _window("count", ">=", 3, "tumbling", emit), **late),
    ]


def _replayed(
    before: Sequence[tuple[int, dict[str, Any]]],
    pause: str,
    log: Sequence[Entry],
    polls: Sequence[tuple[int, bool]],
    emit: str = "on_close",
) -> _World:
    """``before`` is read at once; then the worker is ``pause``, and reads ``log`` in ``polls``."""
    world = _World(*_mixed(emit), *_event_time_rules(emit))
    config = {"snapshot_every_events": 4, "state_ttl_ms": 100_000}
    world.start(**config)
    for wait, event in before:
        world.clock.advance(wait)
        world.create(**event)
        world.worker.step()
    began = world.clock.now_ms() - T0
    if pause == "stopped":
        world.stop()
    if pause == "running":
        for ms in range(began, 60 * MINUTE, 4000):
            world.at(ms)
            world.worker.step()
    world.at(60 * MINUTE)
    if pause == "stopped":
        world.start(**config)
    for at, entry in log:
        world.append(began + at, entry)
    for size, killed in [*polls, (100, False)]:
        poll = world.source.inner.poll
        world.source.inner.poll = lambda _=0, poll=poll, size=size: poll(size)
        world.clock.advance(977)
        world.worker.step()
        world.source.inner.poll = poll
        if killed:
            world.kill()
            world.start(**config)
    world.run()
    return world


@settings(max_examples=300, deadline=None)
@given(
    before=_before(),
    pause=st.sampled_from(["stopped", "stalled", "running"]),
    log=_logs(),
    a=_poll_sizes(),
    b=_poll_sizes(),
    emit=st.sampled_from(EMITS),
)
def test_replay_does_not_depend_on_poll_sizes(
    before: list[tuple[int, dict[str, Any]]],
    pause: str,
    log: list[Entry],
    a: list[tuple[int, bool]],
    b: list[tuple[int, bool]],
    emit: str,
) -> None:
    one, other = (_replayed(before, pause, log, polls, emit) for polls in (a, b))
    assert _ids(one.sink.matches) == _ids(other.sink.matches)
    assert one.runtime.next_offset == other.runtime.next_offset == len(before) + len(log)
    assert one.runtime.watermark == other.runtime.watermark


SAME_KEYS = {"tumbling", "sliding", "session", "cooldown", "late-absence", "late-window"}


def _read(
    before: Sequence[tuple[int, dict[str, Any]]],
    pause: str,
    log: Sequence[Entry],
    emit: str = "on_close",
) -> list[tuple[str, int]]:
    """The alerts of ``log`` after ``before``, read at once or after a ``pause``. Those of the
    sequences only for keys that had no open run at the switch."""
    session = _window("count", ">=", 3, "session", emit)
    world = _World(
        *_mixed(emit),
        *_event_time_rules(emit),
        _rule("sliding", _window("count", ">=", 3), partition_by=["o"]),
        _rule("session", session | {"window": {"type": "session", "gap_ms": 20_000}}),
        _rule("cooldown", {"kind": "event"}, partition_by=["t"], cooldown_ms=20_000),
    )
    config = {"snapshot_every_events": 4, "state_ttl_ms": 200_000}
    world.start(**config)
    for wait, event in before:
        world.clock.advance(wait)
        world.create(**event)
        world.worker.step()
    began = world.clock.now_ms() - T0
    if pause == "stopped":
        world.stop()
    if pause == "awake":  # and no record arrives, for less than any window
        for ms in range(began, began + 9000, 500):
            world.at(ms)
            world.worker.step()
    for at, entry in log:
        if not pause:
            world.at(began + max(at, world.clock.now_ms() - T0 - began))
        world.append(began + at, entry)
        if not pause:
            world.run()
    if pause == "awake":
        world.clock.advance(1000)
    elif pause:
        world.at(60 * MINUTE)
    if pause == "stopped":
        world.start(**config)
    world.run()
    found = _ids(
        m
        for m in world.sink.matches
        if m.rule_id in SAME_KEYS or m.partition_key[0:1] in ((2,), (3,))
    )
    return sorted(found)


@settings(max_examples=300, deadline=None)
@given(
    before=_before(),
    log=_logs(orders=3),
    pause=st.sampled_from(["stopped", "stalled", "awake"]),
    emit=st.sampled_from(EMITS),
)
def test_a_backlog_at_the_switch_gives_the_alerts_of_a_live_read(
    before: list[tuple[int, dict[str, Any]]], log: list[Entry], pause: str, emit: str
) -> None:
    assert _read(before, pause, log, emit) == _read(before, "", log, emit)

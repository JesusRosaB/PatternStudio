"""Time markers: when one is written, and that an absence of a quiet partition alerts."""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

import pytest

from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule
from patternstudio.runtime import (
    EventTimeWatermark,
    MemoryBroker,
    MemoryMarkerWriter,
    MemoryRuleFeed,
    RuleUpdate,
    Worker,
    WorkerConfig,
)
from patternstudio.runtime.markers import CLOCK_DIFFERENCE_MS, Markers
from patternstudio.runtime.metrics import Metrics

from .test_processing_time import ABSENCE, T0, _window
from .test_stalls import _Member
from .test_worker_broker_time import MARKER, TP, _ids, _rule, _World

HOUR = 3_600_000
DEADLINE = T0 + 10_000  # an alert is due if nothing came up to here, this ms included
DUE = DEADLINE + 1 + 200


# ------------------------------------------------------------ when one is written
class _Writer:
    def __init__(self) -> None:
        self.calls: list[tuple[str, int]] = []
        self.done: list[Callable[[str | None], None]] = []
        self.answer: str | None = "never"

    def write(self, topic: str, partition: int, done: Callable[[str | None], None]) -> None:
        self.calls.append((topic, partition))
        self.done.append(done)
        if self.answer != "never":
            done(self.answer)

    def serve(self) -> None: ...

    def close(self) -> None: ...


class _Bench:
    """:class:`Markers` alone. ``ahead``: the clock of the broker minus that of the worker."""

    def __init__(self, ahead: int = 0) -> None:
        self.now, self.ahead = T0, ahead
        self.writer = _Writer()
        self.markers = Markers(self.writer, lambda: self.now, lambda: self.now / 1000)
        self.written_at: list[int] = []

    def at(self, now: int, deadline: int | None = DEADLINE) -> int:
        """How many markers have been written once the worker has polled at ``now``."""
        self.now = now
        before = len(self.writer.calls)
        self.markers.consider(TP, deadline)
        self.written_at += [now] * (len(self.writer.calls) - before)
        return len(self.writer.calls)

    def read(self) -> int:
        """The last marker is stored and read at once; the time that it states."""
        self.writer.done[-1](None)
        self.markers.read_back(TP, self.now + self.ahead)
        return self.now + self.ahead


def test_waits_200_ms_for_a_normal_record() -> None:
    bench = _Bench()
    assert bench.at(DEADLINE) == bench.at(DEADLINE + 200) == 0
    assert bench.at(DEADLINE + 201) == 1
    assert bench.writer.calls == [TP]


def test_one_under_way() -> None:
    bench = _Bench()
    for ms in range(0, 10_000, 100):
        assert bench.at(DUE + ms) == 1  # no answer
    bench.writer.done[0](None)
    assert bench.at(DUE + 10_000) == 1  # stored, and not read yet


def test_one_per_second() -> None:
    bench = _Bench()
    bench.writer.answer = "refused"
    for ms in range(0, 10_000, 100):
        bench.at(DUE + ms)
    assert bench.written_at == [DUE + s * 1000 for s in range(10)]
    assert (bench.markers.written, bench.markers.errors) == (0, 10)


def test_a_writer_that_raises_is_an_error() -> None:
    bench = _Bench()

    def write(*_: Any) -> None:
        raise RuntimeError("no client")

    bench.writer.write = write  # type: ignore[method-assign]
    bench.at(DUE)
    assert bench.markers.errors == 1


def test_no_deadline_no_marker() -> None:
    bench = _Bench()
    assert bench.at(T0 + HOUR, None) == 0


def test_early_marker_is_followed_by_another() -> None:
    bench = _Bench(ahead=-3000)
    for now in range(DUE - 500, DUE + 9000):
        bench.at(now)
        if bench.written_at[-1:] == [now] and bench.read() > DEADLINE:
            break
    assert bench.written_at == [DUE, DUE + 3000]


def test_an_append_time_at_the_deadline_is_early() -> None:
    bench = _Bench(ahead=-201)
    bench.at(DUE)
    assert bench.read() == DEADLINE
    assert bench.at(DUE + 999) == 1
    assert bench.at(DUE + 1000) == 2
    assert bench.read() > DEADLINE


def test_a_marker_that_is_never_read_is_written_again() -> None:
    """Its leader may have lost it, or the topic has gone back to CreateTime."""
    bench = _Bench()
    bench.at(DUE)
    bench.writer.done[0](None)
    assert bench.at(DUE + 59_999) == 1
    assert bench.at(DUE + 60_000) == 2


# ------------------------------------------------------------ the clocks
def test_learns_the_difference(caplog: pytest.LogCaptureFixture) -> None:
    bench = _Bench()
    assert bench.markers.difference_ms() is None
    for _ in range(3):
        bench.markers.read_back(TP, bench.now + 7000)
    assert bench.markers.difference_ms() == 7000
    assert len([r for r in caplog.records if "7.0 s ahead" in r.getMessage()]) == 1


def test_a_clock_that_is_behind(caplog: pytest.LogCaptureFixture) -> None:
    bench = _Bench(ahead=-CLOCK_DIFFERENCE_MS)
    bench.at(DUE)
    bench.read()
    assert bench.markers.difference_ms() == -CLOCK_DIFFERENCE_MS
    assert not caplog.records  # not more than the limit
    bench.ahead -= 1
    bench.at(DUE + 5000)
    bench.read()
    assert "5.0 s behind" in caplog.text


@pytest.mark.parametrize("answered_first", [True, False])
def test_a_marker_that_is_read_late_says_nothing_about_the_clock(answered_first: bool) -> None:
    """The worker had a backlog, or stood still. Only the time between writing and reading is
    known, and equal clocks are in it."""
    bench = _Bench()
    bench.at(DUE)
    append = DUE + 5
    bench.now = DUE + 600_000
    if answered_first:
        bench.writer.done[0](None)
    bench.markers.read_back(TP, append)
    if not answered_first:
        bench.writer.done[0](None)
    assert abs(bench.markers.difference_ms() or 0) <= 5


def test_the_answer_may_come_after_the_marker() -> None:
    bench = _Bench(ahead=-3000)
    bench.at(DUE)
    bench.markers.read_back(TP, bench.now - 3000)
    bench.writer.done[0](None)
    assert bench.markers.difference_ms() == -3000


def test_old_markers_of_others_say_nothing_about_the_clock() -> None:
    bench = _Bench()
    bench.markers.read_back(TP, T0 - HOUR)
    assert not bench.markers.difference_ms()
    assert bench.at(DUE) == 1


def test_a_record_from_the_future_says_that_the_clock_of_the_worker_is_behind() -> None:
    bench = _Bench()
    bench.markers.seen(TP, T0 + 7000)
    bench.markers.seen(TP, T0 + 1000)  # it was only read later
    assert bench.markers.difference_ms() == 7000
    assert bench.at(DUE - 7001) == 0
    assert bench.at(DUE - 7000) == 1


def test_a_corrected_clock_delays_a_marker_by_a_minute_at_most() -> None:
    """The clock of the worker was an hour ahead, and is set right after that was learnt."""
    bench = _Bench(ahead=-HOUR)
    bench.at(DUE)
    bench.read()
    assert bench.markers.difference_ms() == -HOUR
    bench.ahead = 0
    deadline = DEADLINE + 2 * HOUR
    bench.at(deadline + 1 + 200 + 59_999, deadline)
    assert len(bench.written_at) == 1
    bench.at(deadline + 1 + 200 + 60_000, deadline)
    assert len(bench.written_at) == 2
    assert bench.read() > deadline
    assert bench.markers.difference_ms() == 0


def test_the_difference_goes_with_the_partition() -> None:
    bench = _Bench()
    bench.markers.read_back(TP, T0 + 100)
    bench.markers.read_back(("t", 1), T0 - 1)
    assert bench.markers.difference_ms() == 100
    bench.markers.forget(TP)
    assert not bench.markers.difference_ms()


# ------------------------------------------------------------ health
@pytest.mark.parametrize("answer", ["refused", "never"])
def test_health_after_60_s_without_success(answer: str) -> None:
    bench = _Bench()
    bench.writer.answer = answer
    for s in range(60):
        bench.at(DUE + s * 1000)
        assert bench.markers.trouble(TP) is None
    bench.at(DUE + 60_000)
    why = bench.markers.trouble(TP)
    assert why is not None and why.startswith("time markers cannot be written")
    assert ("refused" in why) == (answer == "refused")
    assert bench.markers.failing_ms(TP) == 60_000


def test_success_clears_it() -> None:
    bench = _Bench()
    bench.writer.answer = "refused"
    for s in range(100):
        bench.at(DUE + s * 1000)
    assert bench.markers.trouble(TP) is not None
    bench.writer.answer = None
    bench.at(DUE + 100_000)
    assert bench.markers.trouble(TP) is None


@pytest.mark.parametrize("deadline", [None, DEADLINE + HOUR])
def test_trouble_ends_when_no_alert_is_due(deadline: int | None) -> None:
    bench = _Bench()
    bench.writer.answer = "refused"
    for s in range(100):
        bench.at(DUE + s * 1000)
    bench.at(DUE + 100_000, deadline)
    assert bench.markers.trouble(TP) is None


def test_answers_after_the_partition_has_gone_are_harmless() -> None:
    bench = _Bench()
    bench.at(DUE)
    bench.markers.forget(TP)
    bench.writer.done[0]("too late")
    bench.writer.done[0](None)  # only the first answer counts
    assert bench.markers.trouble(TP) is None
    assert (bench.markers.written, bench.markers.errors) == (0, 1)


# ------------------------------------------------------------ with the worker
class _Quiet(_World):
    """A world whose workers write markers. ``ahead``: the clock of the broker minus that of the
    worker."""

    ahead = 0

    def start(self, **config: Any) -> Worker:
        self.lives += 1
        self.source = _Member(self.broker.join("g", f"w{self.lives}"))
        self.writer = MemoryMarkerWriter(self.broker, lambda: self.clock.now_ms() + self.ahead)
        self.worker = Worker(
            self.source,  # type: ignore[arg-type]
            MemoryRuleFeed(self.broker),
            self.sink,
            self.store,
            self.clock,
            WorkerConfig(topics={"t": "default"}, **config),
            self.dead_letters,
            marker_writer=self.writer,
        )
        self.worker._monotonic = lambda: self.clock.now_ms() / 1000
        return self.worker

    def wait(self, until: int, every: int = 100) -> None:
        """Nothing arrives until ``until``."""
        for ms in range(self.clock.now_ms() - T0, until + 1, every):
            self.at(ms)
            self.worker.step()

    @property
    def markers(self) -> list[int]:
        """When each was written, after T0, by the clock of the broker."""
        return [r.ts_ms - T0 for r in self.broker.records(*TP) if r.is_time_marker]


def _order(*rules: Rule) -> _Quiet:
    """An order at T0, whose payment has 10 s."""
    world = _Quiet(*(rules or (_rule("r", ABSENCE, partition_by=["o"]),)))
    world.start()
    world.live(0, {"t": "A", "o": 1})
    return world


def test_absence_fires_when_the_marker_is_read() -> None:
    world = _order()
    world.wait(10_200)
    assert world.markers == []
    world.at(10_201)
    world.worker.step()
    assert world.markers == [10_201]
    assert world.sink.matches == []
    world.worker.step()
    assert world.alerts == [10_000]
    world.wait(60_000)
    assert world.markers == [10_201]
    assert world.alerts == [10_000]


def test_payment_before_the_marker_cancels() -> None:
    """It is in the log when the marker is written, but it was not read yet."""
    world = _order()
    world.source.fetched = 1
    world.append(10_000, {"t": "B", "o": 1})
    world.wait(10_300)
    assert len(world.markers) == 1
    world.source.fetched = None
    world.wait(60_000)
    assert world.sink.matches == []


def test_a_normal_record_makes_the_marker_unnecessary() -> None:
    world = _order()
    world.wait(10_100)
    world.live(10_100, {"t": "x"})
    world.wait(60_000)
    assert world.alerts == [10_000]
    assert world.markers == []


@pytest.mark.parametrize("change", ["removed", "disabled"])
@pytest.mark.parametrize("answer", ["stored", "refused"])
def test_rule_removed_or_disabled_while_the_marker_is_under_way(change: str, answer: str) -> None:
    world = _order()
    if answer == "refused":
        world.writer.write = lambda topic, partition, done: done("no")  # type: ignore[method-assign]
    world.wait(10_200)
    world.at(10_201)
    world.worker.step()
    off = _rule("r", ABSENCE, partition_by=["o"], enabled=False)
    world.broker.publish_rule(RuleUpdate("r", None if change == "removed" else off, 2))
    world.wait(100_000)
    assert world.sink.matches == []
    assert world.worker.troubles() == {}
    assert world.worker.metrics["time_marker_errors"] == (answer == "refused")


def test_marker_of_the_former_owner_is_harmless() -> None:
    def ids(two_owners: bool) -> list[tuple[str, int]]:
        world = _order()
        world.wait(5000)
        world.live(5000, {"t": "A", "o": 2})
        world.wait(10_200)
        world.at(10_201)
        world.worker.step()
        assert len(world.markers) == 1
        if two_owners:  # its marker is in the log, and another one comes later
            former = world.writer
            world.kill()
            world.start()
            world.wait(11_000)
            former.write(*TP, lambda error: None)
        world.wait(60_000)
        return _ids(world.sink.matches)

    assert len(ids(True)) == 2
    assert ids(True) == ids(False)


@pytest.mark.parametrize("graceful", [True, False])
def test_an_absence_that_was_due_during_the_downtime(graceful: bool) -> None:
    world = _order()
    if graceful:
        world.stop()
    else:
        world.kill()
    world.at(60_000)
    world.start()
    world.wait(62_000)
    assert world.alerts == [10_000]


@pytest.mark.parametrize("ahead", [-HOUR, -3000, 3000, HOUR])
def test_clocks_that_differ_delay_no_absence(ahead: int) -> None:
    """In the time of the broker: the absence alerts within some seconds, not after the difference."""
    world = _Quiet(_rule("r", ABSENCE, partition_by=["o"]))
    world.ahead = ahead
    world.start()
    for order in range(3):
        at = order * 60_000
        world.wait(at)
        world.append(at + ahead, {"t": "A", "o": order})
        world.wait(at + 9900)
        assert len(world.alerts) == order  # never before the deadline
        world.wait(at + 11_300)
        assert len(world.alerts) == order + 1
    assert len(world.markers) <= 5
    shown = Metrics.from_worker(world.worker).snapshot()["broker_clock_difference_ms"]
    assert abs(shown - ahead) <= 200


def test_several_partitions_each_get_their_own() -> None:
    world = _Quiet(_rule("r", ABSENCE))
    world.broker = MemoryBroker({"t": 3})
    world.broker.publish_rule(RuleUpdate("r", _rule("r", ABSENCE), 1))
    world.start()
    for p in (0, 2):
        world.broker.produce("t", None, b'{"t": "A"}', T0, partition=p, append_time=True)
    world.broker.produce("t", None, b'{"t": "x"}', T0, partition=1, append_time=True)
    world.wait(30_000)
    assert world.alerts == [10_000] * 2
    ends = [world.broker.end_offset("t", p) for p in range(3)]
    assert ends == [2, 1, 2]


def test_a_partition_without_alerts_to_come_gets_none() -> None:
    world = _Quiet(_rule("w", _window("count", ">=", 3, "tumbling")))
    world.start()
    world.live(0, {"v": 1})
    world.wait(200_000, every=1000)
    assert world.markers == []


def test_no_marker_before_the_switch() -> None:
    world = _Quiet(_rule("r", ABSENCE))
    world.start()
    world.wait(500)
    world.create(t="A")
    world.wait(20_000)
    assert world.alerts == [10_500]  # by the clock of the worker, which looks once a second
    assert world.markers == []


@pytest.mark.parametrize("watermark", [None, EventTimeWatermark()], ids=["none", "event-time"])
def test_no_marker_in_other_modes(watermark: Any) -> None:
    world = _Quiet(_rule("r", ABSENCE))
    world.start(watermark=watermark)
    world.live(0, {"t": "A"})
    world.wait(100_000, every=1000)
    assert world.markers == []


def test_a_topic_that_was_set_back_is_asked_once_a_minute() -> None:
    """Markers without an append time say nothing. When the setting is right again, one does."""
    world = _order()
    broker, right = world.broker, False

    def write(topic: str, partition: int, done: Callable[[str | None], None]) -> None:
        now = world.clock.now_ms()
        broker.produce(topic, None, b"", now, partition=0, append_time=right, headers=MARKER)
        done(None)

    world.writer.write = write  # type: ignore[method-assign]
    world.wait(130_000)
    assert world.markers == [10_300, 70_300]
    assert world.sink.matches == []
    right = True
    world.wait(131_000)
    assert world.alerts == [10_000]


def test_a_refusal_is_a_trouble_until_a_marker_is_stored(caplog: pytest.LogCaptureFixture) -> None:
    world = _order()
    write = world.writer.write
    world.writer.write = lambda topic, partition, done: done("not allowed")  # type: ignore[method-assign]
    world.wait(70_000)
    assert world.worker.troubles() == {}
    world.wait(71_000)
    [(ms, why)] = world.worker.troubles().values()
    assert ms >= 60_000
    assert why == "time markers cannot be written, so its absences come late: not allowed"
    assert len([r for r in caplog.records if "not allowed" in r.getMessage()]) <= 2
    world.writer.write = write  # type: ignore[method-assign]
    world.wait(73_000)
    assert world.worker.troubles() == {}
    assert world.alerts == [10_000]
    assert world.worker.metrics["time_markers_written"] == 1
    assert world.worker.metrics["time_marker_errors"] > 50


def test_a_partition_that_moved_away_has_no_trouble_and_gets_no_marker() -> None:
    world = _order()
    world.writer.write = lambda topic, partition, done: done("no")  # type: ignore[method-assign]
    world.wait(80_000)
    assert list(world.worker.troubles()) == [TP]
    errors = world.worker.metrics["time_marker_errors"]
    world.source.close()
    assert world.worker._markers is not None
    assert world.worker._markers.failing_ms(TP) == 0
    world.wait(90_000)
    assert world.worker.troubles() == {}
    assert world.worker.metrics["time_marker_errors"] == errors


def test_a_stalled_worker_writes_none_before_its_ownership_is_confirmed() -> None:
    world = _order()
    world.source.lost, world.source.notice = True, 100
    world.at(60_000)
    for _ in range(5):
        world.worker.step()
    assert world.markers == []
    world.source.lost = False
    world.wait(61_000)
    assert world.alerts == [10_000]


def test_a_sink_that_fails_at_the_marker_gets_the_alert_once_it_works() -> None:
    world = _order()
    emit, tries = world.sink.emit, 0

    def fail(match: Match) -> None:
        nonlocal tries
        tries += 1
        if tries < 4:
            raise RuntimeError("down")
        emit(match)

    world.sink.emit = fail  # type: ignore[method-assign]
    world.wait(30_000)
    assert world.alerts == [10_000]
    assert len(world.markers) == 1  # it is read again


def test_the_writer_is_served_each_step() -> None:
    world = _order()
    served = 0

    def serve() -> None:
        nonlocal served
        served += 1

    world.writer.serve = serve  # type: ignore[method-assign]
    world.worker.step()
    world.worker.step()
    assert served == 2


def test_metrics() -> None:
    world = _order()
    shown = Metrics.from_worker(world.worker).snapshot()
    assert shown["time_markers_written"] == shown["time_marker_errors"] == 0
    assert "broker_clock_difference_ms" not in shown  # nothing is known yet
    world.wait(12_000)
    shown = Metrics.from_worker(world.worker).snapshot()
    assert shown["time_markers_written"] == 1
    assert shown["broker_clock_difference_ms"] == 0


def test_the_logger_is_quiet_when_all_is_well(caplog: pytest.LogCaptureFixture) -> None:
    world = _order()
    world.wait(30_000)
    assert [r for r in caplog.records if r.levelno >= logging.WARNING] == []

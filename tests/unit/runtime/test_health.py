"""A worker that cannot read, write or save, or whose rules are old, notices it and says so."""

from __future__ import annotations

import logging
import os
from collections.abc import Collection
from pathlib import Path
from typing import Any

import pytest

from patternstudio.runtime import SourceError
from patternstudio.runtime.health import Monitor
from patternstudio.runtime.kafka import KafkaRuleFeed, check_topic_keeps_everything
from patternstudio.runtime.kafka_probe import Answer, KafkaProbe, View
from patternstudio.runtime.process_memory import MemoryUse, read_memory
from tests.skips import skip_when
from tests.unit.runtime.fakes import (
    FakeCluster,
    FakeConsumer,
    FakeError,
    FakeKafkaException,
    _rule_json,
)

RULES = ("rules", 0)
ALL = frozenset({"k1:9092", "k2:9092", "k3:9092"})


class _Time:
    now = 100.0

    def __call__(self) -> float:
        return self.now


# --------------------------------------------------------------------------- asking the brokers
def _probe(answers: dict[str, Answer | None], bootstrap: str = "k1:9092") -> KafkaProbe:
    def ask(address: str, parts: Collection[tuple[str, int]]) -> Answer:
        answer = answers.get(address)
        if answer is None:
            raise FakeKafkaException(FakeError(-195, "_TRANSPORT"))
        return answer

    return KafkaProbe(bootstrap, ask, sample=lambda names, n: sorted(names)[:n])


def test_the_broker_that_is_cut_off_does_not_decide_what_the_end_is() -> None:
    view = _probe(
        {
            "k1:9092": Answer(ALL, {RULES: 9}, "id"),
            "k2:9092": Answer(ALL, {RULES: 2}, "id"),  # cut off: it does not know any better
            "k3:9092": Answer(ALL, {RULES: 9}, "id"),
        },
        "k2:9092",
    ).look([RULES])
    assert view.conclusive and view.ends == {RULES: 9} and view.where[RULES] != "k2:9092"
    assert view.topic_id == "id"


def test_a_minority_of_the_brokers_proves_nothing() -> None:
    probe = _probe({"k2:9092": Answer(ALL, {RULES: 2})}, "k2:9092")
    for _ in range(2):  # the first look finds the other brokers by itself
        view = probe.look([RULES])
        assert not view.conclusive and view.ends == {RULES: 2}
        assert set(view.problems) == {"k1:9092", "k3:9092"}


def test_an_end_is_proven_only_by_a_majority_that_names_it() -> None:
    other = ("other", 0)
    answers: dict[str, Answer | None] = {
        "k1:9092": Answer(ALL, {RULES: 2, other: 5}, "id"),  # cut off
        "k2:9092": None,  # the new leader of the rules
        "k3:9092": Answer(ALL, {other: 5}, "id"),
    }
    view = _probe(answers).look([RULES, other])
    assert view.conclusive and view.ends == {RULES: 2, other: 5} and view.proven == {other}
    answers["k3:9092"] = Answer(ALL, {RULES: 4, other: 5}, "id")
    assert _probe(answers).look([RULES, other]).proven == {RULES, other}


def test_a_broker_that_is_gone_for_good_is_forgotten() -> None:
    left = frozenset({"k1:9092"})
    probe = _probe({"k1:9092": Answer(left, {RULES: 2})}, "k1:9092,k2:9092")
    assert not probe.look([RULES]).conclusive
    assert probe.look([RULES]).conclusive


def test_without_any_answer_the_next_look_starts_again_at_the_first_brokers() -> None:
    answers: dict[str, Answer | None] = {"k1:9092": Answer(ALL, {RULES: 1})}
    probe = _probe(answers)
    probe.look([RULES])
    answers.clear()
    assert probe.look([RULES]).ends == {}
    answers["k1:9092"] = Answer(frozenset({"k1:9092"}), {RULES: 4})
    assert probe.look([RULES]).ends == {RULES: 4}


# --------------------------------------------------------------------------- the rule feed
class _Feed:
    """A feed connected to a broker that is cut off (``old``), while ``new`` has the truth."""

    def __init__(self) -> None:
        self.time = _Time()
        self.old, self.new = FakeCluster(), FakeCluster()
        for cluster in (self.old, self.new):
            cluster.produce("rules", 0, b"a", _rule_json("a"))
        self.made: list[FakeConsumer] = []
        self.asked = 0

        def factory(conf: dict[str, Any]) -> FakeConsumer:
            cluster = self.new if conf["bootstrap.servers"] == "k1:9092" else self.old
            self.made.append(FakeConsumer(conf, cluster))
            return self.made[-1]

        self.feed = KafkaRuleFeed(
            "k1:9092,k2:9092,k3:9092", "rules", consumer_factory=factory, monotonic=self.time
        )
        self.feed.check_with(self.ask)

    def ask(self) -> None:
        self.asked += 1

    def look(
        self, end: int | None = None, conclusive: bool = True, topic_id: str | None = "id"
    ) -> None:
        [tp] = self.feed.wanted()
        self.time.now += 0.1
        end = len(self.new.logs[tp]) if end is None else end
        proven = frozenset([tp] if conclusive else [])
        where = {tp: "k1:9092"}
        self.feed.offer(View(self.time.now, conclusive, {tp: end}, where, topic_id, proven=proven))

    def probe(self, answers: dict[str, Answer | None], seconds: float = 0.1) -> list[str]:
        """What the feed reads after a look of the real probe."""
        self.time.now += seconds
        probe = _probe(answers, "k1:9092,k2:9092,k3:9092")
        probe._monotonic = self.time
        self.feed.offer(probe.look(self.feed.wanted()))
        return [u.rule_id for u in self.feed.poll()]

    def start(self) -> None:
        assert [u.rule_id for u in self.feed.poll()] == ["a"]
        assert not self.feed.caught_up() and self.asked == 1  # nobody confirmed it yet
        self.look()
        assert self.feed.poll() == [] and self.feed.caught_up()


def test_a_feed_on_a_broker_that_is_cut_off_moves_to_one_that_has_the_changes(
    caplog: pytest.LogCaptureFixture,
) -> None:
    f = _Feed()
    f.start()
    f.new.produce("rules", 0, b"a", None)  # deleted, and the API said so
    f.look()
    assert f.feed.poll() == [] and len(f.made) == 1  # it may be on its way
    assert f.feed.metrics()["end"] == 2 and f.feed.metrics()["position"] == 1
    f.time.now += 2.1
    f.feed.poll()
    [deleted] = f.feed.poll()
    assert (deleted.rule_id, deleted.rule, deleted.version) == ("a", None, 1)
    assert f.made[1].conf["bootstrap.servers"] == "k1:9092" and f.feed.replaced == 1
    assert "rule changes are late" in caplog.text


def test_a_feed_that_is_reading_is_not_replaced() -> None:
    f = _Feed()
    f.start()
    for i in range(20):
        f.old.produce("rules", 0, b"a", _rule_json("a", str(i)))
        f.new.produce("rules", 0, b"a", _rule_json("a", str(i)))
    f.look()
    f.feed.max_messages = 1
    for _ in range(19):
        f.time.now += 1.5
        assert len(f.feed.poll()) == 1
    assert len(f.made) == 1


def test_a_worker_does_not_start_with_the_rules_of_a_broker_that_is_cut_off() -> None:
    f = _Feed()
    f.new.produce("rules", 0, b"b", _rule_json("b"))
    f.feed.poll()
    f.look()
    f.feed.poll()
    assert not f.feed.caught_up()
    f.time.now += 2.1
    assert [u.rule_id for _ in range(2) for u in f.feed.poll()] == ["b"]
    f.look()
    f.feed.poll()
    assert f.feed.caught_up()


def test_a_feed_does_not_believe_the_end_of_one_broker() -> None:
    """The old leader is cut off, the new one does not answer, and the third cannot tell the end."""
    f = _Feed()
    f.new.produce("rules", 0, b"b", _rule_json("b"))
    answers: dict[str, Answer | None] = {
        "k1:9092": None,
        "k2:9092": Answer(ALL, {RULES: 1}, "id"),
        "k3:9092": Answer(ALL, {}, "id"),
    }
    assert [u.rule_id for u in f.feed.poll()] == ["a"]
    for _ in range(29):
        assert f.probe(answers, 1) == [] and not f.feed.caught_up()
    f.probe(answers, 2)
    assert "not known" in (f.feed.trouble() or "")
    answers["k1:9092"] = Answer(ALL, {RULES: 2}, "id")
    assert f.probe(answers) + f.probe(answers, 3) + f.probe(answers) == ["b"]
    f.probe(answers)
    assert f.feed.trouble() is None


def test_a_feed_follows_the_higher_end_of_a_minority() -> None:
    f = _Feed()
    f.start()
    f.new.produce("rules", 0, b"b", _rule_json("b"))
    answers = {"k1:9092": Answer(ALL, {RULES: 2}, "id"), "k2:9092": None}
    answers["k3:9092"] = Answer(ALL, {}, "id")
    assert f.probe(answers) + f.probe(answers, 3) + f.probe(answers) == ["b"]
    f.probe(answers, 31)
    assert "not known" in (f.feed.trouble() or "")


def test_the_end_of_one_broker_is_no_sign_of_a_new_topic() -> None:
    """A snapshot asks for a version that the only broker with an end does not know."""
    f = _Feed()
    f.start()
    assert not f.feed.require(2)
    answers = {"k1:9092": None, "k2:9092": Answer(ALL, {RULES: 1}, "id")}
    answers["k3:9092"] = Answer(ALL, {}, "id")
    for _ in range(5):
        f.probe(answers, 1)


def test_a_feed_that_nobody_confirms_starts_after_a_while_but_says_so(
    caplog: pytest.LogCaptureFixture,
) -> None:
    f = _Feed()
    f.feed.poll()
    f.look(conclusive=False)
    f.feed.poll()
    assert not f.feed.caught_up()
    f.time.now += 31
    f.feed.poll()
    assert f.feed.caught_up() and "may be old" in caplog.text
    assert "not known for 31 s" in (f.feed.trouble() or "")


def test_the_trouble_of_the_feed_says_what_is_missing_and_ends_with_the_next_confirmation() -> None:
    f = _Feed()
    f.start()
    assert f.feed.trouble() is None
    f.new.produce("rules", 0, b"b", _rule_json("b"))
    f.new.logs[RULES].append(None)
    f.feed._next_replace = float("inf")  # the new connection does not help either
    f.look()
    f.feed.poll()
    f.time.now += 31
    f.feed.poll()
    assert "read up to 1 of 3" in (f.feed.trouble() or "")
    f.feed._next_replace = 0.0
    for _ in range(3):
        f.feed.poll()
    f.look()
    f.feed.poll()
    assert f.feed.trouble() is None


def test_what_was_read_since_the_question_is_no_sign_of_a_shorter_topic() -> None:
    f = _Feed()
    f.start()
    for _ in range(5):
        f.look(topic_id=None)  # the end as it is now...
        f.old.produce("rules", 0, b"a", _rule_json("a"))
        f.new.produce("rules", 0, b"a", _rule_json("a"))
        view, f.feed._view = f.feed._view, None
        f.feed.poll()  # ...and the feed reads on before it sees the answer
        f.feed._view = view
        f.feed.poll()


@pytest.mark.parametrize("topic_id", ["id", None])
def test_an_answer_that_waits_while_the_next_question_is_asked_is_no_shorter_topic(
    topic_id: str | None,
) -> None:
    """The main thread was busy with a slow save, and somebody changes rules all the time."""
    f = _Feed()
    f.start()
    for _ in range(5):
        f.look(topic_id=topic_id)
        f.old.produce("rules", 0, b"a", _rule_json("a"))
        f.new.produce("rules", 0, b"a", _rule_json("a"))
        view, f.feed._view = f.feed._view, None
        f.feed.poll()
        f.feed._view = view
        f.feed.wanted()  # the next look begins before the feed sees the answer of this one
        f.feed.poll()


def test_the_end_that_a_broker_without_contact_knows_is_no_shorter_topic() -> None:
    """The old leader is cut off, and the new one, from which the feed read, does not answer."""
    f = _Feed()
    f.start()
    for cluster in (f.old, f.new):
        cluster.produce("rules", 0, b"a", _rule_json("a"))
    f.feed.poll()
    for _ in range(3):
        f.look(end=1)
        f.feed.poll()


def test_what_was_read_right_after_the_answer_counts_as_confirmed() -> None:
    f = _Feed()
    f.start()
    for i in range(12):  # each answer names a change that comes a moment later
        for cluster in (f.old, f.new):
            cluster.produce("rules", 0, b"a", _rule_json("a", str(i)))
        f.time.now += 5
        f.look()
        f.feed.poll()
        f.feed.poll()
        assert f.feed.trouble() is None


def test_a_topic_that_was_created_again_stops_the_worker() -> None:
    shorter, renamed = _Feed(), _Feed()
    for f in (shorter, renamed):
        for _ in range(3):
            f.old.produce("rules", 0, b"a", _rule_json("a"))
            f.new.produce("rules", 0, b"a", _rule_json("a"))
        assert len(f.feed.poll()) == 4
        f.look()
        f.feed.poll()
    shorter.look(end=1, topic_id=None)  # an old broker, which has no ids
    shorter.feed.poll()  # a new leader may need a moment
    shorter.look(end=1, topic_id=None)
    with pytest.raises(SourceError, match="ends at 1, but 4 was read.*clear the state"):
        shorter.feed.poll()
    renamed.look(end=50, topic_id="another")
    with pytest.raises(SourceError, match="another id"):
        renamed.feed.poll()


def test_a_version_that_the_topic_never_had_stops_the_worker() -> None:
    f = _Feed()
    f.start()
    assert f.feed.require(0) is True
    before = f.asked
    assert f.feed.require(7) is False and f.asked == before + 1
    f.look()
    f.feed.poll()
    f.look()
    with pytest.raises(SourceError, match="ends at 1, but 8 was read before"):
        f.feed.poll()


# --------------------------------------------------------------------------- the monitor
class _Reading:
    def __init__(self) -> None:
        self.at: dict[tuple[str, int], tuple[int, int | None]] = {
            ("t", 0): (5, 5),
            ("t", 1): (3, 9),
        }
        self.bad: dict[tuple[str, int], tuple[int, str]] = {}

    def positions(self) -> dict[tuple[str, int], tuple[int, int | None]]:
        return dict(self.at)

    def troubles(self) -> dict[tuple[str, int], tuple[int, str]]:
        return dict(self.bad)


def _monitor(ends: dict[tuple[str, int], int]) -> tuple[Monitor, _Reading, _Time]:
    time, reading = _Time(), _Reading()
    monitor = Monitor(
        None, lambda parts: View(time.now, True, dict(ends)), lambda: None, monotonic=time
    )
    monitor.worker = reading
    return monitor, reading, time


def _rounds(monitor: Monitor, time: _Time, seconds: int) -> None:
    for _ in range(seconds // 5):
        monitor.round()
        time.now += 5


def test_a_partition_with_a_long_queue_is_healthy() -> None:
    monitor, _, time = _monitor({("t", 0): 5, ("t", 1): 9})
    _rounds(monitor, time, 600)  # nothing new, or not processed yet: known to the consumer
    assert monitor.why() is None


def test_a_partition_whose_leader_does_not_answer_makes_the_worker_unhealthy(
    caplog: pytest.LogCaptureFixture,
) -> None:
    ends = {("t", 0): 5}
    monitor, _, time = _monitor(ends)
    _rounds(monitor, time, 55)
    assert monitor.why() is None
    _rounds(monitor, time, 10)
    assert "t[1] its leader does not answer" in (monitor.why() or "")
    assert [r.levelno for r in caplog.records] == [logging.ERROR]  # once
    ends["t", 1] = 9
    monitor.round()
    assert monitor.why() is None and "healthy again" in caplog.text


def test_a_consumer_that_does_not_see_the_new_events_makes_the_worker_unhealthy() -> None:
    ends = {("t", 0): 40, ("t", 1): 9}
    monitor, reading, time = _monitor(ends)
    _rounds(monitor, time, 70)
    assert "reaches 40, but the consumer has seen only 5" in (monitor.why() or "")
    reading.at["t", 0] = (6, 20)  # it moves: slow is not stuck
    _rounds(monitor, time, 30)
    assert monitor.why() is None


def test_troubles_of_the_worker_count_after_a_minute() -> None:
    monitor, reading, _ = _monitor({})
    monitor._unread.clear()
    reading.bad["t", 3] = (59_000, "its state cannot be saved")
    assert monitor.why() is None
    reading.bad["t", 3] = (60_000, "its state cannot be saved")
    assert monitor.why() == "events: no progress: t[3] its state cannot be saved (for 60 s)"


def test_a_worker_that_does_not_keep_up_is_not_healthy(caplog: pytest.LogCaptureFixture) -> None:
    """The 24 h run of 2.0.0 fell hours behind, and only the lag in the metrics said so."""
    ends = {("t", 0): 5, ("t", 1): 100_000}
    monitor, reading, time = _monitor(ends)

    def work(seconds: int, produced: int, processed: int) -> None:
        for _ in range(seconds // 5):
            done = reading.at["t", 1][0]
            ends["t", 1] += produced * 5
            reading.at["t", 1] = (min(ends["t", 1], done + processed * 5), ends["t", 1])
            _rounds(monitor, time, 5)

    work(1200, 200, 220)  # catches up slowly
    assert monitor.why() is None
    work(590, 200, 200)
    assert monitor.why() is None
    work(30, 200, 200)
    assert "does not keep up: t[1] 7" in (monitor.why() or "")
    work(60, 200, 2000)
    assert monitor.why() is None
    assert [r.levelno for r in caplog.records] == [logging.ERROR, logging.WARNING]


def test_a_partition_that_was_set_back_starts_anew() -> None:
    """A reset makes the lag larger than ever, but the worker catches up all the time."""
    ends = {("t", 0): 5, ("t", 1): 1_090_000}
    monitor, reading, time = _monitor(ends)
    done = 1_000_000
    for i in range(300):
        done += 5000 - (300_000 if i == 12 else 0)
        ends["t", 1] += 4000
        reading.at["t", 1] = (done, ends["t", 1])
        _rounds(monitor, time, 5)
        assert monitor.why() is None


def test_a_lag_of_seconds_is_not_behind() -> None:
    ends = {("t", 0): 5, ("t", 1): 5000}
    monitor, reading, time = _monitor(ends)
    reading.at["t", 1] = (0, 5000)
    for _ in range(300):  # 1000 records a second, always five seconds late
        ends["t", 1] += 5000
        reading.at["t", 1] = (ends["t", 1] - 5000, ends["t", 1])
        _rounds(monitor, time, 5)
    assert monitor.why() is None


def test_a_worker_that_fills_its_memory_is_not_healthy() -> None:
    monitor, _, time = _monitor({("t", 0): 5, ("t", 1): 9})
    use = MemoryUse(449 << 20, 500 << 20)
    monitor._memory = lambda: use
    _rounds(monitor, time, 120)
    assert monitor.why() is None
    use = MemoryUse(460 << 20, 500 << 20)
    _rounds(monitor, time, 50)
    assert monitor.why() is None  # a peak
    _rounds(monitor, time, 20)
    assert (monitor.why() or "").startswith("memory: 460 of 500 MiB used")
    use = MemoryUse(460 << 20, None)
    monitor.round()
    assert monitor.why() is None


@skip_when(not hasattr(os, "sysconf"), "platform", "needs a POSIX system")
@pytest.mark.parametrize(
    ("file", "text", "limit"),
    [
        ("memory.max", "536870912\n", 512 << 20),
        ("memory.max", "max\n", None),
        ("memory/memory.limit_in_bytes", "536870912\n", 512 << 20),
        ("memory/memory.limit_in_bytes", "9223372036854771712\n", None),
        ("other", "", None),
    ],
)
def test_the_memory_limit_of_a_container(
    tmp_path: Path, file: str, text: str, limit: int | None
) -> None:
    statm = tmp_path / "proc/self/statm"
    statm.parent.mkdir(parents=True)
    statm.write_text("900 100 50 1 0 80 0")
    path = tmp_path / "sys/fs/cgroup" / file
    path.parent.mkdir(parents=True)
    path.write_text(text)
    assert read_memory(str(tmp_path)) == MemoryUse(50 * os.sysconf("SC_PAGE_SIZE"), limit)
    assert read_memory(str(tmp_path / "nothing")) is None


def test_a_check_that_hangs_is_not_healthy() -> None:
    monitor, _, time = _monitor({})
    time.now += 61
    assert "check of the brokers" in (monitor.why() or "")


# --------------------------------------------------------------------------- open transactions
# R31: a transaction that is held open keeps the high watermark past the last stable offset, and a
# read_committed reader gets nothing of it. Judged by the high watermark, the reader would seem to
# make no progress; every judge takes the last stable offsets.
OPEN = ("t", 0)
ROUTED = ("patternstudio.routed.user_id", 0)  # written by the routers, in transactions


def _views(
    time: _Time, high: dict[tuple[str, int], int], stable: dict[tuple[str, int], int]
) -> tuple[Any, Any]:
    """``look`` (high watermarks) and ``committed`` (last stable offsets) of a monitor."""

    def of(ends: dict[tuple[str, int], int], parts: Collection[tuple[str, int]]) -> View:
        there = {tp: end for tp, end in ends.items() if tp in parts}
        where = dict.fromkeys(there, "k1:9092")
        return View(time.now, True, there, where, "id", proven=frozenset(there))

    return (lambda parts: of(high, parts)), (lambda parts: of(stable, parts))


def _worker_health(open_txn_s: int) -> list[str]:
    """The rule feed of a worker: one rule, then a transaction of three records that stays open."""
    time, cluster = _Time(), FakeCluster()
    cluster.produce("rules", 0, b"a", _rule_json("a"))
    feed = KafkaRuleFeed(
        "k1:9092",
        "rules",
        consumer_factory=lambda conf: FakeConsumer(conf, cluster),
        monotonic=time,
    )
    look, committed = _views(time, {RULES: 4}, {RULES: 1})
    monitor = Monitor(feed, look, lambda: None, monotonic=time, committed=committed)
    feed.check_with(monitor.hurry)
    reasons = []
    for _ in range(open_txn_s // 5):
        monitor.round()
        feed.poll()
        time.now += 5
        reasons.append(monitor.why())
    return [r for r in reasons if r is not None]


def _events_check(open_txn_s: int) -> list[str]:
    """The consumer of the events has read all that is committed, of an events topic and of a
    routed topic; behind it a transaction is open in each."""
    time, reading = _Time(), _Reading()
    reading.at = {OPEN: (5, 5), ROUTED: (7, 7)}
    look, committed = _views(time, {OPEN: 40, ROUTED: 12}, {OPEN: 5, ROUTED: 7})
    monitor = Monitor(None, look, lambda: None, monotonic=time, committed=committed)
    monitor.worker = reading
    reasons = []
    for _ in range(open_txn_s // 5):
        monitor.round()
        time.now += 5
        reasons.append(monitor.why())
    return [r for r in reasons if r is not None]


def _config_reader(open_txn_s: int) -> list[str]:
    """The reader of the config topic of the API, with the probe that it makes itself."""
    import time as clock

    from patternstudio.api import config_reader
    from patternstudio.api.config_records import ConfigState, encode_key, encode_value
    from patternstudio.api.streams import StreamSchema
    from tests.unit.api.fake_log import BOOTSTRAP, FakeLog

    def stream(name: str) -> tuple[bytes, bytes]:
        return encode_key(("stream", name)), encode_value(StreamSchema({}, name))

    log, time = FakeLog(), _Time()
    log.create("cfg")
    asked = [0]

    def ask_broker(config: Any, topic: str, timeout_s: float, *, committed: bool = False) -> Any:
        ask = log.ask_broker(config, topic, timeout_s, committed=committed)

        def counted(address: str, parts: Collection[tuple[str, int]]) -> Answer:
            asked[0] += 1
            return ask(address, parts)

        return counted

    def looks(n: int) -> None:
        until = clock.monotonic() + 20
        target = asked[0] + 3 * n  # three brokers answer each look
        while asked[0] < target:
            assert clock.monotonic() < until, "no look at the brokers"
            clock.sleep(0.005)

    saved = config_reader.ask_broker
    config_reader.ask_broker = ask_broker  # type: ignore[assignment]
    reader = None
    try:
        log.transaction("cfg", stream("a"))
        reader = config_reader.ConfigFollower(
            BOOTSTRAP,
            "cfg",
            ConfigState(),
            read_config=log.read_config,
            describe=log.describe,
            consumer_factory=log.consumer,
            timeout_s=2.0,
            grace_s=0.2,
            poll_s=0.02,
            retry_s=0.02,
            fail_after_s=0.0,
            check_every_s=0.02,
            monotonic=time,
        )
        reader.start()
        assert reader.wait_loaded(20), reader.problem()
        log.transaction("cfg", stream("b"), end=None)
        reasons = []
        for _ in range(open_txn_s // 5):
            looks(2)
            time.now += 5
            looks(2)
            reasons.append(reader.problem())
        return [r for r in reasons if r is not None]
    finally:
        config_reader.ask_broker = saved  # type: ignore[assignment]
        log.release_all()
        if reader is not None:
            reader.stop()


def reasons_after(judge: str, open_txn_s: int) -> list[str]:
    """What the judge says, every 5 s, while a transaction stays open for ``open_txn_s``."""
    return {
        "worker_health": _worker_health,
        "config_reader": _config_reader,
        "events_check": _events_check,
    }[judge](open_txn_s)


@pytest.mark.parametrize("judge", ["worker_health", "config_reader", "events_check"])
def test_open_transaction_is_not_missing_progress(judge: str) -> None:
    reasons = reasons_after(judge, open_txn_s=90)
    assert "no progress" not in " ".join(reasons)
    assert reasons == []  # nor any other reason: all that can be read was read


def test_a_consumer_that_is_stuck_below_the_stable_end_is_not_healthy() -> None:
    """Committed records past all that the consumer has seen, and it reads nothing: no progress."""
    time, reading = _Time(), _Reading()
    reading.at = {OPEN: (5, 5), ROUTED: (7, 7)}
    look, committed = _views(time, {OPEN: 40, ROUTED: 12}, {OPEN: 30, ROUTED: 12})
    monitor = Monitor(None, look, lambda: None, monotonic=time, committed=committed)
    monitor.worker = reading
    _rounds(monitor, time, 55)
    assert monitor.why() is None
    _rounds(monitor, time, 10)
    why = monitor.why() or ""
    assert why.startswith("events: no progress:")
    assert "t[0] the topic reaches 30, but the consumer has seen only 5" in why
    assert "patternstudio.routed.user_id[0] the topic reaches 12" in why


def test_a_consumer_that_reads_uncommitted_is_judged_by_the_high_watermarks() -> None:
    """It gets the records of open transactions: the ends for it are the high watermarks."""
    time, reading = _Time(), _Reading()
    reading.at = {OPEN: (5, 5)}
    look, committed = _views(time, {OPEN: 40}, {OPEN: 5})
    monitor = Monitor(
        None, look, lambda: None, monotonic=time, committed=committed, events_committed=False
    )
    monitor.worker = reading
    _rounds(monitor, time, 65)
    assert "t[0] the topic reaches 40, but the consumer has seen only 5" in (monitor.why() or "")


# --------------------------------------------------------------------------- settings of a topic
def test_a_question_that_fails_once_is_asked_again() -> None:
    settings: list[Any] = [
        FakeKafkaException(FakeError(-185, "_TIMED_OUT")),
        {"cleanup.policy": "delete", "retention.ms": "604800000"},
    ]

    def read(topic: str) -> dict[str, str]:
        answer = settings.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return dict(answer)

    with pytest.raises(SourceError, match=r"cleanup\.policy=compact"):
        check_topic_keeps_everything("rules", "rules", read, lambda s: None)

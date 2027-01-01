"""The alerts of a replicated instance: memory, cursors, and reading old ones from the topic."""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from typing import Any

import pytest

from patternstudio.api.alert_log import (
    MAX_REPLAYS,
    TEMPORARY_CONSUMER,
    AlertLog,
    AlertLogReader,
    LogStream,
)
from patternstudio.api.alerts import TooManySubscribers
from patternstudio.api.backend import AlertsNotRead, StreamStep, TooManyReplays
from patternstudio.api.config_records import ConfigState
from patternstudio.api.cursor import Cursor
from patternstudio.api.kafka_backend import KafkaBackend
from patternstudio.api.settings import Settings
from patternstudio.api.sse import CursorStream

from .fake_alerts import EOF_CODE, OUT_OF_RANGE, TOPIC, AlertTopic, Msg
from .fake_kafka import Cluster, Err
from .serving import wait_until


def backend(topic: AlertTopic, **kw: Any) -> KafkaBackend:
    options: dict[str, Any] = {
        "start_timeout_s": 5.0,
        "retry_s": 0.01,
        "look_every_s": 0.02,
        "consumer_factory": topic.consumer,
        "producer_factory": Cluster().producer,
        "look": topic.look,
        "rules_from": ConfigState(),
    }
    return KafkaBackend(
        "broker-7:9092", events_topic="ev", rules_topic="ru", alerts_topic=TOPIC, **(options | kw)
    )


class Instances:
    def __init__(self) -> None:
        self.running: list[KafkaBackend] = []

    def __call__(self, topic: AlertTopic, **kw: Any) -> AlertLog:
        made = backend(topic, **kw)
        made.start()
        self.running.append(made)
        log = made.alerts()
        assert isinstance(log, AlertLog)
        return log


@pytest.fixture
def start() -> Iterator[Instances]:
    made = Instances()
    yield made
    for b in made.running:
        b.stop()


def names(log: AlertLog) -> list[str]:
    return [a["match_id"] for a in log.query(limit=1000)]


def steps(stream: LogStream, until: str | None, limit_s: float = 20) -> list[StreamStep]:
    """What the stream gives up to the alert ``until``, or until it has nothing more."""
    out: list[StreamStep] = []
    end = time.monotonic() + limit_s
    while True:
        step = stream.get(0.05)
        if step is not None:
            out.append(step)
            if step.alert is not None and step.alert["match_id"] == until:
                return out
        elif until is None:
            return out
        assert time.monotonic() < end, f"{until} did not come: {out}"


def alerts_of(found: list[StreamStep]) -> list[str]:
    return [s.alert["match_id"] for s in found if s.alert is not None]


def offsets(cursor: str | None) -> tuple[int, ...]:
    assert cursor is not None
    return Cursor.parse(cursor).offsets


def at(*wanted: int, topic_id: str = "topic-A") -> str:
    return Cursor(topic_id, wanted).encode()


# --------------------------------------------------------------------------------- the memory
def test_the_memory_is_filled_from_the_end_of_the_topic(start: Instances) -> None:
    topic = AlertTopic()
    old = [topic.add(p) for p in (0, 0, 0, 1, 2, 2, 1, 0, 1, 2)]
    log = start(topic, alert_buffer=6)
    found = log.query()
    # two of each partition, in the order in which they were written
    assert [a["match_id"] for a in found] == [n for n in old if n in names(log)]
    assert names(log) == ["m3", "m6", "m7", "m8", "m9", "m10"]
    assert all("seq" not in a and "written" in a for a in found)
    assert log.latest_cursor() == found[-1]["cursor"] == at(4, 3, 3)
    assert start.running[0].info()["alerts"] == 0  # none is new
    topic.add(0)
    wait_until(lambda: names(log)[-1] == "m11")
    assert start.running[0].info()["alerts"] == 1


def test_the_cursor_of_an_alert_goes_on_after_it(start: Instances) -> None:
    topic = AlertTopic()
    topic.fill(9)
    log = start(topic)
    for i, alert in enumerate(log.query()):
        stream = log.subscribe_from(alert["cursor"])
        assert alerts_of(steps(stream, None)) == names(log)[i + 1 :]
        stream.close()
    assert not any(c.on_assign is None for c in topic.consumers)  # all from memory


def test_nothing_is_said_before_the_topic_was_read(start: Instances) -> None:
    topic = AlertTopic()
    topic.topic_id = None
    log = start(topic, start_timeout_s=0.05)
    for ask in (log.latest_cursor, log.query, lambda: log.subscribe_from(None)):
        with pytest.raises(AlertsNotRead):
            ask()
    topic.topic_id = "topic-A"
    topic.conclusive = False  # perhaps a broker that is cut off
    time.sleep(0.05)
    with pytest.raises(AlertsNotRead):
        log.latest_cursor()
    topic.conclusive = True
    wait_until(lambda: start.running[0].info()["alert_consumer_ready"])
    assert log.latest_cursor() == at(0, 0, 0)


def test_records_that_are_no_alerts_move_the_position_only(start: Instances) -> None:
    topic = AlertTopic(1)
    log = start(topic)
    stream = log.subscribe_from(None)
    topic.logs[0].append(b"not json")
    topic.marker()
    wait_until(lambda: log.latest_cursor() == at(2))
    assert steps(stream, None) == [StreamStep(at(0))] and stream.cursor() == at(2)
    assert start.running[0].info()["alerts_invalid"] == 1


# -------------------------------------------------------------------------------- the streams
def test_a_new_stream_starts_at_the_end_and_its_cursors_only_go_forward(start: Instances) -> None:
    topic = AlertTopic()
    topic.fill(5)
    log = start(topic)
    stream = log.subscribe_from(None)
    first = steps(stream, None)
    assert first == [StreamStep(at(2, 2, 1))]  # a position, before any alert
    new = topic.fill(12)
    got = steps(stream, None)
    while len(alerts_of(got)) < 12:
        got += steps(stream, None)
    assert sorted(alerts_of(got)) == sorted(new)
    assert all("seq" not in s.alert for s in got if s.alert is not None)
    before = offsets(first[0].cursor)
    for step in got:
        now = offsets(step.cursor)
        assert sum(b - a for a, b in zip(before, now, strict=True)) == 1 and now >= before
        before = now


def test_older_than_the_memory_comes_from_the_topic(start: Instances) -> None:
    topic = AlertTopic()
    old = topic.fill(60)
    log = start(topic, alert_buffer=6)
    stream = log.subscribe_from(at(5, 0, 0))
    lost = {old[0], old[3], old[6], old[9], old[12]}
    got: list[str] = []
    while len(got) < 55:
        got += alerts_of(steps(stream, None))
    assert len(got) == 55 and set(got) == set(old) - lost
    wait_until(lambda: not topic.replays)  # it goes on from memory
    assert stream.cursor() == log.latest_cursor() == at(20, 20, 20)
    new = topic.add(1)
    assert alerts_of(steps(stream, new)) == [new]


def test_no_alert_is_lost_or_repeated_while_a_replay_races_with_new_ones(start: Instances) -> None:
    topic = AlertTopic()
    topic.fill(3000)
    log = start(topic, alert_buffer=300)
    stop = threading.Event()

    def publish() -> None:
        while not stop.wait(0.001):
            topic.add(topic.count % 2)  # the third partition is quiet

    writer = threading.Thread(target=publish)
    writer.start()
    try:
        stream = log.subscribe_from(at(0, 0, 0))
        got: list[str] = []
        end = time.monotonic() + 30
        while stream.replaying or len(got) < 3100:
            assert time.monotonic() < end
            step = stream.get(0.5)
            if step is not None and step.alert is not None:
                got.append(step.alert["match_id"])
    finally:
        stop.set()
        writer.join()
    while len(got) < topic.count:
        got += alerts_of(steps(stream, None))
        assert time.monotonic() < end
    assert len(got) == len(set(got)) == topic.count


def test_a_replay_goes_on_after_errors_of_the_client(start: Instances) -> None:
    topic = AlertTopic()
    old = topic.fill(30)
    log = start(topic, alert_buffer=3)
    topic.fail_replays = 3
    stream = log.subscribe_from(at(0, 0, 0))
    got: list[str] = []
    while len(got) < 30:
        got += alerts_of(steps(stream, None))
    assert sorted(got) == sorted(old)


def test_the_ninth_replay_is_refused_at_once(start: Instances) -> None:
    topic = AlertTopic()
    topic.fill(60)
    log = start(topic, alert_buffer=6)
    topic.hold_replays = True
    streams = [log.subscribe_from(at(0, 0, 0)) for _ in range(MAX_REPLAYS)]
    assert MAX_REPLAYS == 8
    with pytest.raises(TooManyReplays):
        log.subscribe_from(at(0, 0, 0))
    memory = log.subscribe_from(log.latest_cursor())  # needs none
    memory.close()
    streams[0].get(0.01)  # it has a consumer now
    streams[0].close()
    again: list[LogStream] = []

    def free() -> bool:
        try:
            again.append(log.subscribe_from(at(0, 0, 0)))
        except TooManyReplays:
            return False
        return True

    wait_until(free)
    wait_until(lambda: not topic.replays)
    for stream in [*streams, *again]:
        stream.close()


def test_the_number_of_streams_is_limited(start: Instances) -> None:
    log = start(AlertTopic())
    streams = [log.subscribe_from(None) for _ in range(100)]
    with pytest.raises(TooManySubscribers):
        log.subscribe_from(None)
    streams[0].close()
    log.subscribe_from(None).close()


# ---------------------------------------------------------------------------------- the gaps
def test_retention_passed_the_cursor(start: Instances) -> None:
    topic = AlertTopic()
    topic.fill(60)
    topic.forget(10, 10, 0)
    log = start(topic, alert_buffer=6)
    stream = log.subscribe_from(at(3, 12, 5))
    got: list[StreamStep] = []
    while len(alerts_of(got)) < 10 + 8 + 15:
        got += steps(stream, None)
    assert got[0] == StreamStep(at(10, 12, 5), gap=True)
    assert not any(s.gap for s in got[1:])


def test_a_topic_that_was_created_again(start: Instances) -> None:
    topic = AlertTopic(topic_id="topic-B")
    new = topic.fill(3)
    log = start(topic)
    stream = log.subscribe_from(at(57, 60, 61))
    got = steps(stream, new[-1])
    assert got[0] == StreamStep(at(0, 0, 0, topic_id="topic-B"), gap=True)
    assert sorted(alerts_of(got)) == new


@pytest.mark.parametrize(
    ("said", "used"),
    [
        # one topic, as Kafka has it and as the client library on Windows says it
        ("d0QmtnEPR+i3nISLD2nHTQ", "cQ9H6A9px00"),
        ("AAAAAHEPR+gAAAAAD2nHTQ==", "cQ9H6A9px00"),
        ("AAAAAP//////////j2S+Lg==", "_____49kvi4"),
        ("other/+id", "other_-id"),
    ],
)
def test_the_id_of_the_topic_is_the_same_on_every_instance(
    start: Instances, said: str, used: str
) -> None:
    topic = AlertTopic(topic_id=said)
    topic.fill(3)
    log = start(topic)
    cursor = log.latest_cursor()
    assert Cursor.parse(cursor) == Cursor(used, (1, 1, 1))
    new = topic.add()
    got = steps(log.subscribe_from(cursor), new)
    assert alerts_of(got) == [new] and not any(s.gap for s in got)
    end = time.monotonic() + 0.2
    while time.monotonic() < end:  # the brokers are asked again: it is the same topic
        assert log.latest_cursor()
        time.sleep(0.01)


def test_a_topic_that_is_created_again_while_the_instance_runs(start: Instances) -> None:
    topic = AlertTopic()
    topic.fill(6)
    log = start(topic)
    before = log.latest_cursor()
    stream = log.subscribe_from(before)
    topic.create_again("topic-B")
    new = topic.fill(9)  # beyond the old position: no offset shows it
    wait_until(lambda: stream.closed)
    wait_until(lambda: _latest(log) == at(3, 3, 3, topic_id="topic-B"))
    assert sorted(names(log)) == sorted(new)
    got = steps(log.subscribe_from(before), None)
    assert got[0].gap and sorted(alerts_of(got)) == sorted(new)


def _latest(log: AlertLog) -> str | None:
    try:
        return log.latest_cursor()
    except AlertsNotRead:
        return None


@pytest.mark.parametrize("text", ["57", "0", "garbage", "v1.topic-A.1-x", "1" * 2000])
def test_what_is_no_cursor_goes_on_from_the_end(start: Instances, text: str) -> None:
    topic = AlertTopic()
    topic.fill(5)
    log = start(topic)
    stream = log.subscribe_from(text)
    assert steps(stream, None) == [StreamStep(at(2, 2, 1), gap=True)]
    new = topic.add(2)
    assert alerts_of(steps(stream, new)) == [new]


def test_more_partitions_than_the_cursor(start: Instances) -> None:
    topic = AlertTopic()
    old = topic.fill(12)
    log = start(topic)
    got = steps(log.subscribe_from("v1.topic-A.4-3"), None)
    assert got[0] == StreamStep(at(4, 3, 0))
    assert sorted(alerts_of(got)) == sorted([old[2], old[5], old[8], old[10], old[11]])


def test_more_offsets_than_partitions_is_no_gap(start: Instances) -> None:
    """Another instance knew a partition first. Its offset counts once it is known here too."""
    topic = AlertTopic()
    topic.fill(6)
    log = start(topic)
    stream = log.subscribe_from(at(2, 2, 1, 2))
    got = steps(stream, None)
    assert got[0] == StreamStep(at(2, 2, 1, 2)) and alerts_of(got) == ["m6"]
    assert stream.cursor() == at(2, 2, 2, 2)
    with topic.lock:
        topic.add_partition()
        new = [topic.add(3) for _ in range(3)]
    got = steps(stream, new[-1])
    assert alerts_of(got) == new[2:]  # the client has the other two
    assert got[-1].cursor == at(2, 2, 2, 3) and not any(s.gap for s in got)


def test_more_offsets_than_partitions_during_a_replay(start: Instances) -> None:
    topic = AlertTopic(2)
    old = topic.fill(40)
    log = start(topic, alert_buffer=4)
    stream = log.subscribe_from(at(0, 0, 1))
    got: list[StreamStep] = []
    while len(alerts_of(got)) < 40:
        got += steps(stream, None)
    assert sorted(alerts_of(got)) == sorted(old) and not any(s.gap for s in got)
    assert got[-1].cursor == at(20, 20, 1)


def test_a_partition_that_is_added_is_read_from_its_start(start: Instances) -> None:
    topic = AlertTopic(2)
    log = start(topic)
    stream = log.subscribe_from(None)
    with topic.lock:
        topic.add_partition()
        new = topic.add(2)
    [step] = [s for s in steps(stream, new) if s.alert is not None]
    assert step.cursor == at(0, 0, 1)


def test_markers_that_retention_removed_are_no_gap(start: Instances) -> None:
    """A quiet stream moves on over the markers, so it does not stay behind the oldest offset."""
    topic = AlertTopic(1)
    log = start(topic, alert_buffer=1)
    stream = log.subscribe_from(None)
    topic.add()
    topic.marker()
    wait_until(lambda: log.latest_cursor() == at(2))
    steps(stream, None)
    cursor = stream.cursor()
    assert cursor == at(2)
    topic.forget(2)
    other = start(topic)
    assert steps(other.subscribe_from(cursor), None) == [StreamStep(at(2))]


def test_a_cursor_from_an_instance_that_is_ahead(start: Instances) -> None:
    topic = AlertTopic(1)
    topic.fill(2)
    log = start(topic)
    topic.hold_reader = True
    topic.add()
    stream = log.subscribe_from(at(3))  # the client has that one from another instance
    end = time.monotonic() + 0.3
    while time.monotonic() < end:  # the brokers are asked many times meanwhile
        assert [s for s in steps(stream, None) if s.gap or s.alert] == []
    topic.hold_reader = False
    new = topic.add()
    got = steps(stream, new)
    assert alerts_of(got) == [new] and not any(s.gap for s in got)


def test_a_topic_that_lost_its_end(start: Instances) -> None:
    """For example a broker alone that lost power: the offsets are used again."""
    topic = AlertTopic(1)
    topic.fill(6)
    log = start(topic)
    stream = log.subscribe_from(None)
    with topic.lock:
        del topic.logs[0][4:]
    wait_until(lambda: stream.closed)
    wait_until(lambda: _latest(log) == at(4))
    again = log.subscribe_from(at(6))
    found: list[StreamStep] = []

    def gap() -> bool:
        found.extend(steps(again, None))
        return any(s.gap for s in found)

    wait_until(gap)
    assert found[-1] == StreamStep(at(4), gap=True)
    new = topic.add()
    assert alerts_of(steps(again, new)) == [new]


def test_a_lost_end_does_not_hold_up_a_replay(start: Instances) -> None:
    topic = AlertTopic(2)
    topic.fill(40)
    log = start(topic, alert_buffer=4, look_every_s=60)  # nobody confirms that the end is lost
    stream = log.subscribe_from(at(25, 3))
    before = len(topic.consumers)
    got: list[StreamStep] = []
    while len(alerts_of(got)) < 17:
        got += steps(stream, None)
    assert len(alerts_of(got)) == 17 and not any(s.gap for s in got)
    assert len(topic.replay_clients(before)) <= 1  # one was enough
    assert stream.cursor() == at(25, 20)


def test_a_lost_end_is_noticed_during_a_replay(start: Instances) -> None:
    topic = AlertTopic(2)
    topic.fill(40)
    log = start(topic, alert_buffer=4)
    topic.hold_replays = True
    stream = log.subscribe_from(at(25, 3))
    got: list[StreamStep] = []

    def gap() -> bool:
        got.extend(steps(stream, None))
        return any(s.gap for s in got)

    wait_until(gap)
    assert stream.replaying and got[-1] == StreamStep(at(20, 3), gap=True)
    topic.hold_replays = False
    new = topic.add(0)
    while len(alerts_of(got)) < 18:
        got += steps(stream, None)
    assert new in alerts_of(got) and len(set(alerts_of(got))) == 18


def test_what_a_replay_had_fetched_before_the_end_was_lost_is_not_used(start: Instances) -> None:
    topic = AlertTopic(2)
    topic.fill(40)
    log = start(topic, alert_buffer=4, look_every_s=60)
    topic.hold_reader = topic.hold_replays = True
    for _ in range(5):
        topic.add(0)  # this instance has not read them
    stream = log.subscribe_from(at(25, 3))
    steps(stream, None)
    [replay] = topic.replays
    queued: list[Msg | None] = [Msg(0, 25, err=Err(EOF_CODE))]
    after = replay._next
    replay._next = lambda: queued.pop() if queued else after()  # type: ignore[method-assign]
    with topic.lock:
        del topic.logs[0][20:]
    time.sleep(0.05)  # the clock of Windows moves in steps
    log.note_ends({0: 20, 1: 20}, time.monotonic())
    assert stream.get(0.05) == StreamStep(at(20, 3), gap=True)
    new = [topic.add(0) for _ in range(3)]
    topic.hold_reader = topic.hold_replays = False
    got: list[StreamStep] = []
    end = time.monotonic() + 5
    while len(alerts_of(got)) < 20 and time.monotonic() < end:
        got += steps(stream, None)
    assert [n for n in alerts_of(got) if n in new] == new and len(alerts_of(got)) == 20


def test_an_error_does_not_drop_the_rest_of_a_batch(start: Instances) -> None:
    topic = AlertTopic(2)
    topic.fill(40)
    log = start(topic, alert_buffer=4)
    stream = log.subscribe_from(at(3, 3))

    def bad(part: int, code: int) -> Msg:
        return Msg(part, 0, err=Err(code))

    good = [Msg(1, n, topic.logs[1][n]) for n in (3, 4)]
    hole = Msg(0, 9, topic.logs[0][9])  # after an error of its partition: not to be used
    with pytest.raises(Exception, match="code -140"):
        stream._receive([good[0], bad(0, OUT_OF_RANGE), good[1], hole])
    assert [(p, n) for p, n, _ in stream._waiting] == [(1, 3), (1, 4)]
    stream.close()


def test_a_replay_that_is_ahead_of_the_instance_is_no_lost_end(start: Instances) -> None:
    topic = AlertTopic(1)
    topic.fill(60)
    log = start(topic, alert_buffer=6, look_every_s=60)
    stream = log.subscribe_from(at(0))
    time.sleep(0.05)  # the clock of Windows moves in steps
    log.note_ends({0: 60}, time.monotonic())  # and then more come, which only the replay has read
    topic.hold_reader = True
    topic.fill(10)
    got = steps(stream, "m70")
    got += steps(stream, None)
    got += steps(stream, None)  # what the first look for more found
    assert len(alerts_of(got)) == 70 and not any(s.gap for s in got)


def test_the_position_after_a_lost_end_is_never_told_before_the_gap(start: Instances) -> None:
    topic = AlertTopic(1)
    topic.fill(6)
    log = start(topic)
    frames = CursorStream(log.subscribe_from(at(9)), rule_id=None, heartbeat_s=0)
    text = ""
    end = time.monotonic() + 10
    while at(6) not in text:
        assert time.monotonic() < end
        text += (frames.next_chunk() or b"").decode()
    assert text.index("event: gap") < text.index(at(6))


def test_replays_have_small_buffers(start: Instances) -> None:
    """Eight of them with the defaults of the client can take 640 MB."""
    topic = AlertTopic()
    topic.fill(60)
    log = start(topic, alert_buffer=6)
    steps(log.subscribe_from(at(0, 0, 0)), None)
    reader, *temporary = topic.consumers  # the readback at the start (R24), the replay
    assert len(temporary) == 2
    assert all(c.conf.items() >= TEMPORARY_CONSUMER.items() for c in temporary)
    assert TEMPORARY_CONSUMER["queued.max.messages.kbytes"] <= 4096
    assert not reader.conf.keys() & TEMPORARY_CONSUMER.keys()


def test_a_limit_for_producers_does_not_break_a_replay(start: Instances) -> None:
    """The client refuses ``fetch.max.bytes`` below ``message.max.bytes``."""
    topic = AlertTopic()
    topic.fill(60)
    log = start(topic, alert_buffer=6, client_config={"message.max.bytes": 9_000_000})
    steps(log.subscribe_from(at(0, 0, 0)), None)
    assert all("message.max.bytes" not in c.conf for c in topic.consumers[1:])


def test_retention_during_an_outage_of_the_reader(start: Instances) -> None:
    """The memory would have a hole, so it is filled again."""
    topic = AlertTopic(1)
    log = start(topic)
    stream = log.subscribe_from(None)
    with topic.lock:
        topic.fill(9)
        topic.forget(5)
    wait_until(lambda: _latest(log) == at(9))
    assert stream.closed and names(log) == ["m6", "m7", "m8", "m9"]


def test_a_stream_that_reads_too_slowly_is_dropped() -> None:
    log = AlertLog(TOPIC, 10, connect=lambda: None, subscriber_queue=2)
    log.begin("topic-A", [0], [], [0])
    stream = log.subscribe_from(None)
    for n in range(3):
        log.add(0, n, {"match_id": str(n), "rule_id": "r", "ts_ms": 1})
    assert steps(stream, None) == [StreamStep(at(0))]
    assert stream.dropped and stream.cursor() == at(0)  # not that of the alerts it did not get


def test_an_alert_larger_than_the_memory_moves_the_cursor_too() -> None:
    log = AlertLog(TOPIC, 10, connect=lambda: None, max_bytes=300)
    log.begin("topic-A", [0], [], [0])
    log.add(0, 0, {"match_id": "a", "rule_id": "r", "ts_ms": 1, "blob": "x" * 500})
    [alert] = log.query()
    assert alert["truncated"] is True and alert["cursor"] == at(1)


def test_an_answer_without_a_partition_does_not_forget_since_when_it_is_behind() -> None:
    now = [100.0]
    log = AlertLog(TOPIC, 10, connect=lambda: None, monotonic=lambda: now[0])
    log.begin("topic-A", [0, 0], [], [5, 5])
    log.note_ends({0: 9, 1: 5}, now[0])  # partition 0 has more than was read
    now[0] += 50
    log.note_ends({1: 5}, now[0])  # its leader did not answer this time
    assert log.stalled_s() == 50
    now[0] += 10
    log.note_ends({0: 9, 1: 5}, now[0])
    assert log.stalled_s() == 60
    log.move(0, 9)  # it got there
    assert log.stalled_s() == 0


def test_a_partition_that_no_answer_names_for_long_is_no_longer_behind() -> None:
    """Such as one without a leader: else every instance would stay unfit until it is back."""
    from patternstudio.api.alert_log import UNNAMED_ANSWERS

    now = [100.0]
    log = AlertLog(TOPIC, 10, connect=lambda: None, monotonic=lambda: now[0])
    log.begin("topic-A", [0, 0], [], [5, 5])
    log.note_ends({0: 9, 1: 5}, now[0])
    for _ in range(UNNAMED_ANSWERS - 1):
        now[0] += 10
        log.note_ends({1: 5}, now[0])
    assert log.stalled_s() == 10 * (UNNAMED_ANSWERS - 1)  # still behind
    now[0] += 10
    log.note_ends({1: 5}, now[0])
    assert log.stalled_s() == 0
    now[0] += 10
    log.note_ends({0: 9, 1: 5}, now[0])  # back, and still behind: counted from now
    now[0] += 5
    assert log.stalled_s() == 5


def _read(reader: AlertLogReader, topic: AlertTopic) -> None:
    """One consumer of the reader, as the backend makes it, until it has read what is there."""
    consumer = topic.consumer({"enable.partition.eof": True})
    consumer.subscribe([TOPIC], on_assign=lambda c, parts: reader.assigned(c, parts, 1.0))
    for _ in range(50):
        if reader.again.is_set():
            break
        msg = consumer.poll(0)
        if msg is not None and msg.error() is None:
            reader.take(msg)
        elif msg is not None:
            reader.reached_end(msg)
    consumer.close()


def test_a_topic_that_no_longer_fits_is_named_again_before_it_is_read() -> None:
    """Right after a topic was created again, a broker can still name the id of the old one. The
    consumer then gets the new one, which must not be read under the old id (seen in CI)."""
    topic = AlertTopic()
    topic.fill(6)
    log = AlertLog(TOPIC, 10, connect=lambda: None)
    reader = AlertLogReader(log, topic.look)
    assert reader.identify()
    _read(reader, topic)
    assert log.latest() == Cursor("topic-A", (2, 2, 2))
    topic.create_again("topic-B")
    new = topic.fill(3)
    topic.topic_id = "topic-A"  # a broker that does not know it yet
    assert reader.identify()
    _read(reader, topic)
    assert log.topic_id is None and reader.again.is_set()
    assert not reader.identify()  # one answer is not enough now
    topic.topic_id = "topic-B"
    assert not reader.identify()
    assert reader.identify()
    _read(reader, topic)
    assert log.latest() == Cursor("topic-B", (1, 1, 1)) and sorted(names(log)) == sorted(new)


# ------------------------------------------------------------------------------ repeats (R24)
def test_every_consumer_drops_it() -> None:
    """The API, the stream and a webhook all get the alert once, and the repeat counts once."""
    from .test_webhook_delivery import World

    world = World()
    try:
        m = world.alerts.add(0)
        world.alerts.copy(m)
        world.hook("a", start=Cursor("topic-A", (0, 0, 0)))
        log = world.log()
        world.instance(log)
        world.settled("a")
        stream = log.subscribe_from(at(0, 0, 0))
        alerts_api, streamed = names(log), alerts_of(steps(stream, None))
        webhook = world.receiver.of("a")
        assert (alerts_api, streamed, webhook) == ([m], [m], [m])
        assert world.backends[0].info()["alert_repeats_dropped"] == 1
    finally:
        world.close()


def test_a_repeat_that_comes_while_the_instance_runs(start: Instances) -> None:
    topic = AlertTopic()
    log = start(topic)
    m = topic.add(1)
    topic.copy(m)
    topic.copy(m, 2)  # a copy in another partition too (R-A)
    other = topic.add(0)
    wait_until(lambda: other in names(log) and log.repeats == 2)
    assert sorted(names(log)) == sorted([other, m])


def test_a_repeat_of_one_older_than_the_memory_is_dropped_after_a_start(start: Instances) -> None:
    """At the start the instance reads back before its memory to know the alerts to compare."""
    topic = AlertTopic()
    old = topic.fill(60)
    topic.copy(old[0])  # partition 0, offset 20
    topic.copy(old[1], 0)  # from partition 1, offset 21
    log = start(topic, alert_buffer=6)
    assert old[0] not in names(log) and old[1] not in names(log)
    assert log.repeats == 2 and topic.time_searches == 1


def test_a_late_copy_reads_back_only_what_is_missing(start: Instances) -> None:
    """The start read back from 45; a copy of an alert of 42 needs 32 up to 45 (``until``)."""
    topic = AlertTopic()
    old = topic.fill(60)  # ts_ms 1 ... 60
    log = start(topic, alert_buffer=6, alert_dedup_window_ms=5)  # keeps 20 ms
    assert topic.asked == [45]
    topic.copy(old[41])  # ts_ms 42, partition 2, before the memory
    wait_until(lambda: log.repeats == 1)
    assert topic.asked == [45, 32, 45] and names(log).count(old[41]) == 0


def test_the_start_reads_back_no_further_than_the_set_keeps(start: Instances) -> None:
    topic = AlertTopic()
    topic.fill(90)  # ts_ms 1 ... 90; the memory has 31 ... 90
    start(topic, alert_buffer=60, alert_dedup_window_ms=5)
    # 85 (the second newest of partition 0) - 20, then two windows back; not 31 - 10
    assert topic.asked == [55]


def test_an_alert_far_in_the_future_before_the_start_does_not_switch_the_readback_off(
    start: Instances,
) -> None:
    """At the start the bound is per partition, as the set keeps it: the second newest of
    partition 0 is 88, not the outlier, and the bound is 66 (partition 1: 86 - 20). So a late copy
    of 70 is read back and found, as a reader that read the whole topic would find it."""
    topic = AlertTopic()
    old = topic.fill(90)  # ts_ms 1 ... 90
    topic.add(0, ts_ms=10**13)
    log = start(topic, alert_buffer=6, alert_dedup_window_ms=5)  # the memory has 86 ... 90, far
    assert topic.asked == [76]  # 86, the oldest of the memory, - 10
    topic.copy(old[69])  # ts_ms 70, partition 0, before the memory
    wait_until(lambda: log.repeats == 1)
    assert topic.asked == [76, 60, 76] and names(log).count(old[69]) == 0


def test_a_readback_that_takes_too_long_stops(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    from patternstudio.api import alert_log

    topic = AlertTopic()
    topic.fill(30)
    monkeypatch.setattr(alert_log, "_READBACK_BUDGET_S", -1.0)
    source = alert_log.Topic("slow-topic", lambda: topic.consumer({"enable.partition.eof": True}))
    assert alert_log.read_back(source, [10, 10, 10], 0, None) == []
    assert "reading back alerts topic 'slow-topic' took more than" in caplog.text


def test_no_readback_when_the_memory_holds_the_whole_topic(start: Instances) -> None:
    topic = AlertTopic()
    m = topic.add(0)
    topic.copy(m)
    log = start(topic)
    assert names(log) == [m] and topic.time_searches == 0


def test_a_replay_drops_repeats_of_alerts_before_its_cursor(start: Instances) -> None:
    topic = AlertTopic()
    old = topic.fill(60)
    topic.copy(old[0])  # partition 0, offset 20: after the cursor below, before the memory
    topic.copy(old[4], 0)  # of partition 1, offset 1: at the cursor, so that one is sent
    more = topic.fill(30)
    log = start(topic, alert_buffer=6)
    stream = log.subscribe_from(at(1, 1, 0))
    got: list[str] = []
    end = time.monotonic() + 20
    while len(got) < 88 or stream.replaying:
        got += alerts_of(steps(stream, None))
        assert time.monotonic() < end, got
    wanted = [n for n in old + more if n not in {old[0], old[1]}]
    assert sorted(got) == sorted(wanted) and len(got) == len(set(got))


def test_the_dedup_window_setting() -> None:
    """R24: PATTERNSTUDIO_API_ALERT_DEDUP_WINDOW_S, 900 by default, greater than 0."""
    assert Settings().alert_dedup_window_s == 900.0
    assert Settings().alert_dedup_window_ms == 900_000
    env = {"PATTERNSTUDIO_API_ALERT_DEDUP_WINDOW_S": "60"}
    assert Settings.from_env(env).alert_dedup_window_ms == 60_000
    for bad in ("0", "-1", "nan", "inf", "x"):
        with pytest.raises(ValueError, match="ALERT_DEDUP_WINDOW_S"):
            Settings.from_env({"PATTERNSTUDIO_API_ALERT_DEDUP_WINDOW_S": bad})
    with pytest.raises(ValueError, match="alert_dedup_window_s"):
        Settings(alert_dedup_window_s=0)

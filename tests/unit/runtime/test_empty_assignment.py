"""A group member that joined and got no partition, while some have no owner, says so and joins
again. One that owns nothing because the others own all partitions is healthy."""

from __future__ import annotations

import logging
from types import SimpleNamespace
from typing import Any

import pytest

from patternstudio.runtime.assignment import EmptyFor, IdleMember, ask_group
from patternstudio.runtime.health import Monitor
from patternstudio.runtime.kafka import KafkaSource
from patternstudio.runtime.kafka_probe import View
from tests.unit.runtime.fakes import FakeCluster, FakeConsumer


class _Time:
    now = 100.0

    def __call__(self) -> float:
        return self.now


class _Group:
    """What the group says: partitions of the topics, and how many of them have an owner."""

    def __init__(self, total: int = 6, owned: int = 0) -> None:
        self.answer: tuple[int, int] | None = (total, owned)
        self.asked = 0
        self.fails = False

    def __call__(self) -> tuple[int, int] | None:
        self.asked += 1
        if self.fails:
            raise RuntimeError("broker-7 hunter2")
        return self.answer


def _idle(group: _Group, time: _Time, **kw: Any) -> IdleMember:
    return IdleMember("events", ("ev",), "workers", group, empty_s=60.0, monotonic=time, **kw)


# ------------------------------------------------------------------------------ the decision
def test_empty_for_counts_from_the_first_empty_look() -> None:
    time = _Time()
    empty = EmptyFor(10.0, time)
    assert not empty.still(True)
    time.now += 9
    assert not empty.still(True)
    time.now += 1
    assert empty.still(True)
    assert not empty.still(False)  # it got something: from the start again
    time.now += 20
    assert not empty.still(True)


def test_a_member_without_partitions_while_some_have_no_owner(
    caplog: pytest.LogCaptureFixture,
) -> None:
    time, group = _Time(), _Group(6, 0)
    idle = _idle(group, time)
    for _ in range(11):
        assert not idle.check(0)
        time.now += 5
    assert group.asked == 0 and idle.why is None
    time.now += 5
    assert idle.check(0)  # 60 s: join again
    assert idle.why is not None
    assert "'ev'" in idle.why and "'workers'" in idle.why and "6 of 6" in idle.why
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1 and "'ev'" in warnings[0].getMessage()
    assert "'workers'" in warnings[0].getMessage()
    # the new member gets its time too, and stays unhealthy meanwhile
    time.now += 5
    assert not idle.check(0) and idle.why is not None
    time.now += 60
    assert idle.check(0)
    assert idle.check(2) is False and idle.why is None  # it has partitions now


def test_a_member_without_partitions_because_the_others_own_all_is_healthy() -> None:
    time, group = _Time(), _Group(6, 6)
    idle = _idle(group, time)
    for _ in range(200):  # 1000 s
        assert not idle.check(0)
        assert idle.why is None
        time.now += 5
    assert 1 <= group.asked <= 1000 / 60 + 1  # not at every look


def test_an_unknown_answer_changes_nothing() -> None:
    time, group = _Time(), _Group()
    idle = _idle(group, time)
    assert not idle.check(0)
    group.answer = None  # a rebalance, or the brokers do not say
    time.now += 60
    assert not idle.check(0) and idle.why is None
    group.fails = True
    time.now += 15
    assert not idle.check(0) and idle.why is None
    group.fails, group.answer = False, (6, 0)
    time.now += 15
    assert idle.check(0)


def test_an_owner_that_was_set_free_is_healthy_again() -> None:
    time, group = _Time(), _Group(6, 0)
    idle = _idle(group, time)
    assert not idle.check(0)
    time.now += 60
    assert idle.check(0)
    group.answer = (6, 6)  # others took them
    assert not idle.check(0)
    time.now += 60
    assert not idle.check(0) and idle.why is None


# ------------------------------------------------------------------------------ the worker
def _source(cluster: FakeCluster) -> tuple[KafkaSource, list[FakeConsumer]]:
    consumers: list[FakeConsumer] = []

    def factory(conf: dict[str, Any]) -> FakeConsumer:
        consumers.append(FakeConsumer(conf, cluster))
        return consumers[-1]

    return KafkaSource("broker:9092", "workers", ["ev"], consumer_factory=factory), consumers


def test_the_source_joins_again_with_a_new_consumer() -> None:
    cluster = FakeCluster()
    source, made = _source(cluster)
    source.poll()
    source.resubscribe()
    assert len(made) == 1  # only in the thread that polls
    source.poll()
    assert len(made) == 2 and made[0].closed and made[1].subscribed == ["ev"]
    made[1].rebalance("assign", [("ev", 0)])
    source.poll()
    assert source.assign() == {("ev", 0)}


def test_the_source_keeps_a_consumer_that_got_partitions_meanwhile() -> None:
    cluster = FakeCluster()
    source, made = _source(cluster)
    made[0].rebalance("assign", [("ev", 0)])
    source.poll()
    source.resubscribe()
    source.poll()
    assert len(made) == 1 and not made[0].closed


class _Reading:
    def __init__(self) -> None:
        self.at: dict[tuple[str, int], tuple[int, int | None]] = {}
        self.again = 0

    def positions(self) -> dict[tuple[str, int], tuple[int, int | None]]:
        return dict(self.at)

    def troubles(self) -> dict[tuple[str, int], tuple[int, str]]:
        return {}

    def resubscribe(self) -> None:
        self.again += 1


def _monitor(group: _Group) -> tuple[Monitor, _Reading, _Time]:
    time, reading = _Time(), _Reading()
    idle = _idle(group, time)
    monitor = Monitor(
        None, lambda parts: View(time.now, True, {}), lambda: None, monotonic=time, idle=idle
    )
    monitor.worker = reading
    return monitor, reading, time


def _rounds(monitor: Monitor, time: _Time, seconds: int) -> None:
    for _ in range(seconds // 5):
        monitor.round()
        time.now += 5


def test_a_worker_without_partitions_while_some_have_no_owner_is_unhealthy() -> None:
    monitor, reading, time = _monitor(_Group(6, 0))
    _rounds(monitor, time, 55)
    assert monitor.why() is None and reading.again == 0
    _rounds(monitor, time, 10)
    why = monitor.why() or ""
    assert why.startswith("events:") and "'workers'" in why and "'ev'" in why
    assert reading.again == 1
    reading.at["ev", 0] = (0, 0)  # the new consumer got one
    monitor.round()
    assert monitor.why() is None


def test_a_worker_without_partitions_because_the_others_own_all_stays_healthy(
    caplog: pytest.LogCaptureFixture,
) -> None:
    monitor, reading, time = _monitor(_Group(6, 6))
    for _ in range(100):  # never unhealthy, not even for one look
        _rounds(monitor, time, 10)
        assert monitor.why() is None
    assert reading.again == 0
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


# ------------------------------------------------------------------------------ asking the group
class _Future:
    def __init__(self, value: Any) -> None:
        self.value = value

    def result(self, timeout: float | None = None) -> Any:
        return self.value


def _member(*parts: tuple[str, int]) -> Any:
    tps = [SimpleNamespace(topic=t, partition=p) for t, p in parts]
    return SimpleNamespace(assignment=SimpleNamespace(topic_partitions=tps))


class _Admin:
    def __init__(self, state: Any, members: list[Any]) -> None:
        self.state, self.members = state, members

    def list_topics(self, topic: str | None = None, timeout: float = -1) -> Any:
        meta = {
            "ev": SimpleNamespace(partitions=dict.fromkeys(range(3)), error=None),
            "other": SimpleNamespace(partitions=dict.fromkeys(range(5)), error=None),
        }
        return SimpleNamespace(topics={topic: meta[topic]} if topic else meta)

    def describe_consumer_groups(self, groups: list[str], request_timeout: float) -> Any:
        assert groups == ["workers"]
        return {"workers": _Future(SimpleNamespace(state=self.state, members=self.members))}


def test_the_group_is_asked_which_partitions_have_an_owner() -> None:
    from confluent_kafka import ConsumerGroupState

    stable = ConsumerGroupState.STABLE
    members = [_member(("ev", 0), ("other", 1)), _member(("ev", 2)), _member()]
    admin = _Admin(stable, members)
    ask = ask_group("b:9092", {}, "workers", ["ev"], 1.0, admin=lambda: admin)
    assert ask() == (3, 2)
    admin.members = [_member(("ev", 0), ("ev", 1), ("ev", 2))]
    assert ask() == (3, 3)
    admin.state = ConsumerGroupState.PREPARING_REBALANCING  # nobody owns anything meanwhile
    assert ask() is None
    # a member that waits for the partitions before it joins: the group has nobody
    admin.state, admin.members = ConsumerGroupState.EMPTY, []
    assert ask() == (3, 0)

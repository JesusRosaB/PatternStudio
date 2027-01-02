"""A group member that joined and got no partition, while some have no owner, says so and joins
again. One that owns nothing because the others own all partitions is healthy."""

from __future__ import annotations

import logging
import time as time_module
from types import SimpleNamespace
from typing import Any

import pytest

from patternstudio.runtime.assignment import DEADLINE_S, EmptyFor, IdleMember, ask_group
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
    assert len(made) == 2 and made[1].subscribed == ["ev"]
    deadline = time_module.monotonic() + 5
    while not made[0].closed:  # in a thread of its own
        assert time_module.monotonic() < deadline
        time_module.sleep(0.01)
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
        self.owned: int | None = None  # None: as many as positions

    def owned_partitions(self) -> int:
        return len(self.at) if self.owned is None else self.owned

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
    group = _Group(6, 6)
    monitor, reading, time = _monitor(group)
    for _ in range(100):  # never unhealthy, not even for one look
        _rounds(monitor, time, 10)
        assert monitor.why() is None
    assert reading.again == 0 and group.asked >= 1  # asked, and told that all have owners
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


# ------------------------------------------------------------------------------ partial assignment
# R32: a worker that reads two events topics owns partitions of one; the other has partitions
# without an owner (the group was shared out before the brokers knew that topic).
class _Owning(_Reading):
    """A worker that owns partitions of topic A; ``rejoined`` notes each ``resubscribe``."""

    def __init__(self) -> None:
        super().__init__()
        self.at = {("a", 0): (0, 0), ("a", 1): (0, 0)}
        self.rejoined: list[bool] = []

    def resubscribe(self, owned_too: bool = False) -> None:  # type: ignore[override]
        self.again += 1
        self.rejoined.append(owned_too)


def _partial(group: _Group) -> tuple[Monitor, _Owning, _Time, IdleMember]:
    time, reading = _Time(), _Owning()
    idle = IdleMember(
        "events", ("a", "b"), "workers", group, empty_s=60.0, monotonic=time, partial=True
    )
    ends = {("a", 0): 0, ("a", 1): 0}  # what it owns is read
    monitor = Monitor(
        None, lambda parts: View(time.now, True, ends), lambda: None, monotonic=time, idle=idle
    )
    monitor.worker = reading
    return monitor, reading, time, idle


def test_partial_assignment_across_topics() -> None:
    """Topic A (2 partitions) is owned, topic B (4) has none with an owner; the grace passes."""
    group = _Group(6, 2)
    monitor, reading, time, idle = _partial(group)
    _rounds(monitor, time, 60)  # the group is asked, and the grace begins
    assert monitor.why() is None and reading.again == 0
    _rounds(monitor, time, 30)  # at 60 s it joins again; the next 60 s are the new consumer's
    why = monitor.why() or ""
    unhealthy_reason = why.removeprefix("events: ").split(":")[0]
    resubscribed = reading.again
    assert unhealthy_reason == "partial_assignment" and resubscribed == 1
    assert idle.reason == "partial_assignment" and reading.rejoined == [True]
    assert "'workers'" in why and "'a', 'b'" in why and "4 of 6" in why
    group.answer = (6, 6)  # the new consumer took part in a rebalance that shared them all
    _rounds(monitor, time, 10)
    assert monitor.why() is None and idle.reason is None


def test_a_partial_assignment_that_ends_within_the_grace_is_healthy() -> None:
    """Partitions that were just added, and that the group gives out at its next refresh."""
    group = _Group(6, 2)
    monitor, reading, time, _ = _partial(group)
    _rounds(monitor, time, 50)
    group.answer = (6, 6)
    _rounds(monitor, time, 120)
    assert monitor.why() is None and reading.again == 0


def test_a_group_that_owns_everything_is_asked_seldom() -> None:
    group = _Group(6, 6)
    monitor, reading, time, _ = _partial(group)
    _rounds(monitor, time, 1000)
    assert monitor.why() is None and reading.again == 0
    assert 1 <= group.asked <= 1000 / 60 + 1


def test_without_the_option_a_member_with_partitions_never_asks() -> None:
    """The consumers of the API (alerts, webhooks) read one topic each, as before."""
    time, group = _Time(), _Group(6, 2)
    idle = _idle(group, time)
    for _ in range(100):
        assert not idle.check(2)
        time.now += 5
    assert group.asked == 0 and idle.why is None


def test_the_source_gives_up_its_partitions_when_it_joins_again_for_a_partial_assignment() -> None:
    cluster = FakeCluster()
    source, made = _source(cluster)
    revoked: list[set[tuple[str, int]]] = []
    source.on_rebalance(revoked.append, lambda tps: None)
    made[0].rebalance("assign", [("ev", 0)])
    source.poll()
    source.resubscribe()  # an empty assignment: not while it owns partitions
    source.poll()
    assert len(made) == 1
    source.resubscribe(owned_too=True)
    source.poll()
    assert len(made) == 2 and made[1].subscribed == ["ev"]
    assert revoked == [{("ev", 0)}]  # as in a rebalance: the worker saves and commits them
    assert source.assign() == set() and source.group_metadata() is None


def test_a_failed_give_up_still_leaves_the_old_consumer() -> None:
    """As a reconnect does: else the new consumer stays in the group without being polled, and the
    old one reads on."""
    cluster = FakeCluster()
    source, made = _source(cluster)

    def revoked(tps: set[tuple[str, int]]) -> None:
        raise RuntimeError("the save failed")

    source.on_rebalance(revoked, lambda tps: None)
    made[0].rebalance("assign", [("ev", 0)])
    source.poll()
    source.resubscribe(owned_too=True)
    with pytest.raises(RuntimeError, match="the save failed"):
        source.poll()
    deadline = time_module.monotonic() + 5
    while not made[0].closed:  # in a thread of its own
        assert time_module.monotonic() < deadline
        time_module.sleep(0.01)
    assert len(made) == 2 and source.assign() == set()
    made[1].rebalance("assign", [("ev", 0)])
    source.poll()
    assert source.assign() == {("ev", 0)}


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


def test_one_client_asks_the_group_until_it_fails() -> None:
    """A question once a minute on every worker: not a new client with its connections each time."""
    from confluent_kafka import ConsumerGroupState

    made: list[_Admin] = []

    def admin() -> _Admin:
        made.append(_Admin(ConsumerGroupState.STABLE, [_member(("ev", 0))]))
        return made[-1]

    ask = ask_group("b:9092", {}, "workers", ["ev"], 1.0, admin=admin)
    assert ask() == (3, 1) and ask() == (3, 1) and len(made) == 1

    def broken(topic: str | None = None, timeout: float = -1) -> Any:
        raise RuntimeError("the client is broken")

    made[0].list_topics = broken  # type: ignore[method-assign]
    with pytest.raises(RuntimeError):
        ask()
    assert ask() == (3, 1) and len(made) == 2  # a new one after a failure


# ------------------------------------------------------------------------------ review fixes
def test_a_question_that_hangs_is_no_answer_and_is_not_asked_twice() -> None:
    """I1: the thread that checks never waits longer than the deadline for the group."""
    import threading
    import time as clock

    release = threading.Event()
    calls: list[float] = []

    def hangs() -> tuple[int, int] | None:
        calls.append(clock.monotonic())
        release.wait(30)
        return (6, 0)

    assert IdleMember("events", ("ev",), "workers", hangs).deadline_s == DEADLINE_S
    idle = IdleMember("events", ("ev",), "workers", hangs, empty_s=0.0, deadline_s=0.2)
    try:
        started = clock.monotonic()
        assert not idle.check(0) and idle.why is None
        assert clock.monotonic() - started < 1.0
        idle._next_ask = float("-inf")  # ask now, while the first question still hangs
        assert not idle.check(0)
        assert len(calls) == 1  # no second thread on a client that hangs
    finally:
        release.set()


def test_after_a_wrong_rejoin_the_group_is_asked_again_soon() -> None:
    """M4: a member that rejoined for nothing is healthy again after ASK_AGAIN_S."""
    time, group = _Time(), _Group(6, 0)
    idle = _idle(group, time)
    assert not idle.check(0)
    time.now += 60
    assert idle.check(0)
    group.answer = (6, 6)  # the answer before was wrong, or others took them
    time.now += 10
    assert not idle.check(0) and idle.why is None


def test_after_a_rejoin_the_new_member_is_not_rebuilt_before_its_time() -> None:
    time, group = _Time(), _Group(6, 0)
    idle = _idle(group, time)
    assert not idle.check(0)
    time.now += 60
    assert idle.check(0)
    for _ in range(11):  # asked every 10 s meanwhile, still unowned: wait for the new member
        time.now += 5
        assert not idle.check(0) and idle.why is not None
    time.now += 5
    assert idle.check(0)


def test_the_worker_counts_the_partitions_that_it_owns() -> None:
    """M1: partitions that wait for the rules have no runtime, but they are owned."""
    monitor, reading, time = _monitor(_Group(6, 0))
    reading.owned = 2
    _rounds(monitor, time, 120)
    assert monitor.why() is None and reading.again == 0


def test_the_source_keeps_its_consumer_if_no_new_one_can_be_made(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """M3: build the new consumer first."""
    cluster = FakeCluster()
    source, made = _source(cluster)
    real = source._factory

    def refused(conf: dict[str, Any]) -> Any:
        raise RuntimeError("broker-7 hunter2")

    source._factory = refused
    source.resubscribe()
    source.poll()
    assert not made[0].closed and source._consumer is made[0]
    assert "no new consumer of group 'workers'" in caplog.text and "hunter2" not in caplog.text
    source._factory = real
    source.resubscribe()
    source.poll()
    assert len(made) == 2 and source._consumer is made[1]


def test_the_old_consumer_is_closed_off_the_thread_that_polls() -> None:
    """M3: a close that hangs does not hold up the worker."""
    import threading
    import time as clock

    cluster = FakeCluster()
    source, made = _source(cluster)
    release = threading.Event()
    made[0].close = lambda: release.wait(30)  # type: ignore[method-assign]
    try:
        started = clock.monotonic()
        source.resubscribe()
        source.poll()
        assert clock.monotonic() - started < 1.0 and len(made) == 2
    finally:
        release.set()


def test_the_old_consumer_touches_nothing_while_it_closes() -> None:
    """librdkafka serves the rebalance events that are still queued inside close(), on the thread
    that closes: they must not reach the worker, the state or the new consumer."""
    import threading

    cluster = FakeCluster()
    source, made = _source(cluster)
    seen: list[tuple[str, set[tuple[str, int]]]] = []
    source.on_rebalance(
        lambda tps: seen.append(("revoked", tps)), lambda tps: seen.append(("assigned", tps))
    )
    source.poll()
    old = made[0]
    old.rebalance("assign", [("ev", 0)])  # answered by the group, not served yet
    old.rebalance("revoke", [("ev", 0)])  # close leaves the group
    closed = threading.Event()

    def close() -> None:
        while old.events:
            old._deliver_event()
        old.closed = True
        closed.set()

    old.close = close  # type: ignore[method-assign]
    source.resubscribe()
    source.poll()
    assert closed.wait(5)
    assert seen == [] and made[1].assign_calls == []
    assert source.assign() == set() and source.group_metadata() is None


def test_an_answer_that_comes_late_is_taken_at_the_next_check() -> None:
    """A slow cluster: the question takes longer than the wait, but its answer still counts."""
    import threading

    release = threading.Event()
    calls: list[int] = []

    def slow() -> tuple[int, int] | None:
        calls.append(1)
        if len(calls) > 1:
            return None  # a new question would not know
        release.wait(30)
        return (6, 0)

    idle = IdleMember("events", ("ev",), "workers", slow, empty_s=0.0, deadline_s=0.05)
    assert not idle.check(0)  # not there yet
    release.set()
    idle._next_ask = float("-inf")
    deadline = clock_now() + 5
    while not idle.check(0):
        assert clock_now() < deadline
        idle._next_ask = float("-inf")
    assert idle.why is not None and len(calls) == 1


def test_a_question_that_hangs_is_told_once(caplog: pytest.LogCaptureFixture) -> None:
    import threading

    release = threading.Event()
    idle = IdleMember(
        "events",
        ("ev",),
        "workers",
        lambda: (release.wait(30), None)[1],
        empty_s=0.0,
        deadline_s=0.05,
        hang_s=0.2,
    )
    try:
        end = clock_now() + 0.6
        while clock_now() < end:
            idle._next_ask = float("-inf")
            assert not idle.check(0)
            time_module.sleep(0.02)
        warned = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
        assert len(warned) == 1 and "'workers'" in warned[0] and "'ev'" in warned[0]
    finally:
        release.set()


def clock_now() -> float:
    return time_module.monotonic()

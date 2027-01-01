"""Workers on routed topics (R28): ``--routed-events`` reads the routed topics of the routes of the
config topic as shared topics, a routed rule runs there and nowhere else, and on the time of the
sources, in their order (:mod:`patternstudio.runtime.routed_order`). The router and its copies are
in ``test_router.py``; here the copies and the progress records are written into the routed topic by
hand, as the router writes them (the stream, the event id and the source of each copy)."""

from __future__ import annotations

import json
from typing import Any

import pytest

from patternstudio.api.config_records import Meta, Route, encode_key, encode_value, routed_topic
from patternstudio.ir.models import Rule
from patternstudio.runtime import (
    ManualClock,
    MemoryBroker,
    MemoryMarkerWriter,
    MemoryRuleFeed,
    MemorySink,
    MemorySnapshotStore,
    RuleUpdate,
    Worker,
    WorkerConfig,
)
from patternstudio.runtime.__main__ import build_parser
from patternstudio.runtime.contracts import Headers
from patternstudio.runtime.event_dedup import EVENT_ID_HEADER
from patternstudio.runtime.routed_order import (
    PROGRESS_HEADER,
    SOURCE_HEADER,
    encode_progress,
    encode_source,
)
from patternstudio.runtime.router import RouteTable
from patternstudio.runtime.streams import STREAM_HEADER, SharedTopic
from patternstudio.runtime.topics import RoutedTopics
from patternstudio.runtime.watermark import EventTimeWatermark, WatermarkPolicy

T0 = 1_700_000_000_000
CONFIG = "patternstudio.config"
EVENTS = "patternstudio.events"
BY_USER = routed_topic(["user"])  # patternstudio.routed.user
BY_CARD = routed_topic(["card"])
META = Meta(2, ("sensor",), EVENTS, "r", "default", True, None, None, "k1")


def _rule(rule_id: str, pattern: dict[str, Any], **extra: Any) -> Rule:
    return Rule.model_validate({"id": rule_id, "name": rule_id, "pattern": pattern, **extra})


def _on(stream: str) -> dict[str, Any]:
    return {"event": {"kind": "event", "stream": stream}}


def _join(rule_id: str, key: str = "user") -> Rule:
    """Orders (the default stream, in the events topic) then payments (topic ``payments``) of one
    ``key``: a route, since the events are keyed by ``sensor``."""
    pattern = {"kind": "sequence", "within_ms": 60_000, "steps": [_on("default"), _on("payments")]}
    return _rule(rule_id, pattern, partition_by=[key])


def _absence(rule_id: str) -> Rule:
    """An order that no payment of the same user follows within 10 s."""
    steps = [_on("default"), {**_on("payments"), "mode": "not"}]
    pattern = {"kind": "sequence", "within_ms": 10_000, "steps": steps}
    return _rule(rule_id, pattern, partition_by=["user"])


def _count(rule_id: str) -> Rule:
    """Every event of the default stream, keyed by the key of the events: no route."""
    return _rule(rule_id, _on("default")["event"], partition_by=["sensor"])


class _World:
    """The events topic (shared), ``payments``, and the routed topics of users and cards, with a
    config topic of ``["meta"]`` (events keyed by ``sensor``) and routes written by hand."""

    def __init__(
        self,
        *rules: Rule,
        markers: bool = True,
        routed: bool = True,
        meta: bool = True,
        topics: dict[str, str] | None = None,
        progress: bool = True,
        max_wait_ms: int = 300_000,
        watermark: WatermarkPolicy | None = None,
    ) -> None:
        self.topics = topics or {}
        self.progressing = progress  # as the routers do: progress records at each ``at``
        self.max_wait_ms = max_wait_ms
        self.watermark = watermark
        self.broker = MemoryBroker({EVENTS: 2, "payments": 1, BY_USER: 2, BY_CARD: 1})
        self.table = RouteTable(CONFIG)
        self.offset = 0
        if meta:
            self.config_record(("meta",), META)
        self.versions = 0
        for rule in rules:
            self.publish(rule)
        self.sink, self.store = MemorySink(), MemorySnapshotStore()
        self.clock = ManualClock(T0)
        self.markers = markers
        self.routed = routed
        self.lives = 0
        self.start()

    def start(self) -> None:
        self.lives += 1
        routed = RoutedTopics(self.table) if self.routed else None
        topics = [EVENTS, *self.topics]
        if routed is not None:
            routed.refresh()
            topics += sorted(routed.topics & set(self.broker.topics()))
        self.source = self.broker.join("g", f"w{self.lives}", topics)
        self.worker = Worker(
            self.source,
            MemoryRuleFeed(self.broker),
            self.sink,
            self.store,
            self.clock,
            WorkerConfig(
                topics=self.topics,
                shared_topics={EVENTS: SharedTopic()},
                routed_max_wait_ms=self.max_wait_ms,
                **({} if self.watermark is None else {"watermark": self.watermark}),
            ),
            marker_writer=(
                MemoryMarkerWriter(self.broker, self.clock.now_ms) if self.markers else None
            ),
            routed=routed,
        )
        self.worker._monotonic = lambda: self.clock.now_ms() / 1000

    def config_record(self, key: tuple[str, ...], value: object | None) -> None:
        self.table.apply(self.offset, encode_key(key), encode_value(value))
        self.offset += 1

    def route(self, topic: str, *rules: str, key: str = "user") -> None:
        """A route as the API writes it; none (a tombstone) without rules."""
        route = Route((EVENTS, "payments"), (key,), topic, rules) if rules else None
        self.config_record(("route", topic), route)

    def publish(self, rule: Rule | None, rule_id: str = "") -> None:
        self.versions += 1
        rule_id = rule.id if rule is not None else rule_id
        self.broker.publish_rule(RuleUpdate(rule_id, rule, self.versions))

    def send(self, stream: str, at: int, topic: str = EVENTS, **event: Any) -> None:
        """An event of ``stream`` appended ``at`` ms after T0, in ``topic``."""
        headers: Headers = ((STREAM_HEADER, stream.encode()),)
        key = json.dumps([event.get("user")]).encode()
        value = json.dumps(event).encode()
        self.broker.produce(topic, key, value, T0 + at, append_time=True, headers=headers)

    def copy(
        self, stream: str, at: int, n: int, topic: str = BY_USER, src: int = 0, **event: Any
    ) -> None:
        """A copy of event ``n`` (the offset in partition ``src`` of its source) appended ``at``
        ms after T0 in the source, as the router writes it into ``topic``, later."""
        source = "payments" if stream == "payments" else EVENTS
        headers: Headers = (
            (STREAM_HEADER, stream.encode()),
            (EVENT_ID_HEADER, f"route:{source}:{src}:{n}".encode()),
            (SOURCE_HEADER, encode_source(source, src, n, T0 + at)),
        )
        key = json.dumps([event["user"]]).encode()
        value = json.dumps(event).encode()
        self.broker.produce(topic, key, value, T0 + at + 5, append_time=True, headers=headers)

    def progress(self, ms: int, topic: str = BY_USER, **only: int) -> None:
        """Progress records of the routers in every partition of ``topic``: every source
        partition is past ``ms`` after T0, or, with ``only``, those named ``<topic>_<p>``."""
        bounds = {(EVENTS, 0): (T0 + ms, 10**6), (EVENTS, 1): (T0 + ms, 10**6)}
        bounds[("payments", 0)] = (T0 + ms, 10**6)
        if only:
            names = {
                "events_0": (EVENTS, 0),
                "events_1": (EVENTS, 1),
                "payments_0": ("payments", 0),
            }
            bounds = {names[n]: bounds[names[n]] for n in only}
        value = encode_progress(bounds, {EVENTS: 2, "payments": 1})
        for p in range(self.broker.partitions(topic)):
            self.broker.produce(
                topic, None, b"", T0 + ms, partition=p, append_time=True,
                headers=((PROGRESS_HEADER, value),),
            )  # fmt: skip

    def both(self, stream: str, at: int, n: int, **event: Any) -> None:
        """An event in its source and its copy in the routed topic of users."""
        self.send(stream, at, **event)
        self.copy(stream, at, n, **event)

    def at(self, ms: int) -> None:
        self.clock.set(T0 + ms)
        if self.progressing:
            for topic in (BY_USER, BY_CARD):
                self.progress(ms, topic)

    def run(self) -> None:
        for _ in range(50):
            if not self.worker.step():
                break

    def fired(self, rule_id: str) -> list[Any]:
        return [m.partition_key for m in self.sink.matches if m.rule_id == rule_id]

    def owned(self) -> set[str]:
        return {topic for topic, _ in self.source.assign()}


def test_routed_topics_are_joined_and_left_as_routes_change() -> None:
    world = _World(_join("r1"))
    world.run()
    assert world.owned() == {EVENTS}  # no route yet
    world.route(BY_USER, "r1")
    world.run()
    assert world.owned() == {EVENTS, BY_USER}
    world.route(BY_CARD, "r2", key="card")
    world.run()
    assert world.owned() == {EVENTS, BY_USER, BY_CARD}
    world.route(BY_USER)  # its last rule went
    world.run()
    assert world.owned() == {EVENTS, BY_CARD}
    assert world.worker.partition_runtimes.keys() == {(EVENTS, 0), (EVENTS, 1), (BY_CARD, 0)}


def test_a_routed_rule_reads_only_its_routed_topic() -> None:
    """Each event is in its source and, copied, in the routed topic: the routed rule sees the copies
    only, the other rule the sources only. Else each would count twice."""
    world = _World(_join("joined"), _count("each"))
    world.route(BY_USER, "joined")
    world.run()
    world.both("default", 100, 0, user="u1", sensor="s1")
    world.both("payments", 200, 1, user="u1", sensor="s2")
    world.both("default", 300, 2, user="u2", sensor="s1")
    world.at(400)
    world.run()
    assert world.fired("joined") == [("u1",)]
    assert sorted(world.fired("each")) == [("s1",), ("s1",)]
    for (topic, _), rt in world.worker.partition_runtimes.items():
        assert ("joined" in rt.rules_version) == (topic == BY_USER)
        assert ("each" in rt.rules_version) == (topic == EVENTS)


def test_a_rule_runs_where_its_version_says_before_its_route_is_read() -> None:
    """The rules topic may be ahead of the config topic: a routed rule never runs on the events
    topic meanwhile, whose events are keyed otherwise."""
    world = _World(_join("joined"))
    world.run()
    world.send("default", 100, user="u1", sensor="s1")
    world.send("payments", 200, user="u1", sensor="s2")
    world.at(300)
    world.run()
    assert world.fired("joined") == []
    assert all("joined" not in rt.rules_version for rt in world.worker.partition_runtimes.values())


def test_without_the_option_every_rule_runs_on_the_events_topic() -> None:
    """A worker of 2.1, or one without ``--routed-events``, knows no route."""
    world = _World(_count("each"), routed=False)
    world.route(BY_USER, "joined")
    world.run()
    world.send("default", 100, user="u1", sensor="s1")
    world.run()
    assert world.owned() == {EVENTS} and world.fired("each") == [("s1",)]


def test_absence_on_a_quiet_routed_partition_fires() -> None:
    """Nothing but the progress of the sources comes: it moves the time of the routed partition,
    and the absence alerts. The worker writes no time marker there: its time is that of the
    sources."""
    world = _World(_absence("late"))
    world.route(BY_USER, "late")
    world.run()
    world.copy("default", 0, 0, user="u1")
    world.at(0)
    world.run()
    for second in range(1, 13):
        world.at(second * 1000)
        world.run()
    assert world.fired("late") == [("u1",)]
    assert world.worker.metrics["time_markers_written"] == 0


def test_without_progress_a_routed_partition_waits() -> None:
    """The same without progress records: a source partition may still send an older payment, so
    the order is held back and no time passes. Proof that the progress made the absence fire."""
    world = _World(_absence("late"), progress=False)
    world.route(BY_USER, "late")
    world.run()
    world.copy("default", 0, 0, user="u1")
    for second in range(13):
        world.at(second * 1000)
        world.run()
    assert world.fired("late") == []
    assert world.worker.routed_held() == 1


def test_copies_run_in_the_order_of_their_sources() -> None:
    """A router that catches up copies one source after the other: the payment is copied before
    the order that came first. The join sees them in the order of the sources."""
    world = _World(_join("joined"), progress=False)
    world.route(BY_USER, "joined")
    world.run()
    world.copy("payments", 200, 0, user="u1")
    world.copy("default", 100, 0, user="u1")
    world.run()
    assert world.fired("joined") == []  # not before every source is past them
    world.progress(300)
    world.run()
    assert world.fired("joined") == [("u1",)]


def test_an_absence_does_not_fire_while_a_router_stands_still() -> None:
    """The order, then a long pause of the routers, then the payment that came 5 s after the order:
    copy time would say 60 s; the time of the sources says 5 s, and nothing fires."""
    world = _World(_absence("late"), progress=False)
    world.route(BY_USER, "late")
    world.run()
    world.copy("default", 0, 0, user="u1")
    world.progress(1000)
    world.run()
    for second in range(2, 61):  # the routers stand still: nothing new in the routed topic
        world.clock.set(T0 + second * 1000)
        world.run()
    world.copy("payments", 5000, 0, user="u1")
    world.progress(70_000)
    world.run()
    assert world.fired("late") == []


def test_one_source_partition_without_progress_holds_the_others_back() -> None:
    world = _World(_join("joined"), progress=False)
    world.route(BY_USER, "joined")
    world.run()
    world.copy("default", 100, 0, user="u1")
    world.copy("payments", 200, 0, user="u1")
    world.progress(300, events_0=1, payments_0=1)  # partition 1 of the events: nothing yet
    world.run()
    assert world.fired("joined") == []
    world.progress(300, events_1=1)
    world.run()
    assert world.fired("joined") == [("u1",)]


def test_held_copies_are_read_again_after_a_restart_and_run_once() -> None:
    """The saved offset of a routed partition is that of its oldest held copy; a copy that ran
    before the save is passed over when it is read again (``u2`` and ``u4`` share a partition)."""
    world = _World(_join("joined"), _absence("late"), progress=False)
    world.route(BY_USER, "joined", "late")
    world.run()
    world.copy("default", 150, 1, user="u4")  # copied first, though later in its source
    world.copy("default", 100, 0, user="u2")
    world.progress(120)  # u2's order runs, u4's is held: the save is from u4's copy on
    world.run()
    world.copy("payments", 200, 0, user="u4")
    world.run()
    for tp in list(world.worker.partition_runtimes):
        world.worker._checkpoint(tp)
    world.broker.leave("g", f"w{world.lives}", graceful=False)  # killed after its last save
    world.start()  # a new worker of the group: from the snapshots
    world.run()
    world.progress(30_000)
    world.run()
    assert sorted(world.fired("joined")) == [("u4",)]
    assert sorted(world.fired("late")) == [("u2",)]  # once, though u2 was read again
    orders = [rt.routed for rt in world.worker.partition_runtimes.values() if rt.routed]
    assert sum(order.passed for order in orders) == 1


def test_a_copy_that_waited_too_long_runs_out_of_order() -> None:
    """No router says anything about the other sources: after the longest wait the copy runs,
    counted; an older copy that comes after it is late, and runs at once."""
    world = _World(_join("joined"), progress=False, max_wait_ms=10_000)
    world.route(BY_USER, "joined")
    world.run()
    world.copy("payments", 200, 0, user="u1")
    world.run()
    world.clock.set(T0 + 11_000)
    world.run()
    assert world.worker.metrics["routed_forced"] == 1
    world.copy("default", 100, 0, user="u1")
    world.run()
    assert world.worker.metrics["routed_late"] == 1
    assert world.worker.routed_held() == 0


def test_a_late_copy_runs_at_the_time_reached_and_no_broker_clock_is_blamed() -> None:
    """A copy 30 s older than the time of its partition is late, not a step back of the clock of a
    broker (``append_time_steps_back`` counts those)."""
    world = _World(_join("joined"), progress=False, max_wait_ms=10_000)
    world.route(BY_USER, "joined")
    world.run()
    world.copy("payments", 40_000, 0, user="u1")
    world.run()
    world.clock.set(T0 + 51_000)
    world.run()
    world.copy("default", 10_000, 0, user="u1")  # same routed partition
    world.run()
    metrics = world.worker.metrics
    assert (metrics["routed_forced"], metrics["routed_late"]) == (1, 1)
    assert metrics["append_time_steps_back"] == 0


def test_a_route_removed_while_running_drops_the_partition_state() -> None:
    """The partitions of a topic that is left are saved on revoke and dropped; when the route comes
    back they are restored, without the rules that run elsewhere by then."""
    world = _World(_join("joined"))
    world.route(BY_USER, "joined")
    world.run()
    world.copy("default", 100, 0, user="u1")
    world.at(200)
    world.run()
    world.route(BY_USER)
    world.publish(None, "joined")  # the rule was disabled: its route went with it
    world.run()
    assert all(topic != BY_USER for topic, _ in world.worker.partition_runtimes)
    assert world.store.load(BY_USER, 0) or world.store.load(BY_USER, 1)
    changed = _join("joined").model_copy(update={"description": "changed"})
    world.publish(changed)  # enabled again, changed
    world.route(BY_USER, "joined")
    world.run()
    assert {topic for topic, _ in world.worker.partition_runtimes} == {EVENTS, BY_USER}
    world.copy("payments", 300, 1, user="u1")
    world.at(400)
    world.run()
    assert world.fired("joined") == []  # the open order went with the old version


def test_a_disabled_routed_rule_runs_nowhere() -> None:
    world = _World(_join("joined"))
    world.route(BY_USER, "joined")
    world.run()
    world.publish(None, "joined")
    world.run()
    world.both("default", 100, 0, user="u1", sensor="s1")
    world.both("payments", 200, 1, user="u1", sensor="s1")
    world.at(300)
    world.run()
    assert world.fired("joined") == []
    assert world.owned() == {EVENTS, BY_USER}  # until the route is removed too


def test_a_routed_topic_that_is_missing_is_read_once_it_exists() -> None:
    """Kafka tolerates a subscription to a topic that is not there yet; the worker goes on with the
    others, and reads it after it is made and the group rebalances."""
    world = _World(_join("joined"), _count("each"))
    missing = routed_topic(["account"])
    world.route(missing, "other", key="account")
    world.run()
    assert world.owned() == {EVENTS}
    world.send("default", 100, user="u1", sensor="s1")
    world.run()
    assert world.fired("each") == [("s1",)]
    world.broker.create_topic(missing, 1)
    world.route(BY_USER, "joined")  # any change of the routes subscribes again
    world.run()
    assert world.owned() == {EVENTS, BY_USER, missing}


def test_a_new_meta_places_the_rules_again() -> None:
    """With ``user`` as the key of the events, the join needs no route; it runs on the events topic."""
    world = _World(_join("joined"))
    world.route(BY_USER, "joined")
    world.run()
    world.config_record(
        ("meta",), Meta(2, ("user",), EVENTS, "r", "default", True, None, None, "k1")
    )
    world.route(BY_USER)
    world.run()
    world.send("default", 100, user="u1", sensor="s1")
    world.send("payments", 200, topic=EVENTS, user="u1", sensor="s2")
    world.at(300)
    world.run()
    assert world.fired("joined") == [("u1",)]
    assert world.owned() == {EVENTS}


def test_a_rule_refused_for_its_topics_is_taken_when_meta_routes_it() -> None:
    """Orders and payments in two topics: refused on the events topic, where payments never come,
    until ``["meta"]`` is read that routes it."""
    # payments come from a topic of their own: no partition has both streams
    table_first = _World(_count("each"), meta=False, topics={"payments": "payments"})
    table_first.run()
    rule = _rule(
        "split",
        {
            "kind": "all_of",
            "within_ms": 60_000,
            "items": [_on("default")["event"], _on("payments")["event"]],
        },
        partition_by=["sensor"],
    )
    table_first.publish(rule)
    table_first.run()
    assert "split" in table_first.worker.rejected_rules()
    unshared = Meta(2, ("sensor",), EVENTS, "r", "default", False, None, None, "k1")
    table_first.config_record(("meta",), unshared)
    table_first.run()
    assert "split" in table_first.worker.rules
    assert "split" not in table_first.worker.rejected_rules()


def test_a_held_rule_keeps_its_version_against_an_older_update_read_again() -> None:
    """A rule held for another ``["meta"]`` has no entry among the versions that run; an older
    update of it read again (a replay of the rules topic) must not take its place."""
    world = _World(_count("each"), meta=False, topics={"payments": "payments"})
    world.run()

    def split(within_ms: int) -> Rule:
        items = [_on("default")["event"], _on("payments")["event"]]
        pattern = {"kind": "all_of", "within_ms": within_ms, "items": items}
        return _rule("split", pattern, partition_by=["sensor"])

    world.versions = 10
    world.publish(split(60_000))  # version 11, held
    world.run()
    world.broker.publish_rule(RuleUpdate("split", split(5_000), 3))  # older, read again
    world.run()
    world.config_record(
        ("meta",), Meta(2, ("sensor",), EVENTS, "r", "default", False, None, None, "k1")
    )
    world.run()
    assert world.worker.rules["split"] == split(60_000)


def test_the_option_names_the_config_topic() -> None:
    args = build_parser().parse_args(
        ["worker", "--bootstrap", "b:9092", "--shared-events", EVENTS, "--state-dir", "s"]
        + ["--routed-events", CONFIG]
    )
    assert args.routed_events == CONFIG
    plain = build_parser().parse_args(
        ["worker", "--bootstrap", "b:9092", "--events", "e=s", "--state-dir", "s"]
    )
    assert plain.routed_events is None


@pytest.mark.parametrize("fields", [("user",), ("usuario ñ",)])
def test_the_topics_of_the_routes_count_once_meta_is_read(fields: tuple[str, ...]) -> None:
    topic = routed_topic(fields)
    table = RouteTable(CONFIG)
    routed = RoutedTopics(table)
    assert routed.refresh() == (False, False) and routed.topics == frozenset()
    route = Route((EVENTS,), fields, topic, ("r",))
    table.apply(0, encode_key(("route", topic)), encode_value(route))
    assert routed.refresh() == (False, False)  # no ["meta"]: no route counts
    table.apply(1, encode_key(("meta",)), encode_value(META))
    assert routed.refresh() == (True, True) and routed.topics == {topic}
    assert routed.home(_join("j")) == BY_USER and routed.home(_count("c")) is None


def _event_time_world() -> _World:
    """A worker in event time: each event has its time in ``timestamp``; a partition without an
    event for 5 s is idle."""
    steps = [_on("default"), {**_on("payments"), "mode": "not"}]
    pattern = {"kind": "sequence", "within_ms": 10_000, "steps": steps}
    rule = _rule("unpaid", pattern, partition_by=["user"], time_semantics="event")
    policy = EventTimeWatermark(max_out_of_orderness_ms=100, idle_timeout_ms=5000)
    world = _World(rule, markers=False, watermark=policy)
    world.route(BY_USER, "unpaid")
    world.run()
    world.copy("default", 100, 0, user="u1", sensor="s1", timestamp=T0 + 100)
    world.at(200)
    world.run()
    return world


def test_in_event_time_a_quiet_routed_partition_goes_idle_on_the_time_of_the_sources() -> None:
    """R8 with routes: the idle timeout of a routed partition counts on the sources' progress, so the
    absence fires once the sources are past its deadline and the timeout, with no other event."""
    world = _event_time_world()
    world.at(10_000)  # the deadline (10.1 s) is not past
    world.run()
    assert world.fired("unpaid") == []
    world.at(16_000)  # sources past 10.1 s + 5 s idle + 0.1 s out of order
    world.run()
    assert world.fired("unpaid") == [("u1",)]


def test_in_event_time_a_router_that_stands_still_holds_the_idle_timeout_back() -> None:
    """The wall clock of the worker runs on, but no progress record says that the sources moved: a
    payment may still come, so the absence must wait."""
    world = _event_time_world()
    world.progressing = False
    world.at(60_000)
    world.run()
    assert world.fired("unpaid") == []
    world.progressing = True
    world.at(60_000)
    world.run()
    assert world.fired("unpaid") == [("u1",)]


def test_the_defaults_of_the_hold() -> None:
    """20000 copies held in one routed partition at most (docs/runtime.md, Memory), 5 minutes."""
    args = build_parser().parse_args(
        ["worker", "--bootstrap", "b:9092", "--shared-events", EVENTS, "--state-dir", "s"]
    )
    assert (args.routed_max_held, args.routed_max_wait_ms) == (20_000, 300_000)
    assert WorkerConfig(topics={}).routed_max_held == 20_000

"""Webhooks of several instances: one of them delivers each webhook, and goes on from the progress."""

from __future__ import annotations

import itertools
import json
import logging
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from typing import Any

import pytest

from patternstudio.api.alert_log import AlertLog
from patternstudio.api.config_records import (
    ConfigState,
    WebhookDefinition,
    encode_key,
    encode_value,
)
from patternstudio.api.cursor import Cursor
from patternstudio.api.webhook_delivery import GROUP, Retry, WebhookDelivery
from patternstudio.api.webhook_progress import Progress, partition_of
from patternstudio.runtime.kafka import SourceError
from patternstudio.runtime.webhook_signing import new_secret
from patternstudio.sdk import verify_webhook

from .fake_alerts import AlertTopic
from .fake_webhooks import DEPLOYMENT, TOPIC, WebhookTopic, key_of
from .serving import wait_until
from .test_alert_log import backend

QUIET_S = 0.3
"""For what must not happen: many rounds of the threads of these tests."""


class Receiver:
    """All receivers, by the last part of their address."""

    def __init__(self) -> None:
        self.got: list[tuple[str, str]] = []  # every request
        self.headers: list[Mapping[str, str]] = []
        self.raw: list[bytes] = []
        self.answers: dict[str, Callable[[str], int]] = {}
        self.lock = threading.Lock()

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes, timeout: float) -> int:
        name, match_id = url.rsplit("/", 1)[1], json.loads(body)["match_id"]
        with self.lock:
            self.got.append((name, match_id))
            self.headers.append(headers)
            self.raw.append(body)
        return self.answers.get(name, lambda _: 200)(match_id)

    def of(self, name: str) -> list[str]:
        with self.lock:
            return [match_id for to, match_id in self.got if to == name]


class World:
    """An alerts topic, a webhooks topic and the webhooks of the config topic."""

    def __init__(self) -> None:
        self.alerts = AlertTopic()
        self.topic = WebhookTopic()
        self.state = ConfigState()
        self.receiver = Receiver()
        self.running: list[WebhookDelivery] = []
        self.backends: list[Any] = []
        self._records = 0

    def log(self, **kw: Any) -> AlertLog:
        made = backend(self.alerts, **kw)
        made.start()
        self.backends.append(made)
        log = made.alerts()
        assert isinstance(log, AlertLog)
        return log

    def instance(self, log: AlertLog | None = None, **kw: Any) -> WebhookDelivery:
        options: dict[str, Any] = {
            "consumer_factory": self.topic.consumer,
            "producer_factory": self.topic.producer,
            "sender": self.receiver,
            "allow_private": True,
            "config_topic": DEPLOYMENT,
            "resolver": lambda *_a, **_kw: [(2, 1, 6, "", ("127.0.0.1", 80))],
            "poll_s": 0.01,
            "retry_s": 0.02,
            "progress_every_s": 0.02,
            "retry": Retry(0.01, 0.02, 30.0),
        }
        made = WebhookDelivery(
            "k:9092", TOPIC, self.log() if log is None else log, self.state, **(options | kw)
        )
        self.running.append(made)
        made.start()
        return made

    def _record(self, name: str, value: WebhookDefinition | None) -> None:
        self.state.apply(self._records, encode_key(("webhook", name)), encode_value(value))
        self._records += 1

    def hook(self, name: str, *rule_ids: str, start: Cursor | None = None, **secrets: Any) -> None:
        """A webhook made now, unless ``start`` says otherwise."""
        ends = tuple(len(log) for log in self.alerts.logs)
        found = Cursor("topic-A", ends) if start is None else start
        url = f"http://receiver.test/{name}"
        self._record(name, WebhookDefinition(name, url, {}, rule_ids, "", 1, found, **secrets))

    def delete(self, name: str) -> None:
        self._record(name, None)

    def progress(self, name: str) -> tuple[int, ...]:
        """What a new owner would go on from."""
        found: Progress | None = None
        for record in self.topic.records(name):
            found = record if found is None or record is None else found.merge(record)
        return () if found is None else found.cursor().offsets

    def ends(self) -> tuple[int, ...]:
        return tuple(len(log) for log in self.alerts.logs)

    def close(self) -> None:
        for delivery in self.running:
            delivery.stop(1)
        for b in self.backends:
            b.stop()

    def settled(self, *names: str) -> None:
        for name in names:
            wait_until(lambda name=name: self.progress(name) == self.ends())


@pytest.fixture
def world() -> Iterator[World]:
    made = World()
    yield made
    made.close()
    assert not made.topic.calls_in_callbacks


def hold(event: threading.Event, status: int = 200) -> Callable[[str], int]:
    def answer(_: str) -> int:
        event.wait(20)
        return status

    return answer


# ------------------------------------------------------------------------------ where it goes on
def test_a_new_webhook_gets_what_follows_its_creation_also_from_a_slow_owner(world: World) -> None:
    world.alerts.fill(5)
    world.hook("a")
    new = world.alerts.fill(4)  # nobody owns the webhook yet
    world.instance()
    wait_until(lambda: len(world.receiver.of("a")) >= 4)
    more = world.alerts.fill(2)
    world.settled("a")
    assert sorted(world.receiver.of("a")) == sorted(new + more)


def test_the_request(world: World) -> None:
    world.hook("a", "r1")
    world.instance()
    world.alerts.add(0, "other")
    name = world.alerts.add(0, "r1", details={"ñ": 1})
    world.settled("a")
    assert world.receiver.of("a") == [name]
    assert world.receiver.headers[0]["Idempotency-Key"] == name
    assert world.receiver.headers[0]["Content-Type"] == "application/json"


def test_a_match_id_that_no_header_can_hold(world: World) -> None:
    world.hook("a")
    world.instance()
    doc = {"match_id": "a b\r\nX: ñ", "rule_id": "r", "ts_ms": 1}
    world.alerts.logs[0].append(json.dumps(doc).encode())
    world.settled("a")
    assert world.receiver.headers[0]["Idempotency-Key"] == "a%20b%0D%0AX%3A%20%C3%B1"


def test_a_webhook_without_a_start_begins_now(world: World) -> None:
    world.alerts.fill(3)
    world._record("a", WebhookDefinition("a", "http://receiver.test/a", {}, (), "", 1))
    world.instance()
    world.settled("a")
    new = world.alerts.add()
    world.settled("a")
    assert world.receiver.of("a") == [new]


def test_another_owner_goes_on_from_the_progress(world: World) -> None:
    for name in "abcdef":
        world.hook(name)
    one = world.instance()
    first = world.alerts.fill(5)
    world.settled(*"abcdef")
    two = world.instance()
    wait_until(lambda: bool(one.stats()) and bool(two.stats()))
    wait_until(lambda: {*one.stats(), *two.stats()} == set("abcdef"))
    assert not one.stats().keys() & two.stats().keys()
    second = world.alerts.fill(5)
    world.settled(*"abcdef")
    one.stop(1)
    wait_until(lambda: set(two.stats()) == set("abcdef"))
    third = world.alerts.fill(5)
    world.settled(*"abcdef")
    for name in "abcdef":  # nobody was stopped in the middle of a request: no repeats
        assert sorted(world.receiver.of(name)) == sorted(first + second + third)


def test_all_instances_restarted(world: World) -> None:
    world.hook("a")
    first = world.alerts.fill(3)
    world.instance()
    world.settled("a")
    world.running[0].stop(1)
    missed = world.alerts.fill(3)
    world.instance()
    world.settled("a")
    assert sorted(world.receiver.of("a")) == sorted(first + missed)


def test_an_older_record_written_late_does_not_go_back(world: World) -> None:
    world.hook("a")
    world.instance()
    world.alerts.fill(9)
    world.settled("a")
    world.topic.write("a", Progress({0: 1, 1: 0, 2: 0}, "topic-A"))
    # compaction may leave only that record, so the owner writes the right one again
    wait_until(lambda: world.topic.records("a")[-1] == Progress({0: 3, 1: 3, 2: 3}, "topic-A"))
    world.running[0].stop(1)
    world.topic.write("a", Progress({0: 1, 1: 0, 2: 0}, "topic-A"))
    world.instance()
    new = world.alerts.add()
    world.settled("a")
    assert len(world.receiver.of("a")) == 10 and world.receiver.of("a")[-1] == new


def test_a_late_record_that_is_ahead_is_kept(world: World) -> None:
    """The owner before delivered these too, and compaction may leave only the last record."""
    never = threading.Event()
    world.hook("a")
    world.instance()
    world.alerts.fill(3)
    world.settled("a")
    world.topic.write("a", Progress({0: 2, 1: 1, 2: 1}, "topic-A"))
    world.receiver.answers["a"] = lambda match_id: 200 if match_id == "m4" else hold(never)("")
    world.alerts.add(1)
    world.alerts.add(1)
    wait_until(lambda: world.topic.records("a")[-1] == Progress({0: 2, 1: 2, 2: 1}, "topic-A"))
    never.set()


def test_progress_is_written_once_per_second_and_on_handover(world: World) -> None:
    world.hook("a")
    one = world.instance(progress_every_s=1.0)
    wait_until(lambda: len(world.topic.written_at) == 1)  # where it begins
    end = time.monotonic() + 2.5
    while time.monotonic() < end:
        world.alerts.add()
        time.sleep(0.01)
    wait_until(lambda: len(world.receiver.of("a")) == world.alerts.count)
    times = [at for at, _ in world.topic.written_at]
    assert 2 <= len(times) <= 4
    assert all(b - a > 0.5 for a, b in itertools.pairwise(times))  # the first can be recorded late
    world.alerts.add()
    wait_until(lambda: len(world.receiver.of("a")) == world.alerts.count)
    one.stop(1)
    assert world.progress("a") == world.ends()


def test_progress_that_was_not_stored_is_written_again(world: World) -> None:
    world.hook("a")
    world.instance()
    world.settled("a")
    world.topic.producers[-1].failing = 2
    world.alerts.fill(3)
    world.settled("a")


def test_an_unreadable_progress_record_is_none(world: World) -> None:
    world.hook("a")
    names = world.alerts.fill(3)
    world.topic.logs[partition_of("a", 4)].append((key_of("a"), b"{"))
    world.instance()
    wait_until(lambda: len(world.receiver.of("a")) == 3)
    assert sorted(world.receiver.of("a")) == sorted(names)


def test_a_new_partition_of_the_alerts_topic_is_read_from_its_start(world: World) -> None:
    world.hook("a")
    world.instance()
    world.alerts.fill(3)
    world.settled("a")
    world.alerts.add_partition()
    new = [world.alerts.add(3), world.alerts.add(3)]
    world.settled("a")
    assert world.receiver.of("a")[3:] == new
    assert world.running[0].stats()["a"].lost == 0


# ------------------------------------------------------------------------------ who may deliver
def test_no_delivery_without_a_recent_contact_with_the_group(world: World) -> None:
    world.hook("a")
    one = world.instance(session_s=0.3)
    world.alerts.fill(3)
    world.settled("a")
    old = world.topic.consumers[0]
    old.cut_off = True
    wait_until(lambda: not one.in_contact())
    world.alerts.fill(3)
    time.sleep(QUIET_S)
    assert len(world.receiver.of("a")) == 3
    # the others notice as well, and one of them takes over
    two = world.instance()
    world.topic.evict(old)
    wait_until(lambda: "a" in two.stats())
    world.settled("a")
    assert len(world.receiver.of("a")) == 6
    # an answer to a question from before does not count
    old.reconnect()
    wait_until(lambda: len(world.topic.members) == 2)
    world.alerts.fill(3)
    world.settled("a")
    assert len(world.receiver.of("a")) == len(set(world.receiver.of("a"))) == 9


def test_what_counts_as_a_contact(world: World) -> None:
    world.hook("a")
    one = world.instance(session_s=0.3)
    wait_until(one.in_contact)
    member = world.topic.consumers[0]
    # the group no longer has it, and it has not been told: its commits are refused
    with world.topic.lock:
        world.topic.members.remove(member)
    wait_until(lambda: not one.in_contact())
    time.sleep(QUIET_S)
    assert not one.in_contact()
    with world.topic.lock:
        world.topic.members.append(member)
    wait_until(one.in_contact)

    def cut_off() -> bool:
        with world.topic.lock:  # an answer that is on its way still arrives
            member.cut_off = not member.answers
        return member.cut_off

    # an answer that took too long says how it was when the question was sent
    wait_until(cut_off)
    wait_until(lambda: bool(member.unanswered))
    time.sleep(0.35)  # now the question itself is older than the session timeout
    assert not one.in_contact()
    member.commit = lambda **_: None  # type: ignore[method-assign]
    member.reconnect()
    wait_until(lambda: not member.answers)
    time.sleep(0.05)
    assert not one.in_contact()


def test_the_group_does_not_wait_for_a_receiver(world: World) -> None:
    world.hook("a")
    never = threading.Event()
    world.receiver.answers["a"] = hold(never)
    world.instance(session_s=0.3)
    world.alerts.add()
    wait_until(lambda: len(world.receiver.of("a")) == 1)
    began = time.monotonic()
    two = world.instance(session_s=0.3)
    wait_until(lambda: len(world.topic.members) == 2 and all(m.owned for m in world.topic.members))
    assert time.monotonic() - began < 5 and two.in_contact()
    never.set()


def test_the_consumer_of_the_group(world: World) -> None:
    world.instance(client_config={"sasl.username": "u", "message.max.bytes": 9_000_000})
    wait_until(lambda: bool(world.topic.consumers))
    conf = world.topic.consumers[0].conf
    assert conf["group.id"] == GROUP == "patternstudio-api-webhooks"
    assert conf["sasl.username"] == "u" and "message.max.bytes" not in conf
    assert conf["enable.auto.commit"] is False and conf["fetch.max.bytes"] == 2_000_000
    assert conf["session.timeout.ms"] == 10_000 and conf["max.poll.interval.ms"] == 30_000


# ------------------------------------------------------------------------------ failures
class Waits:
    """In place of the waits between the attempts: a clock that jumps."""

    def __init__(self) -> None:
        self.now = 0.0
        self.waited: list[float] = []

    def __call__(self, stopped: threading.Event, seconds: float) -> bool:
        self.waited.append(seconds)
        self.now += seconds
        return stopped.is_set()


def test_retries_grow_for_an_hour_then_the_next_alert_follows(world: World) -> None:
    world.hook("a")
    waits = Waits()
    world.receiver.answers["a"] = lambda match_id: 503 if match_id == "m1" else 200
    one = world.instance(retry=Retry(), clock=lambda: waits.now, wait=waits)
    world.alerts.add()
    world.alerts.add()
    world.settled("a")
    assert waits.waited[:10] == [1, 2, 4, 8, 16, 32, 64, 128, 256, 300]
    assert max(waits.waited) == 300 and sum(waits.waited) == 3600
    assert world.receiver.of("a") == ["m1"] * (len(waits.waited) + 1) + ["m2"]
    counts = one.stats()["a"].counters()
    assert (counts["sent"], counts["dropped_failed"], counts["queue_depth"]) == (1, 1, 0)


@pytest.mark.parametrize("status", [400, 404, 410, 301])
def test_a_refusal_is_dropped_at_once(world: World, status: int) -> None:
    world.hook("a")
    world.receiver.answers["a"] = lambda match_id: status if match_id == "m1" else 200
    one = world.instance()
    world.alerts.fill(2)
    world.settled("a")
    assert sorted(world.receiver.of("a")) == ["m1", "m2"]
    assert one.stats()["a"].counters()["dropped_client_error"] == 1


@pytest.mark.parametrize("status", [408, 425, 429, 500, OSError("x"), RuntimeError("x")])
def test_what_may_pass_is_tried_again(world: World, status: int | Exception) -> None:
    world.hook("a")
    tries = 0

    def answer(_: str) -> int:
        nonlocal tries
        tries += 1
        if tries > 3:
            return 204
        if isinstance(status, Exception):
            raise status
        return status

    world.receiver.answers["a"] = answer
    one = world.instance()
    world.alerts.add()
    world.settled("a")
    assert tries == 4 and one.stats()["a"].counters()["sent"] == 1


def test_the_address_is_checked_before_each_attempt(world: World) -> None:
    world.hook("a")
    address = "93.184.216.34"
    asked: list[str] = []

    def resolver(host: str, *_: Any, **__: Any) -> Any:
        asked.append(host)
        return [(2, 1, 6, "", (address, 80))]

    world.receiver.answers["a"] = lambda _: 500 if len(asked) < 3 else 200
    one = world.instance(allow_private=False, allow_http=True, resolver=resolver)
    world.alerts.add()
    world.settled("a")
    assert len(asked) == len(world.receiver.of("a")) == 3
    address = "127.0.0.1"
    world.alerts.add()
    world.settled("a")
    assert len(world.receiver.of("a")) == 3
    assert one.stats()["a"].counters()["dropped_blocked"] == 1


def test_a_slow_webhook_does_not_delay_another(world: World) -> None:
    slow = threading.Event()
    world.receiver.answers["a"] = hold(slow)
    world.hook("a")
    world.hook("b")
    one = world.instance()
    world.alerts.fill(30)
    world.settled("b")
    assert len(world.receiver.of("b")) == 30 and len(world.receiver.of("a")) == 1
    stats = one.stats()
    assert stats["a"].counters()["queue_depth"] == 30 and stats["a"].oldest_undelivered_s > 0
    assert stats["b"].oldest_undelivered_s == 0
    slow.set()
    world.settled("a")
    assert len(world.receiver.of("a")) == 30


# ------------------------------------------------------------------------------ far behind
def test_the_fifth_that_is_far_behind_waits(world: World) -> None:
    old = world.alerts.fill(60)
    begin = Cursor("topic-A", (0, 0, 0))
    log = world.log(alert_buffer=3)
    waiting = [threading.Event() for _ in range(5)]
    for name, event in zip("abcde", waiting, strict=True):
        world.receiver.answers[name] = hold(event)
        world.hook(name, start=begin)
    world.instance(log)
    wait_until(lambda: len(world.receiver.got) == 4)
    time.sleep(QUIET_S)
    assert len(world.alerts.replays) == 4 and len(world.receiver.got) == 4
    # neither do they take the places of the clients
    stream = log.subscribe_from(begin)
    assert stream.replaying
    stream.close()
    [late] = set("abcde") - {name for name, _ in world.receiver.got}
    first = next(name for name, _ in world.receiver.got)
    waiting["abcde".index(first)].set()
    wait_until(lambda: late in {name for name, _ in world.receiver.got})
    for event in waiting:
        event.set()
    world.settled(*"abcde")
    for name in "abcde":
        assert sorted(world.receiver.of(name)) == sorted(old)


def test_a_receiver_that_is_down_keeps_no_consumer_from_the_others(world: World) -> None:
    old = world.alerts.fill(60)
    begin = Cursor("topic-A", (0, 0, 0))
    for name in "abcd":
        world.receiver.answers[name] = lambda _: 503
        world.hook(name, start=begin)
    world.hook("e", start=begin)
    world.instance(world.log(alert_buffer=3), retry=Retry(0.2, 0.2, 60.0))
    world.settled("e")
    assert sorted(world.receiver.of("e")) == sorted(old)


def test_a_long_replay_gives_its_place_to_one_that_waits(world: World) -> None:
    world.alerts.fill(60)
    begin = Cursor("topic-A", (0, 0, 0))

    def slowly(_: str) -> int:
        time.sleep(0.02)
        return 200

    for name in "ab":
        world.receiver.answers[name] = slowly
        world.hook(name, start=begin)
    world.instance(world.log(alert_buffer=3), max_replays=1, turn_s=0.5)
    wait_until(lambda: {name for name, _ in world.receiver.got} == {"a", "b"})
    assert max(len(world.receiver.of(name)) for name in "ab") < 57  # the first is not done
    world.settled("a", "b")
    assert all(len(world.receiver.of(name)) == 60 for name in "ab")


def test_a_turn_that_is_too_short_to_begin_still_gets_somewhere(world: World) -> None:
    """Else two that wait for each other would give up their places forever."""
    world.alerts.fill(9)
    for name in "ab":
        world.hook(name, start=Cursor("topic-A", (0, 0, 0)))
    world.instance(world.log(alert_buffer=3), max_replays=1, turn_s=0.0)
    world.settled("a", "b")
    assert all(len(world.receiver.of(name)) == 9 for name in "ab")


def test_one_that_gets_nowhere_gives_its_place_in_the_end(world: World) -> None:
    """A partition without a leader: what the others hold is read, then nothing comes any more."""
    world.alerts.fill(30)
    for name in "ab":
        world.hook(name, start=Cursor("topic-A", (0, 0, 0)))
    world.alerts.hold_replays = True
    world.instance(world.log(alert_buffer=3), max_replays=1, stuck_turn_s=0.3)
    wait_until(lambda: len(world.alerts.replays) == 1)
    seen = {id(world.alerts.replays[0])}

    def another() -> bool:
        seen.update(id(client) for client in world.alerts.replays)
        return len(seen) >= 3  # both had a turn, and the first has one again

    wait_until(another, 10)
    world.alerts.hold_replays = False
    world.settled("a", "b")


def test_what_retention_removed_is_counted(world: World, caplog: pytest.LogCaptureFixture) -> None:
    world.alerts.fill(30)
    world.alerts.forget(4, 5, 0)
    world.hook("a", start=Cursor("topic-A", (1, 2, 0)))
    one = world.instance()
    world.settled("a")
    assert len(world.receiver.of("a")) == 6 + 5 + 10
    stats = one.stats()["a"]
    assert stats.lost == 3 + 3 and stats.counters()["lost"] == 6
    assert "webhook a: 6 alerts are lost" in caplog.text


def test_the_alerts_topic_lost_its_end(world: World) -> None:
    world.hook("a")
    one = world.instance()
    world.alerts.fill(9)
    world.settled("a")
    with world.alerts.lock:
        del world.alerts.logs[0][1:]
    wait_until(lambda: world.topic.records("a")[-1] == Progress({0: 1, 1: 3, 2: 3}, "topic-A", 1))
    one.stop(1)
    new = [world.alerts.add(0)]  # at an offset that was used before
    world.instance()
    world.settled("a")
    assert world.receiver.of("a")[9:] == new


def test_the_alerts_topic_was_created_again(world: World) -> None:
    world.hook("a")
    one = world.instance()
    world.alerts.fill(9)
    world.settled("a")
    never = threading.Event()
    world.receiver.answers["a"] = lambda name: 200 if name in ("m13", "m14") else hold(never)("")
    world.alerts.fill(3)
    wait_until(lambda: one.stats()["a"].queue_depth == 3)
    world.alerts.create_again("topic-B")
    new = world.alerts.fill(2)
    wait_until(lambda: one.alerts.topic_id == "topic-B")
    world.receiver.answers["a"] = lambda _: 200
    never.set()
    world.settled("a")
    assert one.stats()["a"].lost == 2  # one was on its way
    del world.receiver.got[9:10]
    assert sorted(world.receiver.of("a")[9:]) == sorted(new)
    assert world.topic.records("a")[-1] == Progress({0: 1, 1: 1, 2: 0}, "topic-B", 1)
    one.stop(1)
    more = world.alerts.fill(3)
    world.instance()
    world.settled("a")
    assert sorted(world.receiver.of("a")[11:]) == sorted(more)


def test_the_alerts_topic_was_created_again_while_nothing_ran(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    world.hook("a")
    world.instance()
    world.alerts.fill(3)
    world.settled("a")
    world.running[0].stop(1)
    world.alerts.create_again("topic-B")
    one = world.instance()
    new = world.alerts.fill(2)
    world.settled("a")
    assert sorted(world.receiver.of("a")[3:]) == sorted(new)
    assert one.stats()["a"].lost == 1  # nobody can say how many, but the metric must move
    assert "an unknown number of alerts" in caplog.text


# ------------------------------------------------------------------------------ deleted
def test_a_deleted_webhook(world: World) -> None:
    world.hook("a")
    world.hook("b")
    world.receiver.answers["a"] = lambda _: 503
    one = world.instance()
    world.alerts.fill(3)
    wait_until(lambda: len(world.receiver.of("a")) >= 2)
    world.delete("a")
    wait_until(lambda: "a" not in one.stats())
    count = len(world.receiver.of("a"))
    wait_until(lambda: world.topic.records("a")[-1] is None)
    world.alerts.fill(3)
    world.settled("b")
    time.sleep(QUIET_S)
    assert len(world.receiver.of("a")) <= count + 1  # one request may have been on its way
    assert world.topic.records("a")[-1] is None
    # an owner that was replaced writes late
    records = len(world.topic.records("a"))
    world.topic.write("a", Progress({0: 1}, "topic-A"))
    wait_until(lambda: len(world.topic.records("a")) == records + 2)
    assert world.topic.records("a")[-1] is None


def test_progress_of_a_webhook_that_is_not_known_yet_is_kept(world: World) -> None:
    """The config topic may be read later than the webhooks topic."""
    world.topic.write("a", Progress({0: 5, 1: 5, 2: 5}, "topic-A"))
    world.alerts.fill(15)
    age = 40.0  # it is not known what the config topic got since then
    world.instance(confirmed_age_s=lambda: age)
    wait_until(lambda: any(m.owned for m in world.topic.members))
    time.sleep(QUIET_S)
    assert len(world.topic.records("a")) == 1
    world.hook("a", start=Cursor("topic-A", (0, 0, 0)))
    new = world.alerts.add()
    world.settled("a")
    assert world.receiver.of("a") == [new]
    world.topic.write("b", Progress({0: 5}, "topic-A"))
    age = 0.0  # all is read, and there is no such webhook
    wait_until(lambda: world.topic.records("b")[-1] is None)


# ------------------------------------------------------------------------------ the topic
def test_without_the_topic_it_says_so_and_goes_on_later(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    logs, world.topic.logs = world.topic.logs, []
    world.alerts.fill(3)
    world.hook("a")
    world.instance()
    wait_until(lambda: "no webhook is delivered" in caplog.text)
    assert "'wh'" in caplog.text and "does not exist" in caplog.text
    world.topic.logs = logs
    new = world.alerts.add()
    world.settled("a")
    assert world.receiver.of("a") == [new]


def test_a_topic_that_forgets_the_progress_is_refused(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    config = {"cleanup.policy": "delete", "retention.ms": "1000"}
    world.hook("a")
    world.instance(read_config=lambda _: config)
    wait_until(lambda: "cleanup.policy=compact" in caplog.text)
    assert SourceError.__name__ not in caplog.text
    assert not world.topic.members


def test_nothing_secret_is_logged(world: World, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    url = "http://receiver.test/s3cret-path?token=hunter2"
    definition = WebhookDefinition(
        "a", url, {"X-Key": "hunter3"}, (), "", 1, Cursor("topic-A", (0, 0, 0))
    )
    world._record("a", definition)

    def broken(*_: Any) -> int:
        raise RuntimeError(url)

    one = world.instance(sender=broken, retry=Retry(0.01, 0.01, 0.05))
    world.alerts.add()
    world.settled("a")
    assert one.stats()["a"].counters()["dropped_failed"] == 1
    assert "webhook a" in caplog.text
    assert not any(word in caplog.text for word in ("s3cret", "hunter2", "hunter3"))


# ------------------------------------------------------------------------------ who is not fit
def now_ms() -> int:
    return int(time.time() * 1000)


def test_an_instance_that_has_not_read_the_alerts_does_not_take_part(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    world.hook("a")
    world.alerts.conclusive = False
    one = world.instance(world.log(start_timeout_s=0.1))
    wait_until(lambda: "was not read yet" in caplog.text)
    time.sleep(QUIET_S)
    assert not world.topic.members and not one.active() and one.stats() == {}
    world.alerts.conclusive = True
    name = world.alerts.add()
    world.settled("a")
    assert world.receiver.of("a") == [name]
    wait_until(lambda: one.active() and one.stats()["a"].oldest_undelivered_s == 0)


def test_the_metrics_show_what_the_reader_does_not_get(world: World) -> None:
    world.hook("a")
    one = world.instance()
    world.alerts.fill(3)
    world.settled("a")
    world.alerts.hold_reader = True
    world.alerts.fill(5)
    wait_until(lambda: one.stats()["a"].queue_depth == 5)
    wait_until(lambda: one.stats()["a"].oldest_undelivered_s > 0.5)
    assert len(world.receiver.of("a")) == 3
    world.alerts.hold_reader = False
    world.settled("a")
    wait_until(lambda: one.stats()["a"].oldest_undelivered_s == one.stats()["a"].queue_depth == 0)


def test_an_instance_whose_reader_stands_still_hands_over(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    """Such as one with an empty assignment: its membership does not depend on the reader."""
    for name in "abcd":
        world.hook(name)
    one = world.instance(unfit_s=0.5)
    first = world.alerts.fill(3)
    world.settled(*"abcd")
    # the second instance has a reader of its own, which goes on
    sick = [c for c in world.alerts.consumers if c.on_assign is not None]
    for consumer in sick:
        consumer.at = {}
        consumer.assign = lambda _: None
    second = world.alerts.fill(3)
    two = world.instance(unfit_s=5.0)
    wait_until(lambda: set(two.stats()) == set("abcd"))
    world.settled(*"abcd")
    for name in "abcd":
        assert sorted(world.receiver.of(name)) == sorted(first + second)
    assert not one.active() and one.stats() == {} and two.active()
    assert "does not get what is new in alerts topic 'al'" in caplog.text


def test_a_quiet_alerts_topic_is_no_reason_to_hand_over(world: World) -> None:
    world.hook("a")
    one = world.instance(unfit_s=0.3)
    world.alerts.fill(3)
    world.settled("a")
    time.sleep(1.0)
    assert one.active() and len(world.topic.consumers) == 1


def test_an_instance_that_no_longer_knows_the_webhooks_hands_over(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    stale = World()  # its config reader has stopped
    stale.topic, stale.alerts, stale.receiver = world.topic, world.alerts, world.receiver
    age = 0.0
    try:
        one = stale.instance(confirmed_age_s=lambda: age, unfit_s=5.0)
        two = world.instance()
        wait_until(lambda: sum(bool(m.owned) for m in world.topic.members) == 2)
        for name in "abcdefgh":
            world.hook(name)
        age = 6.0
        wait_until(lambda: set(two.stats()) == set("abcdefgh"))
        assert not one.active()
        assert "knows all webhooks of config topic 'cfg'" in caplog.text
        age = 0.0  # it was only late
        wait_until(lambda: one.active() and len(world.topic.members) == 2)
    finally:
        stale.close()


def test_the_age_of_a_backlog_that_waits_for_its_turn(world: World) -> None:
    """Right after a change of the owner, when none of its alerts is in hand yet."""
    never = threading.Event()
    begin = Cursor("topic-A", (0, 0, 0))
    hour_ago = now_ms() - 3_600_000
    for n in range(30):
        world.alerts.add(n % 3, ts_ms=hour_ago)
    for name in "ab":
        world.receiver.answers[name] = hold(never)
        world.hook(name, start=begin)
    one = world.instance(world.log(alert_buffer=3), max_replays=1)
    wait_until(lambda: len(one.stats()) == 2 and len(world.receiver.got) == 1)
    assert all(3590 < s.oldest_undelivered_s < 3700 for s in one.stats().values())
    never.set()


# ------------------------------------------------------------------------------ no permission
def test_without_write_the_instance_stays_and_says_what_is_missing(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    world.hook("a")
    world.topic.denied = True
    one = world.instance(client_config={"sasl.username": "api"})
    world.alerts.fill(3)
    wait_until(lambda: len(world.receiver.of("a")) == 3)
    wait_until(lambda: len(world.topic.producers) >= 3)  # it goes on trying
    assert len(world.topic.producers) < 10  # but not all the time
    assert len(world.topic.consumers) == 1 and one.active()  # and never left the group
    assert "'api' needs Write on topic 'wh'" in caplog.text
    assert "no webhook is delivered" not in caplog.text
    world.topic.denied = False
    world.settled("a")
    assert len(world.receiver.of("a")) == 3


def test_what_a_broken_producer_had_is_written_again(world: World) -> None:
    world.hook("a")
    world.instance()
    world.settled("a")
    producer = world.topic.producers[-1]
    producer.produce = lambda *_a, **_kw: None  # type: ignore[method-assign]  # it says nothing
    world.alerts.fill(3)
    wait_until(lambda: len(world.receiver.of("a")) == 3)
    time.sleep(QUIET_S)
    producer.broken = True
    world.settled("a")
    assert len(world.topic.consumers) == 1


# ------------------------------------------------------------------------------ two deployments
def test_records_of_another_deployment_are_left_alone(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    theirs = Progress({0: 9, 1: 9, 2: 9}, "topic-A")
    world.topic.write("a", theirs, "other-cfg")  # the same id, from a copied config topic
    world.topic.write("b", theirs, "other-cfg")
    world.hook("a")
    world.instance()
    names = world.alerts.fill(3)
    world.settled("a")
    assert sorted(world.receiver.of("a")) == sorted(names)
    time.sleep(QUIET_S)
    for name in "ab":
        assert world.topic.records(name, "other-cfg") == [theirs]
    assert "'other-cfg'" in caplog.text and "--webhooks-topic" in caplog.text


# ------------------------------------------------------------------------------ empty assignment
def test_a_member_without_partitions_that_nobody_has_joins_again(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    world.hook("a")
    world.topic.blind = 2  # the first two members of this instance get nothing
    one = world.instance(empty_s=0.3, ask_group=world.topic.group)
    wait_until(lambda: len(world.topic.consumers) == 2)
    assert world.topic.consumers[0].closed
    wait_until(lambda: not one.active())  # webhook_delivery_up 0
    wait_until(lambda: "a" in one.stats())
    assert len(world.topic.consumers) == 3 and one.active()
    name = world.alerts.add()
    world.settled("a")
    assert world.receiver.of("a") == [name]
    warned = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any(f"{TOPIC!r}" in t and f"{GROUP!r}" in t for t in warned)


def test_a_member_without_partitions_because_another_has_all_stays(world: World) -> None:
    world.hook("a")
    one = world.instance(empty_s=0.05, ask_group=world.topic.group)
    wait_until(lambda: "a" in one.stats())
    world.topic.blind = 1
    answers: list[tuple[int, int] | None] = []

    def group() -> tuple[int, int] | None:
        answers.append(world.topic.group())
        return answers[-1]

    two = world.instance(empty_s=0.05, ask_group=group)
    wait_until(lambda: len(world.topic.members) == 2 and world.topic.group() == (4, 4))
    end = time.monotonic() + 1.0
    while time.monotonic() < end:
        assert two.active()
        time.sleep(0.01)
    assert len(world.topic.consumers) == 2 and not two.stats()
    assert (4, 4) in answers  # it was asked, and told that all have an owner


def test_a_question_to_the_group_that_hangs_does_not_stop_the_polls(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The member must poll well within max.poll.interval.ms, or the group drops it."""
    from patternstudio.api import webhook_delivery

    monkeypatch.setattr(webhook_delivery, "GROUP_ASK_S", 0.2)
    never = threading.Event()
    world.topic.blind = 1
    polls: list[float] = []
    real = world.topic.consumer

    def consumer(conf: dict[str, Any]) -> Any:
        made = real(conf)
        inner = made.poll

        def poll(timeout: float) -> Any:
            polls.append(time.monotonic())
            return inner(timeout)

        made.poll = poll  # type: ignore[method-assign]
        return made

    world.instance(
        empty_s=0.05,
        ask_group=lambda: (never.wait(30), None)[1],
        consumer_factory=consumer,
    )
    try:
        wait_until(lambda: bool(polls))
        time.sleep(2.0)
        gaps = [b - a for a, b in itertools.pairwise([*polls, time.monotonic()])]
        assert max(gaps) < 1.0
    finally:
        never.set()


def test_the_question_to_the_group_has_time_but_never_holds_up_the_group() -> None:
    from patternstudio.api import webhook_delivery

    assert webhook_delivery.GROUP_CALL_S >= 10.0  # a connection with TLS and SASL
    assert webhook_delivery.GROUP_ASK_S <= webhook_delivery.MAX_POLL_S / 5


# ------------------------------------------------------------------------------ signatures (R16)
def test_every_attempt_signed_with_a_new_t(world: World) -> None:
    secret = new_secret()
    world.hook("a", secret=secret)
    times = iter([100.2, 101.9, 105.0, 106.0])
    world.receiver.answers["a"] = lambda _: 503 if len(world.receiver.got) < 3 else 200
    world.instance(wall=lambda: next(times))
    world.alerts.add()
    world.settled("a")
    attempts = [dict(h) for h in world.receiver.headers]
    assert [h["PatternStudio-Signature"].split(",")[0] for h in attempts] == [
        "t=100",
        "t=101",
        "t=105",
    ]
    assert [h["PatternStudio-Delivery-Attempt"] for h in attempts] == ["1", "2", "3"]
    for now, headers, body in zip((100.2, 101.9, 105.0), attempts, world.receiver.raw, strict=True):
        assert verify_webhook(secret, headers, body, now=now) == "m1"
        assert headers["PatternStudio-Match-Id"] == headers["Idempotency-Key"] == "m1"


def test_a_rotation_is_taken_by_the_delivering_instance(world: World) -> None:
    old, new = new_secret(), new_secret()
    world.hook("a", secret=old)
    clock = {"now": 1000.0}
    world.instance(wall=lambda: clock["now"])
    world.alerts.add()
    world.settled("a")
    world.hook("a", secret=new, previous_secret=old, previous_valid_until_ms=1_000_000 + 1)
    world.alerts.add()
    world.settled("a")
    clock["now"] = 1000.005
    world.alerts.add()
    world.settled("a")
    first, during, after = world.receiver.headers
    bodies = world.receiver.raw
    assert first["PatternStudio-Signature"].count("sha256=") == 1
    assert during["PatternStudio-Signature"].count("sha256=") == 2
    assert verify_webhook(old, during, bodies[1], now=1000) == "m2"
    assert verify_webhook(new, during, bodies[1], now=1000) == "m2"
    assert after["PatternStudio-Signature"].count("sha256=") == 1
    assert verify_webhook(new, after, bodies[2], now=1000) == "m3"


def test_a_webhook_without_a_secret_is_not_signed(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    world.hook("a")
    world.instance()
    world.alerts.add()
    world.settled("a")
    assert "PatternStudio-Signature" not in world.receiver.headers[0]
    assert world.receiver.headers[0]["PatternStudio-Delivery-Attempt"] == "1"
    [line] = [r.getMessage() for r in caplog.records if "not signed" in r.getMessage()]
    assert "webhook a" in line and "/v2/webhooks/a/secret" in line


def test_http_beyond_loopback_is_blocked_at_send(world: World) -> None:
    world.hook("a")
    one = world.instance(resolver=lambda *_a, **_kw: [(2, 1, 6, "", ("10.0.0.7", 80))])
    world.alerts.add()
    world.settled("a")
    assert world.receiver.got == []
    assert one.stats()["a"].counters()["dropped_blocked"] == 1


def _broken(world: World, name: str) -> None:
    """A record of the webhook that cannot be read: the state forgets the definition but still
    has the webhook."""
    world.state.apply(world._records, encode_key(("webhook", name)), b"not json")
    world._records += 1
    assert world.state.webhook(name) is None and world.state.has_webhook(name)


def test_a_signed_webhook_whose_record_breaks_stays_signed(world: World) -> None:
    secret = new_secret()
    world.hook("a", secret=secret)
    world.instance()
    world.alerts.add()
    world.settled("a")
    _broken(world, "a")
    world.alerts.add()
    wait_until(lambda: len(world.receiver.got) == 2)
    for headers, body in zip(world.receiver.headers, world.receiver.raw, strict=True):
        assert verify_webhook(secret, headers, body)


def test_a_webhook_without_a_secret_whose_record_breaks_stays_unsigned(world: World) -> None:
    world.hook("a")
    world.instance()
    world.alerts.add()
    world.settled("a")
    _broken(world, "a")
    world.alerts.add()
    wait_until(lambda: len(world.receiver.got) == 2)
    assert all("PatternStudio-Signature" not in h for h in world.receiver.headers)


def test_a_signed_webhook_deleted_between_the_check_and_the_request_is_signed(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``_may_send`` still saw it, the definition is already gone."""
    secret = new_secret()
    world.hook("a", secret=secret)
    world.instance()
    world.alerts.add()
    world.settled("a")
    monkeypatch.setattr(world.state, "webhook", lambda _id: None)
    world.alerts.add()
    wait_until(lambda: len(world.receiver.got) == 2)
    assert verify_webhook(secret, world.receiver.headers[1], world.receiver.raw[1])


def test_plain_http_blocked_at_send_is_logged_once(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    world.hook("a", secret=new_secret())
    one = world.instance(resolver=lambda *_a, **_kw: [(2, 1, 6, "", ("10.0.0.7", 80))])
    world.alerts.fill(3)
    world.settled("a")
    assert one.stats()["a"].counters()["dropped_blocked"] == 3
    lines = [r.getMessage() for r in caplog.records if "WEBHOOK_ALLOW_HTTP" in r.getMessage()]
    assert len(lines) == 1 and "webhook a" in lines[0]

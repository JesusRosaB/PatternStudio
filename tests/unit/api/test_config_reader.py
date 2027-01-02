"""``ConfigFollower`` over a fake log with transactions."""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from typing import Any

import pytest

from patternstudio.api.config_reader import (
    OPEN_TRANSACTION_S,
    ConfigFollower,
    ConfigUnavailableError,
)
from patternstudio.api.config_records import (
    FORMAT,
    Barrier,
    ConfigState,
    Key,
    Meta,
    VersionRecord,
    encode_key,
    encode_value,
)
from patternstudio.api.store import VersionNotFound
from patternstudio.api.streams import StreamSchema
from patternstudio.runtime.contracts import SourceError
from patternstudio.runtime.kafka_probe import View
from tests.unit.runtime.fakes import FakeMessage

from .fake_log import BOOTSTRAP, FENCED, FakeLog, LogError, kafka_error

T = "cfg"
BARRIER = (encode_key(("barrier",)), b"")
META = encode_key(("meta",))


def rec(key: Key, value: Any) -> tuple[bytes, bytes | None]:
    return encode_key(key), encode_value(value)


def stream(name: str) -> tuple[bytes, bytes | None]:
    return rec(("stream", name), StreamSchema({}, name))


def meta(format: int = FORMAT, topic: str = "events") -> tuple[bytes, bytes | None]:
    kid = "00ff00ff00ff00ff"
    return rec(("meta",), Meta(format, ("user",), topic, "rules", "main", False, None, None, kid))


def version(n: int, note: str = "") -> tuple[bytes, bytes | None]:
    record = VersionRecord("r", n, 1, note, {"id": "r", "n": n}, f"op{n}")
    return rec(("version", "r", n), record)


def until(condition: Callable[[], bool], what: str = "") -> None:
    deadline = time.monotonic() + 20
    while not condition():
        assert time.monotonic() < deadline, f"did not happen: {what}"
        time.sleep(0.005)


class _Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class _Setup:
    def __init__(self) -> None:
        self.log = FakeLog()
        self.log.create(T)
        self.clock = _Clock()
        self.state = ConfigState()
        self.looks = 0
        self.judged = 0
        self.look = self.log.probe(self.clock)
        self.made: list[ConfigFollower] = []

    def follower(self, **kw: Any) -> ConfigFollower:
        def look(parts: Any) -> View:
            view = self.look(parts)
            self.looks += 1
            return view

        options = {
            "look": look,
            "read_config": self.log.read_config,
            "describe": self.log.describe,
            "consumer_factory": self.log.consumer,
            "timeout_s": 2.0,
            "grace_s": 0.2,
            "poll_s": 0.02,
            "retry_s": 0.02,
            "fail_after_s": 0.0,
            "check_every_s": 0.02,
            "monotonic": self.clock,
        } | kw
        reader = ConfigFollower(BOOTSTRAP, T, self.state, **options)
        judge = reader._judge

        def judged(view: View, asked_at: int) -> None:
            judge(view, asked_at)
            self.judged += 1

        reader._judge = judged  # type: ignore[method-assign]
        self.made.append(reader)
        return reader

    def start(self, **kw: Any) -> ConfigFollower:
        reader = self.follower(**kw)
        reader.start()
        assert reader.wait_loaded(20), reader.problem()
        return reader

    def more_looks(self, n: int = 3) -> None:
        """Until answers to questions asked from now on were used: judged by the thread that reads,
        not only got. A test that moves the clock after an answer was got, but before it was
        judged, would give the reader a later time of the answer than the test means."""
        before = self.judged
        until(lambda: self.judged >= before + n, "answers of the brokers judged")

    def readers(self) -> int:
        """How many clients were made to follow the topic (one more is made for the start)."""
        return len(self.log.consumers) - 1


@pytest.fixture
def s() -> Iterator[_Setup]:
    setup = _Setup()
    yield setup
    setup.log.release_all()
    for reader in setup.made:
        reader.stop()


# --------------------------------------------------------------------------- positions
def test_position_is_where_the_end_event_says(s: _Setup) -> None:
    s.log.transaction(T, *(stream(f"s{i}") for i in range(8)))  # last record 7, marker 8
    reader = s.start()
    assert reader.wait_for(9, 5) and s.state.position == 9
    assert not reader.wait_for(10, 0.05)
    s.log.transaction(T, stream("later"))
    assert reader.wait_for(11, 5) and "later" in s.state.streams()


def test_an_empty_topic_is_loaded(s: _Setup) -> None:
    reader = s.start()
    assert reader.wait_for(0, 1) and s.state.meta is None and reader.confirmed_age_s() == 0


def test_open_transaction_is_not_visible_but_its_start_is_reached(s: _Setup) -> None:
    s.log.transaction(T, stream("a"))
    reader = s.start()
    barrier = s.log.transaction(T, BARRIER, stream("b"), end=None)
    assert reader.wait_for(barrier, 5) and set(s.state.streams()) == {"a"}
    assert not reader.wait_for(barrier + 1, 0.05)
    s.log.end(T)
    assert reader.wait_for(barrier + 3, 5) and set(s.state.streams()) == {"a", "b"}


def test_aborted_records_are_skipped(s: _Setup) -> None:
    s.log.transaction(T, stream("a"))
    s.log.transaction(T, stream("b"), end="abort")
    reader = s.start()
    assert reader.wait_for(4, 5) and set(s.state.streams()) == {"a"}


def test_a_compacted_topic_gives_the_same_state(s: _Setup) -> None:
    s.log.transaction(T, stream("a"), stream("b"))
    s.log.transaction(T, rec(("stream", "a"), None))
    s.log.compact(T)
    reader = s.start()
    assert reader.wait_for(5, 5) and set(s.state.streams()) == {"b"}


def test_nothing_is_reached_before_the_load_is_complete(s: _Setup) -> None:
    s.log.transaction(T, stream("a"))
    s.log.silent = True
    reader = s.follower()
    reader.start()
    until(lambda: s.state.position == 2)
    assert not reader.wait_for(2, 0.05) and not reader.wait_loaded(0.05)
    assert reader.confirmed_age_s() == float("inf") and reader.problem() is None
    s.clock.now += 31
    assert "not known" in (reader.problem() or "")
    s.log.silent = False
    assert reader.wait_loaded(5) and reader.wait_for(2, 1)
    assert reader.problem() is None


def test_the_clients_read_what_is_committed(s: _Setup) -> None:
    s.log.transaction(T, version(1))
    s.start().read_version("r", 1)
    assert {c.conf["isolation.level"] for c in s.log.consumers} == {"read_committed"}
    assert {c.conf["enable.auto.commit"] for c in s.log.consumers} == {False}


# --------------------------------------------------------------------------- the majority
def test_cut_off_leader_does_not_confirm(s: _Setup) -> None:
    s.log.transaction(T, stream("a"))
    reader = s.start(replace_after_s=1e9)  # no other broker can be reached
    s.log.cut_off("k1:9092")
    s.log.transaction(T, stream("b"))
    s.more_looks()
    s.clock.now += 31
    s.more_looks()
    assert reader.confirmed_age_s() > 30  # the others have a higher end
    assert "read up to 2 of 4" in (reader.problem() or "")
    assert not reader.wait_for(4, 0.05)


def test_a_reader_of_a_cut_off_leader_moves_to_another_broker(s: _Setup) -> None:
    s.log.transaction(T, stream("a"))
    reader = s.start()
    s.log.cut_off("k1:9092")
    s.log.transaction(T, stream("b"))
    s.more_looks()
    assert s.readers() == 1  # it may be on its way
    s.clock.now += 2.1
    assert reader.wait_for(4, 10) and set(s.state.streams()) == {"a", "b"}
    assert s.log.consumers[-1].conf["bootstrap.servers"] == "k2:9092"
    until(lambda: reader.confirmed_age_s() == 0)


def test_an_instance_that_starts_at_a_cut_off_leader_does_not_believe_it(s: _Setup) -> None:
    s.log.transaction(T, meta(FORMAT + 1))
    s.log.cut_off("k1:9092")
    s.log.transaction(T, meta(topic="new"))
    reader = s.follower()
    reader.start()
    s.more_looks()
    assert not reader.wait_loaded(0)
    s.clock.now += 2.1
    assert reader.wait_loaded(10) and s.state.meta is not None
    assert s.state.meta.events_topic == "new"


def test_few_brokers_do_not_confirm(s: _Setup) -> None:
    reader = s.start()
    s.log.silent = True
    s.more_looks()
    s.clock.now += 29
    assert reader.problem() is None
    s.clock.now += 2
    s.more_looks()
    assert reader.confirmed_age_s() == 31 and "not known" in (reader.problem() or "")


def test_the_end_that_a_stale_leader_names_confirms_nothing(s: _Setup) -> None:
    """The new leader, from which the reader read, does not answer; the old one says less."""
    s.log.transaction(T, stream("a"))
    s.log.transaction(T, stream("b"))
    reader = s.start()
    real = s.look
    s.look = lambda parts: _with(real(parts), ends={(T, 0): 2})
    s.more_looks()
    s.clock.now += 31
    s.more_looks()
    assert reader.confirmed_age_s() >= 31
    assert "created again" not in (reader.problem() or "")


def test_the_end_of_one_broker_confirms_nothing(s: _Setup) -> None:
    """The old leader is cut off, the new one does not answer, and the third broker does, but cannot
    ask the leader for the end."""
    s.log.transaction(T, stream("a"))
    s.log.cut_off("k1:9092")
    s.log.transaction(T, stream("b"))
    silent, endless = {"k2:9092"}, {"k3:9092"}
    s.look = s.log.real_probe(T, s.clock, silent=silent, endless=endless)
    reader = s.follower()
    reader.start()
    until(lambda: s.state.position == 2)
    s.more_looks()
    assert not reader.wait_loaded(0)
    s.clock.now += 31
    s.more_looks()
    assert "not known" in (reader.problem() or "")
    endless.clear()  # two of three name an end now
    s.more_looks()
    s.clock.now += 2.1
    assert reader.wait_loaded(10) and set(s.state.streams()) == {"a", "b"}


def test_an_instance_that_was_up_to_date_notices_that_one_broker_is_left(s: _Setup) -> None:
    silent: set[str] = set()
    endless: set[str] = set()
    s.look = s.log.real_probe(T, s.clock, silent=silent, endless=endless)
    s.log.transaction(T, stream("a"))
    reader = s.start()
    s.log.cut_off("k1:9092")
    s.log.transaction(T, stream("b"))
    silent.add("k2:9092")
    endless.add("k3:9092")
    s.more_looks()
    s.clock.now += 31
    s.more_looks()
    assert reader.confirmed_age_s() >= 31 and "not known" in (reader.problem() or "")


def test_a_higher_end_of_a_minority_is_followed(s: _Setup) -> None:
    silent: set[str] = set()
    endless: set[str] = set()
    s.look = s.log.real_probe(T, s.clock, silent=silent, endless=endless)
    s.log.transaction(T, stream("a"))
    reader = s.start()
    s.log.cut_off("k1:9092")
    s.log.transaction(T, stream("b"))
    silent.add("k1:9092")
    endless.add("k3:9092")  # only k2 knows it
    s.more_looks()
    s.clock.now += 2.1
    until(lambda: s.state.position == 4)
    s.clock.now += 31
    s.more_looks()
    assert reader.confirmed_age_s() > 30  # read, but not confirmed


def test_the_first_answers_with_an_old_end_are_no_sign_of_a_new_topic(s: _Setup) -> None:
    s.log.transaction(T, stream("a"))
    s.log.transaction(T, stream("b"))
    real = s.look
    s.log.silent = True
    s.look = lambda parts: _with(real(parts), ends={(T, 0): 2})
    reader = s.follower()
    reader.start()
    until(lambda: s.state.position == 4)
    s.more_looks()
    s.log.silent = False
    s.more_looks(5)
    assert reader.problem() is None and not reader.wait_loaded(0)
    s.look = real
    assert reader.wait_loaded(5)


@pytest.mark.parametrize("end", ["commit", "abort"])
def test_a_leader_that_is_cut_off_during_an_open_transaction_is_left(s: _Setup, end: str) -> None:
    s.look = s.log.real_probe(T, s.clock)
    s.log.transaction(T, stream("a"))
    reader = s.start()
    s.log.transaction(T, stream("b"), end=None)
    s.more_looks()
    s.clock.now += 5
    s.more_looks()
    s.log.cut_off("k1:9092")
    s.more_looks()
    assert s.readers() == 1  # another broker does not show the open transaction either
    s.log.end(T, end)
    s.log.transaction(T, stream("c"))
    s.more_looks()
    s.clock.now += 2.1  # not 22 s: the leader does not know the new end
    assert reader.wait_for(6, 10) and s.readers() == 2
    assert set(s.state.streams()) == ({"a", "b", "c"} if end == "commit" else {"a", "c"})
    until(lambda: reader.confirmed_age_s() == 0)
    assert reader.problem() is None


def test_an_open_transaction_is_no_reason_to_replace_the_reader(s: _Setup) -> None:
    s.log.transaction(T, stream("a"))
    reader = s.start()
    s.log.transaction(T, stream("b"), end=None)
    s.more_looks()
    s.clock.now += OPEN_TRANSACTION_S - 1
    s.more_looks()
    assert s.readers() == 1 and reader.problem() is None
    s.log.end(T, "abort")
    assert reader.wait_for(4, 5)
    until(lambda: reader.confirmed_age_s() == 0)


def _own_probe(s: _Setup, monkeypatch: pytest.MonkeyPatch) -> Callable[..., ConfigFollower]:
    """A follower with the probe that it makes itself, over the brokers of the fake log."""
    from patternstudio.api import config_reader

    monkeypatch.setattr(config_reader, "ask_broker", s.log.ask_broker)

    def follower(**kw: Any) -> ConfigFollower:
        reader = s.follower(look=None, **kw)
        reader.start()
        assert reader.wait_loaded(20), reader.problem()
        return reader

    return follower


def test_the_reader_asks_for_the_last_stable_offsets(
    s: _Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R31: an open transaction of 90 s is not a change that is missing."""
    s.log.transaction(T, stream("a"))
    reader = _own_probe(s, monkeypatch)()
    assert s.log.asked == [True]
    s.log.transaction(T, stream("b"), end=None)
    for _ in range(18):
        s.clock.now += 5
        time.sleep(0.1)
        assert reader.problem() is None
    s.log.end(T, "commit")
    assert reader.wait_for(4, 5)


def test_a_reader_that_does_not_get_what_is_committed_is_still_told(
    s: _Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    s.log.transaction(T, stream("a"))
    reader = _own_probe(s, monkeypatch)(replace_after_s=1e9)  # no other broker can be reached
    s.log.cut_off("k1:9092")
    s.log.transaction(T, stream("b"))
    for _ in range(7):
        s.clock.now += 5
        time.sleep(0.1)
    assert "read up to 2 of 4" in (reader.problem() or "")


def test_changes_that_follow_each_other_do_not_hinder_the_confirmation(s: _Setup) -> None:
    reader = s.start()
    for i in range(20):
        s.log.transaction(T, stream(f"s{i}"), end=None)
        s.more_looks(1)
        s.clock.now += 5
        s.log.end(T)
        assert reader.wait_for(2 * i + 2, 5)
        until(lambda: reader.confirmed_age_s() <= 5)
    assert reader.problem() is None and s.readers() == 1


def _with(view: View, **changes: Any) -> View:
    return View(**{name: getattr(view, name) for name in View.__dataclass_fields__} | changes)


# --------------------------------------------------------------------------- broken clients
def test_reader_is_replaced_when_it_hangs(s: _Setup) -> None:
    s.log.transaction(T, *(stream(f"s{i}") for i in range(4)))
    reader = s.start()
    stop = s.log.stop_at("poll")
    assert stop.reached.wait(5)
    s.log.transaction(T, *(stream(f"t{i}") for i in range(3)))
    assert reader.wait_for(9, 10)
    assert reader.hung == 1 and s.readers() == 2
    assert len(s.state.streams()) == 7


def test_nothing_is_lost_when_the_client_raises_or_reports_an_error(s: _Setup) -> None:
    reader = s.start()
    for i in range(3):
        s.log.fail_at("poll", kafka_error(FENCED, "anything"))
        s.log.transaction(T, stream(f"s{i}"))
        assert reader.wait_for(2 * i + 2, 10)
    assert set(s.state.streams()) == {"s0", "s1", "s2"} and reader.problem() is None


def test_an_offset_that_the_leader_does_not_have_is_not_skipped(s: _Setup) -> None:
    s.log.transaction(T, stream("a"))
    reader = s.start()
    s.log.report(-140, "_AUTO_OFFSET_RESET")
    s.log.report(-195, "_TRANSPORT")  # the client recovers from this one
    until(lambda: s.readers() == 2)
    s.log.transaction(T, stream("b"))
    assert reader.wait_for(4, 10) and set(s.state.streams()) == {"a", "b"}


def test_an_error_is_named_when_it_lasts(s: _Setup) -> None:
    reader = s.start()
    s.log.silent = True
    s.more_looks()
    s.log.report(29, "TOPIC_AUTHORIZATION_FAILED")
    s.clock.now += 31
    until(lambda: "needs Read on topic 'cfg'" in (reader.problem() or ""))


def test_no_right_on_the_group_does_no_harm(s: _Setup) -> None:
    """The group is only a name that the client must have: nobody joins it, nor commits to it. With
    the permissions of docs/runtime.md, each new client reports this error once, and reads on."""
    s.log.transaction(T, stream("a"))
    reader = s.start()
    s.log.report(30, "GROUP_AUTHORIZATION_FAILED")
    s.log.transaction(T, stream("b"))
    assert reader.wait_for(4, 10) and set(s.state.streams()) == {"a", "b"}
    until(lambda: not s.log._errors)
    s.more_looks()
    assert s.readers() == 1  # not connected again


def test_a_version_is_read_without_a_right_on_the_group(s: _Setup) -> None:
    s.log.transaction(T, version(1), version(2))
    reader = s.start()
    one = s.log.consumers[-1]
    reader.read_version("r", 1)
    versions = s.log.consumers[-1]
    assert versions is not one
    poll, told = versions.poll, []

    def denied_once(timeout: float = -1) -> Any:
        if not told:
            told.append(True)
            error = LogError(30, "GROUP_AUTHORIZATION_FAILED")
            return FakeMessage(T, 0, 0, _error=error)
        return poll(timeout)

    versions.poll = denied_once  # type: ignore[method-assign]
    made = len(s.log.consumers)
    assert reader.read_version("r", 2)["version"] == 2 and told
    assert len(s.log.consumers) == made  # the same client went on


# --------------------------------------------------------------------------- the topic
def test_topic_created_again_stops_the_reader(s: _Setup) -> None:
    s.log.transaction(T, stream("a"))
    reader = s.start()
    s.log.delete(T)
    s.log.create(T)
    until(lambda: reader.problem() is not None)
    assert "created again" in (reader.problem() or "") and T in (reader.problem() or "")
    s.log.transaction(T, stream("x"), stream("y"), stream("z"))
    started = time.monotonic()
    assert not reader.wait_for(4, 20) and time.monotonic() - started < 5  # it says so at once
    assert not reader.wait_for(1, 0)  # an offset of the new topic is not one of the old
    assert set(s.state.streams()) == {"a"}


@pytest.mark.parametrize("by", ["id", "end"])
def test_one_answer_is_not_enough_to_say_that_the_topic_is_new(s: _Setup, by: str) -> None:
    s.log.transaction(T, stream("a"))
    real, odd = s.look, 0
    changes: dict[str, Any] = {"topic_id": "other"} if by == "id" else {"ends": {(T, 0): 1}}
    old = {"topic_id": None} if by == "end" else {}  # a broker that has no ids

    def look(parts: Any) -> View:
        view = _with(real(parts), **old)
        return _with(view, **changes) if odd == 1 or (odd == 2 and s.looks % 2) else view

    s.look = look
    reader = s.start()
    odd = 2  # every other answer
    s.more_looks(10)
    assert reader.problem() is None
    odd = 1
    until(lambda: "created again" in (reader.problem() or ""))


def test_an_answer_is_compared_with_the_time_of_its_question(s: _Setup) -> None:
    """The reader read on while the brokers were asked (L6)."""
    real = s.look

    def look(parts: Any) -> View:
        view = _with(real(parts), topic_id=None)
        s.log.transaction(T, stream("a"))
        end = s.log.end_of(T)
        until(lambda: s.state.position >= end or s.looks > 30)
        return view

    s.look = look
    reader = s.start()
    until(lambda: s.looks > 30)
    assert reader.problem() is None


def test_a_deleted_topic_is_a_problem_after_a_while(s: _Setup) -> None:
    reader = s.start()
    s.log.delete(T)
    s.more_looks()
    assert reader.problem() is None
    s.clock.now += 31
    s.more_looks()
    assert reader.problem() is not None and reader.confirmed_age_s() == 31


@pytest.mark.parametrize(
    ("partitions", "config", "names"),
    [
        (2, {}, "2 partitions"),
        (1, {"cleanup_policy": "delete", "retention_ms": "604800000"}, r"cleanup\.policy=delete"),
        (1, {"cleanup_policy": "compact,delete", "retention_bytes": "9"}, r"retention\.bytes=9"),
    ],
)
def test_wrong_cleanup_policy_or_partitions_refuse_the_start(
    s: _Setup, partitions: int, config: dict[str, str], names: str
) -> None:
    s.log.create(T, partitions, **config)
    with pytest.raises(SourceError, match=rf"config topic 'cfg'.*{names}"):
        s.follower().start()


def test_a_missing_topic_refuses_the_start(s: _Setup) -> None:
    s.log.delete(T)
    with pytest.raises(SourceError, match="config topic 'cfg'.*does not exist"):
        s.follower().start()


def test_the_start_waits_for_brokers_that_do_not_answer_yet(s: _Setup) -> None:
    for _ in range(3):
        s.log.fail_at("list_topics", kafka_error(-195, "_TRANSPORT"))
    s.log.stop_at("list_topics")
    reader = s.start(fail_after_s=60.0, timeout_s=0.1)
    assert reader.hung == 1


# --------------------------------------------------------------------------- the format
def test_the_newest_meta_record_counts_at_the_end_of_the_load(s: _Setup) -> None:
    s.log.transaction(T, meta(FORMAT + 1))
    s.log.append(T, META, b"not json")
    s.log.transaction(T, meta(), stream("a"))
    s.start()
    assert s.state.meta is not None and s.state.meta.format == FORMAT


@pytest.mark.parametrize(
    ("value", "names"),
    [(meta(FORMAT + 1)[1], f"has format {FORMAT + 1}"), (b"secret", "not JSON")],
)
def test_a_meta_record_that_cannot_be_read_refuses_the_load(
    s: _Setup, value: bytes, names: str
) -> None:
    s.log.transaction(T, meta())
    s.log.append(T, META, value)
    reader = s.follower()
    reader.start()
    assert not reader.wait_loaded(20)
    assert names in (reader.problem() or "") and "secret" not in (reader.problem() or "")


def test_a_newer_format_stops_the_reader_for_good(s: _Setup) -> None:
    s.log.transaction(T, meta(), stream("a"))
    reader = s.start()
    s.log.transaction(T, meta(FORMAT + 1), stream("b"))
    s.log.transaction(T, meta(), stream("c"))  # what came between was not understood
    until(lambda: reader.problem() is not None)
    assert not reader.wait_for(4, 0.05) and set(s.state.streams()) == {"a"}
    assert f"has format {FORMAT + 1}" in (reader.problem() or "")
    s.clock.now += 31
    assert reader.confirmed_age_s() >= 31


# --------------------------------------------------------------------------- old versions
def test_a_version_is_read_by_its_offset(s: _Setup) -> None:
    s.log.transaction(T, version(1), version(2, "second"))
    s.log.transaction(T, version(3))
    reader = s.start()
    found = VersionRecord(**reader.read_version("r", 2))
    assert (found.version, found.note, found.document) == (2, "second", {"id": "r", "n": 2})
    assert reader.read_version("r", 3)["operation"] == "op3"
    assert reader.read_version("r", 1)["version"] == 1
    assert len(s.log.consumers) == 3  # the start, the reader, and one for all versions
    # the next jump waits for the request that follows a record: 100 versions took over 10 s
    waits = [c.conf["fetch.wait.max.ms"] for c in s.log.consumers]
    assert waits[1] == 100 and waits[2] <= 10
    with pytest.raises(VersionNotFound):
        reader.read_version("r", 4)


def test_a_version_that_moved_is_found_at_its_new_place(s: _Setup) -> None:
    s.log.transaction(T, version(1, "old"))
    reader = s.start()
    stop = s.log.stop_at("poll")  # the reader does not see what comes now for a moment
    assert stop.reached.wait(5)
    s.log.transaction(T, version(1, "new"))
    s.log.compact(T)
    assert reader.read_version("r", 1)["note"] == "new"


@pytest.mark.parametrize("how", ["hang", "error"])
def test_reading_a_version_is_bounded_and_the_client_replaced(s: _Setup, how: str) -> None:
    s.log.transaction(T, version(1))
    reader = s.start(timeout_s=0.2)
    make = s.log.consumer
    broken = [True]

    def consumer(conf: dict[str, Any]) -> Any:
        client = make(conf)
        if broken[0]:
            client.poll = _hang if how == "hang" else _refuse  # type: ignore[method-assign]
        return client

    reader._new_consumer = consumer
    started = time.monotonic()
    with pytest.raises(ConfigUnavailableError, match="version 1 of rule 'r'"):
        reader.read_version("r", 1)
    assert time.monotonic() - started < 5
    broken[0] = False
    assert reader.read_version("r", 1)["version"] == 1
    assert reader.hung == (1 if how == "hang" else 0)


def test_the_time_to_read_a_version_can_be_shorter(s: _Setup) -> None:
    s.log.transaction(T, version(1))
    reader = s.start(timeout_s=30)
    assert reader.read_version("r", 1, 5)["version"] == 1
    reader._new_consumer = lambda conf: _refuse(0)
    reader._version_client = None
    started = time.monotonic()
    with pytest.raises(ConfigUnavailableError):
        reader.read_version("r", 1, 0.2)
    assert time.monotonic() - started < 10


def _hang(timeout: float) -> None:
    time.sleep(2)


def _refuse(timeout: float) -> None:
    raise kafka_error(-195, "_TRANSPORT")


# --------------------------------------------------------------------------- the end
def test_stop_ends_the_threads_and_closes_the_clients(s: _Setup) -> None:
    s.log.transaction(T, version(1))
    reader = s.start()
    reader.read_version("r", 1)
    reader.stop()
    until(lambda: all(c.closed for c in s.log.consumers))
    assert not any(t.is_alive() for t in reader._threads)
    assert not reader.wait_for(99, 20)
    with pytest.raises(ConfigUnavailableError):
        reader.read_version("r", 1)


# --------------------------------------------------------------------------- the fake itself
def test_the_fake_fences_the_older_writer() -> None:
    log = FakeLog()
    log.create(T)
    conf = {"transactional.id": "w"}
    a, b = log.producer(conf), log.producer(conf)
    offsets: list[int] = []

    def write(producer: Any, value: bytes) -> None:
        producer.begin_transaction()
        producer.produce(T, value, b"k", on_delivery=lambda e, m: offsets.append(m.offset()))
        producer.flush(1)

    a.init_transactions(1)
    write(a, b"a")
    b.init_transactions(1)
    write(b, b"b")
    with pytest.raises(Exception, match="_FENCED"):
        a.commit_transaction(1)
    assert log.committed(T) == []
    b.commit_transaction(1)
    assert log.committed(T) == [(b"k", b"b")] and offsets == [0, 2] and log.end_of(T) == 4
    with pytest.raises(Exception, match="_FATAL"):
        a.produce(T, b"a", b"k")

    write(b, b"late")
    log.expire("w")
    with pytest.raises(Exception, match="_FENCED"):
        b.commit_transaction(1)

    c = log.producer(conf)
    c.init_transactions(1)
    log.fail_at("commit", kafka_error(-185, "_TIMED_OUT"), done=True)
    write(c, b"c")
    with pytest.raises(Exception, match="_TIMED_OUT"):
        c.commit_transaction(1)
    assert log.committed(T)[-1] == (b"k", b"c")


def test_the_barrier_of_a_writer_is_reached(s: _Setup) -> None:
    """One change as in 6.3 of the design, over the same log."""
    reader = s.start()
    producer = s.log.producer({"transactional.id": "w"})
    producer.init_transactions(1)
    producer.begin_transaction()
    stored: list[int] = []
    producer.produce(T, encode_value(Barrier("op")), BARRIER[0], on_delivery=lambda e, m: stored.append(m.offset()))  # fmt: skip
    producer.flush(1)
    assert reader.wait_for(stored[0], 5) and "op" not in s.state.operations
    producer.commit_transaction(1)
    assert reader.wait_for(stored[0] + 2, 5) and "op" in s.state.operations

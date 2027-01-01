"""``ConfigWriter`` over a fake log with transactions."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator, Mapping
from typing import Any

import pytest

from patternstudio.api.config_reader import ConfigFollower
from patternstudio.api.config_records import (
    FORMAT,
    ConfigState,
    Key,
    Meta,
    RuleHead,
    encode_key,
)
from patternstudio.api.config_writer import (
    TRANSACTION_TIMEOUT_MS,
    ConfigWriter,
    Draft,
    OutcomeUnknown,
    RecordTooLarge,
    RulesBusy,
    WriterUnavailable,
    Written,
)
from patternstudio.api.streams import StreamSchema
from patternstudio.runtime.kafka import KAFKA_ERROR_CODES

from .fake_log import BOOTSTRAP, FENCED, FakeLog, LogError, kafka_error

T, R = "cfg", "rules"
TXN_ID = f"{T}-writer"
FORGOTTEN = 49  # INVALID_PRODUCER_ID_MAPPING
RULE = b'{"id":"r"}'
TIMED_OUT = kafka_error(KAFKA_ERROR_CODES["_TIMED_OUT"], "_TIMED_OUT", retriable=True)


def until(condition: Callable[[], bool], what: str = "") -> None:
    deadline = time.monotonic() + 20
    while not condition():
        assert time.monotonic() < deadline, f"did not happen: {what}"
        time.sleep(0.005)


class _Producer:
    """The fake producer. Notes each call by what it is for, and does what the test wants first."""

    def __init__(self, conf: dict[str, Any], setup: _Setup) -> None:
        self._real = setup.log.producer(conf)
        self._setup = setup

    def init_transactions(self, timeout: float) -> None:
        self._setup.called("init")
        self._real.init_transactions(timeout)

    def list_topics(self, topic: str, timeout: float) -> Any:
        self._setup.asked.append((topic, "init" in self._setup.calls))
        self._setup.called("metadata", note=False)
        return self._real.list_topics(topic, timeout)

    def begin_transaction(self) -> None:
        self._setup.called("begin")
        self._real.begin_transaction()

    def produce(self, topic: str, **kw: Any) -> None:
        name = "rule" if topic == R else "barrier" if kw["key"] == b'["barrier"]' else "config"
        self._setup.called(name)
        self._real.produce(topic, **kw)

    def flush(self, timeout: float) -> int:
        self._setup.called("flush", note=False)
        return self._real.flush(timeout)

    def commit_transaction(self, timeout: float) -> None:
        self._setup.called("commit")
        self._real.commit_transaction(timeout)

    def abort_transaction(self, timeout: float) -> None:
        self._setup.called("abort")
        self._real.abort_transaction(timeout)

    def poll(self, timeout: float) -> int:
        return self._real.poll(timeout)

    def purge(self) -> None:
        self._real.purge()


class _Reader(ConfigFollower):
    calls: list[str]

    def wait_for(self, position: int, timeout_s: float) -> bool:
        # the barrier hides itself and what follows it, until the commit
        self.calls.append("read to end" if "commit" in self.calls else "read to barrier")
        return super().wait_for(position, timeout_s)


class _Setup:
    def __init__(self) -> None:
        self.log = FakeLog()
        self.log.create(T)
        self.log.create(R)
        self.calls: list[str] = []
        self.asked: list[tuple[str, bool]] = []  # metadata of a topic, and whether after an init
        self.runs = 0
        self._first: dict[str, list[tuple[int, Callable[[], None]]]] = {}
        self._blocked = threading.Event()
        self.state = ConfigState()
        self.reader = _Reader(
            *(BOOTSTRAP, T, self.state),
            look=self.log.probe(),
            read_config=self.log.read_config,
            consumer_factory=self.log.consumer,
            timeout_s=2.0,
            grace_s=0.2,
            poll_s=0.02,
            retry_s=0.02,
            fail_after_s=0.0,
            check_every_s=0.02,
        )
        self.reader.calls = self.calls
        self.writer = self.new_writer()

    def new_writer(self, **kw: Any) -> ConfigWriter:
        def producer(conf: dict[str, Any]) -> _Producer:
            return _Producer(conf, self)

        return ConfigWriter(BOOTSTRAP, T, R, self.reader, producer_factory=producer, **kw)

    def called(self, step: str, note: bool = True) -> None:
        if note:
            self.calls.append(step)
        waiting = self._first.get(step, [])
        self._first[step] = [(n - 1, act) for n, act in waiting if n > 1]
        for n, act in waiting:
            if n == 1:
                act()

    def before(self, step: str, act: Callable[[], None], nth: int = 1) -> None:
        """``act`` before the ``nth`` call of ``step`` from now on."""
        self._first.setdefault(step, []).append((nth, act))

    def hang(self) -> None:
        self._blocked.wait(60)

    def release(self) -> None:
        self._blocked.set()
        self.log.release_all()

    def other_writer(self, *names: str) -> None:
        """Another instance: takes the id over, and makes a change with each name."""
        other = self.log.producer({"transactional.id": TXN_ID})
        other.init_transactions(1)
        for name in names:
            other.begin_transaction()
            other.produce(T, b'{"fields":{},"description":""}', encode_key(("stream", name)))
            other.commit_transaction(1)

    def work(self, name: str = "ours") -> Callable[[ConfigState, str], tuple[str, Draft]]:
        """Deploys rule r and adds a stream, so that both topics are written."""

        def work(state: ConfigState, operation: str) -> tuple[str, Draft]:
            self.runs += 1
            self.calls.append("work")
            return f"run {self.runs}", Draft([("r", RULE)], lambda _: [stream(name)])

        return work

    def run(self, name: str = "ours", timeout_s: float = 5.0) -> Written[str]:
        return self.writer.run(self.work(name), timeout_s)

    def visible(self) -> list[str]:
        """The streams whose records are committed, in the order of the topic."""
        prefix = b'["stream","'
        keys = [key for key, _ in self.log.committed(T) if key is not None]
        return [key[len(prefix) : -2].decode() for key in keys if key.startswith(prefix)]

    def inits(self) -> int:
        return self.calls.count("init")


def stream(name: str) -> tuple[Key, Any]:
    return ("stream", name), StreamSchema({}, "")


@pytest.fixture
def s() -> Iterator[_Setup]:
    setup = _Setup()
    setup.reader.start()
    assert setup.reader.wait_loaded(20)
    yield setup
    setup.release()
    setup.writer.close()
    setup.reader.stop()


# --------------------------------------------------------------------------- one change
def test_order_of_one_change(s: _Setup) -> None:
    s.run()
    assert s.calls == [
        *("init", "begin", "barrier", "read to barrier", "work"),
        *("rule", "config", "commit", "read to end"),
    ]


def test_second_change_makes_no_new_producer(s: _Setup) -> None:
    s.run("a")
    s.run("b")
    assert s.inits() == 1 and s.visible() == ["a", "b"]
    assert set(s.state.streams()) == {"a", "b"}


def test_the_topics_are_known_before_others_are_fenced(s: _Setup) -> None:
    """Else the first record of each topic waits for a second in the client, in a transaction."""
    s.run("a")
    s.run("b")
    assert s.asked == [(T, False), (R, False)]


def test_config_position(s: _Setup) -> None:
    s.run("a")
    end = s.log.end_of(T)
    written = s.run("b")
    assert written.value == "run 2"
    assert written.config_position == end + 2 == s.log.end_of(T) - 1  # barrier, record, marker
    assert written.rules_position == s.log.end_of(R) - 1
    assert s.state.position >= written.config_position


def test_a_change_without_a_rule_has_no_rules_position(s: _Setup) -> None:
    written = s.writer.run(lambda _, op: (1, Draft([], lambda _: [stream("a")])), 5)
    assert written.rules_position is None and s.log.end_of(R) == 0 and s.visible() == ["a"]


def test_the_records_get_the_offsets_of_the_rules(s: _Setup) -> None:
    s.run()
    got: list[Mapping[str, int]] = []

    def config(offsets: Mapping[str, int]) -> list[tuple[Key, Any]]:
        got.append(dict(offsets))
        return [stream("a")]

    end = s.log.end_of(R)
    s.writer.run(lambda _, op: (None, Draft([("x", RULE), ("y", None)], config)), 5)
    assert got == [{"x": end, "y": end + 1}]
    assert s.log.committed(R)[-2:] == [(b"x", RULE), (b"y", None)]


def test_work_sees_everything_that_was_committed_before(s: _Setup) -> None:
    s.run("a")
    s.other_writer("b", "c")
    seen: list[set[str]] = []

    def work(state: ConfigState, operation: str) -> tuple[None, Draft]:
        seen.append(set(state.streams()))
        return None, Draft([], lambda _: [stream("d")])

    s.writer.run(work, 5)
    assert seen == [{"a", "b", "c"}]


def test_the_barrier_carries_the_operation_id(s: _Setup) -> None:
    ids: list[str] = []

    def work(state: ConfigState, operation: str) -> tuple[None, Draft]:
        assert operation not in state.operations
        ids.append(operation)
        return None, Draft([], lambda _: [(("stream", "a"), None)])  # a deletion has no id

    s.writer.run(work, 5)
    s.writer.run(work, 5)
    assert len(set(ids)) == 2 and set(ids) <= set(s.state.operations)


def test_work_without_a_draft_writes_nothing(s: _Setup) -> None:
    written = s.writer.run(lambda state, op: ("as it was", None), 5)
    assert written == Written("as it was", 0, None)
    assert s.log.committed(T) == [] and s.calls[-1] == "abort"
    s.run()
    assert s.inits() == 1


def test_settings_of_the_producer(s: _Setup) -> None:
    mine = {"socket.timeout.ms": 60_000, "message.timeout.ms": 300_000, "partitioner": "random"}
    s.writer = s.new_writer(client_config={**mine, "ssl.ca.location": "ca.pem"})
    s.run()
    conf = s.log.producers[-1].conf
    assert conf["transactional.id"] == TXN_ID and conf["bootstrap.servers"] == BOOTSTRAP
    assert conf["transaction.timeout.ms"] == TRANSACTION_TIMEOUT_MS == 10_000
    assert conf["socket.timeout.ms"] == conf["message.timeout.ms"] == 10_000
    assert conf["enable.idempotence"] is True and conf["acks"] == "all"
    assert conf["partitioner"] == "consistent" and conf["ssl.ca.location"] == "ca.pem"
    s.new_writer(client_config={"socket.timeout.ms": 3000}).run(s.work("b"), 5)
    assert s.log.producers[-1].conf["socket.timeout.ms"] == 3000


# --------------------------------------------------------------------------- errors of the change
@pytest.mark.parametrize("where", ["work", "config", "value"])
def test_error_in_work_aborts(s: _Setup, where: str) -> None:
    def fail(_: object) -> list[tuple[Key, Any]]:
        raise LookupError("no such rule")

    def work(state: ConfigState, operation: str) -> tuple[None, Draft]:
        if where == "work":
            fail(None)
        bad: Any = [(("stream", "a"), object())]
        return None, Draft([("r", RULE)], fail if where == "config" else lambda _: bad)

    with pytest.raises(TypeError if where == "value" else LookupError):
        s.writer.run(work, 5)
    assert s.calls[-1] == "abort"
    assert s.log.committed(T) == [] and s.log.committed(R) == []
    s.run()
    assert s.inits() == 1 and s.visible() == ["ours"]


def test_the_error_of_work_wins_over_that_of_the_abort(s: _Setup) -> None:
    def work(state: ConfigState, operation: str) -> tuple[None, None]:
        raise LookupError("no such rule")

    s.log.fail_at("abort", TIMED_OUT)
    with pytest.raises(LookupError):
        s.writer.run(work, 5)
    s.run()
    assert s.inits() == 2 and s.visible() == ["ours"]


@pytest.mark.parametrize("answers", [False, True])
def test_work_that_saw_a_newer_change_runs_again(s: _Setup, answers: bool) -> None:
    """Fenced while it works: what it says is about a mixture of two states."""

    def work(state: ConfigState, operation: str) -> tuple[int, None]:
        s.runs += 1
        if s.runs == 1:
            s.other_writer("theirs")
            until(lambda: "theirs" in state.streams())
            if not answers:
                raise LookupError("a mixture")
        return s.runs, None

    assert s.writer.run(work, 5).value == 2


def test_too_large_is_told_at_once(s: _Setup) -> None:
    s.log.create("small", max_message_bytes="100")
    s.writer = ConfigWriter(
        BOOTSTRAP, T, "small", s.reader, producer_factory=lambda conf: _Producer(conf, s)
    )
    secret = b"s3cret" * 20

    def work(state: ConfigState, operation: str) -> tuple[None, Draft]:
        s.runs += 1
        return None, Draft([("r", secret)], lambda _: [stream("a")])

    began = time.monotonic()
    with pytest.raises(RecordTooLarge, match="120 bytes.*'small'") as error:
        s.writer.run(work, 5)
    assert s.runs == 1 and time.monotonic() - began < 2 and "s3cret" not in str(error.value)
    assert s.log.committed(T) == [] and s.log.committed("small") == []
    s.writer.run(lambda _, op: (None, Draft([("r", b"{}")], lambda _: [stream("b")])), 5)
    assert s.visible() == ["b"] and s.log.committed("small") == [(b"r", b"{}")]


def test_a_config_record_that_the_client_refuses(s: _Setup) -> None:
    def refuse() -> None:
        raise kafka_error(KAFKA_ERROR_CODES["MSG_SIZE_TOO_LARGE"], "MSG_SIZE_TOO_LARGE")

    s.before("config", refuse)
    with pytest.raises(RecordTooLarge, match="'cfg'"):
        s.run()
    assert s.runs == 1 and s.log.committed(R) == []
    s.run()
    assert s.visible() == ["ours"]


# --------------------------------------------------------------------------- other writers
STEPS = ["begin", "barrier", "rule", "config", "commit"]


@pytest.mark.parametrize("step", STEPS)
def test_fenced_at_each_step_starts_again(s: _Setup, step: str) -> None:
    s.run("first")
    s.runs = 0
    s.before(step, s.other_writer)
    written = s.run()
    late = step in ("rule", "config", "commit")  # work had run already
    assert s.runs == (2 if late else 1) and written.value == f"run {s.runs}"
    assert s.visible() == ["first", "ours"] and len(s.log.committed(R)) == 2


@pytest.mark.parametrize("step", STEPS)
def test_a_change_of_the_other_writer_stays(s: _Setup, step: str) -> None:
    s.run("first")
    s.before(step, lambda: s.other_writer("theirs"))
    s.run()
    assert s.visible() == ["first", "theirs", "ours"]
    assert set(s.state.streams()) == {"first", "theirs", "ours"}


def test_fenced_until_the_time_is_up(s: _Setup) -> None:
    def again() -> None:
        s.other_writer()
        s.before("barrier", again)

    s.before("barrier", again)
    began = time.monotonic()
    with pytest.raises(RulesBusy):
        s.run(timeout_s=1.5)
    assert 0.9 < time.monotonic() - began <= 2.0
    assert s.runs == 0 and s.log.committed(T) == [] and s.inits() > 2


@pytest.mark.parametrize("code", [FENCED, FORGOTTEN])
def test_the_reason_is_asked_for_when_records_are_thrown_away(s: _Setup, code: int) -> None:
    def refuse() -> None:
        s.log.refuse(kafka_error(code, "WHY", abort=True))
        s.before("barrier", refuse)

    s.before("barrier", refuse)
    with pytest.raises(RulesBusy, match="WHY"):
        s.run(timeout_s=0.6)
    assert s.log.committed(T) == []


def test_changes_of_one_instance_wait_for_each_other(s: _Setup) -> None:
    s.before("commit", s.hang)
    thread = threading.Thread(target=lambda: s.run("a", 4))
    thread.start()
    until(lambda: "commit" in s.calls)
    began = time.monotonic()
    with pytest.raises(RulesBusy, match="this instance"):
        s.run("b", 0.2)
    assert time.monotonic() - began < 1
    s.release()
    thread.join(20)
    s.run("c")
    assert s.visible() == ["a", "c"]


def test_many_threads_and_two_writers(s: _Setup) -> None:
    writers = [s.writer, s.new_writer()]
    failed: list[BaseException] = []

    def count(state: ConfigState, operation: str) -> tuple[int, Draft]:
        n = len(state.streams()) + 1
        return n, Draft([("r", b"%d" % n)], lambda _: [stream(f"s{n:03}")])

    def change(writer: ConfigWriter) -> None:
        try:
            for _ in range(5):
                writer.run(count, 60)
        except BaseException as exc:  # noqa: BLE001
            failed.append(exc)

    threads = [threading.Thread(target=change, args=(w,)) for w in writers * 2]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(100)
    assert not failed
    assert s.visible() == [f"s{n:03}" for n in range(1, 21)]
    assert [value for _, value in s.log.committed(R)] == [b"%d" % n for n in range(1, 21)]
    writers[1].close()


# --------------------------------------------------------------------------- unknown results
def test_commit_without_answer_but_done(s: _Setup) -> None:
    s.log.fail_at("commit", TIMED_OUT, done=True)
    written = s.run()
    assert s.runs == 1 and s.visible() == ["ours"] and s.inits() == 2
    # the offsets of the commit without an answer
    assert (written.value, written.config_position, written.rules_position) == ("run 1", 2, 1)


def test_commit_without_answer_and_not_done(s: _Setup) -> None:
    s.log.fail_at("commit", TIMED_OUT)
    written = s.run()
    assert s.runs == 2 and s.visible() == ["ours"] and written.value == "run 2"
    assert len(s.log.committed(R)) == 1


def test_fenced_after_a_commit_whose_answer_was_lost(s: _Setup) -> None:
    s.log.fail_at("commit", kafka_error(FENCED, "_FENCED", fatal=True), done=True)
    s.run()
    assert s.runs == 1 and s.visible() == ["ours"]


def test_a_deletion_is_found_by_its_barrier(s: _Setup) -> None:
    s.run("a")
    s.log.fail_at("commit", TIMED_OUT, done=True)
    runs: list[str] = []

    def work(state: ConfigState, operation: str) -> tuple[None, Draft]:
        runs.append(operation)
        return None, Draft([], lambda _: [(("stream", "a"), None)])

    s.writer.run(work, 5)
    assert len(runs) == 1 and s.state.streams() == {}


@pytest.mark.parametrize("done", [False, True])
def test_time_is_up_with_unknown_result(s: _Setup, done: bool) -> None:
    def no_answer() -> None:
        s.log.fail_at("init", TIMED_OUT)
        s.before("init", no_answer)

    s.before("init", no_answer, nth=2)
    s.log.fail_at("commit", TIMED_OUT, done=done)
    began = time.monotonic()
    with pytest.raises(OutcomeUnknown):
        s.run(timeout_s=1)
    assert time.monotonic() - began <= 2 and s.runs == 1
    assert s.visible() == (["ours"] if done else [])


def test_an_unknown_result_that_was_settled_is_not_unknown(s: _Setup) -> None:
    """The first commit is known to have failed when the time is up."""
    s.log.fail_at("commit", TIMED_OUT)

    def again() -> None:
        s.other_writer()
        s.before("rule", again)

    s.before("rule", again, nth=2)
    with pytest.raises(RulesBusy):
        s.run(timeout_s=2)
    assert s.log.committed(T) == []


# --------------------------------------------------------------------------- broken clients
CALLS = {"begin": 1, "barrier": 1, "flush": 1, "rule": 1, "config": 1, "commit": 1}


@pytest.mark.parametrize("call", ["metadata", "init", *CALLS, "second flush", "third flush"])
def test_every_call_that_hangs(s: _Setup, call: str) -> None:
    timeout_s = 0.6
    step = call.split()[-1]
    s.before(step, s.hang, nth={"second flush": 2, "third flush": 3}.get(call, 1))
    began = time.monotonic()
    with pytest.raises(OutcomeUnknown if call == "commit" else WriterUnavailable):
        s.run("lost", timeout_s)
    assert time.monotonic() - began <= timeout_s + 1
    assert s.writer.hung == 1
    s.run()
    assert s.inits() == (1 if call == "metadata" else 2) and s.visible() == ["ours"]


def test_an_abort_that_hangs(s: _Setup) -> None:
    s.before("abort", s.hang)
    began = time.monotonic()
    assert s.writer.run(lambda state, op: ("kept", None), 0.6).value == "kept"
    assert time.monotonic() - began <= 1.6
    s.run()
    assert s.inits() == 2 and s.visible() == ["ours"]


@pytest.mark.parametrize("call", list(CALLS))
def test_there_is_time_left_after_a_call_that_hangs(s: _Setup, call: str) -> None:
    s.before(call, s.hang)
    s.run(timeout_s=4)
    assert s.visible() == ["ours"] and s.inits() == 2


def test_a_broker_that_does_not_answer(s: _Setup) -> None:
    def fail() -> None:
        s.log.fail_at("init", TIMED_OUT)
        s.before("init", fail)

    s.before("init", fail)
    with pytest.raises(WriterUnavailable, match="_TIMED_OUT"):
        s.run(timeout_s=0.7)


def test_metadata_that_does_not_come_names_the_topic(s: _Setup) -> None:
    def fail() -> None:
        s.before("metadata", fail)
        raise TIMED_OUT

    s.before("metadata", fail)
    with pytest.raises(WriterUnavailable, match="topic 'cfg': _TIMED_OUT"):
        s.run(timeout_s=0.5)


def test_a_missing_permission_is_told_at_once(s: _Setup) -> None:
    code = KAFKA_ERROR_CODES["TOPIC_AUTHORIZATION_FAILED"]
    s.before("rule", lambda: s.log.refuse(kafka_error(code, "TOPIC_AUTHORIZATION", abort=True)))
    began = time.monotonic()
    with pytest.raises(WriterUnavailable, match="needs Write on topic 'rules'"):
        s.run()
    assert time.monotonic() - began < 2

    code = KAFKA_ERROR_CODES["TRANSACTIONAL_ID_AUTHORIZATION_FAILED"]
    s.log.fail_at("init", kafka_error(code, "TXN_AUTHORIZATION"))
    with pytest.raises(WriterUnavailable, match=f"needs Write on transactional id '{TXN_ID}'"):
        s.run()


def test_the_transaction_of_a_failed_change_does_not_stay_open(s: _Setup) -> None:
    s.before("rule", lambda: s.log.fail_at("flush", TIMED_OUT))
    with pytest.raises(WriterUnavailable):
        s.run(timeout_s=0.04)
    until(lambda: s.log.end_of(T) == 2, "the marker of the abort")


# --------------------------------------------------------------------------- the reader
def test_a_reader_that_does_not_follow(s: _Setup) -> None:
    s.reader.stop()
    with pytest.raises(WriterUnavailable):
        s.run()
    assert s.calls == []  # nobody else is disturbed


def test_a_reader_that_is_late_at_the_end_is_no_failure(s: _Setup) -> None:
    s.before("commit", s.reader.stop)
    assert s.run(timeout_s=1).value == "run 1"
    assert s.visible() == ["ours"]


def test_a_topic_that_was_created_again_is_refused(s: _Setup) -> None:
    s.other_writer("a", "b", "c")
    until(lambda: s.state.position == 6)

    def create() -> None:
        s.log.delete(T)
        s.log.create(T)

    s.before("barrier", create)
    with pytest.raises(WriterUnavailable, match="created again"):
        s.run()
    assert s.runs == 0 and s.log.committed(T) == []


def test_a_newer_format_stops_the_changes(s: _Setup) -> None:
    meta = Meta(FORMAT, ("user",), "events", "rules", "main", False, None, None, "00ff00ff00ff00ff")
    s.writer.run(lambda _, op: (None, Draft([], lambda _: [(("meta",), meta)])), 5)
    s.log.transaction(T, (b'["meta"]', b'{"format":%d}' % (FORMAT + 1)))
    until(lambda: s.reader.problem() is not None)
    with pytest.raises(WriterUnavailable, match="format"):
        s.run()


# --------------------------------------------------------------------------- the end
def test_close(s: _Setup) -> None:
    s.run()
    s.writer.close()
    with pytest.raises(WriterUnavailable, match="closed"):
        s.run("late")
    assert s.visible() == ["ours"] and s.inits() == 1


def test_close_ends_a_change_that_waits(s: _Setup) -> None:
    def again() -> None:
        s.other_writer()
        s.before("barrier", again)

    s.before("barrier", again)
    failed: list[Exception] = []

    def run() -> None:
        try:
            s.run(timeout_s=30)
        except WriterUnavailable as exc:
            failed.append(exc)

    thread = threading.Thread(target=run)
    thread.start()
    until(lambda: s.inits() > 1)
    s.writer.close()
    thread.join(3)
    assert failed


def test_an_idle_client_is_served(s: _Setup) -> None:
    s.writer.serve()  # there is none yet
    s.run("a")
    producer = s.log.producers[-1]

    def broken(timeout: float = 0) -> int:
        raise kafka_error(FENCED, "_FENCED", fatal=True)

    producer.poll = broken  # type: ignore[method-assign]
    s.writer.serve()
    s.run("b")
    assert s.inits() == 2 and s.visible() == ["a", "b"]


def test_a_takeover_is_no_error_in_the_log(s: _Setup, caplog: pytest.LogCaptureFixture) -> None:
    s.run("a")
    conf = s.log.producers[-1].conf
    caplog.set_level("DEBUG")
    caplog.clear()
    # the lines of librdkafka 2.15.1, as confluent-kafka logs them
    fenced = "Fatal error: Local: This instance has been fenced by a newer instance: Failed to add"
    conf["logger"].critical("%s [%s] %s", "FATAL", "rdkafka#producer-7", fenced)
    conf["error_cb"](LogError(FENCED, "_FENCED", True))
    assert caplog.records == []
    for n in (7, 8):  # one line of a kind, whichever producer it is
        conf["logger"].error("%s [%s] %s", "FAIL", f"rdkafka#producer-{n}", "refused")
        conf["error_cb"](LogError(-195, "_TRANSPORT"))
    assert [r.getMessage() for r in caplog.records] == [
        "FAIL [rdkafka#producer-7] refused",
        "config producer error: _TRANSPORT _TRANSPORT happened",
    ]


CONCURRENT = kafka_error(51, "CONCURRENT_TRANSACTIONS", retriable=True)
TRANSPORT = kafka_error(KAFKA_ERROR_CODES["_TRANSPORT"], "_TRANSPORT")


@pytest.mark.parametrize(
    ("fenced", "then", "error"),
    [
        (True, CONCURRENT, RulesBusy),  # the transaction of the other writer is being ended
        (False, CONCURRENT, WriterUnavailable),  # it may be one of this instance
        (True, TRANSPORT, WriterUnavailable),
    ],
)
def test_the_last_failure_decides(
    s: _Setup, fenced: bool, then: Exception, error: type[Exception]
) -> None:
    def fail() -> None:
        s.log.fail_at("init", then)
        s.before("init", fail)

    if fenced:
        s.run("a")
        s.before("barrier", s.other_writer)
    s.before("init", fail)
    with pytest.raises(error) as told:
        s.run(timeout_s=0.8)
    assert ("other writers" in str(told.value)) == (error is RulesBusy)


def test_a_fence_during_init_is_not_a_slow_change(s: _Setup) -> None:
    now = [0.0]
    s.writer = s.new_writer(monotonic=lambda: time.monotonic() + now[0])
    s.run("a")
    now[0] = 100  # idle since the last transaction
    s.writer._drop()

    def fail() -> None:
        s.log.fail_at("init", kafka_error(90, "PRODUCER_FENCED", fatal=True))
        s.before("init", fail)

    s.before("init", fail)
    with pytest.raises(RulesBusy, match="PRODUCER_FENCED"):
        s.run(timeout_s=0.8)


@pytest.mark.parametrize("step", ["rule", "work"])
def test_a_transaction_that_took_too_long(s: _Setup, step: str) -> None:
    now = [0.0]
    s.writer = s.new_writer(monotonic=lambda: time.monotonic() + now[0])

    def expire() -> None:
        now[0] += 10.5
        s.log.expire(TXN_ID)
        if step == "work":
            until(lambda: s.state.position > 0)

    def work(state: ConfigState, operation: str) -> tuple[None, Draft]:
        if step == "work":
            expire()
        return None, Draft([("r", RULE)], lambda _: [stream("a")])

    if step == "rule":
        s.before("rule", expire)
    with pytest.raises(WriterUnavailable, match="longer than the 10 s"):
        s.writer.run(work, 10.5)  # the time is up as well
    assert s.log.committed(T) == [] == s.log.committed(R)


# --------------------------------------------------------------------------- the rules topic
def deploy(rule_id: str) -> Callable[[ConfigState, str], tuple[int, Draft]]:
    def work(state: ConfigState, operation: str) -> tuple[int, Draft]:
        def config(offsets: Mapping[str, int]) -> list[tuple[Key, Any]]:
            head = RuleHead(
                rule_id, "", True, 1, 1, 1, 1, offsets[rule_id], {"id": rule_id}, operation
            )
            return [(("rule", rule_id), head)]

        return 1, Draft([(rule_id, RULE)], config)

    return work


@pytest.mark.parametrize("document", [RULE, None])
def test_a_rules_topic_that_was_created_again_is_refused(s: _Setup, document: bytes | None) -> None:
    for name in ("a", "b"):
        s.writer.run(deploy(name), 5)
    s.log.delete(R)
    s.log.create(R)
    s.log.append(R, b"x", RULE)
    s.log.append(R, b"x", RULE)  # the next offset is 2, which rule b has
    assert s.state.newest_rules_offset() == 2
    before = s.log.committed(T)
    with pytest.raises(
        WriterUnavailable, match="'rules' was deleted and created again, or got more partitions"
    ):
        s.writer.run(lambda _, op: (None, Draft([("c", document)], lambda _: [stream("c")])), 5)
    assert s.log.committed(T) == before and len(s.log.committed(R)) == 2
    # the refused record took an offset too, so the next ones would pass
    end = s.log.end_of(R)
    for _ in range(5):
        with pytest.raises(WriterUnavailable, match="created again"):
            s.run()
    assert s.log.committed(T) == before and s.log.end_of(R) <= end + 1  # the marker of the abort


def test_a_takeover_after_the_rules_were_stored_is_no_new_topic(
    s: _Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The state names a rule of the other writer then, and its offset is the higher one."""
    s.writer.run(deploy("a"), 5)
    other = s.new_writer()
    real = s.writer._store
    taken: list[int] = []

    def store(change: Any, topic: str, records: Any, **kw: Any) -> list[int]:
        offsets = real(change, topic, records, **kw)
        if topic == R and not taken:
            other.run(deploy("theirs"), 5)
            taken.extend(offsets)
            assert s.state.newest_rules_offset() > max(offsets)
        return offsets

    monkeypatch.setattr(s.writer, "_store", store)
    s.writer.run(deploy("b"), 5)
    s.writer.run(deploy("c"), 5)
    assert taken and [key for key, _ in s.log.committed(R)] == [b"a", b"theirs", b"b", b"c"]
    assert [head.rule_id for head in s.state.rules()] == ["a", "b", "c", "theirs"]
    other.close()


def test_a_missing_topic_is_named_and_never_created(s: _Setup) -> None:
    s.log.delete(R)
    with pytest.raises(WriterUnavailable, match="topic 'rules'.*UNKNOWN_TOPIC"):
        s.run(timeout_s=0.6)
    assert s.log.producers[-1].conf["allow.auto.create.topics"] is False
    assert "init" not in s.calls  # nobody was disturbed
    s.log.create(R)
    s.run()
    assert s.visible() == ["ours"]


# --------------------------------------------------------------------------- commits for a reason
@pytest.mark.parametrize("earlier", [False, True])
@pytest.mark.parametrize("answer", ["ok", "hangs", "timeout"])
def test_a_commit_after_a_lost_record_that_succeeds(s: _Setup, answer: str, earlier: bool) -> None:
    """The client promises that it cannot. If it did, the change is there in part: it must not be
    made a second time, nor be called a success, not even if a commit before it was unknown."""

    def succeed() -> None:
        real = s.log.producers[-1]
        real._failed = None
        if answer == "timeout":
            s.log.fail_at("commit", TIMED_OUT, done=True)
        elif answer == "hangs":
            real.commit_transaction(1)
            s.hang()

    lost = kafka_error(KAFKA_ERROR_CODES["_MSG_TIMED_OUT"], "_MSG_TIMED_OUT", abort=True)
    if earlier:
        s.log.fail_at("commit", TIMED_OUT)
    nth = 2 if earlier else 1
    s.before("config", lambda: s.log.refuse(lost), nth=nth)
    s.before("commit", succeed, nth=nth)
    with pytest.raises(OutcomeUnknown):
        s.run()
    assert s.runs == nth and len(s.log.committed(R)) == 1


def test_a_lost_record_is_written_again(s: _Setup) -> None:
    lost = kafka_error(KAFKA_ERROR_CODES["_MSG_TIMED_OUT"], "_MSG_TIMED_OUT", abort=True)
    s.before("config", lambda: s.log.refuse(lost))
    s.run()
    assert s.runs == 2 and s.visible() == ["ours"] and len(s.log.committed(R)) == 1


def test_a_rules_topic_created_again_takes_nothing_from_any_instance() -> None:
    """Asked before the transaction: nothing is written, not even a record that is aborted, which
    would make the new topic longer than the old one for the others. Here no ``Replica`` makes the
    instances not ready: only the writers refuse."""
    from patternstudio.api.errors import ApiError
    from patternstudio.ir.models import Rule

    from .kafka_changes import RULES, Cluster, rules_follower
    from .live_rules import threshold

    cluster = Cluster()
    readers = []
    try:
        instances = [cluster.instance(timeout_s=2.0) for _ in range(2)]
        for instance in instances:
            reader = rules_follower(cluster.log, check_every_s=60.0)
            reader.start()
            assert reader.wait_loaded(10)
            instance.writer.check_rules_topic_with(reader.same_topic)
            readers.append(reader)
        one, two = instances
        one.do(lambda change: change.rules.create(Rule.model_validate(threshold("a"))))
        cluster.log.delete(RULES)
        cluster.log.create(RULES)
        for n, instance in enumerate((one, two, one, two)):
            rule = Rule.model_validate(threshold(f"b{n}"))
            began = time.monotonic()
            with pytest.raises(ApiError) as refused:
                instance.do(lambda change, rule=rule: change.rules.create(rule))
            assert refused.value.code == "backend_unavailable"
            # at once: tries again would take the whole timeout of 2 s (a loaded machine took 1.14 s)
            assert time.monotonic() - began < 1.5
        assert cluster.log.end_of(RULES) == 0
    finally:
        for reader in readers:
            reader.stop()
        cluster.close()

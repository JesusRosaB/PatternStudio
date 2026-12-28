"""What a worker checks about an events topic before it reads it."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from itertools import pairwise
from pathlib import Path
from typing import Any

import pytest

from patternstudio.runtime import MarkerDone
from patternstudio.runtime.__main__ import EXIT_FAILURE, EXIT_OK, build_parser, run
from patternstudio.runtime.contracts import SourceError
from patternstudio.runtime.topic_checks import (
    MARKER_WAIT_S,
    TimeSetting,
    TopicCheckError,
    check_events_topic,
)

from .fakes import FakeCluster, FakeError, FakeKafkaException, FakeProducer, _rule_json
from .test_runtime_cli import _factories

APPEND = {"message.timestamp.type": "LogAppendTime", "cleanup.policy": "delete"}
CREATE = {"message.timestamp.type": "CreateTime", "cleanup.policy": "delete"}
REFUSED = "TOPIC_AUTHORIZATION_FAILED Broker: Topic authorization failed"


class _Writer:
    """Answers after ``after`` calls of ``serve``; ``"never"``: not at all."""

    def __init__(self, answer: str | None = None, after: int = 2) -> None:
        self.answer, self.after = answer, after
        self.markers: list[tuple[str, int]] = []
        self.waiting: list[MarkerDone] = []

    def write(self, topic: str, partition: int, done: MarkerDone) -> None:
        self.markers.append((topic, partition))
        self.waiting.append(done)

    def serve(self) -> None:
        self.after -= 1
        if self.after <= 0 and self.answer != "never":
            while self.waiting:
                self.waiting.pop()(self.answer, None if self.answer else 7)

    def close(self) -> None: ...


class _Time:
    def __init__(self) -> None:
        self.now = 0.0

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def _check(
    settings: Mapping[str, str] | Exception,
    writer: _Writer | None,
    principal: str = "worker",
    **more: Any,
) -> TimeSetting:
    def read(topic: str) -> Mapping[str, str]:
        assert topic == "e"
        if isinstance(settings, Exception):
            raise settings
        return settings

    time = more.pop("time", None) or _Time()
    return check_events_topic(
        "e", read, writer, principal, sleep=time.sleep, monotonic=lambda: time.now, **more
    )


def test_append_time_is_checked_with_one_marker(caplog: pytest.LogCaptureFixture) -> None:
    writer = _Writer()
    assert _check(APPEND, writer).kind == "append"
    assert writer.markers == [("e", 0)]
    assert not caplog.records


def test_create_time_warns_with_the_command(caplog: pytest.LogCaptureFixture) -> None:
    writer = _Writer()
    assert _check(CREATE, writer).kind == "create"
    assert "kafka-configs" in caplog.text
    assert "message.timestamp.type=LogAppendTime" in caplog.text
    assert "--entity-name e " in caplog.text
    assert "Write" in caplog.text  # which was not checked
    assert writer.markers == []


def test_refused_marker_names_everything() -> None:
    with pytest.raises(TopicCheckError) as caught:
        _check(APPEND, _Writer(REFUSED))
    err = caught.value
    assert str(err) == "topic 'e': no permission for Write (user 'worker'); absences need it"
    assert (err.topic, err.operation, err.principal) == ("e", "Write", "worker")


def test_a_refusal_without_a_login_names_no_user() -> None:
    with pytest.raises(TopicCheckError) as caught:
        _check(APPEND, _Writer(REFUSED), "")
    assert str(caught.value) == "topic 'e': no permission for Write; absences need it"


def test_event_time_mode_writes_no_marker(caplog: pytest.LogCaptureFixture) -> None:
    """``writer`` is None there. Neither the permission nor the setting matters."""
    assert _check(APPEND, None).kind == "append"
    assert _check(CREATE, None).kind == "create"
    assert not caplog.records


@pytest.mark.parametrize(
    "why",
    [
        FakeKafkaException(FakeError(29, "TOPIC_AUTHORIZATION_FAILED")),
        FakeKafkaException(FakeError(-185, "_TIMED_OUT")),
        RuntimeError("no broker"),
        {"cleanup.policy": "delete"},
    ],
    ids=["refused", "timeout", "error", "not told"],
)
def test_unknown_setting_does_not_stop_the_worker(
    why: Any, caplog: pytest.LogCaptureFixture
) -> None:
    writer = _Writer()
    assert _check(why, writer).kind == "unknown"
    [record] = caplog.records
    assert record.levelno == logging.WARNING
    assert "LogAppendTime" in record.getMessage()
    assert writer.markers == []


@pytest.mark.parametrize("answer", ["never", "_MSG_TIMED_OUT Local: Message timed out"])
def test_a_marker_without_an_answer_only_warns(
    answer: str, caplog: pytest.LogCaptureFixture
) -> None:
    """The cluster may be starting."""
    time, beats = _Time(), []
    writer = _Writer(answer, after=5)
    setting = _check(APPEND, writer, time=time, beat=lambda: beats.append(time.now))
    assert setting.kind == "append"
    [record] = caplog.records
    assert "Write" in record.getMessage()
    assert ("timed out" in record.getMessage()) == (answer != "never")
    assert time.now <= MARKER_WAIT_S + 1
    assert max(b - a for a, b in pairwise(beats)) <= 1  # for the watchdog


def test_a_writer_that_raises_only_warns(caplog: pytest.LogCaptureFixture) -> None:
    writer = _Writer()

    def write(*_: Any) -> None:
        raise RuntimeError("no client")

    writer.write = write  # type: ignore[method-assign]
    assert _check(APPEND, writer).kind == "append"
    assert "no client" in caplog.text


def test_a_stop_ends_the_wait() -> None:
    time = _Time()
    _check(APPEND, _Writer("never"), time=time, stop=lambda: time.now > 0)
    assert time.now < 1


def test_the_watchdog_is_told_between_the_questions(caplog: pytest.LogCaptureFixture) -> None:
    time, beats = _Time(), []
    _check(RuntimeError("no broker"), _Writer(), time=time, beat=lambda: beats.append(time.now))
    assert beats == [0, 1, 2]
    assert len(caplog.records) == 1


def test_a_stop_ends_the_questions(caplog: pytest.LogCaptureFixture) -> None:
    time = _Time()
    setting = _check(RuntimeError("no broker"), _Writer(), time=time, stop=lambda: time.now >= 1)
    assert setting.kind == "unknown"
    assert time.now == 1
    assert not caplog.records


@pytest.mark.parametrize("policy", ["compact", "compact,delete", "delete, compact"])
def test_a_compacted_topic_refuses_markers(policy: str) -> None:
    writer = _Writer()
    with pytest.raises(SourceError, match=r"'e' .*cleanup\.policy=delete"):
        _check({**APPEND, "cleanup.policy": policy}, writer)
    assert writer.markers == []


def test_a_compacted_topic_before_the_switch_is_a_warning(caplog: pytest.LogCaptureFixture) -> None:
    assert _check({**CREATE, "cleanup.policy": "compact"}, _Writer()).kind == "create"
    assert "cleanup.policy=delete" in caplog.text


# ------------------------------------------------------------ from the command line
class _Refusing(FakeProducer):
    """Refuses what goes to the events topic ``t``."""

    def poll(self, timeout: float = 0) -> int:
        self._serve()
        return super().poll(timeout)

    def _deliver(self, msg: Any, cb: Any) -> None:
        if msg.topic() == "t":
            self.fail_next, self.fail_code = 1, 29
            cb(FakeError(29, "TOPIC_AUTHORIZATION_FAILED"), None)
            return
        super()._deliver(msg, cb)


def _run(
    tmp_path: Path, settings: dict[str, str], *extra: str, stop_when_asked: bool = False
) -> tuple[int, list[Any], list[str]]:
    cluster = FakeCluster()
    cluster.produce("rules", 0, b"a", _rule_json("a"))
    consumer_factory, _, consumers, _ = _factories(cluster)
    asked: list[str] = []

    def read(topic: str) -> dict[str, str]:
        asked.append(topic)
        return settings

    steps = iter(range(1000))
    argv = ["worker", "--bootstrap", "b:1", "--state-dir", str(tmp_path), "--events", "t=default",
            "--group", "g1", "--rules-topic", "rules", "--producer-config", "sasl.username=eve",
            *extra]  # fmt: skip
    code = run(
        build_parser().parse_args(argv),
        lambda: next(steps) >= 20 or (stop_when_asked and bool(asked)),
        consumer_factory=consumer_factory,
        producer_factory=_Refusing,
        read_config=read,
        idle_sleep=lambda s: None,
    )
    return code, consumers, asked


def test_a_refusal_ends_the_command_before_it_joins_the_group(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    code, consumers, asked = _run(tmp_path, APPEND)
    assert code == EXIT_FAILURE
    assert asked == ["t"]
    assert [c.conf["group.id"] for c in consumers if c.conf["group.id"] == "g1"] == []
    assert "topic 't': no permission for Write (user 'eve')" in caplog.text


def test_create_time_does_not_end_the_command(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    assert _run(tmp_path, CREATE)[0] == EXIT_OK
    assert "message.timestamp.type=LogAppendTime" in caplog.text


def test_a_stop_during_the_check_does_not_join_the_group(tmp_path: Path) -> None:
    code, consumers, asked = _run(tmp_path, CREATE, stop_when_asked=True)
    assert (code, asked) == (EXIT_OK, ["t"])
    assert not any(c.conf["group.id"] == "g1" for c in consumers)


def test_event_time_needs_no_check(tmp_path: Path) -> None:
    code, _, asked = _run(tmp_path, APPEND, "--event-time")
    assert (code, asked) == (EXIT_OK, [])

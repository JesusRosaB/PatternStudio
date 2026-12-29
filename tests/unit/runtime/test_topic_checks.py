"""What a worker checks about an events topic before it reads it."""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from itertools import pairwise
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from patternstudio.runtime import MarkerDone, MemoryBroker
from patternstudio.runtime.__main__ import EXIT_FAILURE, EXIT_OK, build_parser, run
from patternstudio.runtime.contracts import SourceError
from patternstudio.runtime.kafka import _config_reader
from patternstudio.runtime.topic_checks import (
    MARKER_WAIT_S,
    ClusterAnswer,
    Replication,
    TimeSetting,
    TopicCheckError,
    WeakTopic,
    ask_cluster,
    check_durability,
    check_events_topic,
    durability,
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
    tmp_path: Path,
    settings: dict[str, str],
    *extra: str,
    stop_when_asked: bool = False,
    describe: Any = None,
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
        describe=describe,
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


# ------------------------------------------------------------ topics and a lost broker
DENIED = FakeKafkaException(FakeError(29, "TOPIC_AUTHORIZATION_FAILED"))
SILENT = FakeKafkaException(FakeError(-185, "_TIMED_OUT"))


class _Cluster:
    """Answers with ``topics``: (replicas, min.insync.replicas), or why it does not tell."""

    def __init__(self, brokers: int, failures: int = 0, **topics: tuple[int, int] | Exception):
        self.brokers, self.failures = brokers, failures
        self.topics = topics
        self.asked: list[list[str]] = []

    def __call__(self, topics: Sequence[str]) -> ClusterAnswer:
        self.asked.append(list(topics))
        if len(self.asked) <= self.failures:
            raise SILENT
        found = {t: self.topics[t] for t in topics}
        return ClusterAnswer(
            self.brokers,
            {t: v if isinstance(v, Exception) else Replication(*v) for t, v in found.items()},
        )


def _count(cluster: _Cluster, **more: Any) -> int | None:
    return check_durability(list(cluster.topics), cluster, **{"sleep": lambda s: None, **more})


@pytest.mark.parametrize("values", [(1, 1), (3, 1), (2, 2), (1, 2), (3, 3), (5, 5)])
def test_a_weak_topic_is_listed_and_warned_about_once(
    values: tuple[int, int], caplog: pytest.LogCaptureFixture
) -> None:
    cluster = _Cluster(3, e=values, r=(3, 2))
    assert durability(["e", "r", "e"], cluster) == [WeakTopic("e", *values)]
    assert _count(cluster) == 1
    [record] = caplog.records
    text = record.getMessage()
    assert record.levelno == logging.WARNING
    assert f"'e' (replicas {values[0]}, min.insync.replicas {values[1]})" in text
    assert "'r'" not in text


def test_strong_topics_are_not_listed(caplog: pytest.LogCaptureFixture) -> None:
    assert _count(_Cluster(3, e=(3, 2), r=(5, 3))) == 0
    assert not caplog.records


@pytest.mark.parametrize("brokers", [1, 2])
def test_a_small_cluster_has_no_weak_topics(brokers: int, caplog: pytest.LogCaptureFixture) -> None:
    """Nothing could be better there, so what is not known does not matter either."""
    cluster = _Cluster(brokers, e=(1, 1), r=DENIED)
    assert durability(["e", "r"], cluster) == []
    assert _count(cluster) == 0
    assert not caplog.records


def test_a_refused_topic_is_named_and_the_others_are_checked(
    caplog: pytest.LogCaptureFixture,
) -> None:
    cluster = _Cluster(3, e=DENIED, r=(1, 1))
    assert _count(cluster) == 1
    assert len(cluster.asked) == 1
    unknown, weak = (r.getMessage() for r in caplog.records)
    assert "'e'" in unknown and "DescribeConfigs" in unknown and "AUTHORIZATION" in unknown
    assert "'r'" in weak and "'e'" not in weak


def test_what_is_not_known_is_not_zero(caplog: pytest.LogCaptureFixture) -> None:
    assert _count(_Cluster(3, e=DENIED, r=(3, 2))) is None
    assert len(caplog.records) == 1


def test_no_answer_is_a_warning_with_the_topics(caplog: pytest.LogCaptureFixture) -> None:
    time, beats = _Time(), []
    cluster = _Cluster(3, failures=99, e=(1, 1), r=(1, 1))
    assert _count(cluster, sleep=time.sleep, beat=lambda: beats.append(time.now)) is None
    assert beats == [0, 1, 2]
    [record] = caplog.records
    assert "'e'" in record.getMessage() and "'r'" in record.getMessage()
    assert "_TIMED_OUT" in record.getMessage()
    assert "DescribeConfigs" not in record.getMessage()  # it would not help


def test_a_second_try_may_get_the_answer(caplog: pytest.LogCaptureFixture) -> None:
    assert _count(_Cluster(3, failures=1, e=(3, 2))) == 0
    assert not caplog.records


def test_only_the_topics_without_an_answer_are_asked_about_again(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """One whose leader is just changing, for example. A refusal stays one."""
    cluster = _Cluster(3, e=(1, 1), r=SILENT, x=DENIED)

    def sleep(seconds: float) -> None:
        cluster.topics["r"] = (3, 1)

    assert _count(cluster, sleep=sleep) == 2
    assert cluster.asked == [["e", "r", "x"], ["r"]]
    unknown, weak = (r.getMessage() for r in caplog.records)
    assert "'x'" in unknown and "'r'" not in unknown
    assert "'e'" in weak and "'r'" in weak


def test_a_topic_that_never_answers_is_unknown(caplog: pytest.LogCaptureFixture) -> None:
    cluster = _Cluster(3, e=(3, 2), r=SILENT)
    assert _count(cluster) is None
    assert cluster.asked == [["e", "r"], ["r"], ["r"]]
    [record] = caplog.records
    assert "'r'" in record.getMessage() and "'e'" not in record.getMessage()
    assert "DescribeConfigs" not in record.getMessage()


def test_an_error_without_a_text_is_named(caplog: pytest.LogCaptureFixture) -> None:
    _count(_Cluster(3, e=TimeoutError()))
    assert "'e' (TimeoutError)" in caplog.text


def test_what_was_known_stays_when_the_next_try_fails(caplog: pytest.LogCaptureFixture) -> None:
    cluster = _Cluster(3, e=(1, 1), r=SILENT)

    def sleep(seconds: float) -> None:
        cluster.failures = 99

    assert _count(cluster, sleep=sleep) == 1
    assert len(caplog.records) == 2


@pytest.mark.parametrize("check", ["events topic", "durability"])
def test_the_value_of_a_refused_option_is_not_logged(
    check: str, caplog: pytest.LogCaptureFixture
) -> None:
    """It can be a secret in the wrong place. The client library quotes it."""
    pytest.importorskip("confluent_kafka")
    options = {"security.protocol": "hunter2"}
    slept: list[float] = []
    if check == "durability":
        describe = ask_cluster("127.0.0.1:1", options, 1.0)
        assert check_durability(["e"], describe, sleep=slept.append) is None
    else:
        read = _config_reader("127.0.0.1:1", options, 1.0)
        assert check_events_topic("e", read, _Writer(), "", sleep=slept.append).kind == "unknown"
    [record] = caplog.records
    assert "refused the option security.protocol" in record.getMessage()
    assert "hunter2" not in caplog.text
    assert slept == []  # the answer would be the same


def test_a_stop_ends_the_durability_check(caplog: pytest.LogCaptureFixture) -> None:
    cluster = _Cluster(3, failures=1, e=(1, 1))
    assert _count(cluster, stop=lambda: bool(cluster.asked)) is None
    assert len(cluster.asked) == 1
    assert not caplog.records


# what the client library answers
class _Future:
    def __init__(self, value: Any) -> None:
        self.value = value

    def result(self, timeout: float) -> Any:
        if isinstance(self.value, Exception):
            raise self.value
        return self.value


def _nodes(*ids: int) -> list[Any]:
    return [SimpleNamespace(id=i) for i in ids]


def _admin(
    monkeypatch: pytest.MonkeyPatch,
    up: Sequence[int],
    partitions: Mapping[str, list[Sequence[int]] | Exception],
    settings: Mapping[str, Mapping[str, Any] | Exception],
) -> list[dict[str, Any]]:
    module = pytest.importorskip("confluent_kafka.admin")
    made: list[dict[str, Any]] = []

    class Admin:
        def __init__(self, conf: dict[str, Any]) -> None:
            made.append(conf)

        def describe_cluster(self, **_: Any) -> Any:
            return _Future(SimpleNamespace(nodes=_nodes(*up)))

        def describe_topics(self, topics: Any, **_: Any) -> Any:
            def described(value: Any) -> Any:
                if isinstance(value, Exception):
                    return value
                return SimpleNamespace(
                    partitions=[SimpleNamespace(replicas=_nodes(*ids)) for ids in value]
                )

            return {name: _Future(described(value)) for name, value in partitions.items()}

        def describe_configs(self, resources: Any, **_: Any) -> Any:
            return {r: _Future(settings[r.name]) for r in resources}

    monkeypatch.setattr(module, "AdminClient", Admin)
    return made


def _min(value: str, **more: Any) -> dict[str, Any]:
    return {"min.insync.replicas": SimpleNamespace(value=value, **more)}


def test_the_question_to_the_cluster(monkeypatch: pytest.MonkeyPatch) -> None:
    """The partition with the fewest replicas counts, and a value that comes from the broker's own
    settings as much as one of the topic."""
    made = _admin(
        monkeypatch,
        [1, 2, 3],
        {"e": [[1, 2, 3], [2]], "r": [[1, 2, 3]], "x": DENIED, "y": [[1, 2, 3]]},
        {"e": _min("1"), "r": _min("2", source=4, is_default=True), "x": _min("2"), "y": DENIED},
    )
    config = {"security.protocol": "SSL", "group.id": "g", "auto.offset.reset": "earliest"}
    answer = ask_cluster("k:1", config, 1.0)(["e", "r", "x", "y", "e"])
    assert answer.brokers == 3
    assert answer.topics == {
        "e": Replication(1, 1),
        "r": Replication(3, 2),
        "x": DENIED,
        "y": DENIED,
    }
    [conf] = made
    assert (conf["bootstrap.servers"], conf["security.protocol"]) == ("k:1", "SSL")
    assert conf["allow.auto.create.topics"] is False
    assert "group.id" not in conf


def test_a_broker_that_is_down_still_counts(monkeypatch: pytest.MonkeyPatch) -> None:
    """A cluster lists only the brokers that are up; the replicas name the third."""
    _admin(monkeypatch, [1, 2], {"e": [[1], [3]], "r": [[2]]}, {"e": _min("1"), "r": _min("1")})
    assert ask_cluster("k:1", {}, 1.0)(["e", "r"]).brokers == 3


def test_an_answer_without_the_setting_is_not_an_answer(monkeypatch: pytest.MonkeyPatch) -> None:
    _admin(monkeypatch, [1, 2, 3], {"e": [[1, 2, 3]]}, {"e": {}})
    assert isinstance(ask_cluster("k:1", {}, 1.0)(["e"]).topics["e"], Exception)


def test_the_worker_checks_every_topic_it_uses(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    from patternstudio.runtime import Worker

    seen: list[int | None] = []
    monkeypatch.setattr(Worker, "run", lambda self, *_, **__: seen.append(self.topics_not_durable))
    names = {"t": (3, 2), "rules": (1, 1), "patternstudio.alerts": (3, 1), "dead": (3, 2)}
    cluster = _Cluster(3, **names)  # type: ignore[arg-type]
    options = ("--event-time", "--dead-letter-topic", "dead")
    code, _, _ = _run(tmp_path, CREATE, *options, describe=cluster)
    assert code == EXIT_OK
    assert cluster.asked == [["t", "rules", "patternstudio.alerts", "dead"]]
    assert seen == [2]
    assert "'rules' (replicas 1, min.insync.replicas 1)" in caplog.text


def test_the_worker_starts_without_an_answer(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    code, consumers, _ = _run(tmp_path, CREATE, "--event-time", describe=_Cluster(3, failures=99))
    assert code == EXIT_OK
    assert any(c.conf["group.id"] == "g1" for c in consumers)
    assert "min.insync.replicas" in caplog.text


@pytest.mark.parametrize("n", [0, 2])
def test_the_metric_of_the_worker(n: int) -> None:
    from patternstudio.runtime.metrics import Metrics

    from .test_worker_core import _worker

    worker, _ = _worker(MemoryBroker({"t": 1}))
    assert "topics_not_durable" not in Metrics.from_worker(worker).snapshot()
    worker.topics_not_durable = n
    assert Metrics.from_worker(worker).snapshot()["topics_not_durable"] == n

"""Kafka options from the environment and a file, librdkafka's log lines, the dead-letter topic."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import pytest

from patternstudio.runtime import ManualClock, Record
from patternstudio.runtime.__main__ import EXIT_USAGE, build_parser, run
from patternstudio.runtime.contracts import Headers
from patternstudio.runtime.kafka import KafkaDeadLetter, KafkaSink
from patternstudio.runtime.kafka_config import connection_config, refused_config
from patternstudio.runtime.kafka_logs import LogLimit, _LimitFilter, _TakeoverFilter, client_logger
from patternstudio.runtime.streams import STREAM_HEADER
from tests.unit.runtime.fakes import FakeError

SECRET = "hunter2-Secret"


# ------------------------------------------------------------------------------ options
def test_environment_wins_over_the_file(tmp_path: Path) -> None:
    path = tmp_path / "kafka.conf"
    path.write_text(
        "# comment\n\nsecurity.protocol = SASL_SSL\nsasl.password=a=b #c\nssl.ca.location=/ca.pem\n",
        encoding="utf-8-sig",
    )
    env = {
        "PATTERNSTUDIO_KAFKA": "127.0.0.1:29092",  # of the integration tests: not an option
        "PATTERNSTUDIO_KAFKA_CONFIG_FILE": str(path),
        "PATTERNSTUDIO_KAFKA_SSL_CA_LOCATION": "/other.pem",
        "PATTERNSTUDIO_KAFKA_ENABLE_SSL_CERTIFICATE_VERIFICATION": "true",
        "PATTERNSTUDIO_KAFKA_SASL_USERNAME": "",
        "SASL_PASSWORD": "unrelated",
    }
    expected = {
        "security.protocol": "SASL_SSL",
        "sasl.password": "a=b #c",
        "ssl.ca.location": "/other.pem",
        "enable.ssl.certificate.verification": "true",
    }
    assert connection_config(env=env) == expected
    assert connection_config(str(path), env={})["ssl.ca.location"] == "/ca.pem"
    assert connection_config(env={}) == {}


@pytest.mark.parametrize(
    "text",
    [
        f"sasl.password {SECRET}",
        f"={SECRET}",
        f"{SECRET}=x",
        f"group.id={SECRET}",
        f"enable.auto.commit={SECRET}",
        f"sasl.password={SECRET}\nsasl.password={SECRET}",
    ],
)
def test_a_bad_file_is_refused_without_quoting_it(tmp_path: Path, text: str) -> None:
    path = tmp_path / "kafka.conf"
    path.write_text(text, encoding="utf-8")
    with pytest.raises(ValueError, match="line ") as exc:
        connection_config(str(path), env={})
    assert SECRET not in str(exc.value)


def test_missing_file_and_unknown_variable(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="cannot be read"):
        connection_config(str(tmp_path / "no"), env={})
    with pytest.raises(ValueError, match="PATTERNSTUDIO_KAFKA_ACKS is not") as exc:
        connection_config(env={"PATTERNSTUDIO_KAFKA_ACKS": SECRET})
    assert SECRET not in str(exc.value)


def test_variables_that_kubernetes_adds_are_ignored() -> None:
    added = {
        "PATTERNSTUDIO_KAFKA_SERVICE_HOST": "10.0.0.1",
        "PATTERNSTUDIO_KAFKA_SERVICE_PORT": "9092",
        "PATTERNSTUDIO_KAFKA_SERVICE_PORT_CLIENTS": "9092",
        "PATTERNSTUDIO_KAFKA_PORT": "tcp://10.0.0.1:9092",
        "PATTERNSTUDIO_KAFKA_PORT_9092_TCP": "tcp://10.0.0.1:9092",
        "PATTERNSTUDIO_KAFKA_PORT_9092_TCP_ADDR": "10.0.0.1",
        "PATTERNSTUDIO_KAFKA_CLIENT_SERVICE_HOST": "10.0.0.2",
    }
    assert connection_config(env=added | {"PATTERNSTUDIO_KAFKA_CLIENT_ID": "x"}) == {
        "client.id": "x"
    }


def test_refused_options_are_named_without_their_values() -> None:
    ck = pytest.importorskip("confluent_kafka")
    for secret, name, conf in (
        (SECRET, "security.protocol", {"security.protocol": SECRET}),
        (SECRET, "sasl.mechanism", {"security.protocol": "SASL_SSL", "sasl.mechanism": SECRET}),
        (
            "987654321",
            "sasl.mechanism",
            {"security.protocol": "SASL_SSL", "sasl.mechanism": "987654321"},
        ),
        ("nofile", "ssl.key.location", {"security.protocol": "SSL", "ssl.key.location": "nofile"}),
        (SECRET, "no.such.option", {"no.such.option": SECRET}),
    ):
        with pytest.raises(ck.KafkaException) as exc:
            ck.Producer({"bootstrap.servers": "127.0.0.1:1", **conf})
        why = refused_config(exc.value, conf)
        assert why is not None and name in why and secret not in why, why
        assert "can be read" in why or not name.endswith(".location")
    assert refused_config(RuntimeError("x")) is None


def test_every_client_of_the_worker_gets_the_options(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("PATTERNSTUDIO_KAFKA_SASL_PASSWORD", SECRET)
    monkeypatch.setenv("PATTERNSTUDIO_KAFKA_CLIENT_ID", "shared")
    monkeypatch.setenv("PATTERNSTUDIO_KAFKA_SASL_USERNAME", "reader")
    confs: list[dict[str, Any]] = []

    class Client:
        def __init__(self, conf: dict[str, Any]) -> None:
            confs.append(conf)

        def __getattr__(self, name: str) -> Any:
            return lambda *a, **k: None

    argv = ["worker", "--bootstrap", "b:1", "--state-dir", str(tmp_path), "--events", "t=s",
            "--dead-letter-topic", "dead", "--producer-config", "client.id=mine"]  # fmt: skip
    with caplog.at_level(logging.DEBUG):
        code = run(
            build_parser().parse_args(argv),
            lambda: True,
            consumer_factory=Client,
            producer_factory=Client,
            clock=ManualClock(0),
        )
    assert code == 0
    assert [c["sasl.password"] for c in confs] == [SECRET] * 3  # rules, alerts, dead letters
    assert [c["client.id"] for c in confs] == ["shared", "mine", "mine"]
    assert "connecting to Kafka at b:1 as the user 'reader'" in caplog.text
    assert SECRET not in caplog.text


@pytest.mark.parametrize("topic", ["t", "patternstudio.rules", "patternstudio.alerts", " "])
def test_dead_letter_topic_must_be_its_own(
    topic: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    argv = ["worker", "--bootstrap", "b:1", "--state-dir", str(tmp_path), "--events", "t=s"]
    args = build_parser().parse_args([*argv, "--dead-letter-topic", topic])
    assert run(args, lambda: True) == EXIT_USAGE
    assert "--dead-letter-topic" in capsys.readouterr().err


# ------------------------------------------------------------------------------ log lines
def test_log_limit_counts_what_it_leaves_out() -> None:
    now = [0.0]
    limit = LogLimit(60, lambda: now[0])
    assert [limit.check("a") for _ in range(4)] == [0, None, None, None]
    assert limit.check("b") == 0
    now[0] = 60
    assert limit.check("a") == 3
    assert limit.check("a") is None


def test_client_log_lines_are_limited_by_kind(caplog: pytest.LogCaptureFixture) -> None:
    now = [0.0]
    logger = logging.Logger("test")  # noqa: LOG001 - of this test only
    logger.addFilter(_LimitFilter(LogLimit(60, lambda: now[0])))
    logger.addHandler(caplog.handler)
    for i in range(100):
        logger.error("%s [%s] %s", "FAIL", "producer-1", f"connect failed {i}")
        logger.error("%s [%s] %s", "FAIL", "producer-2", f"connect failed {i}")
    now[0] = 61
    logger.error("%s [%s] %s", "FAIL", "producer-1", "still down")
    assert [r.getMessage() for r in caplog.records] == [
        "FAIL [producer-1] connect failed 0",
        "FAIL [producer-2] connect failed 0",
        "FAIL [producer-1] still down (99 more like this were not logged)",
    ]


def test_takeovers_are_left_out_and_other_fatal_errors_never(
    caplog: pytest.LogCaptureFixture,
) -> None:
    now = [0.0]
    logger = logging.Logger("test")  # noqa: LOG001 - of this test only
    logger.addFilter(_TakeoverFilter(LogLimit(60, lambda: now[0])))
    logger.addHandler(caplog.handler)
    for i in range(3):
        name = f"rdkafka#producer-{i}"  # each takeover makes a new client
        logger.critical(
            "%s [%s] %s", "FATAL", name, "This instance has been fenced by a newer instance"
        )
        logger.critical("%s [%s] %s", "FATAL", name, f"out of order {i}")
        logger.error("%s [%s] %s", "FAIL", name, f"refused {i}")
    now[0] = 61
    logger.error("%s [%s] %s", "FAIL", "rdkafka#producer-9", "refused")
    assert [r.getMessage() for r in caplog.records] == [
        "FATAL [rdkafka#producer-0] out of order 0",
        "FAIL [rdkafka#producer-0] refused 0",
        "FATAL [rdkafka#producer-1] out of order 1",
        "FATAL [rdkafka#producer-2] out of order 2",
        "FAIL [rdkafka#producer-9] refused (2 more like this were not logged)",
    ]


def test_real_client_logs_through_logging_not_stderr(
    caplog: pytest.LogCaptureFixture, capfd: pytest.CaptureFixture[str]
) -> None:
    pytest.importorskip("confluent_kafka")
    logger = client_logger()
    assert client_logger() is logger and len(logger.filters) == 1
    # port 1 of this machine: nothing listens there, and no name is resolved
    sink = KafkaSink("127.0.0.1:1", config={"reconnect.backoff.max.ms": "100"}, flush_timeout_s=0.1)
    with caplog.at_level(logging.INFO):
        for _ in range(100):
            sink._producer.poll(0.1)
            if any(r.name == logger.name for r in caplog.records):
                break
    lines = [r for r in caplog.records if r.name == logger.name]
    assert lines and "127.0.0.1:1" in lines[0].getMessage()
    sink.close()
    assert "rdkafka" not in capfd.readouterr().err


def test_producer_errors_are_limited(caplog: pytest.LogCaptureFixture) -> None:
    confs: list[dict[str, Any]] = []
    KafkaSink("b:1", producer_factory=confs.append)
    for _ in range(50):
        confs[0]["error_cb"](FakeError(-195, "_TRANSPORT"))
    confs[0]["error_cb"](FakeError(-187, "_ALL_BROKERS_DOWN"))
    assert len(caplog.records) == 2


# ------------------------------------------------------------------------------ dead letters
class Producer:
    def __init__(self, conf: dict[str, Any]) -> None:
        self.conf = conf
        self.sent: list[tuple[str, dict[str, Any]]] = []
        self.flushes = 0
        self.left = 0

    def produce(self, topic: str, **kw: Any) -> None:
        self.sent.append((topic, kw))

    def poll(self, timeout: float = 0) -> int:
        return 0

    def flush(self, timeout: float) -> int:
        self.flushes += 1
        return self.left


def test_dead_letter_keeps_the_record_and_says_why() -> None:
    made: list[Producer] = []

    def factory(conf: dict[str, Any]) -> Producer:
        made.append(Producer(conf))
        return made[-1]

    dl = KafkaDeadLetter("b:1", "dead", producer_factory=factory)
    dl.put(Record("t", 2, 7, b"k", b"\xff not json", 1234), "not UTF-8: \udc00")
    topic, kw = made[0].sent[0]
    assert (topic, kw["key"], kw["value"]) == ("dead", b"k", b"\xff not json")
    assert dict(kw["headers"]) == {
        "reason": b"not UTF-8: ?",
        "topic": b"t",
        "partition": b"2",
        "offset": b"7",
        "timestamp": b"1234",
    }
    kw["on_delivery"](None, None)
    kw["on_delivery"](FakeError(3, "UNKNOWN_TOPIC_OR_PART"), None)
    assert dl.metrics() == {"delivered": 1, "undelivered": 1}


def test_dead_letter_keeps_the_stream_of_the_record() -> None:
    """Sent again without it, the event would be one of the default stream."""
    producer = Producer({})
    dl = KafkaDeadLetter("b:1", "dead", producer_factory=lambda conf: producer)
    named: Headers = ((STREAM_HEADER, b"doors"), (STREAM_HEADER, b"\xff"), (STREAM_HEADER, None))
    dl.put(Record("t", 0, 7, b"k", b"{}", 1, headers=(("trace", b"1"), *named)), "why")
    headers = producer.sent[0][1]["headers"]
    assert [h for h in headers if h[0] == STREAM_HEADER] == list(named)
    assert "trace" not in dict(headers)
    # one that is too large is found by its position: a long header must not lose that too
    producer.sent.pop()[1]["on_delivery"](FakeError(10, "MSG_SIZE_TOO_LARGE"), None)
    left = dict(producer.sent[0][1]["headers"])
    assert left["offset"] == b"7" and STREAM_HEADER not in left


class _KafkaException(Exception):
    pass


def test_the_real_client_refuses_a_large_record_and_takes_its_position() -> None:
    pytest.importorskip("confluent_kafka")
    dl = KafkaDeadLetter("127.0.0.1:1", "dead", flush_timeout_s=0.0)
    dl.put(Record("t", 2, 7, b"k", b"x" * 1_000_000, 1234), "why")
    # len(producer) counts events of the client too, such as the refused connection: purge the
    # queue instead and count the records that it held
    dl._producer.purge()
    dl._producer.flush(5.0)
    assert dl.metrics() == {"delivered": 0, "undelivered": 1}


@pytest.mark.parametrize("refused_by", ["client", "broker"])
def test_a_record_too_large_for_the_dead_letter_topic_leaves_its_position(refused_by: str) -> None:
    too_large = FakeError(10, "MSG_SIZE_TOO_LARGE")

    class Small(Producer):
        def produce(self, topic: str, **kw: Any) -> None:
            if refused_by == "client" and kw["value"]:
                raise _KafkaException(too_large)
            super().produce(topic, **kw)

    producer = Small({})
    dl = KafkaDeadLetter("b:1", "dead", producer_factory=lambda conf: producer)
    dl.put(Record("t", 2, 7, b"k", b"x" * 100, 1234), "why")
    if refused_by == "broker":
        producer.sent.pop()[1]["on_delivery"](too_large, None)
    [(_, kw)] = producer.sent
    assert kw["value"] is None and kw["key"] is None
    headers = dict(kw["headers"])
    assert (headers["offset"], headers["value-left-out"]) == (b"7", b"100 bytes")
    kw["on_delivery"](too_large, None)  # not tried a third time
    assert len(producer.sent) == 1 and dl.metrics()["undelivered"] == 1


def test_an_unreachable_dead_letter_topic_does_not_slow_every_checkpoint() -> None:
    now = [100.0]
    producer = Producer({})
    producer.left = 1
    dl = KafkaDeadLetter(
        "b:1", "dead", producer_factory=lambda conf: producer, monotonic=lambda: now[0]
    )
    for _ in range(10):
        dl.flush()
    assert producer.flushes == 1
    now[0] += 31
    producer.left = 0
    dl.flush()
    dl.flush()
    assert producer.flushes == 3

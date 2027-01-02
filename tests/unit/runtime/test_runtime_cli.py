"""Task 7 (Plan 3): worker CLI and the metrics HTTP endpoint (no broker: fake clients)."""

from __future__ import annotations

import json
import logging
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from patternstudio.runtime import (
    EventTimeWatermark,
    ManualClock,
    MemoryBroker,
    MemoryRuleFeed,
    MemorySink,
    MemorySnapshotStore,
    ProcessingTimeWatermark,
    Worker,
    WorkerConfig,
)
from patternstudio.runtime.__main__ import (
    EXIT_NO_KAFKA,
    EXIT_OK,
    EXIT_RULES_TIMEOUT,
    EXIT_SINK_FATAL,
    EXIT_USAGE,
    build_config,
    build_parser,
    main,
    parse_events,
    parse_key_values,
    parse_shared_events,
    run,
)
from patternstudio.runtime.metrics import Metrics
from patternstudio.runtime.metrics_http import CONTENT_TYPE, MetricsServer
from patternstudio.runtime.streams import STREAM_HEADER, SharedTopic
from tests.unit.runtime.fakes import (
    FakeCluster,
    FakeConsumer,
    FakeError,
    FakeProducer,
    _ev,
    _rule_json,
)

BASE = ["worker", "--bootstrap", "kafka:9092", "--state-dir", "state"]


def _args(*extra: str) -> Any:
    return build_parser().parse_args([*BASE, *extra])


# ------------------------------------------------------------------------------ parsing
def test_cli_parses_events_mapping() -> None:
    args = _args("--events", "sensors=default", "--events", " alarms = alarm_stream ")
    assert args.command == "worker"
    assert parse_events(args.events) == {"sensors": "default", "alarms": "alarm_stream"}
    config = build_config(args)
    assert dict(config.topics) == {"sensors": "default", "alarms": "alarm_stream"}
    assert isinstance(config.watermark, ProcessingTimeWatermark)
    assert config.metrics_interval_ms is None  # no --metrics-port: never rendered
    with_port = build_config(_args("--events", "t=s", "--metrics-port", "9100"))
    assert with_port.metrics_interval_ms == 5000
    assert args.group == "patternstudio-worker"
    assert args.rules_topic == "patternstudio.rules"
    assert args.alerts_topic == "patternstudio.alerts"
    assert args.metrics_port is None
    for bad in (["x"], ["=s"], ["t="], ["t=a", "t=b"]):
        with pytest.raises(ValueError):
            parse_events(bad)
    extra = _args("--events", "t=s", "--consumer-config", "session.timeout.ms=6000",
                  "--producer-config", "linger.ms = 5",
                  "--rules-config", "security.protocol=SASL_SSL")  # fmt: skip
    assert parse_key_values(extra.rules_config, "r") == {"security.protocol": "SASL_SSL"}
    assert args.rules_catchup_timeout_s == 0.0
    assert parse_key_values(extra.consumer_config, "c") == {"session.timeout.ms": "6000"}
    assert parse_key_values(extra.producer_config, "p") == {"linger.ms": "5"}
    assert parse_key_values(None, "c") == {}
    with pytest.raises(ValueError, match="key=value"):
        parse_key_values(["novalue"], "--consumer-config")
    with pytest.raises(ValueError) as info:  # a typo must not print a password
        parse_key_values(["sasl.passwordhunter2"], "--consumer-config")
    assert "hunter2" not in str(info.value)


def test_cli_event_time_and_cadence_options() -> None:
    args = _args(
        "--events", "t=s", "--event-time", "--lateness-ms", "250", "--idle-timeout-ms", "9000",
        "--snapshot-every-events", "10", "--snapshot-every-ms", "20",
        "--state-ttl-ms", "60000", "--metrics-port", "9100",
    )  # fmt: skip
    config = build_config(args)
    assert isinstance(config.watermark, EventTimeWatermark)
    assert config.watermark.max_out_of_orderness_ms == 250
    assert config.watermark.idle_timeout_ms == 9000
    assert (config.snapshot_every_events, config.snapshot_every_ms) == (10, 20)
    assert config.strict is False  # strict is a test aid: not a CLI option
    with pytest.raises(SystemExit):
        _args("--events", "t=s", "--strict")
    assert config.state_ttl_ms == 60000
    assert config.max_run_events_cap == 10_000
    assert config.max_future_skew_ms == 3_600_000
    skewed = build_config(_args("--events", "t=s", "--max-future-skew-ms", "0"))
    assert skewed.max_future_skew_ms == 0
    capped = build_config(_args("--events", "t=s", "--max-run-events-cap", "50"))
    assert capped.max_run_events_cap == 50
    # the spelling of 2.1 is a prefix of the new option, so it sets the cap: rules are clamped to
    # it (and that is logged), which keeps what a 2.1 command line asked for
    old = build_config(_args("--events", "t=s", "--max-run-events", "50"))
    assert old.max_run_events_cap == 50
    assert args.metrics_port == 9100
    same = _args("--events", "t=s", "--event-time", "--max-out-of-orderness-ms", "250")
    assert build_config(same).watermark == EventTimeWatermark(max_out_of_orderness_ms=250)
    with pytest.raises(ValueError, match="disagree"):
        build_config(
            _args("--events", "t=s", "--event-time", "--lateness-ms", "1",
                  "--max-out-of-orderness-ms", "2")
        )  # fmt: skip
    with pytest.raises(ValueError, match="--event-time"):
        build_config(_args("--events", "t=s", "--lateness-ms", "1"))


def test_the_option_of_2_1_for_the_run_bound_is_a_deprecated_alias(
    caplog: pytest.LogCaptureFixture, capsys: pytest.CaptureFixture[str]
) -> None:
    """Not an abbreviation that argparse finds by chance: named, and said so."""
    with pytest.raises(SystemExit):
        build_parser().parse_args(["worker", "--help"])
    assert "DEPRECATED alias of --max-run-events-cap" in " ".join(capsys.readouterr().out.split())
    with caplog.at_level(logging.WARNING):
        old = build_config(_args("--events", "t=s", "--max-run-events", "200"))
    assert old.max_run_events_cap == 200 and "--max-run-events is deprecated" in caplog.text
    with pytest.raises(ValueError, match="disagree"):
        build_config(
            _args("--events", "t=s", "--max-run-events", "200", "--max-run-events-cap", "300")
        )


def test_cli_lateness_ms_is_deprecated(
    caplog: pytest.LogCaptureFixture, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit):
        build_parser().parse_args(["worker", "--help"])
    assert "DEPRECATED alias of --max-out-of-orderness-ms" in " ".join(
        capsys.readouterr().out.split()
    )
    with caplog.at_level(logging.WARNING):
        build_config(_args("--events", "t=s", "--event-time", "--lateness-ms", "5"))
    assert "deprecated" in caplog.text
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        build_config(_args("--events", "t=s", "--event-time", "--max-out-of-orderness-ms", "5"))
    assert "deprecated" not in caplog.text


def test_cli_usage_errors_exit_2(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["worker", "--bootstrap", "b"])  # --events and --state-dir missing
    assert exc.value.code == EXIT_USAGE
    with pytest.raises(SystemExit) as exc:
        main([*BASE, "--events", "t=s", "--snapshot-every-ms", "0"])
    assert exc.value.code == EXIT_USAGE
    assert run(_args("--events", "nope"), lambda: True) == EXIT_USAGE
    assert "topic=stream" in capsys.readouterr().err
    assert run(_args("--events", "t=s", "--consumer-config", "x"), lambda: True) == EXIT_USAGE


def test_cli_parses_shared_events() -> None:
    config = build_config(_args("--shared-events", "events", "--shared-events", " more = temps "))
    assert dict(config.topics) == {}
    assert dict(config.shared_topics) == {"events": SharedTopic(), "more": SharedTopic("temps")}
    both = _args("--events", "t=s", "--shared-events", "events", "--stream-field", "kind")
    config = build_config(both)
    assert dict(config.topics) == {"t": "s"}
    assert dict(config.shared_topics) == {"events": SharedTopic(field="kind")}
    assert parse_shared_events(None) == {}
    assert dict(build_config(_args("--events", "t=s")).shared_topics) == {}


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ([], "--events or --shared-events"),
        (["--shared-events", ""], "--shared-events expects"),
        (["--shared-events", "=s"], "--shared-events expects"),
        (["--shared-events", "t="], "default stream"),
        (["--shared-events", "t=no spaces"], "default stream"),
        (["--shared-events", "t", "--shared-events", "t=s"], "given twice"),
        (["--shared-events", "t", "--events", "t=s"], "'t'"),
        (["--events", "t=s", "--stream-field", "kind"], "--shared-events"),
        (["--shared-events", "t", "--stream-field", ""], "--stream-field"),
        (["--shared-events", "t", "--dead-letter-topic", "t"], "--dead-letter-topic"),
    ],
)
def test_cli_shared_events_usage_errors_exit_2(
    options: list[str], message: str, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(_args(*options), lambda: True) == EXIT_USAGE
    assert message in capsys.readouterr().err


def test_cli_the_state_topic_is_not_a_shared_topic(capsys: pytest.CaptureFixture[str]) -> None:
    argv = ["worker", "--bootstrap", "b", "--state-topic", "t", "--shared-events", "t"]
    assert run(build_parser().parse_args(argv), lambda: True) == EXIT_USAGE
    assert "--state-topic" in capsys.readouterr().err


def test_cli_max_snapshot_bytes_reaches_the_state_topic(monkeypatch: pytest.MonkeyPatch) -> None:
    from patternstudio.runtime import kafka_state
    from patternstudio.runtime.kafka_state import MAX_SNAPSHOT_BYTES

    assert _args().max_snapshot_bytes == MAX_SNAPSHOT_BYTES
    given: dict[str, Any] = {}

    class Stop(Exception):
        pass

    def store(*args: Any, **kwargs: Any) -> Any:
        given.update(kwargs)
        raise Stop

    monkeypatch.setattr(kafka_state, "KafkaSnapshotStore", store)
    argv = ["worker", "--bootstrap", "b:1", "--state-topic", "st", "--events", "t=default",
            "--max-snapshot-bytes", "1000000"]  # fmt: skip
    cluster = FakeCluster()
    with pytest.raises(Stop):
        run(build_parser().parse_args(argv), lambda: True,
            consumer_factory=lambda conf: FakeConsumer(conf, cluster),
            producer_factory=FakeProducer)  # fmt: skip
    assert given["max_snapshot_bytes"] == 1_000_000


def test_cli_without_confluent_kafka_exits_3_with_install_hint(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    monkeypatch.setitem(sys.modules, "confluent_kafka", None)
    state = tmp_path / "state"
    args = build_parser().parse_args(
        ["worker", "--bootstrap", "b:1", "--state-dir", str(state), "--events", "t=s"]
    )
    assert run(args, lambda: True) == EXIT_NO_KAFKA
    assert "pip install patternstudio[kafka]" in capsys.readouterr().err
    assert not state.exists()  # nothing created before the check


def test_module_entry_point_help_runs_without_the_extra() -> None:
    out = subprocess.run(
        [sys.executable, "-m", "patternstudio.runtime", "worker", "--help"],
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert out.returncode == 0, out.stderr
    assert "--events" in out.stdout


# ------------------------------------------------------------------------------ run with fakes
def test_cli_run_with_fake_clients_processes_and_checkpoints_on_stop(tmp_path: Path) -> None:
    cluster = FakeCluster()
    cluster.produce("rules", 0, b"a", _rule_json("a"))
    for i in range(5):
        cluster.produce("t", 0, b"k", _ev(t="A", n=i))
    consumers: list[FakeConsumer] = []
    producers: list[FakeProducer] = []

    def consumer_factory(conf: dict[str, Any]) -> FakeConsumer:
        consumers.append(FakeConsumer(conf, cluster))
        if conf["group.id"] == "g1":
            consumers[-1].rebalance("assign", [("t", 0)])
        return consumers[-1]

    def producer_factory(conf: dict[str, Any]) -> FakeProducer:
        producers.append(FakeProducer(conf))
        return producers[-1]

    steps = iter(range(20))
    args = build_parser().parse_args(
        ["worker", "--bootstrap", "b:1", "--state-dir", str(tmp_path), "--events", "t=default",
         "--group", "g1", "--snapshot-every-events", "1000", "--metrics-port", "0",
         "--rules-topic", "rules", "--metrics-host", "127.0.0.1",
         "--consumer-config", "session.timeout.ms=6000", "--producer-config", "linger.ms=1",
         "--rules-config", "client.id=rules-reader"]
    )  # fmt: skip
    code = run(
        args,
        lambda: next(steps) >= 10,
        consumer_factory=consumer_factory,
        producer_factory=producer_factory,
        clock=ManualClock(0),
        idle_sleep=lambda s: None,
    )
    assert code == EXIT_OK
    feed_consumer, event_consumer = consumers
    assert event_consumer.conf["session.timeout.ms"] == "6000"
    assert feed_consumer.conf["client.id"] == "rules-reader"
    assert "client.id" not in event_consumer.conf
    assert producers[0].conf["linger.ms"] == "1"
    assert feed_consumer.subscribed == []
    assert event_consumer.subscribed == ["t"]
    # the clean stop checkpointed: alerts flushed, snapshot saved, next offset committed
    assert len(producers[0].delivered) == 5
    assert {json.loads(v)["rule_id"] for _, _, v in producers[0].delivered} == {"a"}
    assert cluster.committed["g1"] == {("t", 0): 5}
    assert list(tmp_path.iterdir())
    assert event_consumer.closed and feed_consumer.closed


# ------------------------------------------------------------------------------ metrics endpoint
def _get(url: str) -> tuple[int, str, str]:
    with urllib.request.urlopen(url, timeout=10) as resp:
        return resp.status, resp.headers["Content-Type"], resp.read().decode()


def test_metrics_endpoint_serves_published_text() -> None:
    texts = ["first\n"]
    server = MetricsServer(lambda: texts[-1], host="127.0.0.1", port=0)
    server.start()
    try:
        base = f"http://127.0.0.1:{server.port}"
        assert _get(base + "/metrics") == (200, CONTENT_TYPE, "first\n")
        texts.append("second\n")
        assert _get(base + "/metrics")[2] == "second\n"
        assert _get(base + "/healthz")[0] == 200
        with pytest.raises(urllib.error.HTTPError) as exc:
            _get(base + "/nope")
        assert exc.value.code == 404
    finally:
        server.stop()
    server.stop()  # idempotent


def test_metrics_endpoint_closes_silent_connections(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("patternstudio.runtime.metrics_http.REQUEST_TIMEOUT_S", 0.2)
    server = MetricsServer(lambda: "x\n", host="127.0.0.1", port=0)
    server.start()
    try:
        with socket.create_connection(("127.0.0.1", server.port), timeout=10) as silent:
            assert silent.recv(1) == b""  # closed by the server, not by our timeout
    finally:
        server.stop()


def _eventually(condition: Callable[[], bool]) -> None:
    deadline = time.monotonic() + 10
    while not condition():
        assert time.monotonic() < deadline
        time.sleep(0.01)


def test_metrics_endpoint_listens_on_loopback_by_default() -> None:
    assert _args("--events", "t=s").metrics_host == "127.0.0.1"
    server = MetricsServer(lambda: "x\n")
    server.start()
    try:
        assert server._server is not None and server._server.server_address[0] == "127.0.0.1"
    finally:
        server.stop()


def test_metrics_endpoint_caps_connections(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("patternstudio.runtime.metrics_http.MAX_CONNECTIONS", 2)
    server = MetricsServer(lambda: "x\n", port=0)
    server.start()
    address = ("127.0.0.1", server.port)
    try:
        silent = [socket.create_connection(address, timeout=10) for _ in range(2)]
        _eventually(lambda: len(server._server._open) == 2)  # type: ignore[union-attr]
        with socket.create_connection(address, timeout=3) as extra:
            assert extra.recv(1) == b""  # closed at once, before the 5 s of a silent one
        for conn in silent:
            conn.close()
        _eventually(lambda: not server._server._open)  # type: ignore[union-attr]
        assert _get(f"http://127.0.0.1:{server.port}/metrics")[0] == 200
    finally:
        server.stop()


def test_metrics_endpoint_cuts_a_client_that_trickles(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("patternstudio.runtime.metrics_http.CONNECTION_LIFETIME_S", 0.3)
    server = MetricsServer(lambda: "x\n", port=0)
    server.start()
    try:
        with socket.create_connection(("127.0.0.1", server.port), timeout=0.1) as slow:

            def cut() -> bool:
                try:
                    slow.sendall(b"G")  # never silent for long
                    return slow.recv(1) == b""
                except TimeoutError:
                    return False
                except OSError:
                    return True

            _eventually(cut)
    finally:
        server.stop()


def test_metrics_endpoint_never_renders_on_the_http_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    threads: list[str] = []
    real = Metrics.from_worker.__func__  # type: ignore[attr-defined]

    def _recording(cls: Any, worker: Any, prefix: str = "patternstudio") -> Metrics:
        threads.append(threading.current_thread().name)
        result: Metrics = real(cls, worker, prefix)
        return result

    monkeypatch.setattr(Metrics, "from_worker", classmethod(_recording))
    broker = MemoryBroker({"t": 1})
    broker.produce("t", None, b'{"t": "A"}')
    worker = Worker(
        broker.join("g", "w"),
        MemoryRuleFeed(broker),
        MemorySink(),
        MemorySnapshotStore(),
        ManualClock(0),
        WorkerConfig(topics={"t": "s"}, watermark=None, metrics_interval_ms=1000),
    )
    server = MetricsServer(lambda: worker.metrics_text, host="127.0.0.1", port=0)
    server.start()
    try:
        url = f"http://127.0.0.1:{server.port}/metrics"
        assert _get(url)[2] == ""  # nothing published yet
        worker.step()
        status, ctype, body = _get(url)
        assert (status, ctype) == (200, "text/plain; version=0.0.4; charset=utf-8")
        assert "patternstudio_records_total 1" in body
        for _ in range(3):
            _get(url)
    finally:
        server.stop()
    assert threads == [threading.current_thread().name]  # one render, on the worker thread


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _factories(cluster: FakeCluster, group: str = "g1") -> tuple[Any, Any, list[FakeConsumer], list[FakeProducer]]:  # fmt: skip
    consumers: list[FakeConsumer] = []
    producers: list[FakeProducer] = []

    def consumer_factory(conf: dict[str, Any]) -> FakeConsumer:
        consumers.append(FakeConsumer(conf, cluster))
        if conf["group.id"] == group:
            consumers[-1].rebalance("assign", [("t", 0)])
        return consumers[-1]

    def producer_factory(conf: dict[str, Any]) -> FakeProducer:
        producers.append(FakeProducer(conf))
        return producers[-1]

    return consumer_factory, producer_factory, consumers, producers


def test_cli_run_with_a_shared_topic(tmp_path: Path) -> None:
    cluster = FakeCluster()
    rule = json.loads(_rule_json("a"))
    rule["pattern"]["stream"] = "doors"
    cluster.produce("rules", 0, b"a", json.dumps(rule).encode())
    cluster.produce("t", 0, b"k", _ev(t="A"), headers=[(STREAM_HEADER, b"doors")])
    cluster.produce("t", 0, b"k", _ev(t="A", kind="doors"))
    cluster.produce("t", 0, b"k", _ev(t="A"))
    consumer_factory, producer_factory, consumers, producers = _factories(cluster)
    asked: list[str] = []

    def read_config(topic: str) -> dict[str, str]:
        asked.append(topic)
        return {"message.timestamp.type": "CreateTime"}

    steps = iter(range(20))
    args = build_parser().parse_args(
        ["worker", "--bootstrap", "b:1", "--state-dir", str(tmp_path), "--group", "g1",
         "--shared-events", "t", "--stream-field", "kind", "--events", "z=temps",
         "--rules-topic", "rules"]
    )  # fmt: skip
    code = run(
        args,
        lambda: next(steps) >= 10,
        consumer_factory=consumer_factory,
        producer_factory=producer_factory,
        read_config=read_config,
        clock=ManualClock(0),
        idle_sleep=lambda s: None,
    )
    assert code == EXIT_OK
    assert asked == ["z", "t"]  # the time setting of both is checked
    assert consumers[1].subscribed == ["z", "t"]
    assert len(producers[0].delivered) == 2
    assert cluster.committed["g1"] == {("t", 0): 3}


def test_cli_rule_catchup_timeout_exits_5_and_health_says_starting(tmp_path: Path) -> None:
    cluster = FakeCluster()
    cluster.produce("rules", 0, b"a", _rule_json("a"))
    consumer_factory, producer_factory, consumers, _ = _factories(cluster)
    port = _free_port()
    seen: list[tuple[int, str]] = []
    now = [0.0]

    def _sleep(seconds: float) -> None:
        if not seen:
            try:
                _get(f"http://127.0.0.1:{port}/healthz")
            except urllib.error.HTTPError as exc:
                seen.append((exc.code, exc.read().decode()))
            seen.append((0, _get(f"http://127.0.0.1:{port}/metrics")[2]))
        now[0] += 1.0

    args = build_parser().parse_args(
        ["worker", "--bootstrap", "b:1", "--state-dir", str(tmp_path), "--events", "t=default",
         "--rules-topic", "rules", "--metrics-port", str(port), "--metrics-host", "127.0.0.1",
         "--rules-catchup-timeout-s", "3"]
    )  # fmt: skip

    def _never_caught_up(conf: dict[str, Any]) -> FakeConsumer:
        consumer = consumer_factory(conf)
        consumer.metadata_error = FakeError(5, "LEADER_NOT_AVAILABLE")
        return consumer

    code = run(
        args,
        lambda: False,
        consumer_factory=_never_caught_up,
        producer_factory=producer_factory,
        clock=ManualClock(0),
        idle_sleep=_sleep,
        monotonic=lambda: now[0],
    )
    assert code == EXIT_RULES_TIMEOUT
    assert seen[0] == (503, '{"status": "starting", "reasons": []}\n')
    assert seen[1][1].startswith("# patternstudio worker starting")
    assert len(consumers) == 1  # the event consumer was never created
    assert consumers[0].closed


def test_cli_exits_4_on_fatal_producer_error(tmp_path: Path) -> None:
    cluster = FakeCluster()
    cluster.produce("rules", 0, b"a", _rule_json("a"))
    for i in range(3):
        cluster.produce("t", 0, b"k", _ev(t="A", n=i))
    consumer_factory, producer_factory, consumers, _producers = _factories(cluster)

    def _fatal_producer(conf: dict[str, Any]) -> FakeProducer:
        producer = producer_factory(conf)
        producer.fire_error(FakeError(-150, "_FATAL", _fatal=True))
        return producer

    args = build_parser().parse_args(
        ["worker", "--bootstrap", "b:1", "--state-dir", str(tmp_path), "--events", "t=default",
         "--group", "g1", "--rules-topic", "rules"]
    )  # fmt: skip
    code = run(
        args,
        lambda: False,
        consumer_factory=consumer_factory,
        producer_factory=_fatal_producer,
        clock=ManualClock(0),
        idle_sleep=lambda s: None,
    )
    assert code == EXIT_SINK_FATAL
    assert "g1" not in cluster.committed  # nothing committed, no checkpoint on close
    assert not [f for f in tmp_path.iterdir() if f.suffix == ".json"]
    assert consumers[1].closed


def test_metrics_endpoint_health_callable() -> None:
    state = ["starting"]
    server = MetricsServer(lambda: "x\n", host="127.0.0.1", port=0, health=lambda: state[0])
    server.start()
    try:
        url = f"http://127.0.0.1:{server.port}/healthz"
        with pytest.raises(urllib.error.HTTPError) as exc:
            _get(url)
        assert exc.value.code == 503
        state[0] = "ok"
        assert _get(url)[0] == 200
    finally:
        server.stop()


# ------------------------------------------------------------------------------ signed rules (R19)
def _public_key_file(path: Path, key: Any) -> str:
    from cryptography.hazmat.primitives import serialization

    path.write_bytes(
        key.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )
    )
    return str(path)


def test_cli_runs_only_signed_rules_with_a_public_key(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    from patternstudio.runtime.rule_signing import HEADER, public_key_id, sign_record

    keys = [Ed25519PrivateKey.generate() for _ in range(3)]
    files = [_public_key_file(tmp_path / f"k{n}.pub", key) for n, key in enumerate(keys)]
    cluster = FakeCluster()
    value = _rule_json("a")
    cluster.produce("rules", 0, b"a", value, headers=[(HEADER, sign_record(keys[0], "rules", b"a", value))])  # fmt: skip
    cluster.produce("rules", 0, b"b", _rule_json("b"))  # unsigned: skipped
    cluster.produce("t", 0, b"k", _ev(t="A", n=1))
    consumer_factory, producer_factory, _, producers = _factories(cluster)
    argv = ["worker", "--bootstrap", "b:1", "--state-dir", str(tmp_path / "state"), "--events",
            "t=default", "--group", "g1", "--rules-topic", "rules",
            "--rules-public-key", files[0], "--rules-public-key", files[1]]  # fmt: skip
    steps = iter(range(20))
    made: list[Worker] = []
    real = Worker.__init__

    def keep(self: Worker, *args: Any, **kw: Any) -> None:
        real(self, *args, **kw)
        made.append(self)

    monkeypatch.setattr(Worker, "__init__", keep)
    with caplog.at_level(logging.INFO):
        code = run(
            build_parser().parse_args(argv),
            lambda: next(steps) >= 10,
            consumer_factory=consumer_factory,
            producer_factory=producer_factory,
            clock=ManualClock(0),
            idle_sleep=lambda s: None,
        )
    assert code == EXIT_OK
    assert {json.loads(v)["rule_id"] for _, _, v in producers[0].delivered} == {"a"}
    # the count reaches the metrics of the worker, through the feed that it wraps at the start
    [worker] = made
    exported = Metrics.from_worker(worker).render_prometheus()
    assert 'patternstudio_rule_records_invalid_total{reason="signature"} 1' in exported
    ids = " and ".join(public_key_id(k.public_key()) for k in keys[:2])
    assert f"rules are verified with the public keys {ids}" in caplog.text
    assert "rule=b offset=1 reason=signature" in caplog.text
    # three keys, a private key, or the same key twice: usage errors that name no key material
    private = tmp_path / "api.key"
    private.write_bytes(
        keys[0].private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    for wrong in ([*files], [str(private)], [files[0], files[0]]):
        options = [x for f in wrong for x in ("--rules-public-key", f)]
        assert run(_args("--events", "t=default", *options), lambda: True) == EXIT_USAGE
    said = capsys.readouterr().err
    assert "at most 2" in said and "holds a private key" in said and "same key twice" in said
    assert "BEGIN" not in said

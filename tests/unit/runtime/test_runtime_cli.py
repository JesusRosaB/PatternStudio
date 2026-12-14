"""Task 7 (Plan 3): worker CLI and the metrics HTTP endpoint (no broker: fake clients)."""

from __future__ import annotations

import json
import subprocess
import sys
import threading
import urllib.error
import urllib.request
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
    EXIT_USAGE,
    build_config,
    build_parser,
    main,
    parse_events,
    parse_key_values,
    run,
)
from patternstudio.runtime.metrics import Metrics
from patternstudio.runtime.metrics_http import CONTENT_TYPE, MetricsServer
from tests.unit.runtime.test_kafka_adapter_unit import (
    FakeCluster,
    FakeConsumer,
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
    assert config.metrics_interval_ms == 5000
    assert args.group == "patternstudio-worker"
    assert args.rules_topic == "patternstudio.rules"
    assert args.alerts_topic == "patternstudio.alerts"
    assert args.metrics_port is None
    for bad in (["x"], ["=s"], ["t="], ["t=a", "t=b"]):
        with pytest.raises(ValueError):
            parse_events(bad)
    extra = _args("--events", "t=s", "--consumer-config", "session.timeout.ms=6000",
                  "--producer-config", "linger.ms = 5")  # fmt: skip
    assert parse_key_values(extra.consumer_config, "c") == {"session.timeout.ms": "6000"}
    assert parse_key_values(extra.producer_config, "p") == {"linger.ms": "5"}
    assert parse_key_values(None, "c") == {}
    with pytest.raises(ValueError, match="key=value"):
        parse_key_values(["novalue"], "--consumer-config")


def test_cli_event_time_and_cadence_options() -> None:
    args = _args(
        "--events", "t=s", "--event-time", "--lateness-ms", "250", "--idle-timeout-ms", "9000",
        "--snapshot-every-events", "10", "--snapshot-every-ms", "20", "--strict",
        "--state-ttl-ms", "60000", "--metrics-port", "9100",
    )  # fmt: skip
    config = build_config(args)
    assert isinstance(config.watermark, EventTimeWatermark)
    assert config.watermark.max_out_of_orderness_ms == 250
    assert config.watermark.idle_timeout_ms == 9000
    assert (config.snapshot_every_events, config.snapshot_every_ms) == (10, 20)
    assert config.strict is True
    assert config.state_ttl_ms == 60000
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
         "--consumer-config", "session.timeout.ms=6000", "--producer-config", "linger.ms=1"]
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

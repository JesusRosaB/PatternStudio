"""The watchdog ends a worker that hangs, and leaves alone one that waits."""

from __future__ import annotations

import logging
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from patternstudio.runtime import (
    ManualClock,
    MemoryBroker,
    MemoryRuleFeed,
    MemorySink,
    MemorySnapshotStore,
    Worker,
    WorkerConfig,
)
from patternstudio.runtime.__main__ import EXIT_OK, EXIT_STUCK, build_parser, run
from patternstudio.runtime.watchdog import Watchdog
from tests.unit.runtime.fakes import FakeCluster, FakeConsumer, FakeProducer, _ev, _rule_json


def _ticks(dog: Watchdog, n: int, seconds: float = 1.0) -> None:
    for _ in range(n):
        dog.tick(seconds)


def test_it_ends_the_process_only_after_the_limit_without_a_sign_of_life() -> None:
    codes: list[int] = []
    dog = Watchdog(10, end=codes.append)
    dog.beat()
    _ticks(dog, 10)
    assert codes == [] and dog.stuck_s == 9  # the first tick saw the sign of life
    dog.beat()
    _ticks(dog, 1)
    assert dog.stuck_s == 0
    _ticks(dog, 10)
    assert codes == [EXIT_STUCK]


def test_a_process_that_was_frozen_as_a_whole_is_not_stuck() -> None:
    """A paused container, a suspended laptop: the watchdog may wake up before the worker."""
    codes: list[int] = []
    dog = Watchdog(10, end=codes.append)
    dog.tick(3600.0)
    dog.tick(3600.0)
    assert codes == [] and dog.stuck_s < 10


def test_without_a_limit_it_only_measures() -> None:
    codes: list[int] = []
    dog = Watchdog(None, end=codes.append)
    _ticks(dog, 1000)
    assert codes == [] and dog.stuck_s == 1000


def test_it_says_where_the_worker_hangs(caplog: pytest.LogCaptureFixture) -> None:
    codes: list[int] = []
    release = threading.Event()

    def a_call_that_never_returns() -> None:
        release.wait(10)

    with caplog.at_level(logging.CRITICAL):
        dog = Watchdog(0.2, end=lambda code: (codes.append(code), release.set()), tick_s=0.05)
        dog.start()
        a_call_that_never_returns()
        dog.stop()
    assert codes == [EXIT_STUCK]
    assert "a_call_that_never_returns" in caplog.text


# ---------------------------------------------------------------------------------- the worker
def _cli(tmp_path: Path, stop: Callable[[], bool], producer: Any, *extra: str, **kw: Any) -> int:
    cluster = FakeCluster()
    cluster.produce("rules", 0, b"a", _rule_json("a"))
    for i in range(5):
        cluster.produce("t", 0, b"k", _ev(t="A", n=i))

    def consumer_factory(conf: dict[str, Any]) -> FakeConsumer:
        consumer = FakeConsumer(conf, cluster)
        if conf["group.id"] == "g":
            consumer.rebalance("assign", [("t", 0)])
        return kw["wrap"](consumer) if "wrap" in kw else consumer

    args = build_parser().parse_args(
        ["worker", "--bootstrap", "b:1", "--state-dir", str(tmp_path), "--events", "t=default",
         "--group", "g", "--rules-topic", "rules", "--snapshot-every-events", "1", *extra]
    )  # fmt: skip
    return run(
        args,
        stop,
        consumer_factory=consumer_factory,
        producer_factory=producer,
        idle_sleep=kw.get("idle_sleep", lambda s: time.sleep(0.01)),
        end_process=kw.get("end", lambda code: None),
    )


def test_a_client_call_that_never_returns_ends_the_worker_and_fails_its_health_check(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    release, codes, health = threading.Event(), [], []
    port: list[int] = []

    class Hanging(FakeProducer):
        def flush(self, timeout: float = -1) -> int:
            while not release.wait(0.05):  # ignores its timeout, like confluent-kafka 2.16
                try:
                    url = f"http://127.0.0.1:{port[0]}/healthz"
                    with urllib.request.urlopen(url, timeout=5):
                        health.append("ok")
                except urllib.error.HTTPError as exc:
                    with exc:
                        health.append(f"{exc.code} {exc.read().decode().strip()}")
            return 0

    def end(code: int) -> None:
        codes.append(code)
        release.set()

    import socket

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port.append(s.getsockname()[1])
    code = _cli(
        tmp_path,
        release.is_set,
        Hanging,
        *("--watchdog-s", "1", "--metrics-port", str(port[0]), "--metrics-host", "127.0.0.1"),
        end=end,
    )
    assert code == EXIT_OK and codes == [EXIT_STUCK]
    assert health[0] == "ok"
    assert health[-1].startswith('503 {"status": "unhealthy", "reasons": ["no progress for ')


def test_waiting_for_a_broker_at_startup_is_not_a_hang(tmp_path: Path) -> None:
    codes: list[int] = []
    started = time.monotonic()

    class Slow:
        """No answer for a while: each request takes a tenth of the limit and fails."""

        def __init__(self, consumer: FakeConsumer) -> None:
            self.consumer = consumer

        def list_topics(self, *a: Any, **kw: Any) -> Any:
            if time.monotonic() < started + 1.5:
                time.sleep(0.05)
                raise RuntimeError("no broker")
            return self.consumer.list_topics(*a, **kw)

        def __getattr__(self, name: str) -> Any:
            return getattr(self.consumer, name)

    left = iter(range(10_000))
    code = _cli(
        tmp_path,
        lambda: next(left) > 200,
        FakeProducer,
        *("--watchdog-s", "0.5"),
        wrap=Slow,
        end=codes.append,
    )
    assert code == EXIT_OK and codes == [] and time.monotonic() - started > 1.5


def test_every_partition_and_every_record_is_a_sign_of_life() -> None:
    """A rebalance with many slow saves and a batch of slow events are one step each."""
    broker = MemoryBroker({"t": 8})
    beats: list[str] = []
    calls: list[int] = []

    class Slow(MemorySnapshotStore):
        def save(self, topic: str, partition: int, data: Any) -> None:
            calls.append(len(beats))
            super().save(topic, partition, data)

        def load(self, topic: str, partition: int) -> Any:
            calls.append(len(beats))
            return super().load(topic, partition)

    worker = Worker(
        broker.join("g", "w"),
        MemoryRuleFeed(broker),
        MemorySink(),
        Slow(),
        ManualClock(),
        WorkerConfig(topics={"t": "default"}),
        beat=lambda: beats.append("x"),
    )
    worker.step()
    for _ in range(50):
        broker.produce("t", b"k", _ev(t="A"))
    before = len(beats)
    worker.step()
    assert len(beats) - before > 50
    worker.stop()
    assert len(calls) == 16 and len(set(calls)) == 16  # always one between two slow calls


def test_zero_switches_the_watchdog_off(tmp_path: Path) -> None:
    codes: list[int] = []
    left = iter(range(1000))

    class Slow(FakeProducer):
        def flush(self, timeout: float = -1) -> int:
            time.sleep(0.3)
            return super().flush(timeout)

    code = _cli(tmp_path, lambda: next(left) > 3, Slow, "--watchdog-s", "0", end=codes.append)
    assert code == EXIT_OK and codes == []

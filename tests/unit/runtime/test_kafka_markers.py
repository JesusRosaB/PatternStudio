"""The producer of the time markers."""

from __future__ import annotations

import gc
import json
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from patternstudio.runtime import ManualClock
from patternstudio.runtime import markers as markers_module
from patternstudio.runtime.__main__ import build_parser, run
from patternstudio.runtime.kafka_markers import KafkaMarkerWriter

from .fakes import FakeCluster, FakeConsumer, FakeError, FakeProducer
from .test_processing_time import ABSENCE, T0
from .test_worker_broker_time import _rule as _absence


class _Producer(FakeProducer):
    """``poll`` hands over the answers, unless ``silent``."""

    def __init__(self, conf: dict[str, Any]) -> None:
        super().__init__(conf)
        self.silent = False
        self.purged = threading.Event()

    def poll(self, timeout: float = 0) -> int:
        super().poll(timeout)
        if not self.silent:
            self._serve()
        return 0

    def purge(self) -> None:
        self.purged.set()


class _Setup:
    def __init__(self, config: dict[str, str] | None = None) -> None:
        self.producers: list[_Producer] = []
        self.now = 0.0
        self.answers: list[str | None] = []
        self.offsets: list[int | None] = []
        self.writer = KafkaMarkerWriter(
            "b:1", config, producer_factory=self.make, monotonic=lambda: self.now
        )

    def make(self, conf: dict[str, Any]) -> _Producer:
        self.producers.append(_Producer(conf))
        return self.producers[-1]

    def write(self, partition: int = 3) -> None:
        self.writer.write("events", partition, self.done)

    def done(self, error: str | None, offset: int | None = None) -> None:
        self.answers.append(error)
        self.offsets.append(offset)


def test_record() -> None:
    setup = _Setup()
    setup.write()
    assert setup.answers == []  # only queued
    setup.writer.serve()
    [producer] = setup.producers
    sent = [(m.topic(), m.partition(), m.key(), m.value(), m.headers()) for m in producer.sent]
    assert sent == [("events", 3, None, None, [("patternstudio-time", b"1")])]
    assert setup.answers == [None]
    assert setup.offsets == [0]
    assert set(producer.polls) == {0}


def test_client_config() -> None:
    """The connection comes from the caller; what makes a marker safe does not."""
    setup = _Setup(
        {
            "sasl.password": "x",
            "bootstrap.servers": "other:1",
            "acks": "1",
            "request.required.acks": "0",
            "message.timeout.ms": "300000",
            "delivery.timeout.ms": "300000",
            "linger.ms": "5000",
            "transactional.id": "t",
        }
    )
    setup.write()
    conf = setup.producers[0].conf
    assert conf["acks"] == "all" and conf["message.timeout.ms"] <= 10_000
    assert conf["bootstrap.servers"] == "b:1"
    assert conf["sasl.password"] == "x"
    others = {"request.required.acks", "delivery.timeout.ms", "transactional.id", "linger.ms"}
    assert not others & set(conf)


def test_no_client_before_the_first_marker() -> None:
    setup = _Setup()
    setup.writer.serve()
    setup.writer.close()
    assert setup.producers == []


def test_a_refusal_is_the_answer() -> None:
    setup = _Setup()
    setup.write()
    setup.producers[0].fail_next = 1
    setup.writer.serve()
    assert setup.answers == ["DELIVERY_FAILED DELIVERY_FAILED happened"]
    setup.write()
    setup.writer.serve()
    assert setup.answers[1:] == [None]
    assert len(setup.producers) == 1


def test_a_full_queue_is_an_answer() -> None:
    setup = _Setup()
    setup.write()
    setup.producers[0].full_forever = True
    setup.write()
    assert len(setup.answers) == 1
    assert "Queue full" in str(setup.answers[0])


def test_a_client_that_cannot_be_made_is_an_answer() -> None:
    answers: list[str | None] = []

    def make(conf: dict[str, Any]) -> Any:
        raise RuntimeError("secret-value")

    writer = KafkaMarkerWriter("b:1", producer_factory=make)
    writer.write("events", 0, lambda error, offset=None: answers.append(error))
    writer.serve()
    writer.close()
    assert len(answers) == 1
    assert answers[0] and "secret-value" not in answers[0]


@pytest.mark.parametrize("how", ["fatal", "silent"])
def test_fatal_error_or_silence_replaces_the_producer(how: str) -> None:
    setup = _Setup()
    setup.write()
    old = setup.producers[0]
    old.silent = True
    limit = 2 * old.conf["message.timeout.ms"] / 1000
    if how == "fatal":
        old.fire_error(FakeError(-150, "_FATAL", _fatal=True))
    else:
        setup.now = limit - 0.1
        setup.writer.serve()
        assert setup.answers == []
        setup.now = limit
    setup.writer.serve()
    assert len(setup.answers) == 1 and setup.answers[0]
    setup.write()
    assert len(setup.producers) == 2
    old._serve()  # its late answer, and its errors, count no more
    old.fire_error(FakeError(-150, "_FATAL", _fatal=True))
    setup.writer.serve()
    assert setup.answers[1:] == [None]
    setup.write()
    assert len(setup.producers) == 2
    assert old.purged.wait(5)


def test_a_replaced_producer_ends_on_another_thread() -> None:
    """Its destructor may wait for ever, so the thread of the worker must not run it, nor may the
    garbage collector on that thread."""
    ended: list[str] = []

    class Producer(_Producer):
        def purge(self) -> None:
            time.sleep(0.05)  # the worker has gone on

        def __del__(self) -> None:
            ended.append(threading.current_thread().name)

    now = 0.0
    writer = KafkaMarkerWriter("b:1", producer_factory=Producer, monotonic=lambda: now)
    writer.write("events", 0, lambda error, offset=None: None)
    writer._producer.silent = True
    gc.disable()
    try:
        now = 1000.0
        writer.serve()
        limit = time.monotonic() + 5
        while not ended and time.monotonic() < limit:
            time.sleep(0.01)
    finally:
        gc.enable()
    assert ended == ["kafka-discard"]


def test_a_transient_error_keeps_the_producer() -> None:
    setup = _Setup()
    setup.write()
    setup.producers[0].fire_error(FakeError(-195, "_TRANSPORT"))
    setup.writer.serve()
    setup.write()
    assert len(setup.producers) == 1


def test_close_is_bounded() -> None:
    setup = _Setup()
    setup.write()
    forever = threading.Event()
    setup.producers[0].flush = lambda timeout=-1: forever.wait(30)  # type: ignore[assignment,method-assign]
    began = time.monotonic()
    setup.writer.close()
    assert time.monotonic() - began < 10
    forever.set()


def test_close_sends_what_is_queued() -> None:
    setup = _Setup()
    setup.write()
    setup.writer.close()
    assert len(setup.producers[0].sent) == 1


# ------------------------------------------------------------ from the command line
class _Cluster(FakeCluster):
    """The clock of the broker is that of the test, and its append times are in the log."""

    def __init__(self, clock: ManualClock) -> None:
        super().__init__()
        self.clock = clock

    def append(self, value: bytes | None, headers: Any = None) -> None:
        self.produce("t", 0, b"k", value, ts_type=2, headers=headers)
        log = self.logs["t", 0]
        log[-1] = (b"k", value, self.clock.now_ms())


@pytest.mark.parametrize("event_time", [False, True])
def test_a_quiet_partition_of_the_command(
    tmp_path: Path, event_time: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(markers_module, "MIN_INTERVAL_S", 0)  # it is real time here
    clock = ManualClock(T0)
    cluster = _Cluster(clock)
    rule = _absence("r", ABSENCE)
    cluster.produce("rules", 0, b"r", rule.model_dump_json().encode())
    cluster.append(b'{"t": "A"}')
    producers: list[_Producer] = []

    class Broker(_Producer):
        """Stores the markers in the log that the worker reads."""

        def __init__(self, conf: dict[str, Any]) -> None:
            super().__init__(conf)
            producers.append(self)

        def _deliver(self, msg: Any, cb: Any) -> None:
            if msg.topic() != "t":
                super()._deliver(msg, cb)
                return
            cluster.append(msg.value(), msg.headers())
            msg._offset = len(cluster.logs["t", 0]) - 1
            self.sent.append(msg)
            cb(None, msg)

    def consumer(conf: dict[str, Any]) -> FakeConsumer:
        made = FakeConsumer(conf, cluster)
        if conf["group.id"] == "g1":
            made.rebalance("assign", [("t", 0)])
        return made

    steps = 0

    def stop() -> bool:
        nonlocal steps
        steps += 1
        clock.advance(100)
        return steps > 200

    argv = ["worker", "--bootstrap", "b:1", "--state-dir", str(tmp_path), "--events", "t=default",
            "--group", "g1", "--rules-topic", "rules"]  # fmt: skip
    code = run(
        build_parser().parse_args([*argv, "--event-time"] if event_time else argv),
        stop,
        consumer_factory=consumer,
        producer_factory=Broker,
        clock=clock,
        idle_sleep=lambda s: None,
    )
    assert code == 0
    markers = [m for p in producers for m in p.sent if m.topic() == "t"]
    alerts = [m for p in producers for m in p.sent if m.topic() == "patternstudio.alerts"]
    assert (len(markers), len(alerts)) == ((0, 0) if event_time else (2, 1))
    if not event_time:
        alert = json.loads(alerts[0].value() or b"")
        assert alert["ts_ms"] == T0 + 10_000
        assert T0 + 10_200 < alert["emitted_at_ms"] < T0 + 11_000  # by the clock of the worker
        assert cluster.committed["g1"] == {("t", 0): 3}

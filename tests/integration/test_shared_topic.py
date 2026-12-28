"""Several streams in one events topic, against a real broker.

Skipped unless ``PATTERNSTUDIO_KAFKA`` names a bootstrap server, like ``test_kafka_worker.py``.

**Joins.** Orders, payments and shipments are three streams of one topic, sent by
``examples/shared_topic_producer.py``. Two worker processes join them while the owner of open sequences is
killed, or the leaders of the partitions change. The alerts must be exactly those of
``scripts/compare_alerts.py``, which runs the engine over the topic as it was stored. The test with the
leaders needs the three brokers of ``docker-compose.three.yml`` and ``PATTERNSTUDIO_CLUSTER=1``.

**Producers.** The examples in Python and Java must send every key to the partition that the API chooses.
The one in Java runs in a container with the libraries of the Kafka image, on the network of this
machine, so it needs Docker. Both images are fetched if they are not there.
"""

from __future__ import annotations

import importlib.util
import json
import os
import random
import shutil
import subprocess
import sys
import uuid
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

pytestmark = pytest.mark.integration

BOOTSTRAP = os.environ.get("PATTERNSTUDIO_KAFKA", "")
if not BOOTSTRAP:
    pytest.skip("PATTERNSTUDIO_KAFKA is not set", allow_module_level=True)
ck: Any = pytest.importorskip("confluent_kafka")

from test_kafka_time import _Run, _wait
from test_kafka_worker import STATE_TOPIC

from examples import shared_topic_producer as example
from patternstudio.ir.models import Rule
from patternstudio.runtime.streams import STREAM_HEADER
from scripts.compare_alerts import (
    CompareError,
    Report,
    RuleChange,
    compare,
    dump_topic,
    replay_to_end,
)

if TYPE_CHECKING:
    from cluster import Cluster

EXAMPLES = Path(__file__).resolve().parents[2] / "examples"
KAFKA_IMAGE = os.environ.get("KAFKA_IMAGE") or (
    "apache/kafka:3.8.0@sha256:c89f315cff967322c5d2021434b32271393cb193aa7ec1d43e97341924e57069"
)
JAVA_IMAGE = "eclipse-temurin:21"
PARTITIONS = 3
ORDERS = 60
DEADLINE_S = 240.0
APPEND_TIME = {"message.timestamp.type": "LogAppendTime"}
ARABIC = ("-Duser.language=ar", "-Duser.country=EG")
"""A locale of Java that has digits of its own, which must not get into a key."""


def _require(there: bool, what: str) -> None:
    """Skip without it, or fail with ``PATTERNSTUDIO_NO_SKIPS=1``, as in the jobs of CI."""
    if not there:
        no_skips = os.environ.get("PATTERNSTUDIO_NO_SKIPS") == "1"
        (pytest.fail if no_skips else pytest.skip)(f"{what} is not installed")


# ------------------------------------------------------------------------------------ joins
def _step(stream: str, mode: str = "match") -> dict[str, Any]:
    return {"mode": mode, "event": {"kind": "event", "stream": stream}}


def _join(rule_id: str, within_ms: int, *steps: dict[str, Any]) -> dict[str, Any]:
    return {
        "ir_version": 2,
        "id": rule_id,
        "name": rule_id,
        "partition_by": ["order_id"],
        "pattern": {"kind": "sequence", "within_ms": within_ms, "steps": list(steps)},
    }


RULES = [
    _join("fulfilled", 600_000, _step("order"), _step("payment"), _step("shipment")),
    _join("unpaid", 120_000, _step("order"), _step("payment", "not")),
]


def _paid(order: int) -> bool:
    return order % 5 != 0


def _shipped(order: int) -> bool:
    return order % 3 != 0


class _Joins(_Run):
    """Two workers with ``--shared-events``, and one producer for the three streams."""

    def __init__(self, tmp_path: Path) -> None:
        super().__init__(tmp_path)
        self.producer = example.make_producer(BOOTSTRAP)
        self.lost: list[str] = []
        for rule in RULES:
            Rule.model_validate(rule)  # a worker only logs that a rule is invalid
            self.rule(rule)
        self.workers = [self.start(), self.start()]

        def shared_out() -> bool:
            owned = [self.metrics(w).get("partitions_owned", 0) for w in self.workers]
            return sum(owned) == PARTITIONS and all(owned)

        _wait(shared_out, "both workers to own partitions", DEADLINE_S)

    def deployment(self, name: str, **shared: str) -> dict[str, str]:
        return {
            "events": self.topic(f"events-{name}", PARTITIONS, **APPEND_TIME),
            "events_option": "--shared-events",
            "rules": self.topic(f"rules-{name}", **{"cleanup.policy": "compact"}),
            "alerts": self.topic(f"alerts-{name}"),
            "group": f"ps-shared-{name}-{self.id}",
            "state": self.topic(f"state-{name}", PARTITIONS, **STATE_TOPIC),
        }

    def step(self, stream: str, orders: Sequence[int]) -> None:
        """One event of the stream for each of the orders, confirmed by the broker."""
        for order in orders:
            event = {"order_id": f"pedido-ñ-{order}"}
            topic = self.topics["events"]
            example.send(self.producer, topic, stream, event, ["order_id"], self.lost)
        assert self.producer.flush(DEADLINE_S) == 0 and not self.lost, self.lost

    def _consumer(self) -> Any:
        return ck.Consumer(
            {
                "bootstrap.servers": BOOTSTRAP,
                "group.id": f"ps-shared-read-{uuid.uuid4().hex}",
                "enable.auto.commit": False,
                "enable.partition.eof": True,
            }
        )

    def dump(self, name: str) -> list[Any]:
        consumer = self._consumer()
        try:
            return list(dump_topic(consumer, self.topics[name], tp=ck.TopicPartition))
        finally:
            consumer.close()

    def wait_read(self) -> None:
        """Until the group committed all that the events topic holds now: the snapshots are saved
        before that, and the alerts sent."""
        parts = [ck.TopicPartition(self.topics["events"], p) for p in range(PARTITIONS)]
        c = ck.Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": self.topics["group"]})
        ends: dict[int, int] = {}

        def read() -> bool:
            try:
                for part in parts:
                    if part.partition not in ends:
                        ends[part.partition] = c.get_watermark_offsets(part, timeout=10)[1]
                return all(at.offset >= ends[at.partition] for at in c.committed(parts, 10))
            except ck.KafkaException:  # a broker is away
                return False

        try:
            _wait(read, "the workers to read all events", DEADLINE_S)
        finally:
            c.close()

    def found(self) -> list[dict[str, Any]]:
        return [json.loads(record.value) for record in self.dump("alerts")]

    def alerted(self, rule_id: str) -> set[int]:
        """The orders for which there is an alert of this rule."""
        keys = [a["partition_key"][0] for a in self.found() if a["rule_id"] == rule_id]
        return {int(key.rsplit("-", 1)[1]) for key in keys}

    def report(self) -> tuple[set[str], Report]:
        """The rules of the alerts that the stored events must give, and what the workers sent."""
        changes = [RuleChange(rule["id"], Rule.model_validate(rule)) for rule in RULES]
        expected, _ = replay_to_end(changes, self.dump("events"), None)
        late_ms = int(DEADLINE_S * 1000)
        return {a["rule_id"] for a in expected.values()}, compare(expected, self.found(), late_ms)

    def finish(self) -> None:
        """All alerts are there, exactly the expected ones; some may have come twice."""
        unpaid = {n for n in range(ORDERS) if not _paid(n)}

        def all_alerted() -> bool:
            try:
                return self.alerted("unpaid") >= unpaid
            except (CompareError, ck.KafkaException):  # a broker is away
                return False

        _wait(all_alerted, "the orders without payment", DEADLINE_S)
        self.wait_read()
        rules, report = self.report()
        assert rules == {"fulfilled", "unpaid"}
        assert (report.missing, report.false, report.differs) == ([], [], []), report
        # the replay also expects an alert for a payment that came too late: here none did
        assert self.alerted("unpaid") == unpaid
        assert self.alerted("fulfilled") == {n for n in range(ORDERS) if _paid(n) and _shipped(n)}


@pytest.fixture
def joins(tmp_path: Path) -> Iterator[_Joins]:
    made: list[_Joins] = []

    class Kept(_Joins):
        def __init__(self) -> None:
            made.append(self)  # so that what a failed start left is removed too
            super().__init__(tmp_path)

    try:
        yield Kept()
    finally:
        for run in made:
            run.close()


def test_join_over_three_streams_with_the_owner_killed_between_the_steps(joins: _Joins) -> None:
    paid = [n for n in range(ORDERS) if _paid(n)]
    joins.step("order", range(ORDERS))
    joins.step("payment", paid[::2])
    joins.wait_read()
    victim, survivor = joins.workers
    held = joins.metrics(victim)["partitions_owned"]
    assert held >= 1
    joins.kill(victim)
    joins.step("payment", paid[1::2])  # some of them while nobody owns the partition
    joins.step("shipment", [n for n in range(ORDERS) if _shipped(n)])
    joins.wait_metric(survivor, "partitions_owned", PARTITIONS)
    joins.wait_metric(survivor, "snapshots_restored", held)
    joins.finish()


@pytest.mark.skipif(
    os.environ.get("PATTERNSTUDIO_CLUSTER") != "1", reason="PATTERNSTUDIO_CLUSTER is not 1"
)
def test_leader_change_during_a_join(cluster: Cluster, joins: _Joins) -> None:
    """All leaders move after the first step, and one of them dies after the second."""
    topic = joins.topics["events"]
    joins.step("order", range(ORDERS))
    for partition in range(PARTITIONS):
        old = cluster.leader(topic, partition)
        cluster.move_leader(topic, partition, old % 3 + 1)
    joins.step("payment", [n for n in range(ORDERS) if _paid(n)])
    dead = cluster.leader(topic)
    cluster.kill(dead)
    joins.step("shipment", [n for n in range(ORDERS) if _shipped(n)])
    assert cluster.leader(topic) not in (dead, -1)
    joins.finish()


# ------------------------------------------------------------------------------------ producers
def _key_value(random: random.Random) -> Any:
    return random.choice(
        [
            lambda: f"user-{random.randrange(10**6)}",
            lambda: "".join(random.choices("añÑ中文😀 \"\\/\n\t\x01\x7f\u2028<é", k=8)),
            lambda: random.choice(["", "null", "1", "[1]", "0.5"]),
            lambda: random.randrange(-(10**6), 10**6),
            lambda: random.choice([-1, 1]) * random.getrandbits(80),
            lambda: random.uniform(-1000, 1000),
            lambda: random.random() * 10.0 ** random.randrange(-300, 300),
            lambda: random.choice([0.0, -0.0, 1.0, 1e16, 1e23, 1e-4, 1e-5, -2.5e-7, 2.0**-44]),
            lambda: random.choice([True, False]),
            lambda: None,
        ]
    )()


def _events() -> list[dict[str, Any]]:
    """1000 events with the fields ``a`` and ``b``, one in twenty without ``b``."""
    values = random.Random(17)
    events = []
    for n in range(1000):
        event = {"n": n, "a": _key_value(values), "b": _key_value(values)}
        if n % 20 == 0:
            del event["b"]
        events.append(event)
    return events


def _run_python(_: Path, args: list[str], lines: bytes) -> str:
    command = [sys.executable, str(EXAMPLES / "shared_topic_producer.py"), *args]
    return _checked(command, lines)


def _run_java(tmp: Path, args: list[str], lines: bytes) -> str:
    _require(shutil.which("docker") is not None, "Docker")
    libs = tmp / "libs"
    if not libs.exists():
        container = _checked(["docker", "create", KAFKA_IMAGE]).split()[-1]
        try:
            _checked(["docker", "cp", f"{container}:/opt/kafka/libs", str(libs)])
        finally:
            _checked(["docker", "rm", container])
    name = f"ps-shared-java-{uuid.uuid4().hex[:8]}"
    command = [
        *("docker", "run", "--rm", "-i", "--name", name, "--network", "host"),
        *("--mount", f"type=bind,source={libs},target=/libs,readonly"),
        *("--mount", f"type=bind,source={EXAMPLES},target=/examples,readonly"),
        *(JAVA_IMAGE, "java", *ARABIC, "-cp", "/libs/*"),
        *("/examples/SharedTopicProducer.java", *args),
    ]
    try:
        return _checked(command, lines)
    except subprocess.TimeoutExpired:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, check=False, timeout=60)
        raise


def _checked(command: list[str], stdin: bytes = b"") -> str:
    done = subprocess.run(command, input=stdin, capture_output=True, check=False, timeout=600)
    said = (done.stdout + done.stderr).decode("utf-8", "replace")
    assert done.returncode == 0, said
    return done.stdout.decode("utf-8", "replace")


def _stored(topic: str) -> list[Any]:
    """Every message of the topic."""
    consumer = ck.Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": uuid.uuid4().hex,
            "enable.auto.commit": False,
        }
    )
    messages: list[Any] = []
    try:
        parts = list(consumer.list_topics(topic, timeout=30).topics[topic].partitions)
        ends = [
            consumer.get_watermark_offsets(ck.TopicPartition(topic, p), timeout=30)[1]
            for p in parts
        ]
        consumer.assign([ck.TopicPartition(topic, p, 0) for p in parts])

        def all_read() -> bool:
            messages.extend(m for m in consumer.consume(500, 0.5) if m.error() is None)
            return len(messages) >= sum(ends)

        _wait(all_read, f"the messages of {topic}")
    finally:
        consumer.close()
    return messages


@pytest.mark.parametrize("run_example", [_run_python, _run_java], ids=["python", "java"])
def test_producers_agree_on_the_partition(
    tmp_path: Path, run_example: Callable[[Path, list[str], bytes], str]
) -> None:
    """The same 1000 events through the API and the example, keyed by one field and by two: equal
    partitions, keys, headers and events."""
    _require(importlib.util.find_spec("fastapi") is not None, "fastapi")
    from fastapi.testclient import TestClient

    from patternstudio.api.app import create_app
    from patternstudio.api.kafka_backend import KafkaBackend
    from patternstudio.api.settings import Settings

    events = _events()
    lines = "".join(
        json.dumps({"stream": "pedidos.v2", "event": event}, ensure_ascii=False) + "\n"
        for event in events
    ).encode()
    run = _Run(tmp_path)
    try:
        for fields in (("a",), ("b", "a")):
            by_api, by_example = (
                run.topic(f"{who}-{len(fields)}", 12) for who in ("api", "example")
            )
            backend = KafkaBackend(
                BOOTSTRAP,
                events_topic=by_api,
                rules_topic=run.topics["rules"],
                alerts_topic=run.topics["alerts"],
                event_key_fields=fields,
                shared=True,
            )
            settings = Settings(tokens=("t",), db_path=str(tmp_path / f"{len(fields)}.db"))
            app = create_app(settings, backend=backend)
            with TestClient(app, headers={"Authorization": "Bearer t"}) as api:
                body = {"stream": "pedidos.v2", "events": events}
                answer = api.post("/v2/events", json=body)
            assert answer.status_code == 202, answer.text
            assert answer.json()["rejected"] == []
            said = run_example(tmp_path, [BOOTSTRAP, by_example, ",".join(fields)], lines)
            assert "1000 events stored" in said

            got = []
            for topic in (by_api, by_example):
                found = {}
                for message in _stored(topic):
                    event = json.loads(message.value())
                    assert message.headers() == [(STREAM_HEADER, b"pedidos.v2")]
                    found[event["n"]] = (message.partition(), message.key(), event)
                assert len(found) == len(events)
                got.append(found)
            assert got[0] == got[1]
            assert {partition for partition, _, _ in got[0].values()} == set(range(12))
    finally:
        run.close()

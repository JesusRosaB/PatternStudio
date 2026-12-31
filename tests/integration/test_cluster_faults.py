"""The faults that ``cluster.py`` makes are the ones that other tests count on.

Skipped unless ``PATTERNSTUDIO_CLUSTER=1`` says that the brokers of ``docker-compose.three.yml`` run
on this machine.
"""

from __future__ import annotations

import itertools
import json
import subprocess
import time
import uuid
from collections.abc import Callable, Iterator
from typing import Any

import pytest

pytestmark = pytest.mark.integration

ck: Any = pytest.importorskip("confluent_kafka")
admin_mod: Any = pytest.importorskip("confluent_kafka.admin")

import cluster as cluster_module
import shared_writer as sw
from cluster import BROKERS, Cluster, make_topics

UNCONFIRMED = (
    ck.KafkaError.NOT_ENOUGH_REPLICAS,
    ck.KafkaError.NOT_ENOUGH_REPLICAS_AFTER_APPEND,
    ck.KafkaError._MSG_TIMED_OUT,
)
# Less than the 9 s after which the controllers replace a silent leader: a client that asked
# another broker meanwhile still finds no other leader to write to.
TOO_SHORT_MS = 4_000


def _wait(condition: Callable[[], Any], what: str, limit_s: float = 60) -> None:
    deadline = time.monotonic() + limit_s
    while not condition():
        assert time.monotonic() < deadline, f"timed out: {what}"
        time.sleep(0.2)


def _produce_to(cluster: Cluster, broker: int, topic: str, value: str, limit_ms: int) -> Any:
    """Write through a new client that knows this broker only; the error, or None if confirmed."""
    producer = ck.Producer(
        {
            "bootstrap.servers": cluster.address(broker),
            "acks": "all",
            "message.timeout.ms": limit_ms,
            "log_level": 0,
        }
    )
    errors: list[Any] = []
    producer.produce(topic, value, on_delivery=lambda error, _: errors.append(error))
    assert producer.flush(limit_ms / 1000 + 10) == 0
    [error] = errors
    return error


def _write(cluster: Cluster, topic: str, value: str) -> None:
    assert _produce_to(cluster, cluster.leader(topic), topic, value, 30_000) is None


def _values(cluster: Cluster, topic: str) -> list[str]:
    return sw.committed_values(cluster.bootstrap, topic)


@pytest.fixture
def topic(cluster: Cluster) -> Iterator[str]:
    """A topic with the settings of the cluster, and one confirmed record."""
    name = f"ps-cf-{uuid.uuid4().hex[:8]}"
    admin = admin_mod.AdminClient({"bootstrap.servers": cluster.bootstrap, "log_level": 0})
    make_topics(admin, [admin_mod.NewTopic(name, 1, 3)])
    try:
        _write(cluster, name, "before")
        yield name
    finally:
        try:
            cluster.heal_all()  # a broker that is cut off cannot delete it
        finally:
            admin.delete_topics([name])[name].result(timeout=30)


def test_cut_leader_answers_but_confirms_nothing(cluster: Cluster, topic: str) -> None:
    cluster.cut(old := cluster.leader(topic))
    error = _produce_to(cluster, old, topic, "lost", TOO_SHORT_MS)
    assert error is not None and error.code() in UNCONFIRMED, error
    _wait(lambda: cluster.leader(topic) not in (old, -1), "another leader")
    _write(cluster, topic, "after")
    # it still takes itself for the leader, and says that there is nothing new
    assert cluster.high_watermark_from(cluster.leader(topic), topic) == 2
    assert cluster.high_watermark_from(old, topic) == 1
    assert cluster.leader_seen_by(old, topic) == old


def test_heal_brings_the_broker_back(cluster: Cluster, topic: str) -> None:
    cluster.cut(old := cluster.leader(topic))
    assert _produce_to(cluster, old, topic, "lost", TOO_SHORT_MS) is not None
    _wait(lambda: cluster.leader(topic) not in (old, -1), "another leader")
    _write(cluster, topic, "after")
    cluster.heal(old)
    cluster.wait_in_sync()
    cluster.move_leader(topic, 0, old)
    assert _values(cluster, topic) == ["before", "after"]  # from the one that was cut off


@pytest.mark.parametrize("fault, undo", [("pause", "unpause"), ("kill", "start")])
def test_a_leader_that_stops_is_replaced(
    cluster: Cluster, topic: str, fault: str, undo: str
) -> None:
    old = cluster.leader(topic)
    getattr(cluster, fault)(old)
    with pytest.raises(OSError):
        cluster.high_watermark_from(old, topic)
    _wait(lambda: cluster.leader(topic) not in (old, -1), "another leader")
    _write(cluster, topic, "after")
    getattr(cluster, undo)(old)
    cluster.wait_in_sync()
    cluster.move_leader(topic, 0, old)
    assert _values(cluster, topic) == ["before", "after"]


def test_every_broker_can_lead(cluster: Cluster, topic: str) -> None:
    for broker in BROKERS:
        cluster.move_leader(topic, 0, broker)
        assert cluster.leader(topic) == broker
        _write(cluster, topic, str(broker))
    assert _values(cluster, topic) == ["before", *map(str, BROKERS)]


def test_in_sync_is_not_said_too_early(cluster: Cluster, topic: str) -> None:
    cluster.cut(1)  # at first, all three still say that all is well
    with pytest.raises(AssertionError, match="broker 1 is cut off"):
        cluster.wait_in_sync(timeout_s=0)


def test_everything_is_healed_after_a_test(cluster: Cluster, topic: str) -> None:
    cluster.cut(1)
    cluster.kill(1)
    cluster.cut(2)
    cluster.pause(2)
    with pytest.raises(AssertionError, match="majority"):
        cluster.leader(topic)
    cluster.heal_all()  # what the fixture does
    assert cluster.leader(topic) in BROKERS
    assert _values(cluster, topic) == ["before"]


def _fake_docker(monkeypatch: pytest.MonkeyPatch, label: dict[str, str], broken: str = "") -> Any:
    """Three paused containers instead of docker; the commands that change something."""
    done: list[tuple[str, ...]] = []

    def docker(*args: str, stdin: str | None = None) -> str:
        if args[:2] == ("container", "inspect"):
            state = {"Paused": True, "Running": True}
            networks = {"Networks": {cluster_module.NETWORK: {}}}
            config = {"Labels": label}
            return json.dumps([{"State": state, "NetworkSettings": networks, "Config": config}])
        done.append(args)
        if broken and args[-1].endswith(broken):
            raise subprocess.TimeoutExpired("docker", 60)
        return ""

    monkeypatch.setattr(cluster_module, "_docker", docker)
    return done


@pytest.mark.parametrize("fault", ["cut", "heal", "pause", "unpause", "kill", "start"])
def test_only_labelled_containers_are_touched(monkeypatch: pytest.MonkeyPatch, fault: str) -> None:
    done = _fake_docker(monkeypatch, {})
    with pytest.raises(RuntimeError, match="patternstudio-lab=1"):
        getattr(Cluster(), fault)(1)
    assert done == []


class _Clock:
    """``time`` for ``cluster.py``: a sleep only moves the clock on."""

    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def test_a_broker_that_stops_by_itself_while_it_is_healed_is_started_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Kafka 4.1 can end its own process some seconds after a pause: "Unexpected error in raft
    IO thread", an IllegalStateException. heal_all had started what was stopped before, and
    then waited 120 s for a broker that nobody started."""
    running = {broker: True for broker in BROKERS}
    done: list[tuple[str, ...]] = []

    def docker(*args: str, stdin: str | None = None) -> str:
        broker = int(args[-1].removeprefix(f"{cluster_module.PROJECT}-kafka").removesuffix("-1"))
        if args[:2] == ("container", "inspect"):
            up = running[broker]
            state = {"Paused": False, "Running": up, "ExitCode": 0 if up else 1}
            networks = {"Networks": {cluster_module.NETWORK: {}}}
            config = {"Labels": {"patternstudio-lab": "1"}}
            return json.dumps([{"State": state, "NetworkSettings": networks, "Config": config}])
        done.append(args)
        running[broker] = args[0] == "start" or running[broker]
        return ""

    views = itertools.count()

    def view(self: Cluster, broker: int) -> cluster_module.View:
        if next(views) == 0:
            running[2] = False  # it answers once more, then its process ends
        return cluster_module.View(frozenset(b for b, up in running.items() if up), {})

    monkeypatch.setattr(cluster_module, "_docker", docker)
    monkeypatch.setattr(cluster_module, "time", _Clock())
    monkeypatch.setattr(Cluster, "_view", view)
    monkeypatch.setattr(Cluster, "_forwarding_problem", lambda self, broker, body: "")
    monkeypatch.setattr(Cluster, "wait_transactions", lambda self: None)  # needs a real client
    with pytest.warns(UserWarning, match="broker 2 stopped by itself"):
        Cluster().heal_all()
    assert done == [("start", f"{cluster_module.PROJECT}-kafka2-1")]


def test_a_broker_that_stops_again_is_not_started_without_end(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    done: list[tuple[str, ...]] = []

    def docker(*args: str, stdin: str | None = None) -> str:
        if args[:2] == ("container", "inspect"):
            stopped = args[-1].endswith("kafka2-1")
            state = {"Paused": False, "Running": not stopped, "ExitCode": 1 if stopped else 0}
            networks = {"Networks": {cluster_module.NETWORK: {}}}
            config = {"Labels": {"patternstudio-lab": "1"}}
            return json.dumps([{"State": state, "NetworkSettings": networks, "Config": config}])
        done.append(args)
        return ""

    everyone = cluster_module.View(frozenset(BROKERS), {})
    monkeypatch.setattr(cluster_module, "_docker", docker)
    monkeypatch.setattr(cluster_module, "time", _Clock())
    monkeypatch.setattr(Cluster, "_view", lambda self, broker: everyone)
    with (
        pytest.warns(UserWarning, match="broker 2 stopped by itself"),
        pytest.raises(AssertionError, match="broker 2 stopped again"),
    ):
        Cluster().heal_all()
    starts = [args for args in done if args[0] == "start"]
    assert len(starts) == 2  # the one of the first pass, and one more


def test_one_broker_that_cannot_be_healed_does_not_stop_the_others(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    done = _fake_docker(monkeypatch, {"patternstudio-lab": "1"}, broken="kafka1-1")
    with pytest.raises(ExceptionGroup, match="could not be healed") as raised:
        Cluster().heal_all()
    assert len(raised.value.exceptions) == 1
    assert [args[0] for args in done] == ["unpause"] * 3

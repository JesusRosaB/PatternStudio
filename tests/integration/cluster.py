"""The three brokers of ``docker-compose.three.yml``, and what can go wrong with them.

Tests get a :class:`Cluster` from the fixture ``cluster``, which heals everything afterwards. Run as a
program it waits until the brokers are in sync.

A cut takes a broker off the network ``brokers`` with ``docker network disconnect``. It then reaches
neither the other brokers nor the controllers, and its published port still answers.

What a broker says is asked over a plain connection to it, with two requests of the Kafka
protocol. A client is no use for that: one that is given a single broker soon asks the others too.
"""

from __future__ import annotations

import json
import os
import socket
import struct
import subprocess
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

CLUSTER = os.environ.get("PATTERNSTUDIO_CLUSTER") == "1"
REPLICAS = 3 if CLUSTER else 1
PROJECT = os.environ.get("COMPOSE_PROJECT_NAME") or "patternstudio-three"
NETWORK = f"{PROJECT}_brokers"
BROKERS = (1, 2, 3)
ANSWER_S = 5.0  # limit of one answer of a broker
AGREE_S = 20.0  # limit for brokers to know the same
DOCKER_S = 60.0  # limit of one docker command
METADATA, LIST_OFFSETS = 3, 2  # numbers of requests in the protocol
TOOLS = "/opt/kafka/bin"


@dataclass(frozen=True)
class Partition:
    leader: int  # -1: none
    replicas: tuple[int, ...]  # the preferred leader comes first
    in_sync: frozenset[int]


@dataclass(frozen=True)
class View:
    """What one broker says about the cluster."""

    brokers: frozenset[int]
    partitions: dict[tuple[str, int], Partition]


class _Reader:
    """The types of the Kafka protocol, from an answer."""

    def __init__(self, data: bytes) -> None:
        self.data, self.at = data, 0

    def number(self, form: str) -> int:
        """``b``, ``h``, ``i`` or ``q``: 1, 2, 4 or 8 bytes."""
        [value] = struct.unpack_from(f">{form}", self.data, self.at)
        self.at += struct.calcsize(f">{form}")
        return int(value)

    def text(self) -> str:
        size = max(self.number("h"), 0)  # -1: null
        self.at += size
        return self.data[self.at - size : self.at].decode()

    def array(self, item: Callable[[], Any]) -> list[Any]:
        return [item() for _ in range(self.number("i"))]


def _text(value: str) -> bytes:
    data = value.encode()
    return struct.pack(">h", len(data)) + data


def _docker(*args: str, stdin: str | None = None) -> str:
    done = subprocess.run(
        ["docker", *args],
        input=stdin,
        capture_output=True,
        check=False,
        encoding="utf-8",
        timeout=DOCKER_S,
    )
    if done.returncode:
        raise RuntimeError(f"docker {' '.join(args)}: {done.stderr.strip() or done.stdout.strip()}")
    return done.stdout


class Cluster:
    """Brokers are named by their ids, 1 to 3."""

    bootstrap = "127.0.0.1:39092,127.0.0.1:39093,127.0.0.1:39094"

    # what brokers say

    def address(self, broker: int) -> str:
        return self.bootstrap.split(",")[broker - 1]

    def leader(self, topic: str, partition: int = 0) -> int:
        """The leader that all brokers name which reach each other, or -1 while there is none.

        One of them can be some moments behind, the new leader itself too, and a client that is
        sent back to a leader that is cut off may stay with it until its messages time out.
        """
        deadline = time.monotonic() + AGREE_S
        while True:
            found = [view.partitions.get((topic, partition)) for view in self._majority()]
            named = {p.leader if p else None for p in found}
            if len(named) == 1 and (leader := named.pop()) is not None:
                return leader
            assert time.monotonic() < deadline, f"{topic}[{partition}]: no agreement in {found}"
            time.sleep(0.1)

    def leader_seen_by(self, broker: int, topic: str, partition: int = 0) -> int:
        """Of a broker that is cut off, not the truth."""
        return self._view(broker).partitions[topic, partition].leader

    def high_watermark_from(self, broker: int, topic: str, partition: int = 0) -> int:
        """The end of the partition as this broker says it, which must take itself for the leader."""
        body = struct.pack(">ii", -1, 1) + _text(topic) + struct.pack(">iiq", 1, partition, -1)
        answer = self._ask(broker, LIST_OFFSETS, body)
        answer.at += 4  # one topic
        answer.text()
        answer.at += 4 + 4  # one partition, its number
        error = answer.number("h")
        assert error == 0, f"broker {broker} answers with error {error} for {topic}[{partition}]"
        answer.at += 8  # the timestamp
        return answer.number("q")

    def wait_in_sync(self, timeout_s: float = 60, topics: Mapping[str, int] | None = None) -> None:
        """Until all three say that all are there, and that each partition has a leader and all
        its replicas in sync. ``topics`` with their numbers of partitions must be known as well."""
        deadline = time.monotonic() + timeout_s
        while problem := self._problem(topics or {}):
            assert time.monotonic() < deadline, f"not in sync after {timeout_s} s: {problem}"
            time.sleep(0.5)

    # faults

    def cut(self, broker: int) -> None:
        """Off the network of the brokers, but still there for clients."""
        if self._connected(self._inspect(broker)):
            _docker("network", "disconnect", NETWORK, self._name(broker))

    def heal(self, broker: int) -> None:
        if not self._connected(self._inspect(broker)):
            alias = f"broker{broker}"  # the name that the others have for it
            _docker("network", "connect", "--alias", alias, NETWORK, self._name(broker))

    def pause(self, broker: int) -> None:
        _docker("pause", self._name(broker))

    def unpause(self, broker: int) -> None:
        _docker("unpause", self._name(broker))

    def kill(self, broker: int) -> None:
        _docker("kill", self._name(broker))

    def start(self, broker: int) -> None:
        _docker("start", self._name(broker))

    def move_leader(self, topic: str, partition: int, broker: int) -> None:
        """Make this broker the preferred leader, and elect it."""
        self.leader(topic, partition)  # all know the topic
        where = topic, partition
        replicas = self._majority()[0].partitions[where].replicas
        assert broker in replicas, f"broker {broker} has no replica of {topic}[{partition}]"
        order = [broker, *(r for r in replicas if r != broker)]
        plan = {
            "version": 1,
            "partitions": [{"topic": topic, "partition": partition, "replicas": order}],
        }
        server = ("--bootstrap-server", ",".join(f"broker{b}:9092" for b in self._able()))
        tool = f"{TOOLS}/kafka-reassign-partitions.sh"
        said = self._run(
            tool,
            *server,
            "--reassignment-json-file",
            "/dev/stdin",
            "--execute",
            stdin=json.dumps(plan),
        )
        self._until(
            lambda: all(v.partitions[where].replicas[0] == broker for v in self._majority()), said
        )
        said = self._run(
            *(f"{TOOLS}/kafka-leader-election.sh", *server, "--election-type", "preferred"),
            *("--topic", topic, "--partition", str(partition)),
        )
        self._until(lambda: self.leader(topic, partition) == broker, said)

    def heal_all(self) -> None:
        """Undo every fault, whoever made it, and wait until the brokers are in sync."""
        for broker in BROKERS:
            if self._inspect(broker)["State"]["Paused"]:
                self.unpause(broker)
            self.heal(broker)
            if not self._inspect(broker)["State"]["Running"]:
                self.start(broker)
        self.wait_in_sync(120)

    # inside

    def _name(self, broker: int) -> str:
        return f"{PROJECT}-kafka{broker}-1"

    def _inspect(self, broker: int) -> Any:
        return json.loads(_docker("container", "inspect", self._name(broker)))[0]

    def _connected(self, container: Any) -> bool:
        return NETWORK in container["NetworkSettings"]["Networks"]

    def _fault(self, broker: int) -> str:
        container = self._inspect(broker)
        state = container["State"]
        if not state["Running"]:
            return "is not running"
        if state["Paused"]:
            return "is paused"
        return "" if self._connected(container) else "is cut off"

    def _able(self) -> list[int]:
        """The brokers that run and reach each other; at least two, or nothing can be known."""
        able = [broker for broker in BROKERS if not self._fault(broker)]
        assert len(able) > len(BROKERS) // 2, f"no majority: only {able} can reach others"
        return able

    def _majority(self) -> list[View]:
        """What the brokers say that reach each other, without one that is only starting."""
        views, problems = [], []
        for broker in self._able():
            try:
                views.append(self._view(broker))
            except OSError as exc:
                problems.append(f"broker {broker}: {exc}")
        assert views, f"no broker answers: {problems}"
        return views

    def _view(self, broker: int) -> View:
        answer = self._ask(broker, METADATA, struct.pack(">i", -1))  # all topics
        number = answer.number

        def node() -> int:
            broker_id = number("i")
            answer.text()  # host
            number("i")  # port
            answer.text()  # rack
            return broker_id

        partitions: dict[tuple[str, int], Partition] = {}

        def topic() -> None:
            number("h")  # the errors are also in the leaders, as -1
            name = answer.text()
            number("b")  # internal

            def partition() -> None:
                number("h")
                index, leader = number("i"), number("i")
                replicas, in_sync = (answer.array(lambda: number("i")) for _ in range(2))
                partitions[name, index] = Partition(leader, tuple(replicas), frozenset(in_sync))

            answer.array(partition)

        brokers = frozenset(answer.array(node))
        number("i")  # controller
        answer.array(topic)
        return View(brokers, partitions)

    def _ask(self, broker: int, request: int, body: bytes) -> _Reader:
        """Version 1 of the request, over a connection of its own. ``OSError``: no answer."""
        host, port = self.address(broker).split(":")
        message = struct.pack(">hhi", request, 1, 0) + _text("cluster.py") + body
        with socket.create_connection((host, int(port)), timeout=ANSWER_S) as connection:
            connection.sendall(struct.pack(">i", len(message)) + message)
            with connection.makefile("rb") as stream:
                size = stream.read(4)
                data = stream.read(struct.unpack(">i", size)[0]) if len(size) == 4 else b""
        if not data:
            raise ConnectionError("the connection was closed without an answer")
        answer = _Reader(data)
        answer.number("i")  # the number of the request
        return answer

    def _problem(self, topics: Mapping[str, int]) -> str:
        """Why the cluster is not in sync, or an empty string."""
        leaders = []
        for broker in BROKERS:
            # after a fault it takes the others some seconds to notice
            if fault := self._fault(broker):
                return f"broker {broker} {fault}"
            try:
                view = self._view(broker)
            except OSError as exc:
                return f"broker {broker} does not answer: {exc}"
            if away := set(BROKERS) - view.brokers:
                return f"broker {broker} does not see {sorted(away)}"
            for topic, count in topics.items():
                if (topic, count - 1) not in view.partitions:
                    return f"broker {broker} does not know {count} partitions of {topic}"
            for (topic, index), p in view.partitions.items():
                if p.leader < 0 or p.in_sync != set(p.replicas):
                    return f"broker {broker} says of {topic}[{index}]: {p}"
            leaders.append({where: p.leader for where, p in view.partitions.items()})
        return "" if leaders[0] == leaders[1] == leaders[2] else "they name different leaders"

    def _run(self, *command: str, stdin: str | None = None) -> str:
        return _docker("exec", "-i", self._name(self._able()[0]), *command, stdin=stdin)

    def _until(self, condition: Callable[[], bool], said: str) -> None:
        deadline = time.monotonic() + 30
        while not condition():
            assert time.monotonic() < deadline, f"no effect within 30 s: {said}"
            time.sleep(0.2)


def wait_known(topics: Mapping[str, int]) -> None:
    """Call it after making topics or adding partitions, with the number of partitions of each.

    The brokers hear of them one after the other, and a consumer that joins a group in between can
    get no partition, for more than a minute (librdkafka 2.15.1)."""
    if CLUSTER:
        Cluster().wait_in_sync(topics=topics)


if __name__ == "__main__":
    Cluster().wait_in_sync(180)
    print("the three brokers are in sync")

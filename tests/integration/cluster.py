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
import warnings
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
HEAL_S = 120.0  # limit for brokers to be in sync again after the faults are undone
METADATA, LIST_OFFSETS, CREATE_TOPICS = (3, 1), (2, 1), (19, 2)  # requests and their versions
LABEL = "patternstudio-lab"
TOOLS = "/opt/kafka/bin"
PROBE_TOPIC = "ps-transaction-check"  # one partition led by each broker; kept until "down -v"
PROBE_S = 10.0  # limit of one probe transaction; a healthy one takes well under a second
TRANSACTION_PARTITIONS = 50  # of __transaction_state, the default of Kafka
_faulted = False  # a broker was cut off, paused or killed since the transactions were probed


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


def _fault() -> None:
    global _faulted
    _faulted = True


def _java_hash(text: str) -> int:
    """``String.hashCode`` of Java, by which Kafka finds the coordinator of a transactional id."""
    h = 0
    for char in text:  # the ids here are ASCII: one UTF-16 unit each
        h = (31 * h + ord(char)) & 0xFFFFFFFF
    return h - (1 << 32) if h >= 1 << 31 else h


def _java_abs(n: int) -> int:
    """``Utils.abs`` of Kafka."""
    return 0 if n == -(1 << 31) else abs(n)


def _probe(ck: Any, bootstrap: str, txn_id: str) -> str | None:
    """One transaction with a record for each partition of the probe topic; ``None`` if it was
    committed within ``PROBE_S``, otherwise what went wrong."""
    ms = int(PROBE_S * 1000)
    producer = ck.Producer(
        {
            "bootstrap.servers": bootstrap,
            "transactional.id": txn_id,
            "transaction.timeout.ms": ms,
            "message.timeout.ms": ms,
            "log_level": 0,
        }
    )
    try:
        producer.init_transactions(PROBE_S)
        producer.begin_transaction()
        for p in range(len(BROKERS)):
            producer.produce(PROBE_TOPIC, b"", partition=p)
        producer.commit_transaction(PROBE_S)
    except ck.KafkaException as exc:
        return str(exc.args[0])
    finally:
        producer.flush(0)
    return None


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

    bootstrap = "127.0.0.1:27092,127.0.0.1:27093,127.0.0.1:27094"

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
        _fault()
        if self._connected(self._inspect(broker)):
            _docker("network", "disconnect", NETWORK, self._name(broker))

    def heal(self, broker: int) -> None:
        if not self._connected(self._inspect(broker)):
            alias = f"broker{broker}"  # the name that the others have for it
            _docker("network", "connect", "--alias", alias, NETWORK, self._name(broker))

    def pause(self, broker: int) -> None:
        _fault()
        self._command("pause", broker)

    def unpause(self, broker: int) -> None:
        self._command("unpause", broker)

    def kill(self, broker: int) -> None:
        _fault()
        self._command("kill", broker)

    def start(self, broker: int) -> None:
        self._command("start", broker)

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
        """Undo every fault, whoever made it, and wait until the brokers are in sync and take
        requests for the controller again. If one cannot be healed, the others still are.

        A broker that stops by itself while the others take it back is started once more, with a
        warning: Kafka 4.1 can end its own process some seconds after a pause ("Unexpected error
        in raft IO thread", an IllegalStateException), and nothing else would start it."""
        errors = []
        for broker in BROKERS:
            try:
                if self._inspect(broker)["State"]["Paused"]:
                    self.unpause(broker)
                self.heal(broker)
                if not self._inspect(broker)["State"]["Running"]:
                    self.start(broker)
            except (RuntimeError, subprocess.SubprocessError) as exc:
                errors.append(exc)
        if errors:
            raise ExceptionGroup("brokers could not be healed", errors)
        started: set[int] = set()
        deadline = time.monotonic() + HEAL_S
        while problem := self._problem({}):
            for broker in self._stopped():
                assert broker not in started, f"broker {broker} stopped again: {problem}"
                code = self._inspect(broker)["State"].get("ExitCode")
                with warnings.catch_warnings():  # in the summary of pytest, not an error
                    warnings.simplefilter("default")
                    warnings.warn(
                        f"broker {broker} stopped by itself while it was healed (exit code {code});"
                        " it is started again",
                        stacklevel=2,
                    )
                self.start(broker)
                started.add(broker)
                deadline = time.monotonic() + HEAL_S
            assert time.monotonic() < deadline, f"not in sync after {HEAL_S} s: {problem}"
            time.sleep(0.5)
        self.wait_forwarding()
        global _faulted
        if _faulted:
            self.wait_transactions()
            _faulted = False

    def wait_transactions(self, timeout_s: float = HEAL_S) -> None:
        """Until a transaction with a partition on every broker commits within ``PROBE_S``, with
        its coordinator on each broker that has one.

        After the tests that cut brokers off, broker 2 of CI kept requests of its channels for
        transactions (ADD_PARTITIONS_TO_TXN to the coordinator, WRITE_TXN_MARKERS to the leaders)
        30 to 60 s without an answer, minutes later, to another broker and to itself. The clients
        of the next tests timed out in between: a produce, a commit of offsets, and with what was
        left a ``CONCURRENT_TRANSACTIONS``. The probe uses every such pair of brokers once, so that
        a connection that lost a request is replaced here and not in a test."""
        import confluent_kafka as ck  # only the probe needs a client

        self._probe_topic()
        for p, broker in enumerate(BROKERS):
            if self.leader(PROBE_TOPIC, p) != broker:
                self.move_leader(PROBE_TOPIC, p, broker)
        deadline = time.monotonic() + timeout_s
        if not self._ids_by_coordinator():  # no transaction yet: the first one makes the topic
            _probe(ck, self.bootstrap, "ps-transaction-check-0")
            self._until(lambda: bool(self._ids_by_coordinator()), "__transaction_state")
        for coordinator, txn_id in self._ids_by_coordinator().items():
            while problem := _probe(ck, self.bootstrap, txn_id):
                assert time.monotonic() < deadline, (
                    f"no transaction with its coordinator on broker {coordinator} commits: "
                    f"{problem}"
                )
                time.sleep(0.5)

    def _probe_topic(self) -> None:
        if all((PROBE_TOPIC, p) in v.partitions for v in self._majority() for p in range(3)):
            return
        rotated = [[*BROKERS[p:], *BROKERS[:p]] for p in range(len(BROKERS))]
        tool = f"{TOOLS}/kafka-topics.sh"
        server = ("--bootstrap-server", ",".join(f"broker{b}:9092" for b in self._able()))
        assignment = ",".join(":".join(map(str, replicas)) for replicas in rotated)
        create = ("--create", "--if-not-exists", "--topic", PROBE_TOPIC)
        self._run(tool, *server, *create, "--replica-assignment", assignment)
        self._until(
            lambda: all((PROBE_TOPIC, 2) in v.partitions for v in self._majority()), "probe topic"
        )

    def _ids_by_coordinator(self) -> dict[int, str]:
        """A transactional id for each broker that leads a partition of ``__transaction_state``."""
        view = self._majority()[0]
        leaders = {
            p: part.leader
            for (topic, p), part in view.partitions.items()
            if topic == "__transaction_state"
        }
        found: dict[int, str] = {}
        for n in range(10_000):
            txn_id = f"ps-transaction-check-{n}"
            leader = leaders.get(_java_abs(_java_hash(txn_id)) % TRANSACTION_PARTITIONS, -1)
            if leader in BROKERS and leader not in found:
                found[leader] = txn_id
            if len(found) == len(set(leaders.values()) & set(BROKERS)):
                break
        return found

    def wait_forwarding(self, timeout_s: float = 90) -> None:
        """Until every broker passes a request on to the controller and brings the answer back.

        After a cut a broker can wait 30 s for an answer over the old connection, although all
        are in sync. An admin call that goes through it fails if it has no more time than that."""
        # one topic, 1 partition, 3 replicas, no assignments, no settings; 5 s; only validated
        body = struct.pack(">i", 1) + _text("ps-forwarding-check")
        body += struct.pack(">ihiii?", 1, 3, 0, 0, 5000, True)
        deadline = time.monotonic() + timeout_s
        for broker in BROKERS:
            while problem := self._forwarding_problem(broker, body):
                assert time.monotonic() < deadline, f"broker {broker} passes nothing on: {problem}"
                time.sleep(0.2)

    # inside

    def _command(self, command: str, broker: int) -> None:
        self._inspect(broker)  # refuses any other container
        _docker(command, self._name(broker))

    def _name(self, broker: int) -> str:
        return f"{PROJECT}-kafka{broker}-1"

    def _inspect(self, broker: int) -> Any:
        container = json.loads(_docker("container", "inspect", self._name(broker)))[0]
        if (container["Config"]["Labels"] or {}).get(LABEL) != "1":
            raise RuntimeError(
                f"{self._name(broker)} has no label {LABEL}=1: not a broker for tests"
            )
        return container

    def _forwarding_problem(self, broker: int, body: bytes) -> str:
        try:
            answer = self._ask(broker, CREATE_TOPICS, body)
        except OSError as exc:
            return repr(exc)
        answer.at += 4 + 4  # throttled for, one topic
        answer.text()
        error = answer.number("h")
        return f"error {error}: {answer.text()}" if error else ""

    def _stopped(self) -> list[int]:
        return [broker for broker in BROKERS if not self._inspect(broker)["State"]["Running"]]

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

    def _ask(self, broker: int, request: tuple[int, int], body: bytes) -> _Reader:
        """The answer to a request, over a connection of its own. ``OSError``: no answer."""
        host, port = self.address(broker).split(":")
        message = struct.pack(">hhi", *request, 0) + _text("cluster.py") + body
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
        for broker in BROKERS:  # first, so that one that is down is named, not what others miss
            if fault := self._fault(broker):
                return f"broker {broker} {fault}"
        for broker in BROKERS:
            # after a fault it takes the others some seconds to notice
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


def make_topics(admin: Any, new: list[Any]) -> None:
    """Make the topics (``NewTopic``) and wait until every broker knows them, or leave none."""
    names = [topic.topic for topic in new]
    try:
        for future in admin.create_topics(new).values():
            future.result(timeout=30)
        if new[0].replication_factor > 1:
            wait_known({topic.topic: topic.num_partitions for topic in new})
    except BaseException:
        for name, future in admin.delete_topics(names).items():
            try:
                future.result(timeout=30)
            except Exception as exc:  # noqa: BLE001 - the first error is the one that counts
                print(f"cleanup of {name} failed: {exc}")
        raise


def wait_known(topics: Mapping[str, int]) -> None:
    """Call it after adding partitions, with the number of each topic; :func:`make_topics` does it.

    The brokers hear of them one after the other, and a consumer that joins a group in between can
    get no partition, for more than a minute (librdkafka 2.15.1)."""
    if CLUSTER:
        Cluster().wait_in_sync(topics=topics)


if __name__ == "__main__":
    Cluster().wait_in_sync(180)
    print("the three brokers are in sync")

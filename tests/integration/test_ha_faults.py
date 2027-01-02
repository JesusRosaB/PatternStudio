"""docker-compose.ha.yml with three nodes when brokers fail: killed, cut off, restarted, two of them lost, a full disk,
and none at all for ten minutes.

Skipped unless ``PATTERNSTUDIO_HA=1``. It uses the stack of ``test_ha_stack.py`` (``ha_stack``) and leaves it as it
found it. The whole file takes more than an hour; groups of it can be run with ``-k``::

    PATTERNSTUDIO_HA=1 python -m pytest -m integration tests/integration/test_ha_faults.py -k killed

Each test sends events through the three APIs, 20 a second to each, while the fault lasts, with rules of its own
that join events (a sequence), count them (a window) and wait for one that does not come (an absence). At the end
``scripts/compare_alerts.py`` compares the events topic with the journal of ``scripts/event_generator.py`` and the
alerts with a replay: nothing may be missing, false or lost. The rules of other tests and of other files only
have to carry their names (``version_only``): a test disables its rules at the end, and never deletes them.

The cut needs the image ``ROUTES_IMAGE`` on the computer already (``docker pull`` it, as ``ci.yml`` does): it is run with
``--pull=never``. The job ``ha-faults`` of CI pulls it first.
"""

from __future__ import annotations

import json
import os
import re
import ssl
import threading
import time
import uuid
import zlib
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path
from typing import Any, NamedTuple, Self

import httpx
import pytest

from tests.skips import skip_for

pytestmark = pytest.mark.integration

if os.environ.get("PATTERNSTUDIO_HA") != "1":
    skip_for("docker", "PATTERNSTUDIO_HA is not 1")

from ha import (
    BOOTSTRAP,
    COMPOSE,
    EVENT_PARTITIONS,
    METRICS,
    NODES,
    REPO,
    WITH_TOKEN,
    HaStack,
    docker,
    wait,
)

from patternstudio.api.kafka_backend import event_key
from scripts.event_generator import GeneratorError, api_outcomes, generate

RATE = 20.0  # events a second through each of the three APIs: 60 in all
KEYS = 60
DAY_S = 86_400.0  # the generator runs until the traffic stops
REQUESTS = 21  # to each API for each partition at once: 63, and the API lets 64 wait
# the time that the APIs give the broker for the events of a request (docker-compose.ha.yml); their producer gives
# a message up after 0.8 of it (message.timeout.ms, patternstudio/api/kafka_backend.py)
[_INGEST] = re.findall(r"PATTERNSTUDIO_API_INGEST_TIMEOUT_S: (\d+)", COMPOSE.read_text("utf-8"))
INGEST_TIMEOUT_S = float(_INGEST)
GIVE_UP_S = 0.8 * INGEST_TIMEOUT_S
# partitions of a lost leader take events again within this time (the ruling): requests sent to the old leader
# just before the new one is known get no answer before their producer gives up, so their partition stores
# nothing new until GIVE_UP_S after the fault (24 s; the cut cases first stored after 15 to 25 s)
BACK_S = 30.0
assert BACK_S >= GIVE_UP_S + 5, (BACK_S, INGEST_TIMEOUT_S)
EARLY_S = 2.0  # an event sent this long before a fault may still be waiting for its broker
# the others take a lost broker out of every ISR within this time: 8.5 to 17 s measured, polled every 3 s or so.
# Until then the partitions whose leader stayed wait for it too (acks=all), so OTHERS_S may not be shorter: a
# fence of 26 s fails in _gone, with its own message, before check_ingestion would blame an answer
FENCE_S = 25.0
OTHERS_S = (
    25.0  # an answer of a partition whose leader stayed (13.3 s measured): see check_ingestion
)
assert OTHERS_S >= FENCE_S
ANSWER_S = INGEST_TIMEOUT_S + 5  # no answer to POST /v2/events takes longer
RESTART_REFUSALS = 60  # answers not 202 in 15 restarts, a second of requests (none seen)
RESTART_S = 5.0  # the slowest answer while brokers restart in turn (1.3 s measured)
RECOVER_S = 90.0  # from the start of a broker that gives back the majority (24 and 29 s measured)
HEALTH_S = 2.0  # the slowest health answer in the ten minutes without a fault (0.12 s measured)
POST_S = 2.0  # the slowest POST /v2/events in those ten minutes (0.17 s measured)
# Task 44: a partition of a leader that is cut off alerts again within this time of the cut, also when its worker
# stayed with the old leader: the new leader is known within FENCE_S, the worker's monitor looks every 5 s, replaces
# the consumer after RECONNECT_S (20 s) without progress, and the group gives the partition out again within the
# session timeout of the workers (10 s); 10 s for the restore, the alert and the API that reads it. Before Task 44
# it alerted only after the heal, 90 s after the cut
L1_S = FENCE_S + 5 + 20 + 10 + 10
# alpine:latest, pinned as CI pulls it; its busybox has "ip"; it must be there already, nothing is pulled
ROUTES_IMAGE = "alpine@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e"
CUT_OFF: set[int] = set()  # brokers whose routes to the others are dropped
TOOLS = "/tmp/t22-tools"
EVENTS = "patternstudio.events"
TOPICS = {"events": EVENTS, "rules": "patternstudio.rules", "state": "patternstudio.state",
          "alerts": "patternstudio.alerts"}  # fmt: skip
PROBE_ID = "t22-probe"


class Answer(NamedTuple):
    at: float  # when the request was sent
    seconds: float  # until its answer
    node: int
    partition: int
    status: int
    wrong: str  # the body, unless the answer was 202 with every event stored


# the status code, and the reasons (with the token) or else the status
HEALTHZ = (
    "import json, urllib.request as u, urllib.error as e\n"
    f"q = u.Request('http://127.0.0.1:9100/healthz', headers={WITH_TOKEN})\n"
    "try:\n    r = u.urlopen(q, timeout=10); code, text = r.status, r.read().decode()\n"
    "except e.HTTPError as x:\n    code, text = x.code, x.read().decode()\n"
    "said = json.loads(text)\n"
    "print(code, '; '.join(said.get('reasons') or [said['status']]))\n"
)


# ------------------------------------------------------------ rules
def _when(tag: str, kind: str) -> dict[str, Any]:
    """An event of this type, sent by this test."""
    return {"kind": "event", "where": {"kind": "and", "items": [
        {"kind": "cmp", "field": "type", "op": "==", "value": kind},
        {"kind": "cmp", "field": "run", "op": "starts_with", "value": f"{tag}-"},
    ]}}  # fmt: skip


def _rules(tag: str) -> list[dict[str, Any]]:
    """A sequence, a window and an absence; the events of the generator have five types."""
    head = {"ir_version": 3, "partition_by": ["sensor_id"]}
    pay = {"kind": "sequence", "within_ms": 30_000,
           "steps": [{"event": _when(tag, "login")}, {"event": _when(tag, "pay")}]}  # fmt: skip
    orders = {"kind": "window", "where": _when(tag, "order")["where"],
              "window": {"type": "sliding", "size_ms": 20_000},
              "field": "amount", "agg": "count", "op": "==", "value": 3}  # fmt: skip
    absent = {"kind": "sequence", "within_ms": 15_000,
              "steps": [{"event": _when(tag, "transfer")},
                        {"mode": "not", "event": _when(tag, "logout")}]}  # fmt: skip
    patterns = {"seq": pay, "window": orders, "absence": absent}
    return [
        {**head, "id": f"{tag}-{n}", "name": f"{tag}-{n}", "pattern": p}
        for n, p in patterns.items()
    ]


PROBE = {
    "ir_version": 3, "id": PROBE_ID, "name": PROBE_ID, "partition_by": ["sensor_id"],
    "pattern": {"kind": "event", "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}},
}  # fmt: skip


def _partition(key: str) -> int:
    """Where the API puts the events of this sensor (crc32, the partitioner ``consistent``)."""
    return zlib.crc32(event_key({"sensor_id": key}, ["sensor_id"])) % EVENT_PARTITIONS


# ------------------------------------------------------------ the brokers
def _name(stack: HaStack, node: int, service: str) -> str:
    return f"{stack.name}-{node}-{service}-1"


DESCRIBE = """
import sys
from confluent_kafka.admin import AdminClient
from patternstudio.runtime.kafka_config import connection_config
admin = AdminClient({**connection_config(), "bootstrap.servers": sys.argv[1]})
for topic in admin.list_topics(timeout=20).topics.values():
    for p in topic.partitions.values():
        print(f"Topic: {topic.topic} Partition: {p.id} Leader: {p.leader} "
              f"Replicas: {','.join(map(str, p.replicas))} Isr: {','.join(map(str, p.isrs))}")
"""


def _describe(
    stack: HaStack, without: int | None = None
) -> list[tuple[str, int, int, set[int], set[int]]]:
    """Topic, partition, leader (-1: none), replicas and those in sync, of every partition. ``without``: as
    the other brokers know it, asked from the network namespace of one of them, which cannot reach that broker:
    a broker that is cut off still answers clients with what it knew before."""
    if without is None:
        text = stack.kafka_tool("kafka-topics.sh", "--describe")
    else:
        peer = next(n for n in NODES if n != without)
        peers = ",".join(f"node{n}.test:9094" for n in NODES if n != without)
        user = "broker"
        settings = [f"--env={k}={v}" for k, v in
                    stack.connection(user, stack.env["PATTERNSTUDIO_BROKER_PASSWORD"]).items()]  # fmt: skip
        text = docker("run", "--rm", "-i", "--network", f"container:{_name(stack, peer, 'kafka')}",
                      "-v", stack.ca, *settings, "--entrypoint", "python", f"{stack.images}-runtime", "-", peers,
                      stdin=DESCRIBE).stdout  # fmt: skip
    line = r"Topic: (\S+)\s+Partition: (\d+)\s+Leader: (-?\d+|none)\s+Replicas: ([\d,]+)\s+Isr: ([\d,]*)"
    found = []
    for topic, partition, leader, replicas, isr in re.findall(line, text):
        found.append((topic, int(partition), -1 if leader == "none" else int(leader),
                      {int(r) for r in replicas.split(",")}, {int(r) for r in isr.split(",") if r}))  # fmt: skip
    assert found, text[-2000:]
    return found


def _leaders(stack: HaStack, topic: str) -> dict[int, int]:
    return {p: leader for t, p, leader, _, _ in _describe(stack) if t == topic}


def _kafka_healthy(stack: HaStack, node: int) -> bool:
    state = stack.container(node, "kafka")["State"]
    return bool(state["Running"] and state.get("Health", {}).get("Status") == "healthy")


def _out_of_sync(stack: HaStack) -> str:
    """Why the three brokers are not all there with every partition in sync, or nothing."""
    for node in NODES:
        if not _kafka_healthy(stack, node):
            return f"Kafka of node {node} is not healthy"
    try:
        partitions = _describe(stack)
    except (RuntimeError, AssertionError) as exc:
        return f"the brokers do not answer: {str(exc)[-300:]}"
    for topic, partition, leader, replicas, isr in partitions:
        if leader < 0 or isr != replicas or replicas != set(NODES):
            return f"{topic}[{partition}]: leader {leader}, replicas {replicas}, in sync {isr}"
    return ""


def wait_in_sync(stack: HaStack, limit_s: float = 300) -> None:
    deadline = time.monotonic() + limit_s
    while problem := _out_of_sync(stack):
        assert time.monotonic() < deadline, f"not in sync after {limit_s} s: {problem}"
        time.sleep(2)


ELECT = """
from confluent_kafka import ElectionType, KafkaException
from confluent_kafka.admin import AdminClient
from patternstudio.runtime.kafka_config import connection_config
admin = AdminClient({**connection_config(), "bootstrap.servers": "BOOTSTRAP"})
try:
    admin.elect_leaders(ElectionType.PREFERRED, None).result(60)
    print("said: ok")
except KafkaException as exc:
    print("said:", exc)
""".replace("BOOTSTRAP", BOOTSTRAP)


def _preferred_leaders(stack: HaStack) -> None:
    """Every broker leads one partition of the events topic again, as after the start. (kafka-leader-election.sh
    takes no --command-config, the option that init.sh passes.)"""
    said = stack.run(ELECT, user="broker")
    wait(
        lambda: sorted(_leaders(stack, EVENTS).values()) == sorted(NODES),
        f"one leader of the events each ({said})",
        120,
    )


def _address(stack: HaStack, node: int) -> str:
    """Of the broker in the network of the stack."""
    networks = stack.container(node, "kafka")["NetworkSettings"]["Networks"]
    return str(networks[stack.name]["IPAddress"])


def _routes(stack: HaStack, node: int, add: bool) -> None:
    """Adds or removes the routes of :func:`cut` with ``ip route`` in the network namespace of the broker, from a
    container that may change it (the broker itself has no capabilities, and needs none for this). Raises if
    any route could not be added, or if one is left after removing them."""
    peers = [_address(stack, other) for other in NODES if other != node]
    if add:
        script = "set -e; " + "; ".join(f"ip route replace blackhole {peer}/32" for peer in peers)
    else:
        script = "; ".join(f"ip route del blackhole {peer}/32 2>/dev/null" for peer in peers)
        script += "; ! ip route show | grep -q blackhole"
    docker("run", "--rm", "--pull=never", "--network", f"container:{_name(stack, node, 'kafka')}",
           "--cap-add", "NET_ADMIN", ROUTES_IMAGE, "sh", "-c", script)  # fmt: skip


def cut(stack: HaStack, node: int) -> None:
    """The broker drops every packet to the other two brokers, so neither side reaches the other. Its address and
    its connections to clients stay as they are: a client connected to it can stay with a leader that is cut
    off (L1 of Task 3)."""
    CUT_OFF.add(node)  # first: heal removes what was added even if the second route failed
    _routes(stack, node, add=True)


def heal(stack: HaStack) -> None:
    """Undo every fault of this file. A broker whose routes cannot be removed stays in CUT_OFF and the error
    is raised: the next heal tries again, and no later test waits for a cluster that stays cut."""
    for node in NODES:
        running = stack.container(node, "kafka")["State"]["Running"]
        if node in CUT_OFF and running:
            _routes(stack, node, add=False)
        CUT_OFF.discard(node)  # a stopped broker gets a new network namespace, without the routes
        if not running:
            docker("start", _name(stack, node, "kafka"))


REACH = """
import socket, sys
try:
    socket.create_connection((sys.argv[1], 9094), timeout=3).close()
    print("said: yes")
except OSError as exc:
    print("said: no", exc)
"""


def _reaches(stack: HaStack, container: str, node: int) -> bool:
    """Whether a new TCP connection from this container to the broker of the node is answered."""
    if "kafka" in container:  # no Python there
        probe = f"timeout 5 bash -c '</dev/tcp/node{node}.test/9094'"
        done = docker("exec", container, "sh", "-c", probe, check=False)
        return done.returncode == 0
    said = docker(
        "exec", "-i", container, "python", "-", f"node{node}.test", stdin=REACH, check=False
    ).stdout
    return "said: yes" in said


def _gone(stack: HaStack, node: int, dead: set[int], fault_s: float) -> float:
    """The fault took effect: the others dropped the broker from every ISR, and the events partitions that it
    led have another leader, within FENCE_S of the fault. Returns when that was seen."""

    def left() -> bool:
        try:
            partitions = _describe(stack, without=node)
        except RuntimeError:
            return False
        out = all(node not in isr for _, _, _, _, isr in partitions)
        moved = all(
            leader != node for t, p, leader, _, _ in partitions if t == EVENTS and p in dead
        )
        return out and moved

    wait(left, f"broker {node} is out of every ISR and leads no events partition", 60)
    gone_s = time.time()
    print(f"broker {node} out of every ISR {gone_s - fault_s:.1f} s after the fault")
    assert gone_s - fault_s <= FENCE_S, (
        f"broker {node} left the ISRs {gone_s - fault_s:.1f} s after the fault"
    )
    return gone_s


# ------------------------------------------------------------ the services
def _healthz(stack: HaStack, node: int) -> tuple[int, str]:
    """The answer of the worker of the node to /healthz."""
    done = docker(
        "exec", "-i", _name(stack, node, "worker"), "python", "-", stdin=HEALTHZ, check=False
    )
    status, _, text = done.stdout.strip().partition(" ")
    return (int(status) if status.isdigit() else 0), text or done.stdout[-300:]


def _ready(stack: HaStack, node: int) -> int:
    try:
        with stack.http(node) as http:
            return http.get("/v2/ready", timeout=10).status_code
    except (httpx.HTTPError, RuntimeError):
        return 0


def _restarts(stack: HaStack) -> dict[str, int]:
    return {f"{service} {node}": stack.container(node, service)["RestartCount"]
            for node in NODES for service in ("worker", "api")}  # fmt: skip


class _Stopped(Exception):
    """Ends ``generate``, which otherwise sends for as long as it was told."""


class _Api:
    """The target of ``event_generator.generate``: POST /v2/events to one API over HTTPS, one request for each
    partition in a batch, each partition with requests of its own, so that the answer for one partition never
    waits for another (see "When a machine is lost" in docs/high-availability.md). The answers are kept, with
    the time each event got its answer."""

    def __init__(self, stack: HaStack, node: int, stopped: threading.Event) -> None:
        self.node = node
        self.stopped = stopped
        self.http = stack.http(node)
        self.local = threading.local()
        self.tls = ssl.create_default_context()  # as in HaStack.http: 127.0.0.1, nothing to check
        self.tls.check_hostname, self.tls.verify_mode = False, ssl.CERT_NONE
        self.clients: list[httpx.Client] = []
        self.pools = [ThreadPoolExecutor(REQUESTS) for _ in range(EVENT_PARTITIONS)]
        self.pending = 0
        self.idle = threading.Condition()
        self.errors: list[BaseException] = []
        self.answers: list[Answer] = []
        self.answered: dict[tuple[str, int], float] = {}  # (run, number) -> when the answer came

    def send(self, stream: str, batch: list[Any], done: Callable[[int, str], None]) -> None:
        if self.stopped.is_set():
            raise _Stopped
        parts: dict[int, list[Any]] = {}
        for item in batch:
            parts.setdefault(_partition(item[1]), []).append(item)
        for partition, part in parts.items():
            with self.idle:
                self.pending += 1
            future = self.pools[partition].submit(self._post, stream, part, done)
            future.add_done_callback(self._ended)

    def _client(self) -> httpx.Client:
        """Each thread has a connection of its own, dropped after 2 s without a request. The API closes one
        after 5 s (KEEP_ALIVE_S), and a request sent on it at that moment gets no answer; a pool shared by the
        threads may close a connection that another thread has just taken, and a new connection for each
        request uses up the ports of the computer."""
        client: httpx.Client | None = getattr(self.local, "client", None)
        if client is None:
            limits = httpx.Limits(max_connections=1, keepalive_expiry=2.0)
            client = httpx.Client(base_url=self.http.base_url, headers=self.http.headers,
                                  verify=self.tls, timeout=60, limits=limits)  # fmt: skip
            self.local.client = client
            with self.idle:
                self.clients.append(client)
        return client

    def _ended(self, future: Future[None]) -> None:
        if (error := future.exception()) is not None:
            self.errors.append(error)
        with self.idle:
            self.pending -= 1
            self.idle.notify_all()

    def _post(self, stream: str, batch: list[Any], done: Callable[[int, str], None]) -> None:
        at = time.time()
        try:
            answer = self._client().post(
                "/v2/events", json={"stream": stream, "events": [e for _, _, e in batch]}
            )
            status, text = answer.status_code, answer.text
            try:
                body = answer.json()
            except ValueError:
                body = None
        except httpx.HTTPError as exc:
            status, text, body = 0, repr(exc), None
        outcomes = api_outcomes(status, body, len(batch))
        now = time.time()
        wrong = "" if status == 202 and set(outcomes) == {"stored"} else text[:300]
        self.answers.append(Answer(at, now - at, self.node, _partition(batch[0][1]), status, wrong))
        for (number, _, event), outcome in zip(batch, outcomes, strict=True):
            self.answered[event["run"], number] = now
            done(number, outcome)

    def close(self) -> None:
        with self.idle:
            self.idle.wait_for(lambda: self.pending == 0)


class Traffic:
    """Events through the three APIs until it is stopped; each node has a journal of its own."""

    def __init__(self, stack: HaStack, directory: Path, tag: str) -> None:
        self.tag = tag
        self.journals = [directory / f"{tag}-{node}.jsonl" for node in NODES]
        self.stopped = threading.Event()
        self.targets = [_Api(stack, node, self.stopped) for node in NODES]
        self.errors: list[BaseException] = []
        self.threads = [
            threading.Thread(target=self._loop, args=(i,), daemon=True) for i in range(len(NODES))
        ]

    def _loop(self, index: int) -> None:
        with self.journals[index].open("w", encoding="utf-8") as journal:
            try:
                generate(self.targets[index], journal, rate=RATE, seconds=DAY_S, streams=("default",),
                         run=f"{self.tag}-{index + 1}", keys=KEYS, key_field="sensor_id")  # fmt: skip
            except _Stopped:
                pass
            except (GeneratorError, OSError) as exc:
                self.errors.append(exc)

    def __enter__(self) -> Self:
        for thread in self.threads:
            thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.stopped.set()
        for thread in self.threads:
            thread.join(timeout=120)
        for target in self.targets:
            for pool in target.pools:
                pool.shutdown(wait=True)
            target.http.close()
            for client in target.clients:
                client.close()
            self.errors += target.errors

    def journal(self) -> list[dict[str, Any]]:
        return [
            json.loads(line)
            for path in self.journals
            for line in path.read_text("utf-8").splitlines()
            if line
        ]

    def answered(self, line: dict[str, Any]) -> float:
        """When the answer for the event of this journal line came."""
        return next(
            t.answered[k]
            for t in self.targets
            if (k := (line["run"], line["number"])) in t.answered
        )

    def waited(self, line: dict[str, Any]) -> float:
        """From sending the event to its answer."""
        return self.answered(line) - line["time"] / 1000

    def answers(self) -> list[Answer]:
        return sorted(answer for target in self.targets for answer in target.answers)

    def check(self) -> None:
        assert self.errors == [], self.errors
        lines = self.journal()
        assert len(lines) > RATE * 10, f"only {len(lines)} events"
        assert any(line["outcome"] == "stored" for line in lines)


def _of(lines: list[dict[str, Any]], partitions: set[int]) -> list[dict[str, Any]]:
    return [line for line in lines if _partition(line["key"]) in partitions]


def _slowest(traffic: Traffic, lines: list[dict[str, Any]]) -> tuple[float, dict[str, Any] | None]:
    stored = [line for line in lines if line["outcome"] == "stored"]
    worst = max(stored, key=traffic.waited, default=None)
    return (traffic.waited(worst) if worst else 0.0), worst


def _summary(traffic: Traffic, fault_s: float) -> None:
    """The answers that were not 202 with every event stored: how many of each kind, and when."""
    kinds: dict[tuple[int, int, int, str], list[Answer]] = {}
    for answer in traffic.answers():
        if answer.wrong:
            kind = (answer.node, answer.partition, answer.status, answer.wrong[:90])
            kinds.setdefault(kind, []).append(answer)
    for (node, partition, status, wrong), found in sorted(kinds.items()):
        print(f"  API {node}, partition {partition}: {len(found)} x {status}, sent "
              f"{found[0].at - fault_s:.1f} to {found[-1].at - fault_s:.1f} s after the fault, the longest "
              f"{max(a.seconds for a in found):.1f} s: {wrong}")  # fmt: skip
    slowest = max(traffic.answers(), key=lambda a: a.seconds)
    print(
        f"the slowest answer {slowest.seconds:.1f} s, sent {slowest.at - fault_s:.1f} s after the fault"
    )


def check_ingestion(
    traffic: Traffic, dead: set[int], fault_s: float, back_s: float = BACK_S
) -> None:
    """The partitions whose leader stayed store every event, each answer within OTHERS_S: they wait only until
    the others drop the lost broker from the ISRs, as acks=all says (see "When a machine is lost" in
    docs/high-availability.md). Those of the lost leader take events again within BACK_S of the fault: an event
    sent after the fault is stored with its answer before then, and every event sent later is stored within
    OTHERS_S. No answer takes longer than INGEST_TIMEOUT_S and a little."""
    _summary(traffic, fault_s)
    slowest_answer = max(answer.seconds for answer in traffic.answers())
    assert slowest_answer <= ANSWER_S, f"an answer took {slowest_answer:.1f} s"
    lines = traffic.journal()
    others = _of(lines, set(range(EVENT_PARTITIONS)) - dead)
    unstored = [line for line in others if line["outcome"] != "stored"]
    assert unstored == [], (
        f"{len(unstored)} events of partitions with a leader were not stored, the first: {unstored[0]}"
    )
    slowest, worst = _slowest(traffic, others)
    print(f"partitions with a leader: {len(others)} events, the slowest answer {slowest:.2f} s")
    assert slowest <= OTHERS_S, (
        f"an event of a partition with a leader waited {slowest:.1f} s: {worst}"
    )
    for partition in sorted(dead):
        mine = _of(lines, {partition})
        early = [
            line for line in mine
            if line["outcome"] == "stored" and line["time"] / 1000 >= fault_s
            and traffic.answered(line) <= fault_s + back_s
        ]  # fmt: skip
        later = [line for line in mine if line["time"] / 1000 >= fault_s + back_s]
        failed = [line for line in mine if line["outcome"] != "stored"]
        print(f"partition {partition} of the lost leader: {len(failed)} events not stored, the first answer "
              f"after the fault {min((traffic.answered(x) - fault_s for x in early), default=-1):.1f} s")  # fmt: skip
        assert early, f"partition {partition} stored nothing sent after the fault within {back_s} s"
        unstored = [line for line in later if line["outcome"] != "stored"]
        assert unstored == [], (
            f"{len(unstored)} events of partition {partition} sent {back_s} s after the fault or later were not "
            f"stored, the first {unstored[0]['time'] / 1000 - fault_s:.1f} s after it: {unstored[0]}"
        )
        slowest, worst = _slowest(traffic, later)
        assert slowest <= OTHERS_S, (
            f"partition {partition}, {back_s} s after the fault, waited {slowest:.1f} s: {worst}"
        )


# ------------------------------------------------------------ the comparison
def _lags(stack: HaStack) -> dict[int, dict[int, float]]:
    """For each worker, the lag of each partition of the events topic that it has (its metrics)."""
    code = METRICS
    lags: dict[int, dict[int, float]] = {}
    for node in NODES:
        metrics = docker(
            "exec", _name(stack, node, "worker"), "python", "-c", code, check=False
        ).stdout
        mine = lags.setdefault(node, {})
        for labels, value in re.findall(
            r"^patternstudio_partition_lag\{(.*?)\} (\S+)$", metrics, re.MULTILINE
        ):
            if f'topic="{EVENTS}"' in labels:
                [partition] = re.findall(r'partition="(\d+)"', labels)
                mine[int(partition)] = float(value)
    return lags


def _caught_up(stack: HaStack) -> bool:
    """Every partition of the events topic was read to its end by the worker that has it."""
    lag: dict[int, float] = {}
    for mine in _lags(stack).values():
        for partition, value in mine.items():
            lag[partition] = max(lag.get(partition, 0.0), value)
    return len(lag) == EVENT_PARTITIONS and not any(lag.values())


def compare(stack: HaStack, traffic: Traffic, rules: list[dict[str, Any]]) -> dict[str, Any]:
    """The summary of compare_alerts.py, when the workers have read everything and the last absence is due."""
    wait(lambda: _caught_up(stack), "the workers have read every event", 300)
    time.sleep(25)  # the last absences (15 s) are due, and their time markers are written
    wait(lambda: _caught_up(stack), "the workers have read the time markers", 300)
    with stack.http(1) as http:
        stored = http.get("/v2/rules", params={"limit": 1000}).json()["rules"]
    mine = {rule["id"] for rule in rules}
    others = [s["rule"] for s in stored if s["rule"]["id"] not in mine]
    document = rules + [{"rule_id": r["id"], "rule": r, "version_only": True} for r in others]
    name = f"/tmp/t22-{traffic.tag}"
    docker(
        "exec",
        "-i",
        stack.client,
        "sh",
        "-c",
        f"cat > {name}-rules.json",
        stdin=json.dumps(document),
    )
    journal = traffic.journals[0].with_name(f"{traffic.tag}.jsonl")
    journal.write_text(
        "".join(path.read_text("utf-8") for path in traffic.journals), encoding="utf-8"
    )
    docker("cp", str(journal), f"{stack.client}:{name}.jsonl")
    user, password = "broker", stack.env["PATTERNSTUDIO_BROKER_PASSWORD"]
    settings = [f"--env={k}={v}" for k, v in stack.connection(user, password).items()]
    done = docker(
        "exec", *settings, stack.client, "python", f"{TOOLS}/scripts/compare_alerts.py",
        "--bootstrap", BOOTSTRAP, "--events-topic", EVENTS, "--rules", f"{name}-rules.json",
        "--alerts-topic", "patternstudio.alerts", "--journal", f"{name}.jsonl",
        check=False, limit_s=900,
    )  # fmt: skip
    text = done.stdout
    start = text.find("{\n")
    assert start >= 0, text[-3000:]
    summary: dict[str, Any] = json.JSONDecoder().raw_decode(text[start:])[0]
    alerts = summary["sources"]["alerts"]
    print(f"{traffic.tag}: {summary['events']} events, {summary['expected']} alerts expected "
          f"{summary['expected_by_rule']}, journal {summary['journal']}")  # fmt: skip
    found = {
        "missing": alerts["missing"][:10],
        "false": alerts["false"][:10],
        "lost_events": summary["lost_events"][:10],
        "refused_in_topic": summary["refused_in_topic"][:10],
    }
    nothing: dict[str, list[Any]] = {
        "missing": [],
        "false": [],
        "lost_events": [],
        "refused_in_topic": [],
    }
    assert found == nothing, (found, text[-2000:])
    assert alerts["differs"] == [] and summary["overdue"] == [], text[-2000:]
    assert done.returncode == 0 and all(summary["expected_by_rule"][r["id"]] for r in rules), text[
        -2000:
    ]
    return summary


# ------------------------------------------------------------ fixtures
@pytest.fixture(scope="module")
def stack(ha_stack: HaStack) -> HaStack:
    docker("exec", ha_stack.client, "mkdir", "-p", TOOLS)
    if docker("exec", ha_stack.client, "test", "-d", f"{TOOLS}/scripts", check=False).returncode:
        docker("cp", str(REPO / "scripts"), f"{ha_stack.client}:{TOOLS}/scripts")
    return ha_stack


class Run:
    """The rules of one test, the traffic and the comparison."""

    def __init__(self, stack: HaStack, directory: Path, name: str) -> None:
        self.stack = stack
        self.directory = directory
        self.tag = (
            f"t22-{re.sub(r'[^a-z0-9]+', '-', name.lower()).strip('-')[:40]}-{uuid.uuid4().hex[:4]}"
        )
        self.rules = _rules(self.tag)
        self.extra: list[str] = []  # ids of other rules that the test made

    def deploy(self) -> None:
        """The rules of this test, then the probe: once it alerts on every partition, every worker has them."""
        with self.stack.http(1) as http:
            for rule in self.rules:
                assert http.post("/v2/rules", json=rule).status_code == 201, rule["id"]
            http.delete(f"/v2/rules/{PROBE_ID}")
            assert http.post("/v2/rules", json=PROBE).status_code == 201
            sensors = {f"{self.tag}-probe-{n:02}" for n in range(30)}
            assert {_partition(s) for s in sensors} == set(range(EVENT_PARTITIONS))

            def arrived() -> bool:
                events = [{"sensor_id": sensor, "temp": 95} for sensor in sorted(sensors)]
                assert http.post("/v2/events", json={"events": events}).status_code in (202, 503)
                answer = http.get("/v2/alerts", params={"rule_id": PROBE_ID, "limit": 1000})
                if answer.status_code == 200:
                    sensors.difference_update([s for s in sensors if s in answer.text])
                return not sensors

            wait(arrived, "the probe alerts on every partition", 180)

    def traffic(self) -> Traffic:
        return Traffic(self.stack, self.directory, self.tag)

    def end(self) -> None:
        """Disabled, not deleted: later comparisons find them in GET /v2/rules, for the alerts they gave."""
        with self.stack.http(1) as http:
            for rule_id in [rule["id"] for rule in self.rules] + self.extra:
                http.post(f"/v2/rules/{rule_id}/disable")


@pytest.fixture
def run(stack: HaStack, tmp_path: Path, request: pytest.FixtureRequest) -> Iterator[Run]:
    """All three brokers in sync with their preferred leaders before; every fault undone after."""
    heal(stack)
    wait_in_sync(stack)
    wait(stack.all_serve, "every API answers", 180)
    _preferred_leaders(stack)
    test = Run(stack, tmp_path, request.node.name)
    test.deploy()
    try:
        yield test
    finally:
        heal(stack)
        wait_in_sync(stack)
        test.end()


# ------------------------------------------------------------ the tests
@pytest.mark.parametrize("node", NODES)
def test_broker_killed(run: Run, node: int) -> None:
    stack = run.stack
    dead = {p for p, leader in _leaders(stack, EVENTS).items() if leader == node}
    assert dead, f"broker {node} leads no partition of the events"
    with run.traffic() as traffic:
        time.sleep(20)
        docker("kill", _name(stack, node, "kafka"))
        killed_s = time.time()
        _gone(stack, node, dead, killed_s)
        time.sleep(max(0.0, killed_s + 60 - time.time()))
        docker("start", _name(stack, node, "kafka"))
        wait_in_sync(stack)
        time.sleep(20)
    traffic.check()
    check_ingestion(traffic, dead, killed_s)
    compare(stack, traffic, run.rules)


def _alerted(http: httpx.Client, rule_id: str, sensors: set[str]) -> bool:
    """Sends an event above the threshold for each sensor without an alert yet; whether all have one now."""
    events = [{"sensor_id": s, "temp": 95} for s in sorted(sensors)]
    http.post("/v2/events", json={"events": events})
    answer = http.get("/v2/alerts", params={"rule_id": rule_id, "limit": 1000})
    if answer.status_code == 200:
        sensors.difference_update([s for s in sensors if s in answer.text])
    return not sensors


def _change(run: Run, node: int, cut_s: float, until_s: float) -> tuple[dict[str, Any], int, str]:
    """A rule made through another API while the leader of the rules is cut off. If it was taken (201) it alerts on
    every partition before ``until_s``, or for each partition where it does not a worker says on /healthz that
    its rules may be old or that it reads nothing of the partition: a worker never goes on with old rules as if
    they were new (L1). Returns the rule, the answer and what happened."""
    stack = run.stack
    rule = {**PROBE, "id": f"{run.tag}-change", "name": f"{run.tag}-change",
            "pattern": {"kind": "event", "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 90}}}  # fmt: skip
    run.extra.append(rule["id"])
    with stack.http(node % len(NODES) + 1) as http:
        refused: list[str] = []
        while True:  # tried again until it is taken: only a change that is taken can be missed
            answer = http.post("/v2/rules", json=rule)
            if answer.status_code in (
                201,
                409,
            ):  # 409: an earlier try that was not confirmed was made
                break
            assert answer.status_code == 503, answer.text
            refused.append(answer.json()["error"]["code"])
            # a change that is never taken cannot be missed: the case then has not tested L1, and says so
            assert time.time() < until_s - 30, (
                f"L1 not tested: the rule change was refused during the whole cut ({refused}); run the case again"
            )
            time.sleep(2)
        print(
            f"rule change taken {time.time() - cut_s:.0f} s after the cut, refused before: {refused}"
        )
        sensors = {f"{run.tag}-change-{n:02}" for n in range(30)}
        while time.time() < until_s:
            if _alerted(http, rule["id"], sensors):
                return rule, 201, "the change alerted on every partition during the cut"
            health = {other: _healthz(stack, other) for other in NODES}
            missing = {_partition(s) for s in sensors}
            owners = {p: {n for n, mine in _lags(stack).items() if p in mine} for p in missing}
            if all(_excused(p, owners[p], health) for p in missing):
                return rule, 201, (f"the change alerted except on {sorted(missing)}, whose workers "
                                   f"{owners} said {health}")  # fmt: skip
            time.sleep(2)
    seen = {}  # what each API shows: its alerts consumer may be the one that is stuck
    for other in NODES:
        with stack.http(other) as http:
            answer = http.get("/v2/alerts", params={"rule_id": rule["id"], "limit": 1000})
            seen[other] = sorted({_partition(s) for s in sensors if s in answer.text})
    health = {other: _healthz(stack, other) for other in NODES}
    raise AssertionError(f"the change was taken but neither alerted everywhere nor made the workers unhealthy: "
                         f"{len(sensors)} sensors without alert at API {node % len(NODES) + 1}, of partitions "
                         f"{sorted({_partition(s) for s in sensors})}; those partitions seen by each API {seen}; "
                         f"workers {health}")  # fmt: skip


class _AlertsAgain(threading.Thread):
    """Seconds from the cut until each partition of the leader that is cut off alerts again, with a rule that every
    worker had before the cut (so the rules feed plays no part). An event of a new sensor of each such partition
    is sent every 2 s through the APIs of the other nodes, until its alert is seen at any API, or until
    ``until_s``."""

    def __init__(self, run: Run, node: int, dead: set[int], until_s: float) -> None:
        super().__init__(daemon=True)
        self.stack, self.node, self.until_s = run.stack, node, until_s
        self.prefix = f"{run.tag}-l1-"
        self.rule = {**PROBE, "id": f"{run.tag}-l1", "name": f"{run.tag}-l1",
                     "pattern": {"kind": "event", "where": {"kind": "cmp", "field": "sensor_id",
                                                            "op": "starts_with", "value": self.prefix}}}  # fmt: skip
        run.extra.append(self.rule["id"])
        self.dead = dead
        self.cut_s = 0.0
        self.seen: dict[int, float] = {}
        self.owners: dict[
            str, dict[int, set[int]]
        ] = {}  # the workers of each partition, at the cut and at its alert
        self.errors: list[BaseException] = []
        self._numbers = iter(range(10**6))

    def sensor(self, partition: int) -> str:
        while True:
            name = f"{self.prefix}{next(self._numbers):06}"
            if _partition(name) == partition:
                return name

    def deploy(self) -> None:
        """Before the cut: the rule alerts on every partition, so every worker has it."""
        with self.stack.http(1) as http:
            assert http.post("/v2/rules", json=self.rule).status_code == 201
            sensors = {self.sensor(p) for p in range(EVENT_PARTITIONS)}
            wait(
                lambda: _alerted(http, self.rule["id"], sensors),
                "the L1 rule alerts everywhere",
                120,
            )

    def _owners(self, when: str, partitions: set[int]) -> None:
        lags = _lags(self.stack)
        found = self.owners.setdefault(when, {})
        for p in partitions:
            found.setdefault(p, {n for n, mine in lags.items() if p in mine})

    def start_at(self, cut_s: float) -> None:
        self.cut_s = cut_s
        self._owners("cut", self.dead)
        self.start()

    def run(self) -> None:
        peers = [n for n in NODES if n != self.node]
        clients = {n: self.stack.http(n) for n in NODES}
        sent: dict[str, int] = {}  # sensor -> partition
        try:
            while set(self.seen) != self.dead and time.time() < self.until_s:
                for partition in sorted(self.dead - set(self.seen)):
                    sensor = self.sensor(partition)
                    sent[sensor] = partition
                    try:
                        # no waiting for the answer: while the partition has no leader it comes late
                        clients[peers[len(sent) % len(peers)]].post(
                            "/v2/events",
                            json={"events": [{"sensor_id": sensor, "temp": 1}]},
                            timeout=2,
                        )
                    except httpx.HTTPError:
                        pass  # stored or not, the next sensor follows
                for n in NODES:
                    try:
                        answer = clients[n].get(
                            "/v2/alerts",
                            params={"rule_id": self.rule["id"], "limit": 1000},
                            timeout=10,
                        )
                    except httpx.HTTPError:
                        continue
                    if answer.status_code != 200:
                        continue
                    for sensor, partition in sent.items():
                        if partition not in self.seen and sensor in answer.text:
                            self.seen[partition] = time.time() - self.cut_s
                # who read it: the same worker, or another one after a rebalance
                if set(self.seen) != set(self.owners.get("alert", {})):
                    self._owners("alert", set(self.seen))
                time.sleep(2)
        except BaseException as exc:  # noqa: BLE001 - told by check()
            self.errors.append(exc)
        finally:
            for client in clients.values():
                client.close()

    def check(self, required: bool) -> None:
        """Prints the times; with ``required`` each must be within L1_S."""
        self.join(timeout=60)
        assert self.errors == [], self.errors
        said = {
            p: f"{self.seen[p]:.1f} s" if p in self.seen else "never" for p in sorted(self.dead)
        }
        print(
            f"partitions of the cut leader alert again after the cut: {said}; their workers {self.owners}; "
            f"reconnects {_reconnects(self.stack)}"
        )
        late = {p: said[p] for p in self.dead if self.seen.get(p, float("inf")) > L1_S}
        assert not (required and late), (
            f"partitions of the leader that was cut off alerted after more than {L1_S:.0f} s: {late}"
        )


def _reconnects(stack: HaStack) -> dict[int, str]:
    """How often the consumer of the events of each worker connected again (Task 44)."""
    code = METRICS
    out = {}
    for node in NODES:
        text = docker(
            "exec", _name(stack, node, "worker"), "python", "-c", code, check=False
        ).stdout
        found = re.findall(
            r"^patternstudio_source_reconnects(?:\{.*?\})? (\S+)$", text, re.MULTILINE
        )
        out[node] = found[0] if found else "?"
    return out


def _excused(partition: int, owners: set[int], health: dict[int, tuple[int, str]]) -> bool:
    """Whether every worker that has the partition says on /healthz that its rules may be old or that it reads
    nothing of the partition. Without a known owner every worker must say so."""
    return all(
        health[n][0] == 503
        and (health[n][1].startswith("rules:") or f"{EVENTS}[{partition}]" in health[n][1])
        for n in owners or NODES
    )


def _change_after(run: Run, rule: dict[str, Any], status: int) -> str:
    """Once the cut is healed a change is there and works, or it is not there and was refused: never lost."""
    with run.stack.http(1) as http:
        found = http.get(f"/v2/rules/{rule['id']}").status_code
        assert found in (200, 404), found
        if found == 404:
            assert status != 201, "a change that was taken (201) is gone after the cut"
            return "not there after the cut"
        sensors = {f"{run.tag}-after-{n:02}" for n in range(30)}
        wait(
            lambda: _alerted(http, rule["id"], sensors),
            "the change alerts on every partition after the cut",
            120,
        )
        return "there and alerting after the cut"


CUTS = [
    ("events", 1),
    ("state", 2),
    ("alerts", 3),
    ("rules", 0),
]  # 0: whichever broker leads the rules


@pytest.mark.parametrize("topic, node", CUTS, ids=[f"{t}-{n or 'its-leader'}" for t, n in CUTS])
def test_broker_cut_off(run: Run, topic: str, node: int) -> None:
    """A broker that leads a partition of the topic is cut off from the other brokers for 60 s; the cases cut
    each broker once at least. During the cut of the leader of the rules a rule is made. In every case the time
    until the partitions of the events that the cut broker leads alert again is printed, if it leads any; in that
    of the rules it must then be within L1_S."""
    stack = run.stack
    leaders = _leaders(stack, TOPICS[topic])
    node = node or leaders[0]
    assert node in leaders.values(), f"broker {node} leads no partition of {topic}: {leaders}"
    dead = {p for p, leader in _leaders(stack, EVENTS).items() if leader == node}
    peers = [other for other in NODES if other != node]
    # measured if the broker leads a partition of the events, then required in the case of the rules (Task 44)
    again = _AlertsAgain(run, node, dead, time.time() + 600) if dead else None
    if again is None:
        print(f"broker {node} leads no partition of the events: no time until they alert again")
    else:
        again.deploy()
    with run.traffic() as traffic:
        time.sleep(20)
        cut(stack, node)
        cut_s = time.time()
        if again is not None:
            again.until_s = cut_s + 150
            again.start_at(cut_s)
        assert all(not _reaches(stack, _name(stack, other, "kafka"), node) for other in peers), (
            "peers reach it"
        )
        assert _reaches(stack, _name(stack, node, "worker"), node), "its clients no longer reach it"
        _gone(stack, node, dead, cut_s)
        if topic == "rules":
            change, status, seen = _change(run, node, cut_s, cut_s + 85)
            print(f"rule change: {seen}")
        during = {f"healthz {n}": _healthz(stack, n) for n in NODES} | {
            f"ready {n}": _ready(stack, n) for n in NODES
        }
        print(f"broker {node} cut off: {during}")
        time.sleep(max(0.0, cut_s + (90 if topic == "rules" else 60) - time.time()))
        heal(stack)
        wait_in_sync(stack)
        wait(lambda: all(_healthz(stack, n)[0] == 200 and _ready(stack, n) == 200 for n in NODES),
             "every worker healthy and every API ready after the cut", 60)  # fmt: skip
        time.sleep(20)
    if topic == "rules":
        print(f"rule change: {_change_after(run, change, status)}")
    if again is not None:
        again.check(required=topic == "rules")
    traffic.check()
    check_ingestion(traffic, dead, cut_s)
    compare(stack, traffic, run.rules)


def test_brokers_restarted_in_turn(run: Run) -> None:
    """Design 5.5: no lost events, short 503s at most."""
    stack = run.stack
    with run.traffic() as traffic:
        time.sleep(20)
        for _ in range(5):
            for node in NODES:
                stack.compose(node, "restart", "kafka")
                wait_in_sync(stack)
        time.sleep(20)
    traffic.check()
    lines = traffic.journal()
    counts = {
        o: sum(line["outcome"] == o for line in lines) for o in ("stored", "unknown", "refused")
    }
    refused = [a for a in traffic.answers() if a.status != 202]
    slowest, worst = _slowest(traffic, lines)
    print(
        f"outcomes: {counts}, answers not 202: {len(refused)}, the slowest stored {slowest:.2f} s"
    )
    assert counts["stored"] >= 0.99 * len(lines), counts
    assert len(refused) <= RESTART_REFUSALS, (
        f"{len(refused)} answers were not 202, the first: {refused[0]}"
    )
    assert slowest <= RESTART_S, f"an event waited {slowest:.1f} s during the restarts: {worst}"
    compare(stack, traffic, run.rules)


# what the workers say without a majority: their rules may be old, or they make no progress
NO_MAJORITY = re.compile(
    r"rules: not known for \d+ s whether there is a newer change|no progress for \d+ s"
)


def test_two_brokers_lost_then_one_returns(run: Run) -> None:
    """Without a majority nothing is stored: the APIs answer 503 and are not ready, the workers say why on
    /healthz. When one broker comes back everything goes on by itself within 90 s, without a restart."""
    stack = run.stack
    restarts = _restarts(stack)
    with run.traffic() as traffic:
        time.sleep(20)
        docker("kill", _name(stack, 2, "kafka"), _name(stack, 3, "kafka"))
        lost_s = time.time()
        wait(
            lambda: any(a.at > lost_s and a.status == 503 for a in traffic.answers()),
            "an API answers 503",
            90,
        )
        wait(lambda: all(_ready(stack, node) == 503 for node in NODES), "no API is ready", 90)
        reasons: dict[int, str] = {}

        def unhealthy() -> bool:
            for node in NODES:
                status, text = _healthz(stack, node)
                if status == 503 and NO_MAJORITY.search(text):
                    reasons[node] = text.strip()
            return len(reasons) == len(NODES)

        wait(
            unhealthy,
            "every worker says that it cannot be sure of its rules or makes no progress",
            90,
        )
        print("workers:", reasons)
        docker("start", _name(stack, 2, "kafka"))
        back_s = time.time()
        wait(
            lambda: all(_ready(stack, node) == 200 for node in NODES),
            "every API is ready again",
            RECOVER_S,
        )
        wait(lambda: all(_healthz(stack, node)[0] == 200 for node in NODES), "every worker is healthy again",
             max(1.0, back_s + RECOVER_S - time.time()))  # fmt: skip
        ready_s = time.time()
        # A partition that failed again and again rests for up to 4 cooldowns, 20 s, and only one request
        # tries it meanwhile: the others are refused at once, with their events in "failed", to be sent again
        # (the module text of kafka_backend). /v2/ready says nothing about these rests, so the cluster is back
        # once each API has stored events for each partition, and from then on every event is stored.
        everywhere = {(node, partition) for node in NODES for partition in range(EVENT_PARTITIONS)}

        def storing() -> bool:
            return everywhere <= {
                (a.node, a.partition) for a in traffic.answers() if a.at > ready_s and not a.wrong
            }

        wait(storing, "every API stores events for every partition again",
             max(1.0, back_s + RECOVER_S - time.time()))  # fmt: skip
        returned_s = time.time()
        time.sleep(30)
    traffic.check()
    lines = traffic.journal()
    print(
        f"back {returned_s - back_s:.0f} s after the start of broker 2, {returned_s - ready_s:.0f} s after ready"
    )
    # sent once both were gone, and answered before one came back: a request waits up to 30 s for its broker
    stored = [
        line
        for line in lines
        if line["outcome"] == "stored"
        and line["time"] / 1000 > lost_s + EARLY_S
        and traffic.answered(line) < back_s
    ]
    assert stored == [], (
        f"{len(stored)} events were stored without a majority, the first: {stored[0]}"
    )
    late = [
        line for line in lines if line["time"] / 1000 > returned_s and line["outcome"] != "stored"
    ]
    assert late == [], (
        f"{len(late)} events were not stored once all were back, the first: {late[0]}"
    )
    assert _restarts(stack) == restarts
    docker("start", _name(stack, 3, "kafka"))
    wait_in_sync(stack)
    compare(stack, traffic, run.rules)


DISK = """\
services:
  kafka:
    volumes: ["small:/var/lib/kafka/data"]
volumes:
  small: {{external: true, name: {volume}}}
"""


def test_disk_of_one_broker_full(run: Run) -> None:
    """The data of broker 3 on a small tmpfs, which a file then fills and keeps full: the broker leaves and the
    others go on. Once the file is removed it comes back by itself."""
    stack, node = run.stack, 3
    volume, extra = f"{stack.name}-small", run.directory / "disk.yml"
    extra.write_text(DISK.format(volume=volume), encoding="utf-8")
    [data] = [
        m["Name"]
        for m in stack.container(node, "kafka")["Mounts"]
        if m["Destination"] == "/var/lib/kafka/data"
    ]
    image = f"{stack.images}-runtime"
    with_files = ("run", "--rm", "-u", "0", "--entrypoint", "sh")
    filler = ("run", "-u", "0", "--entrypoint", "sh")

    def compose(*args: str) -> Any:
        """Of the node, with more files of settings after the two of the harness."""
        return docker("compose", "-p", f"{stack.name}-{node}", "--env-file", str(stack.directory / f"node{node}.env"),
                      "-f", str(COMPOSE), "-f", str(stack.directory / f"override{node}.yml"), *args)  # fmt: skip

    stack.compose(node, "stop", "kafka")
    used_mb = int(
        docker(
            *with_files, "-v", f"{data}:/data", image, "-c", "du -sm /data | cut -f1"
        ).stdout.split()[-1]
    )
    size_mb = used_mb + 128
    docker("volume", "create", "--driver", "local", "--opt", "type=tmpfs", "--opt", "device=tmpfs",
           "--opt", f"o=size={size_mb}m,uid=10001,mode=0770", volume)  # fmt: skip
    stack.volumes.append(volume)  # removed with the stack if this test fails
    try:
        docker(
            *with_files,
            "-v",
            f"{data}:/from",
            "-v",
            f"{volume}:/to",
            image,
            "-c",
            "cp -a /from/. /to/",
        )
        compose("-f", str(extra), "up", "-d", "--no-deps", "kafka")
        wait_in_sync(stack)
        _preferred_leaders(stack)
        dead = {p for p, leader in _leaders(stack, EVENTS).items() if leader == node}
        broker = _name(stack, node, "kafka")
        with run.traffic() as traffic:
            time.sleep(20)
            # whatever space Kafka frees, by deleting or trimming files, is taken again at once
            fill = "while :; do dd if=/dev/zero of=/data/fill bs=64k oflag=append conv=notrunc 2>/dev/null; sleep 0.1; done"
            docker(
                *filler,
                "-d",
                "--name",
                f"{stack.name}-filler",
                "-v",
                f"{volume}:/data",
                image,
                "-c",
                fill,
            )
            wait(lambda: "100%" in docker(*with_files, "-v", f"{volume}:/data", image, "-c", "df /data").stdout,
                 "the disk is full", 60)  # fmt: skip
            full_s = time.time()

            def left() -> bool:
                """No partition has it in sync any more, as the others say."""
                return all(node not in isr for _, _, _, _, isr in _describe(stack))

            wait(left, "the broker with a full disk leaves", 180)
            left_s = time.time()
            print(f"broker {node} left {left_s - full_s:.0f} s after the disk was full")
            time.sleep(30)  # the others go on without it
            log = docker("logs", broker, check=False).stdout
            assert "No space left on device" in log, log[-3000:]
            state = stack.container(node, "kafka")
            print(f"broker {node}: restarts {state['RestartCount']}, {state['State']['Status']}")
            assert left(), "the broker is back while its disk is full"
            docker("rm", "-f", f"{stack.name}-filler")
            docker(
                *with_files, "-v", f"{volume}:/data", image, "-c", "rm -f /data/fill && df -m /data"
            )
            freed_s = time.time()
            wait_in_sync(stack)  # by itself: Docker starts it again, nobody else does
            print(f"broker {node} back {time.time() - freed_s:.0f} s after the space was freed")
            time.sleep(20)
        traffic.check()
        check_ingestion(traffic, dead, full_s, back_s=left_s - full_s + BACK_S)
        compare(stack, traffic, run.rules)
    finally:
        # back on its own volume, with what it has now
        docker("rm", "-f", f"{stack.name}-filler", check=False)
        stack.compose(node, "stop", "kafka", check=False)
        docker(*with_files, "-v", f"{volume}:/from", "-v", f"{data}:/to", image, "-c",
               "rm -f /from/fill && rm -rf /to/* && cp -a /from/. /to/", check=False)  # fmt: skip
        stack.compose(node, "up", "-d", "--no-deps", "kafka")
        wait_in_sync(stack)
        docker("volume", "rm", volume, check=False)


POLL = """
import json, ssl, sys, time, urllib.error, urllib.request
name, seconds = sys.argv[1], float(sys.argv[2])
tls = ssl.create_default_context(cafile="/certs/api-ca.pem")  # that of the certificates of the APIs
tls.check_hostname = False  # the certificates name node1.test to node3.test, not the containers
urls = [f"https://{name}-{n}-api-1:8000/v2/ready" for n in (1, 2, 3)]
urls += [f"https://{name}-{n}-api-1:8000/v2/health" for n in (1, 2, 3)]
urls += [f"http://{name}-{n}-worker-1:9100/healthz" for n in (1, 2, 3)]
polls, bad, slowest, end = 0, [], [0.0, ""], time.monotonic() + seconds
while time.monotonic() < end:
    for url in urls:
        start = time.monotonic()
        try:
            with urllib.request.urlopen(url, timeout=10, context=tls if url.startswith("https") else None) as r:
                status, text = r.status, ""
        except urllib.error.HTTPError as e:
            status, text = e.code, e.read().decode(errors="replace")[:300]
        except OSError as e:
            status, text = 0, repr(e)
        took = time.monotonic() - start
        if took > slowest[0]:
            slowest = [took, url]
        polls += 1
        if status != 200:
            bad.append([time.strftime("%H:%M:%S"), url, status, text])
    time.sleep(0.5)
print("said:", json.dumps({"polls": polls, "bad": bad[:20], "count": len(bad), "slowest": slowest}))
"""


def test_healthy_cluster_is_always_healthy(run: Run) -> None:
    """Ten minutes without a fault: every answer of every API and worker is 200 and quick, and every event is
    stored (L7)."""
    stack = run.stack
    restarts = _restarts(stack)
    said: list[str] = []
    with run.traffic() as traffic:
        poll = ("exec", "-i", stack.client, "python", "-", stack.name, "600")
        poller = threading.Thread(
            target=lambda: said.append(docker(*poll, stdin=POLL, limit_s=900).stdout)
        )
        poller.start()
        poller.join(timeout=900)
    traffic.check()
    [result] = re.findall(r"^said: (.*?)\r?$", said[0], re.MULTILINE)
    polls = json.loads(result)
    answers = traffic.answers()
    slowest = max(answers, key=lambda a: a.seconds)
    print(f"{polls['polls']} answers of the health checks, the slowest {polls['slowest']}; "
          f"{len(answers)} of ingestion, the slowest {slowest.seconds:.2f} s")  # fmt: skip
    assert polls["count"] == 0, (
        f"{polls['count']} health answers were not 200, the first: {polls['bad'][0]}"
    )
    bad = [answer for answer in answers if answer.status != 202 or answer.wrong]
    assert bad == [], (
        f"{len(bad)} answers to POST /v2/events were not 202 with all stored, the first: {bad[0]}"
    )
    assert polls["slowest"][0] <= HEALTH_S, f"a health answer took {polls['slowest']}"
    assert slowest.seconds <= POST_S, f"a POST /v2/events took {slowest}"
    assert polls["polls"] >= 9 * 600 and len(answers) > 3 * 1800
    for node in NODES:
        for service in ("kafka", "worker", "api"):
            assert stack.container(node, service)["State"]["Health"]["Status"] == "healthy", (
                node,
                service,
            )
    assert _restarts(stack) == restarts
    compare(stack, traffic, run.rules)

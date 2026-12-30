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
"""

from __future__ import annotations

import json
import os
import re
import threading
import time
import uuid
import zlib
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path
from typing import Any, Self

import httpx
import pytest

pytestmark = pytest.mark.integration

if os.environ.get("PATTERNSTUDIO_HA") != "1":
    pytest.skip("PATTERNSTUDIO_HA is not 1", allow_module_level=True)

from ha import BOOTSTRAP, COMPOSE, EVENT_PARTITIONS, NODES, REPO, STRANGER, HaStack, docker, wait

from patternstudio.api.kafka_backend import event_key
from scripts.event_generator import IN_FLIGHT, GeneratorError, api_outcomes, generate

RATE = 20.0  # events a second through each of the three APIs: 60 in all
KEYS = 60
CHUNK_S = 10.0  # the generator runs in pieces of this length until the traffic stops
BACK_S = 30.0  # partitions of a lost leader take events again within this time
EARLY_S = 2.0  # an event sent this long before a fault may still be waiting for its broker
TOOLS = "/tmp/t22-tools"
EVENTS = "patternstudio.events"
TOPICS = {"events": EVENTS, "rules": "patternstudio.rules", "state": "patternstudio.state",
          "alerts": "patternstudio.alerts"}  # fmt: skip
PROBE_ID = "t22-probe"
HEALTHZ = (
    "import urllib.request as u, urllib.error as e\n"
    "try:\n    r = u.urlopen('http://127.0.0.1:9100/healthz', timeout=10); print(r.status, r.read().decode())\n"
    "except e.HTTPError as x:\n    print(x.code, x.read().decode())\n"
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
    head = {"ir_version": 2, "partition_by": ["sensor_id"]}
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
    "ir_version": 2, "id": PROBE_ID, "name": PROBE_ID, "partition_by": ["sensor_id"],
    "pattern": {"kind": "event", "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}},
}  # fmt: skip


def _partition(key: str) -> int:
    """Where the API puts the events of this sensor (crc32, the partitioner ``consistent``)."""
    return zlib.crc32(event_key({"sensor_id": key}, ["sensor_id"])) % EVENT_PARTITIONS


# ------------------------------------------------------------ the brokers
def _name(stack: HaStack, node: int, service: str) -> str:
    return f"{stack.name}-{node}-{service}-1"


def _describe(stack: HaStack) -> list[tuple[str, int, int, set[int], set[int]]]:
    """Topic, partition, leader (-1: none), replicas and those in sync, of every partition."""
    text = stack.kafka_tool("kafka-topics.sh", "--describe")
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


def _cut_network(stack: HaStack, node: int) -> str:
    return f"{stack.name}-cut{node}"


def _aliases(node: int) -> list[str]:
    names = [f"node{node}.test", *([STRANGER] if node == 1 else [])]
    return [arg for name in names for arg in ("--alias", name)]


def cut(stack: HaStack, node: int) -> None:
    """The broker of the node no longer reaches the other brokers, nor they it. Workers, APIs and the client
    container still reach it, over a network of its own: a client can still land on a leader that is cut off."""
    network = _cut_network(stack, node)
    docker("network", "create", network)
    for other in NODES:
        for service in ("worker", "api"):
            docker("network", "connect", network, _name(stack, other, service))
    docker("network", "connect", network, stack.client)
    broker = _name(stack, node, "kafka")
    docker("network", "connect", *_aliases(node), network, broker)
    docker("network", "disconnect", stack.name, broker)


def heal(stack: HaStack) -> None:
    """Undo every fault of this file, whoever made it."""
    for node in NODES:
        broker = _name(stack, node, "kafka")
        networks = stack.container(node, "kafka")["NetworkSettings"]["Networks"]
        if stack.name not in networks:
            docker("network", "connect", *_aliases(node), stack.name, broker)
        network = _cut_network(stack, node)
        if docker("network", "inspect", network, check=False).returncode == 0:
            for name in json.loads(docker("network", "inspect", network).stdout)[0][
                "Containers"
            ].values():
                docker("network", "disconnect", "-f", network, name["Name"], check=False)
            docker("network", "rm", network)
        if not stack.container(node, "kafka")["State"]["Running"]:
            docker("start", broker)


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


class _Api:
    """The target of ``event_generator.generate``: POST /v2/events to one API over HTTPS, with
    the answers kept. ``close`` only waits for the requests, so that the next piece can use it."""

    def __init__(self, stack: HaStack, node: int) -> None:
        self.node = node
        self.http = stack.http(node)
        self.pool = ThreadPoolExecutor(IN_FLIGHT)
        self.free = threading.BoundedSemaphore(IN_FLIGHT)
        self.errors: list[BaseException] = []
        self.answers: list[tuple[float, int, int, str]] = []  # time, node, status, what was wrong
        self.answered: dict[
            tuple[str, int], float
        ] = {}  # (run, number) of each event: when its answer came

    def send(self, stream: str, batch: list[Any], done: Callable[[int, str], None]) -> None:
        self.free.acquire()
        self.pool.submit(self._post, stream, batch, done).add_done_callback(self._ended)

    def _ended(self, future: Future[None]) -> None:
        if (error := future.exception()) is not None:
            self.errors.append(error)

    def _post(self, stream: str, batch: list[Any], done: Callable[[int, str], None]) -> None:
        at = time.time()
        try:
            try:
                answer = self.http.post(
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
            wrong = "" if status == 202 and set(outcomes) == {"stored"} else text[:300]
            self.answers.append((at, self.node, status, wrong))
            now = time.time()
            for (number, _, event), outcome in zip(batch, outcomes, strict=True):
                self.answered[event["run"], number] = now
                done(number, outcome)
        finally:
            self.free.release()

    def close(self) -> None:
        for _ in range(IN_FLIGHT):
            self.free.acquire()
        for _ in range(IN_FLIGHT):
            self.free.release()


class Traffic:
    """Events through the three APIs until it is stopped; each node has a journal of its own."""

    def __init__(self, stack: HaStack, directory: Path, tag: str) -> None:
        self.tag = tag
        self.journals = [directory / f"{tag}-{node}.jsonl" for node in NODES]
        self.targets = [_Api(stack, node) for node in NODES]
        self.stopped = threading.Event()
        self.errors: list[BaseException] = []
        self.threads = [
            threading.Thread(target=self._loop, args=(i,), daemon=True) for i in range(len(NODES))
        ]

    def _loop(self, index: int) -> None:
        target, piece = self.targets[index], 0
        with self.journals[index].open("w", encoding="utf-8") as journal:
            while not self.stopped.is_set():
                piece += 1
                try:
                    generate(target, journal, rate=RATE, seconds=CHUNK_S, streams=("default",),
                             run=f"{self.tag}-{index + 1}-{piece}", keys=KEYS, key_field="sensor_id")  # fmt: skip
                except (GeneratorError, OSError) as exc:
                    self.errors.append(exc)
                    return

    def __enter__(self) -> Self:
        for thread in self.threads:
            thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.stopped.set()
        for thread in self.threads:
            thread.join(timeout=CHUNK_S + 120)
        for target in self.targets:
            target.pool.shutdown(wait=True)
            target.http.close()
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

    def answers(self) -> list[tuple[float, int, int, str]]:
        return sorted(answer for target in self.targets for answer in target.answers)

    def check(self) -> None:
        assert self.errors == [], self.errors
        lines = self.journal()
        assert len(lines) > RATE * CHUNK_S, f"only {len(lines)} events"
        assert any(line["outcome"] == "stored" for line in lines)


def not_stored(lines: list[dict[str, Any]], partitions: set[int]) -> list[dict[str, Any]]:
    return [
        line
        for line in lines
        if _partition(line["key"]) in partitions and line["outcome"] != "stored"
    ]


def _back_within(
    lines: list[dict[str, Any]], dead: set[int], fault_s: float, back_s: float = BACK_S
) -> None:
    """The events of the other partitions were all stored, and those of the partitions of the lost leader from
    BACK_S after the fault on."""
    others = not_stored(lines, set(range(EVENT_PARTITIONS)) - dead)
    assert others == [], (
        f"{len(others)} events of partitions with a leader were not stored, the first: {others[0]}"
    )
    window = ((fault_s - EARLY_S) * 1000, (fault_s + back_s) * 1000)
    late = [line for line in not_stored(lines, dead) if not window[0] <= line["time"] < window[1]]
    assert late == [], (
        f"{len(late)} events of partitions {sorted(dead)} were not stored more than {back_s} s after the fault, "
        f"the first {late[0]['time'] / 1000 - fault_s:.1f} s after it: {late[0]}"
    )


# ------------------------------------------------------------ the comparison
def _caught_up(stack: HaStack) -> bool:
    """Every partition of the events topic was read to its end by the worker that has it."""
    code = "import urllib.request as u; print(u.urlopen('http://127.0.0.1:9100/metrics').read().decode())"
    lag: dict[str, float] = {}
    for node in NODES:
        metrics = docker(
            "exec", _name(stack, node, "worker"), "python", "-c", code, check=False
        ).stdout
        for labels, value in re.findall(
            r"^patternstudio_partition_lag\{(.*?)\} (\S+)$", metrics, re.MULTILINE
        ):
            if f'topic="{EVENTS}"' in labels:
                [partition] = re.findall(r'partition="(\d+)"', labels)
                lag[partition] = max(lag.get(partition, 0.0), float(value))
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
    }
    assert found == {"missing": [], "false": [], "lost_events": []}, (found, text[-2000:])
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
            for rule in self.rules:
                http.post(f"/v2/rules/{rule['id']}/disable")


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
        time.sleep(60)
        docker("start", _name(stack, node, "kafka"))
        wait_in_sync(stack)
        time.sleep(20)
    traffic.check()
    lines = traffic.journal()
    _back_within(lines, dead, killed_s)
    compare(stack, traffic, run.rules)


@pytest.mark.parametrize("topic", list(TOPICS))
def test_broker_cut_off(run: Run, topic: str) -> None:
    """The leader of partition 0 of the topic, for 60 s."""
    stack = run.stack
    node = _leaders(stack, TOPICS[topic])[0]
    dead = {p for p, leader in _leaders(stack, EVENTS).items() if leader == node}
    with run.traffic() as traffic:
        time.sleep(20)
        cut(stack, node)
        cut_s = time.time()
        time.sleep(60)
        heal(stack)
        wait_in_sync(stack)
        time.sleep(20)
    traffic.check()
    lines = traffic.journal()
    for partition in sorted(dead):
        failed = [line["time"] / 1000 - cut_s for line in not_stored(lines, {partition})]
        print(f"partition {partition} of broker {node}: {len(failed)} events not stored, "
              f"the last sent {max(failed, default=0):.1f} s after the cut")  # fmt: skip
    _back_within(lines, dead, cut_s)
    compare(stack, traffic, run.rules)


def test_brokers_restarted_in_turn(run: Run) -> None:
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
    print(
        "outcomes:",
        {o: sum(line["outcome"] == o for line in lines) for o in ("stored", "unknown", "refused")},
    )
    compare(stack, traffic, run.rules)


def test_two_brokers_lost_then_one_returns(run: Run) -> None:
    """Without a majority nothing is stored: the APIs answer 503 and are not ready, the workers say why on
    /healthz. When one broker comes back everything goes on by itself, without a restart."""
    stack = run.stack
    restarts = _restarts(stack)
    with run.traffic() as traffic:
        time.sleep(20)
        docker("kill", _name(stack, 2, "kafka"), _name(stack, 3, "kafka"))
        lost_s = time.time()
        wait(
            lambda: any(a[0] > lost_s and a[2] == 503 for a in traffic.answers()),
            "an API answers 503",
            90,
        )
        wait(lambda: all(_ready(stack, node) == 503 for node in NODES), "no API is ready", 90)
        reasons: dict[int, str] = {}

        def unhealthy() -> bool:
            for node in NODES:
                status, text = _healthz(stack, node)
                if status == 503 and text.strip():
                    reasons[node] = text.strip()
            return len(reasons) == len(NODES)

        wait(unhealthy, "every worker says why it is not healthy", 90)
        print("workers:", reasons)
        docker("start", _name(stack, 2, "kafka"))
        back_s = time.time()
        wait(
            lambda: all(_ready(stack, node) == 200 for node in NODES),
            "every API is ready again",
            180,
        )
        wait(
            lambda: all(_healthz(stack, node)[0] == 200 for node in NODES),
            "every worker is healthy again",
            180,
        )
        returned_s = time.time()
        time.sleep(30)
    traffic.check()
    lines = traffic.journal()
    print(f"back {returned_s - back_s:.0f} s after the start of broker 2")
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
    image = f"{stack.name}-runtime"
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
        lines = traffic.journal()
        _back_within(lines, dead, full_s, back_s=left_s - full_s + BACK_S)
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
tls = ssl.create_default_context(cafile="/certs/ca.pem")
tls.check_hostname = False  # the certificates name node1.test to node3.test, not the containers
urls = [f"https://{name}-{n}-api-1:8000/v2/ready" for n in (1, 2, 3)]
urls += [f"https://{name}-{n}-api-1:8000/v2/health" for n in (1, 2, 3)]
urls += [f"http://{name}-{n}-worker-1:9100/healthz" for n in (1, 2, 3)]
polls, bad, end = 0, [], time.monotonic() + seconds
while time.monotonic() < end:
    for url in urls:
        try:
            with urllib.request.urlopen(url, timeout=10, context=tls if url.startswith("https") else None) as r:
                status, text = r.status, ""
        except urllib.error.HTTPError as e:
            status, text = e.code, e.read().decode(errors="replace")[:300]
        except OSError as e:
            status, text = 0, repr(e)
        polls += 1
        if status != 200:
            bad.append([time.strftime("%H:%M:%S"), url, status, text])
    time.sleep(1)
print("said:", json.dumps({"polls": polls, "bad": bad[:20], "count": len(bad)}))
"""


def test_healthy_cluster_is_always_healthy(run: Run) -> None:
    """Ten minutes without a fault: every answer of every API and worker is 200, and every event is stored (L7)."""
    stack = run.stack
    restarts = _restarts(stack)
    said: list[str] = []
    with run.traffic() as traffic:
        poller = threading.Thread(
            target=lambda: said.append(
                docker(
                    "exec",
                    "-i",
                    stack.client,
                    "python",
                    "-",
                    stack.name,
                    "600",
                    stdin=POLL,
                    limit_s=900,
                ).stdout
            )
        )
        poller.start()
        poller.join(timeout=900)
    traffic.check()
    [result] = re.findall(r"^said: (.*?)\r?$", said[0], re.MULTILINE)
    polls = json.loads(result)
    print(f"{polls['polls']} answers of the health checks, {len(traffic.answers())} of ingestion")
    assert polls["count"] == 0, (
        f"{polls['count']} health answers were not 200, the first: {polls['bad'][0]}"
    )
    bad = [answer for answer in traffic.answers() if answer[2] != 202 or answer[3]]
    assert bad == [], (
        f"{len(bad)} answers to POST /v2/events were not 202 with all stored, the first: {bad[0]}"
    )
    assert polls["polls"] >= 9 * 300 and len(traffic.answers()) > 3 * 600
    for node in NODES:
        for service in ("kafka", "worker", "api"):
            assert stack.container(node, service)["State"]["Health"]["Status"] == "healthy", (
                node,
                service,
            )
    assert _restarts(stack) == restarts
    compare(stack, traffic, run.rules)

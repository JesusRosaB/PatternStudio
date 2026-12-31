"""From one broker to three: the two ways of docs/high-availability.md, "From one broker to three" (design 7).

Skipped unless ``PATTERNSTUDIO_MOVE=1``. It needs Docker with about 5 GB of memory, and no broker::

    PATTERNSTUDIO_MOVE=1 python -m pytest -m integration tests/integration/test_move_to_three_brokers.py -s

The one broker is ``docker-compose.runtime.yml`` of this tree, from a copy of it (``runtime_stack.py``), whose API keeps the
rules in SQLite. The three are three nodes of ``docker-compose.ha.yml``, as ``ha.HaStack`` starts them. Both have TLS,
passwords and permissions, and use images built once from this tree, removed at the end. Names begin with
``PATTERNSTUDIO_MOVE_PREFIX`` (``t39``), and every port is a free one on 127.0.0.1. The events go through the APIs, one request
each, as clients send them.

- ``test_move``: the producers stop, the workers catch up (lag 0), the SQLite file of the API is imported into the new
  cluster, and the producers send there. Every alert of a sequence or window that ended before the move or began
  after it comes, none is false; those that were open at the move are lost (asserted: the documented loss).
- ``test_side_by_side``: the new cluster starts beside the old one, the producers write every event to both for
  longer than the longest window, then the old cluster stops. Nothing is missing. The alerts of the events that went
  to both come twice, with the same meaning but other ``match_id``s, because the ids hold the offsets of the
  events: the test compares by rule, key and events.

In each cluster the alerts topic must also equal a replay of the events topic (``scripts/compare_alerts.py``).
``PATTERNSTUDIO_MOVE_LOGS=DIRECTORY`` gets the logs of every container.
"""

from __future__ import annotations

import base64
import json
import os
import sys
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

pytestmark = pytest.mark.integration

if os.environ.get("PATTERNSTUDIO_MOVE") != "1":
    pytest.skip("PATTERNSTUDIO_MOVE is not 1", allow_module_level=True)
pytest.importorskip("confluent_kafka")
httpx = pytest.importorskip("httpx")

from ha import BOOTSTRAP, REPO, HaStack, docker
from runtime_stack import RuntimeStack, free_ports, fresh_clone

sys.path.insert(0, str(REPO))
from scripts import compare_alerts as cmp

PREFIX = os.environ.get("PATTERNSTUDIO_MOVE_PREFIX", "t39")
LOGS = os.environ.get("PATTERNSTUDIO_MOVE_LOGS", "")
TOKEN = "move-test-token"
EVENTS = "patternstudio.events"
ALERTS = "patternstudio.alerts"
GROUP = "patternstudio-worker"
LONG_MS = 3_600_000  # test_move: far beyond the test, no result depends on the clock
WINDOW_MS = 45_000  # test_side_by_side: the longest window and sequence of its rules
MARGIN_S = 15.0  # how much longer than WINDOW_MS both clusters get every event
SETTLE_S = 240.0
KEYS = 3  # sensors of each kind
# a connection for each request: one kept open can be closed by the server as the next request goes out
ONE_USE = httpx.Limits(max_keepalive_connections=0)
Identity = tuple[str, str, tuple[int, ...]]  # rule, key, the numbers of the events


# ------------------------------------------------------------------------------------------- rules
def _is(value: str) -> dict[str, Any]:
    return {"kind": "cmp", "field": "type", "op": "==", "value": value}


def _rule(rule_id: str, pattern: dict[str, Any]) -> dict[str, Any]:
    return {
        "ir_version": 3,
        "id": rule_id,
        "name": rule_id,
        "partition_by": ["sensor_id"],
        "pattern": pattern,
    }


def _rules(longest_ms: int) -> list[dict[str, Any]]:
    """The enabled rules; ``hot`` last, so that its alert says that the workers have all of them."""
    steps = [
        {"event": {"kind": "event", "alias": "open", "where": _is("open")}},
        {"event": {"kind": "event", "alias": "close", "where": _is("close")}},
    ]
    window = {
        "kind": "window",
        "where": _is("tick"),
        "window": {"type": "sliding", "size_ms": longest_ms},
        "field": "temp",
        "agg": "count",
        "op": ">=",
        "value": 3,
    }
    hot = {"kind": "event", "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}}
    return [
        _rule("open-close", {"kind": "sequence", "within_ms": longest_ms, "steps": steps}),
        _rule("three-ticks", window),
        _rule("hot", hot),
    ]


OFF = _rule(
    "every-event",
    {"kind": "event", "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 0}},
)
STREAM = {
    "fields": {"sensor_id": "string", "type": "string", "temp": "number"},
    "description": "plant",
}


# ------------------------------------------------------------------------------------------- helpers
def _wait(condition: Callable[[], Any], what: str, limit_s: float = 180) -> Any:
    deadline = time.monotonic() + limit_s
    while True:
        found = condition()
        if found:
            return found
        assert time.monotonic() < deadline, f"timed out: {what}"
        time.sleep(1)


def _ok(answer: Any, *codes: int) -> Any:
    assert answer.status_code in (codes or (200, 201, 204)), answer.text
    return answer.json() if answer.content else None


def _numbers(bound: Any) -> list[int]:
    """The ``n`` of every event that an alert binds, whatever the shape of its ``events``."""
    if isinstance(bound, dict):
        if "n" in bound and "sensor_id" in bound:
            return [int(bound["n"])]
        return [n for value in bound.values() for n in _numbers(value)]
    if isinstance(bound, list):
        return [n for value in bound for n in _numbers(value)]
    return []


def _identity(alert: dict[str, Any]) -> Identity:
    """What an alert means: its rule, its key and its events. Not its ``match_id``, which holds offsets."""
    return (
        str(alert["rule_id"]),
        str(alert["partition_key"][0]),
        tuple(sorted(_numbers(alert["events"]))),
    )


def _lag(described: str) -> int | None:
    """The lag of the group over the events topic, from ``kafka-consumer-groups.sh --describe``; ``None``
    while a partition has no committed offset."""
    total, seen = 0, 0
    for line in described.splitlines():
        columns = line.split()
        if len(columns) >= 6 and columns[1] == EVENTS:
            seen += 1
            if not columns[5].isdigit():
                return None
            total += int(columns[5])
    return total if seen else None


@dataclass
class Verdict:
    alerts: list[dict[str, Any]]
    identities: dict[Identity, list[str]]  # meaning -> match_ids


def _judge(
    what: str,
    events: list[cmp.DumpRecord],
    alerts: list[cmp.DumpRecord],
    rules: list[dict[str, Any]],
) -> Verdict:
    """The alerts topic of one cluster against a replay of its events topic: nothing missing, false or different."""
    replay = cmp.Replay(cmp.read_rules(json.dumps(rules)))
    for record in sorted(events, key=lambda r: (r.partition, r.offset)):
        replay.feed(record)
    overdue = replay.finish(int(time.time() * 1000))
    got, junk = cmp.read_alert_topic(alerts, keep=lambda alert: alert)
    assert not junk, (what, junk)
    report = cmp.compare(replay.expected, got, 60_000, also_allowed=overdue.keys())
    print(f"{what}: {len(replay.expected)} expected, {len(got)} alerts, {report.repeated} copies")
    assert report.missing == report.false == report.differs == [], (what, report)
    identities: dict[Identity, list[str]] = {}
    for alert in got:
        ids = identities.setdefault(_identity(alert), [])
        if alert["match_id"] not in ids:
            ids.append(alert["match_id"])
    return Verdict(got, identities)


# ------------------------------------------------------------------------------------------- the one broker
OLD_OVERRIDE = """\
services:
  init:
    image: {images}-runtime
  worker-1:
    image: {images}-runtime
    ports: !override ["127.0.0.1:{metrics1}:9100"]
  worker-2:
    image: {images}-runtime
    ports: !override ["127.0.0.1:{metrics2}:9100"]
  api:
    image: {images}-api
    ports: !override ["127.0.0.1:{api}:8000"]
    environment:
      PATTERNSTUDIO_API_TOKENS: {token}
"""


class OneBroker:
    """``docker-compose.runtime.yml`` of this tree, the commands of the guide as ``old``. Its ports are free ports of
    127.0.0.1 below 32768; the judge reads its Kafka as the user broker."""

    def __init__(self, directory: Path, name: str, images: str) -> None:
        self.directory = directory
        self.name = name
        self.images = images
        self.port, self.api_port, self.metrics1, self.metrics2 = free_ports(4)
        self.stack: RuntimeStack | None = None
        self.http: Any = None
        self.broker_password = ""

    def start(self) -> None:
        clone = fresh_clone(self.directory / "one-broker")
        override = "old-override.yml"
        text = OLD_OVERRIDE.format(
            images=self.images,
            token=TOKEN,
            api=self.api_port,
            metrics1=self.metrics1,
            metrics2=self.metrics2,
        )
        (clone / override).write_text(text, encoding="utf-8")
        self.stack = RuntimeStack(
            clone, self.name, {"PATTERNSTUDIO_KAFKA_PORT": str(self.port)},
            files=("docker-compose.runtime.yml", override), runtime_image=f"{self.images}-runtime",
        )  # fmt: skip
        self.compose("up", "-d", "--no-build")
        self.http = httpx.Client(
            base_url=f"https://127.0.0.1:{self.api_port}",
            verify=str(clone / "secrets" / "ca" / "api-ca.pem"),
            headers={"Authorization": f"Bearer {TOKEN}"},
            timeout=60,
            limits=ONE_USE,
        )
        _wait(self._answers, "the API of the one broker answers")
        # the password of the user broker; its file belongs to the user of Kafka
        users = self.compose(
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "--entrypoint",
            "cat",
            "kafka-init",
            "/certs/users.env",
        )
        [self.broker_password] = [
            line.partition("=")[2].strip()
            for line in users.stdout.splitlines()
            if line.startswith("PATTERNSTUDIO_BROKER_PASSWORD=")
        ]

    def _answers(self) -> bool:
        try:
            return bool(self.http.get("/v2/ready").status_code == 200)
        except httpx.HTTPError:
            return False

    def close(self) -> None:
        if self.stack is None:
            return
        if LOGS:
            Path(LOGS).mkdir(parents=True, exist_ok=True)
            (Path(LOGS) / f"{self.name}.log").write_text(self.stack.logs(), encoding="utf-8")
        self.stack.close()  # the images belong to the fixture "images"
        if self.http is not None:
            self.http.close()

    def compose(self, *args: str, check: bool = True) -> Any:
        assert self.stack is not None
        return self.stack.compose(*args, check=check)

    def kafka_tool(self, tool: str, *args: str) -> str:
        """As the user broker, by the way of the guide."""
        done = self.compose("run", "--rm", "--no-deps", "-T", "kafka-init", tool, *args)
        lines = str(done.stdout).splitlines(keepends=True)
        return "".join(line for line in lines if not line.startswith(" Container "))

    def lag(self) -> int | None:
        return _lag(self.kafka_tool("kafka-consumer-groups.sh", "--describe", "--group", GROUP))

    def dump(self, topic: str) -> list[cmp.DumpRecord]:
        from confluent_kafka import Consumer, TopicPartition

        assert self.stack is not None
        consumer = Consumer(
            {
                "bootstrap.servers": f"127.0.0.1:{self.port}",
                "security.protocol": "SASL_SSL",
                "sasl.mechanism": "PLAIN",
                "sasl.username": "broker",
                "sasl.password": self.broker_password,
                "ssl.ca.location": str(self.stack.clone / "secrets" / "ca" / "ca.pem"),
                "group.id": f"{PREFIX}-judge-{uuid.uuid4().hex}",
                "enable.auto.commit": False,
                "enable.partition.eof": True,
                "isolation.level": "read_committed",
                "auto.offset.reset": "error",
            }
        )
        try:
            return list(cmp.dump_topic(consumer, topic, tp=TopicPartition))
        finally:
            consumer.close()


# ------------------------------------------------------------------------------------------- the three
# In the container for clients of the stack, as the user broker; one line for each record
DUMP = """
import base64, json, sys, time, uuid
from confluent_kafka import Consumer, TopicPartition
from patternstudio.runtime.kafka_config import connection_config
topic = sys.argv[1]
c = Consumer({**connection_config(), "bootstrap.servers": "BOOTSTRAP", "group.id": "dump-" + uuid.uuid4().hex,
              "enable.auto.commit": False, "isolation.level": "read_committed", "auto.offset.reset": "error"})
meta = c.list_topics(topic, timeout=30).topics[topic]
ends, starts = {}, []
for p in sorted(meta.partitions):
    low, high = c.get_watermark_offsets(TopicPartition(topic, p), timeout=30)
    if high > low:
        ends[p] = high
        starts.append(TopicPartition(topic, p, low))
if starts:
    c.assign(starts)
until = time.monotonic() + 60
while ends and time.monotonic() < until:
    m = c.poll(1.0)
    if m is not None and m.error() is None and m.offset() < ends.get(m.partition(), 0):
        kind, ts = m.timestamp()
        headers = [[k, None if v is None else base64.b64encode(v).decode()] for k, v in (m.headers() or [])]
        doc = {"p": m.partition(), "o": m.offset(), "ts": ts, "append": kind == 2, "headers": headers,
               "value": base64.b64encode(m.value() or b"").decode()}
        print("record: " + json.dumps(doc), flush=True)
    for at in c.position([TopicPartition(topic, p) for p in list(ends)]):
        if at.offset >= ends.get(at.partition, at.offset + 1):
            del ends[at.partition]
print("said: " + ("complete" if not ends else "incomplete"), flush=True)
c.close()
""".replace("BOOTSTRAP", BOOTSTRAP)

IMPORT_ARGS = (
    "serve",
    "--host=0.0.0.0",
    "--port=8000",
    "--tls-cert=/certs/api.crt",  # beyond loopback the API serves HTTPS only
    "--tls-key=/certs/api.key",
    f"--bootstrap={BOOTSTRAP}",
    "--config-topic=patternstudio.config",
    f"--shared-events-topic={EVENTS}=default",
    "--rules-topic=patternstudio.rules",
    f"--alerts-topic={ALERTS}",
    "--import-db=/import/rules.db",
)


class Three:
    """The three nodes, with what the test needs of them beside ``HaStack``."""

    def __init__(self, stack: HaStack) -> None:
        self.stack = stack
        self._http: Any = None

    @property
    def http(self) -> Any:
        if self._http is None:
            self._http = self.stack.http(1, limits=ONE_USE)
        return self._http

    def lag(self) -> int | None:
        return _lag(
            self.stack.kafka_tool("kafka-consumer-groups.sh", "--describe", "--group", GROUP)
        )

    def dump(self, topic: str) -> list[cmp.DumpRecord]:
        password = self.stack.env["PATTERNSTUDIO_BROKER_PASSWORD"]
        settings = [f"--env={k}={v}" for k, v in self.stack.connection("broker", password).items()]
        out = docker(
            "exec", "-i", *settings, self.stack.client, "python", "-", topic, stdin=DUMP
        ).stdout
        assert "said: complete" in out, out[-3000:]
        records = []
        for line in out.splitlines():
            if line.startswith("record: "):
                doc = json.loads(line.removeprefix("record: "))
                headers = tuple(
                    (str(k), None if v is None else base64.b64decode(v)) for k, v in doc["headers"]
                )
                value = base64.b64decode(doc["value"])
                records.append(
                    cmp.DumpRecord(
                        topic, doc["p"], doc["o"], None, value, doc["ts"], doc["append"], headers
                    )
                )
        return records

    def import_rules(self, directory: Path) -> str:
        """The API that imports the file, as the guide starts it (there in the foreground, ended with Ctrl+C)."""
        container = f"{self.stack.name}-import"
        volume = f"{directory.as_posix()}:/import:ro"
        try:
            self.stack.compose(
                1, "run", "-d", "--no-deps", "--name", container, "-v", volume, "api", *IMPORT_ARGS
            )
            _wait(
                lambda: "was imported into" in docker("logs", container, check=False).stdout,
                "the import",
            )
            return str(docker("logs", container, check=False).stdout)
        finally:
            if LOGS:
                Path(LOGS).mkdir(parents=True, exist_ok=True)
                log = docker("logs", "--timestamps", container, check=False).stdout
                (Path(LOGS) / f"{container}.log").write_text(log, encoding="utf-8")
            docker("rm", "-f", container, check=False)

    def close(self) -> None:
        if self._http is not None:
            self._http.close()


# ------------------------------------------------------------------------------------------- traffic
class Producer:
    """Each event through the APIs that it is sent to now, one request each, in order."""

    def __init__(self) -> None:
        self.number = 0
        self.to: list[Any] = []
        self.sent: dict[str, dict[str, list[int]]] = {}  # sensor -> type -> numbers
        self.log: list[tuple[dict[str, Any], int]] = []  # every event, with the time it was sent
        self.at: dict[int, float] = {}  # number -> time.monotonic() when it was sent

    def send(self, sensor: str, kind: str, temp: int = 20) -> int:
        self.number += 1
        event = {"sensor_id": sensor, "type": kind, "temp": temp, "n": self.number}
        assert self.to
        self.at[self.number] = time.monotonic()
        for api in self.to:
            _ok(api.post("/v2/events", json={"events": [event]}), 202)
        self.log.append((event, int(time.time() * 1000)))
        self.sent.setdefault(sensor, {}).setdefault(kind, []).append(self.number)
        return self.number

    def hot(self, sensor: str) -> Identity:
        return ("hot", sensor, (self.send(sensor, "reading", 95),))

    def first(self, sensor: str, kind: str) -> int:
        return self.sent[sensor][kind][0]

    def one_cluster(self, rules: list[dict[str, Any]]) -> set[Identity]:
        """What one cluster would give for every event sent: a replay of them in the order and at the time of
        sending, in one partition."""
        replay = cmp.Replay(cmp.read_rules(json.dumps(rules)))
        for offset, (event, ts_ms) in enumerate(self.log):
            value = json.dumps(event).encode()
            replay.feed(cmp.DumpRecord("one-cluster", 0, offset, None, value, ts_ms, True))
        return {_identity(alert) for alert in replay.expected.values()}


def _numbers_in(records: list[cmp.DumpRecord]) -> set[int]:
    """The ``n`` of the events of an events topic."""
    found = set()
    for record in records:
        with suppress(ValueError, KeyError, TypeError):
            found.add(int(json.loads(record.value)["n"]))
    return found


def _within_the_window(producer: Producer, sensor: str) -> float:
    """Seconds from the first event of a sequence to its last: under the window, or the test cannot judge."""
    numbers = sorted(n for kinds in producer.sent[sensor].values() for n in kinds)
    gap = producer.at[numbers[-1]] - producer.at[numbers[0]]
    assert gap < WINDOW_MS / 1000 - 5, (
        f"{sensor}: {gap:.1f} s from its first event to its last, the window is {WINDOW_MS / 1000} s: "
        "this computer was too slow for the test, which says nothing about the move"
    )
    return gap


def _probe(
    producer: Producer, sensor: str, dump: Callable[[str], list[cmp.DumpRecord]]
) -> Identity:
    """A hot event, and its alert: the workers run and have every rule (``hot`` is the last one). A worker
    reads the rules topic to its end before it reads events; one that runs has a change 0.2 s after the
    API answered (docs/runtime.md), so the test waits 5 s after the last change before it sends anything."""
    probe = producer.hot(sensor)
    _wait(lambda: probe in _alert_identities(dump(ALERTS)), f"the alert of {sensor}", SETTLE_S)
    return probe


def _alert_identities(records: list[cmp.DumpRecord]) -> set[Identity]:
    alerts, _ = cmp.read_alert_topic(records, keep=lambda alert: alert)
    return {_identity(alert) for alert in alerts}


def _settled(cluster: OneBroker | Three, expected: set[Identity], what: str) -> None:
    """Every expected alert is there, and the workers have read every event (the command of the guide)."""
    _wait(
        lambda: expected <= _alert_identities(cluster.dump(ALERTS)),
        f"the alerts of {what}",
        SETTLE_S,
    )
    _wait(lambda: cluster.lag() == 0, f"no lag in {what}", SETTLE_S)


# ------------------------------------------------------------------------------------------- set-up
def _setup(api: Any, rules: list[dict[str, Any]]) -> None:
    _ok(api.put("/v2/streams/plant", json=STREAM), 201)
    _ok(api.post("/v2/rules", json=OFF), 201)
    _ok(api.post(f"/v2/rules/{OFF['id']}/disable"))
    for rule in rules:
        _ok(api.post("/v2/rules", json=rule), 201)
    time.sleep(5)  # _probe


def _copied(api: Any, rules: list[dict[str, Any]]) -> None:
    """The new cluster has the rules, the switched-off one and the stream."""
    listed = {
        item["rule"]["id"]: item["rule"]["enabled"]
        for item in _ok(api.get("/v2/rules?limit=100"))["rules"]
    }
    assert listed == {OFF["id"]: False, **{rule["id"]: True for rule in rules}}, listed
    assert [s["name"] for s in _ok(api.get("/v2/streams"))["streams"]] == ["plant"]


def _backup(old: OneBroker) -> None:
    """The command of the guide: a copy of the SQLite file, taken by SQLite while the API runs."""
    backup = "import sqlite3; sqlite3.connect('/data/rules.db').backup(sqlite3.connect('/data/rules-move.db'))"
    old.compose("exec", "-T", "api", "python", "-c", backup)


def _copy_the_file(old: OneBroker, directory: Path) -> None:
    """``old cp``, from the container of the API, running or stopped."""
    directory.mkdir()
    old.compose("cp", "api:/data/rules-move.db", str(directory / "rules.db"))
    directory.chmod(0o755)  # read by user 10001 of the container
    (directory / "rules.db").chmod(0o644)


@pytest.fixture(scope="module")
def images() -> Iterator[str]:
    name = f"{PREFIX}-{uuid.uuid4().hex[:8]}"
    try:
        for kind, file in (("runtime", "Dockerfile.runtime"), ("api", "Dockerfile.api")):
            docker(
                "build",
                "-q",
                "-t",
                f"{name}-{kind}",
                "-f",
                str(REPO / file),
                str(REPO),
                limit_s=900,
            )
        yield name
    finally:
        docker("image", "rm", f"{name}-runtime", f"{name}-api", check=False)


@pytest.fixture
def clusters(images: str, tmp_path: Path) -> Iterator[tuple[OneBroker, Three]]:
    """The one broker, running with its rules; of the three, Kafka with its topics (steps 1 and 2 of "First start")."""
    name = f"{PREFIX}-{uuid.uuid4().hex[:8]}"
    old = OneBroker(tmp_path, f"{name}-old", images)
    new = HaStack(tmp_path, f"{name}-new", images)
    three = Three(new)
    try:
        old.start()
        new.start(rest=())
        yield old, three
    finally:
        three.close()
        with pytest.MonkeyPatch.context() as env:
            if LOGS:
                env.setenv("PATTERNSTUDIO_HA_LOGS", str(Path(LOGS) / new.name))
            new.close()
        old.close()


# ------------------------------------------------------------------------------------------- the tests
def test_move(clusters: tuple[OneBroker, Three], tmp_path: Path) -> None:
    old, new = clusters
    rules = _rules(LONG_MS)
    _setup(old.http, rules)
    producer = Producer()
    producer.to = [old.http]
    want_old = {_probe(producer, "probe-old", old.dump)}

    # before the move: sequences and windows that end, and some that stay open
    for i in range(KEYS):
        done, open_ = f"done-{i}", f"open-{i}"
        for kind in ("open", "tick", "tick", "tick", "close"):
            producer.send(done, kind)
        want_old.add(
            ("open-close", done, (producer.first(done, "open"), producer.first(done, "close")))
        )
        want_old.add(("three-ticks", done, (producer.sent[done]["tick"][2],)))
        want_old.add(producer.hot(done))
        for kind in ("open", "tick", "tick"):
            producer.send(open_, kind)

    # the move: the producers stop, the workers catch up, the file goes over, the producers send to the new cluster
    producer.to = []
    _settled(old, want_old, "the one broker")
    # nothing false and nothing missing in each cluster, by a replay of its own events
    old_events = old.dump(EVENTS)
    before = _judge("one broker", old_events, old.dump(ALERTS), rules)
    _backup(old)
    old.compose("stop", "api")
    _copy_the_file(old, tmp_path / "import")  # from the stopped container
    log = new.import_rules(tmp_path / "import")
    assert "rules.db was imported into config topic 'patternstudio.config'" in log, log
    old.compose("stop")
    new.stack.up("worker", "api")
    _copied(new.http, rules)
    producer.to = [new.http]
    want_new = {_probe(producer, "probe-new", new.dump)}

    lost: set[Identity] = set()
    for i in range(KEYS):
        fresh, open_ = f"fresh-{i}", f"open-{i}"
        for kind in ("open", "tick", "tick", "tick", "close"):
            producer.send(fresh, kind)
        want_new.add(
            ("open-close", fresh, (producer.first(fresh, "open"), producer.first(fresh, "close")))
        )
        want_new.add(("three-ticks", fresh, (producer.sent[fresh]["tick"][2],)))
        want_new.add(producer.hot(fresh))
        # with one cluster these would end a sequence and a window that began before the move
        producer.send(open_, "close")
        producer.send(open_, "tick")
        lost.add(
            ("open-close", open_, (producer.first(open_, "open"), producer.first(open_, "close")))
        )
        lost.add(("three-ticks", open_, (producer.sent[open_]["tick"][2],)))
    _settled(new, want_new, "the three brokers")

    new_events = new.dump(EVENTS)
    after = _judge("three brokers", new_events, new.dump(ALERTS), rules)
    assert set(before.identities) == want_old, set(before.identities) ^ want_old
    assert set(after.identities) == want_new, set(after.identities) ^ want_new
    # the beginnings of the open ones are in the old cluster, their ends in the new one
    for i in range(KEYS):
        sent = producer.sent[f"open-{i}"]
        assert {sent["open"][0], *sent["tick"][:2]} <= _numbers_in(old_events), i
        assert {sent["close"][0], sent["tick"][2]} <= _numbers_in(new_events), i
    # the documented loss: what was open at the move gives no alert, and only that is missing
    got = set(before.identities) | set(after.identities)
    assert len(lost) == 2 * KEYS
    assert producer.one_cluster(rules) - got == lost
    assert not any(key.startswith("open-") for _, key, _ in got)


def test_side_by_side(clusters: tuple[OneBroker, Three], tmp_path: Path) -> None:
    old, new = clusters
    rules = _rules(WINDOW_MS)
    _setup(old.http, rules)
    producer = Producer()
    producer.to = [old.http]
    want_old = {_probe(producer, "probe-old", old.dump)}
    want_new: set[Identity] = set()

    def ended(sensor: str) -> Identity:
        return (
            "open-close",
            sensor,
            (producer.first(sensor, "open"), producer.sent[sensor]["close"][-1]),
        )

    # 1. the old cluster alone
    for i in range(KEYS):
        early = f"early-{i}"
        for kind in ("open", "tick", "tick", "tick", "close"):
            producer.send(early, kind)
        want_old |= {
            ended(early),
            ("three-ticks", early, (producer.sent[early]["tick"][2],)),
            producer.hot(early),
        }

    # 2. the new cluster, with the rules of the old one, which goes on; then every event to both
    _backup(old)
    _copy_the_file(old, tmp_path / "import")  # from the running container
    log = new.import_rules(tmp_path / "import")
    assert "rules.db was imported into config topic 'patternstudio.config'" in log, log
    new.stack.up("worker", "api")
    _copied(new.http, rules)
    producer.to = [new.http]
    want_new.add(_probe(producer, "probe-new", new.dump))
    producer.to = [old.http]
    for i in range(KEYS):  # begun before the producers write to both
        producer.send(f"spanning-{i}", "open")
    producer.to = [old.http, new.http]
    both_since = time.monotonic()
    for i in range(KEYS):
        spanning, both, expired = f"spanning-{i}", f"both-{i}", f"expired-{i}"
        producer.send(spanning, "close")  # the old cluster has its beginning, and ends it
        want_old.add(ended(spanning))
        producer.send(expired, "open")
        for kind in ("open", "tick", "tick", "tick", "close"):
            producer.send(both, kind)
        twice = {
            ended(both),
            ("three-ticks", both, (producer.sent[both]["tick"][2],)),
            producer.hot(both),
        }
        want_old |= twice
        want_new |= twice
    while time.monotonic() < both_since + WINDOW_MS / 1000 + MARGIN_S:
        twice = {producer.hot("steady")}
        want_old |= twice
        want_new |= twice
        time.sleep(5)
    for i in range(KEYS):
        # in both clusters, more than the window after its beginning: an alert in neither
        producer.send(f"expired-{i}", "close")
        # begun in both at the very end, ended in the new one only
        for kind in ("open", "tick", "tick"):
            producer.send(f"late-{i}", kind)

    # 3. the producers write to the new cluster only; the old one stops when its workers have read everything
    producer.to = [new.http]
    for i in range(KEYS):
        late = f"late-{i}"
        producer.send(late, "close")
        producer.send(late, "tick")
        want_new |= {ended(late), ("three-ticks", late, (producer.sent[late]["tick"][2],))}
    # before any check of the alerts: each sequence that must give an alert lasted less than the window (how
    # much less is the margin), and each expired one more
    gaps = {
        sensor: _within_the_window(producer, sensor)
        for sensor in [f"{kind}-{i}" for kind in ("spanning", "both", "late") for i in range(KEYS)]
    }
    expired = [
        producer.at[producer.sent[f"expired-{i}"]["close"][0]]
        - producer.at[producer.first(f"expired-{i}", "open")]
        for i in range(KEYS)
    ]
    assert min(expired) > WINDOW_MS / 1000 + 5, expired
    print(
        f"side by side: window {WINDOW_MS / 1000:.0f} s; longest sequence that must alert "
        f"{max(gaps.values()):.1f} s ({max(gaps, key=lambda k: gaps[k])}); shortest expired one "
        f"{min(expired):.1f} s"
    )
    _settled(old, want_old, "the old cluster")
    old_events = old.dump(EVENTS)
    before = _judge("old cluster", old_events, old.dump(ALERTS), rules)
    old.compose("stop")
    for i in range(KEYS):
        after = f"after-{i}"
        producer.send(after, "open")
        producer.send(after, "close")
        want_new |= {ended(after), producer.hot(after)}
    want_new.add(producer.hot("steady"))
    _settled(new, want_new, "the new cluster")

    new_events = new.dump(EVENTS)
    after_ = _judge("new cluster", new_events, new.dump(ALERTS), rules)
    got_old, got_new = set(before.identities), set(after_.identities)
    assert got_old == want_old, got_old ^ want_old
    assert got_new == want_new, got_new ^ want_new
    # the spanning ones began in the old cluster only
    assert {producer.first(f"spanning-{i}", "open") for i in range(KEYS)} <= _numbers_in(old_events)
    assert not {producer.first(f"spanning-{i}", "open") for i in range(KEYS)} & _numbers_in(
        new_events
    )
    # nothing missing and nothing more: both together give what one cluster would have given
    assert got_old | got_new == producer.one_cluster(rules)
    assert not any(key.startswith("expired-") for _, key, _ in got_old | got_new)
    # repeats: same rule, key and events, other match_ids
    repeated = got_old & got_new
    assert len(repeated) >= 3 * KEYS + 1, repeated
    for meaning in repeated:
        assert set(before.identities[meaning]).isdisjoint(after_.identities[meaning]), meaning
    print(f"side by side: {len(repeated)} alerts came from both clusters, each with two match_ids")

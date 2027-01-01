"""The upgrade from 2.0.0 on the same Kafka cluster, step by step (design 7, docs/high-availability.md).

Skipped unless ``PATTERNSTUDIO_UPGRADE=1``. It needs Docker and git with the tags ``v2.0.0`` and ``v2.1.0``, and no broker::

    PATTERNSTUDIO_UPGRADE=1 python -m pytest -m integration tests/integration/test_upgrade_from_2_0.py -s

The stack of 2.0.0 is its own ``docker-compose.runtime.yml``, taken from the tag, with the images that
``scripts/upgrade_images.sh`` builds from the tags ``v2.0.0`` and ``v2.1.0`` (neither was published to a registry). 2.1.0
is the release that a fleet of 2.0 upgrades to: 3.0 comes after it (``test_upgrade_from_2_1.py``).
Only the ports differ: each one is a free one on 127.0.0.1. Names begin with ``PATTERNSTUDIO_UPGRADE_PREFIX``
(``t38``). The test builds the images and removes them at the end, unless ``PATTERNSTUDIO_UPGRADE_IMAGES=PREFIX``
names images that ``scripts/upgrade_images.sh PREFIX`` built before; those stay.

Through the API of 2.0: 20 rules, some with several versions, three of them switched off, one more deleted, two
streams and a webhook. Then the workers of 2.0 start, and ``scripts/event_generator.py`` writes 20 events a
second to Kafka until the end. After each step of the upgrade the alerts topic is compared with a replay of the
events topic (``scripts/compare_alerts.py --by-event-ids``: before the switch the workers time events by their
own clock, which is in the ``match_id``): nothing missing, nothing false. Events of their own, sent before a step
and after it, show that open sequences, windows and absences go through each step.

- Between steps 2 and 3, workers of 2.0 and 2.1 run together for ``PATTERNSTUDIO_UPGRADE_MIXED_S`` seconds (300; 3600
  in the lab), and give partitions to each other both ways; then everything goes back to 2.0 once, and forward
  again.
- After step 3, a worker of 2.0 in a group of its own takes over the snapshots of a worker of 2.1: it logs that
  the open runs are lost, and it loses them.
- A worker of 2.0, in a group of its own, runs next to the replicated API while its rules change (R9): its alerts
  must be right; the report counts how often it connected again.

``PATTERNSTUDIO_UPGRADE_LOGS=DIRECTORY`` gets the logs of every container and ``upgrade-report.json``.
"""

from __future__ import annotations

import itertools
import json
import os
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from tests.skips import skip_for

pytestmark = pytest.mark.integration

if os.environ.get("PATTERNSTUDIO_UPGRADE") != "1":
    skip_for("docker", "PATTERNSTUDIO_UPGRADE is not 1")
import httpx
from ha import REPO, docker

sys.path.insert(0, str(REPO))
from scripts import compare_alerts as cmp

OLD_TAG = "v2.0.0"
PREFIX = os.environ.get("PATTERNSTUDIO_UPGRADE_PREFIX", "t38")
IMAGES = os.environ.get("PATTERNSTUDIO_UPGRADE_IMAGES", "")
MIXED_S = float(os.environ.get("PATTERNSTUDIO_UPGRADE_MIXED_S", "300"))
LOGS = os.environ.get("PATTERNSTUDIO_UPGRADE_LOGS", "")
TOKEN = "upgrade-test-token"
RATE = 20  # events a second
EVENTS = "patternstudio.events"
ALERTS = "patternstudio.alerts"
GROUP = "patternstudio-worker"
JUDGE_S = 240.0  # how long the alerts of the events up to a check may take
SEQ_MS = 600_000  # far beyond the gaps of the generator's events: no result depends on the clock
LONG_MS = max(1_200_000, int(3 * MIXED_S * 1000))  # beyond any step
ABSENCE_MS = 60_000
LOST_RUNS = re.compile(
    r"for partition .*: restarting from the committed offset, open runs are lost"
)
RECONNECTS = "rule changes are late"
POSITION = "PatternStudio-Config-Position"


# ------------------------------------------------------------------------------------------- rules
def _is(value: str) -> dict[str, Any]:
    return {"kind": "cmp", "field": "type", "op": "==", "value": value}


def _amount(op: str, value: Any) -> dict[str, Any]:
    return {"kind": "cmp", "field": "amount", "op": op, "value": value}


def _rule(rule_id: str, pattern: dict[str, Any], **more: Any) -> dict[str, Any]:
    return {
        "ir_version": 2,
        "id": rule_id,
        "name": rule_id,
        "partition_by": ["user"],
        "pattern": pattern,
        **more,
    }


def _single(rule_id: str, *where: dict[str, Any]) -> dict[str, Any]:
    test = where[0] if len(where) == 1 else {"kind": "and", "items": list(where)}
    return _rule(rule_id, {"kind": "event", "alias": "e", "where": test})


def _sequence(rule_id: str, types: list[str], within_ms: int) -> dict[str, Any]:
    steps = [
        {"event": {"kind": "event", "alias": f"s{i}", "where": _is(t)}} for i, t in enumerate(types)
    ]
    return _rule(rule_id, {"kind": "sequence", "within_ms": within_ms, "steps": steps})


ABSENCE = _rule(
    "pin-absence",
    {
        "kind": "sequence",
        "within_ms": ABSENCE_MS,
        "steps": [
            {"event": {"kind": "event", "alias": "wait", "where": _is("pin-wait")}},
            {"mode": "not", "event": {"kind": "event", "where": _is("pin-done")}},
        ],
    },
)
WINDOW = _rule(
    "pin-window",
    {
        "kind": "window",
        "where": _is("pin-tick"),
        "window": {"type": "sliding", "size_ms": LONG_MS},
        "field": "amount",
        "agg": "count",
        "op": ">=",
        "value": 3,
    },
)
# the final version of each enabled rule; none of them depends on the exact time of an event
ENABLED = [
    _single("big-order", _is("order"), _amount(">", 900)),
    _single("small-pay", _is("pay"), _amount("<", 50)),
    _single("rich-transfer", _is("transfer"), _amount(">", 950)),
    _single("r9-note", _is("logout"), _amount(">", 990)),
    _single("low-login", _is("login"), _amount("<", 20)),
    _single("lucky", _amount("in", [7, 77, 777])),
    _single("huge", _amount(">", 995)),
    _single("tiny", _amount("<", 5)),
    _sequence("login-logout", ["login", "logout"], SEQ_MS),
    _sequence("order-pay", ["order", "pay"], SEQ_MS),
    _sequence("login-order-pay", ["login", "order", "pay"], SEQ_MS),
    _sequence("transfer-twice", ["transfer", "transfer"], SEQ_MS),
    _sequence("pay-logout", ["pay", "logout"], SEQ_MS),
    _sequence("pin-seq", ["pin-open", "pin-close"], LONG_MS),
    _sequence("pin-chain", ["pin-open", "pin-tick", "pin-close"], LONG_MS),
    ABSENCE,
    WINDOW,
]
# each would give many alerts if a worker still ran it
DISABLED = [
    _single("off-login", _is("login")),
    _sequence("off-order-order", ["order", "order"], SEQ_MS),
    _single("off-any", _amount(">", 0)),
]
GONE = _single("gone", _is("logout"))
EARLIER = {  # versions before the final one
    "big-order": [_single("big-order", _is("order"), _amount(">", v)) for v in (500, 800)],
    "login-logout": [_sequence("login-logout", ["login", "logout"], 300_000)],
    "off-login": [_single("off-login", _is("pay"))],
}
STREAMS = {
    "orders": {
        "fields": {"user": "string", "type": "string", "amount": "number"},
        "description": "shop",
    },
    "logins": {"fields": {"user": "string"}, "description": "sessions"},
}


def _changes() -> list[cmp.RuleChange]:
    return cmp.read_rules(json.dumps(ENABLED))


# ------------------------------------------------------------------------------------------- helpers
def _free_port() -> int:
    with socket.create_server(("127.0.0.1", 0)) as free:
        return int(free.getsockname()[1])


def _wait(condition: Callable[[], Any], what: str, limit_s: float = 120) -> Any:
    deadline = time.monotonic() + limit_s
    while True:
        found = condition()
        if found:
            return found
        assert time.monotonic() < deadline, f"timed out: {what}"
        time.sleep(1)


def _id(event_id: str) -> tuple[int, int] | None:
    """``(partition, offset)`` of an event id of the events topic."""
    topic, partition, offset = event_id.rsplit(":", 2)
    return (int(partition), int(offset)) if topic == EVENTS else None


def _bound(alert: dict[str, Any]) -> tuple[str, list[str]] | None:
    """Rule and records of an alert kept by ``by_event_ids``."""
    with suppress(ValueError, TypeError):
        rule_id, ids = json.loads(alert["match_id"])
        return str(rule_id), [str(i) for i in ids]
    return None


@dataclass
class Verdict:
    what: str
    expected: int
    got: int
    report: cmp.Report
    bound: list[tuple[str, list[str]]] = field(default_factory=list)  # of the alerts judged
    took_s: float = 0.0
    twice: list[str] = field(default_factory=list)  # rule and records with two match_ids

    def summary(self) -> dict[str, Any]:
        return {
            "check": self.what,
            "expected": self.expected,
            "alerts": self.got,
            "missing": len(self.report.missing),
            "false": len(self.report.false),
            "repeated": self.report.repeated,
            "written twice": len(self.twice),
            "differ": len(self.report.differs),
            "took_s": round(self.took_s, 1),
        }


# ------------------------------------------------------------------------------------------- Kafka
class Kafka:
    """The broker of the stack, from this computer."""

    def __init__(self, bootstrap: str) -> None:
        from confluent_kafka import Producer
        from confluent_kafka.admin import AdminClient

        self.bootstrap = bootstrap
        self.admin: Any = AdminClient({"bootstrap.servers": bootstrap})
        self.producer: Any = Producer(
            {
                "bootstrap.servers": bootstrap,
                "acks": "all",
                "enable.idempotence": True,
                "partitioner": "consistent",
            }
        )

    def consumer(self, **more: Any) -> Any:
        from confluent_kafka import Consumer

        conf = {
            "bootstrap.servers": self.bootstrap,
            "group.id": f"t38-judge-{uuid.uuid4().hex}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": "read_committed",
            "auto.offset.reset": "error",
            **more,
        }
        return Consumer(conf)

    def ends(self, topic: str = EVENTS) -> dict[int, int]:
        from confluent_kafka import TopicPartition

        consumer = self.consumer()
        try:
            meta = consumer.list_topics(topic, timeout=30).topics[topic]
            return {
                p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=30)[1]
                for p in meta.partitions
            }
        finally:
            consumer.close()

    def dump(self, topic: str) -> list[cmp.DumpRecord]:
        from confluent_kafka import TopicPartition

        consumer = self.consumer()
        try:
            return list(cmp.dump_topic(consumer, topic, tp=TopicPartition))
        finally:
            consumer.close()

    def committed(self, group: str, topic: str = EVENTS) -> dict[int, int]:
        from confluent_kafka import TopicPartition

        consumer = self.consumer(**{"group.id": group})
        try:
            partitions = consumer.list_topics(topic, timeout=30).topics[topic].partitions
            done = consumer.committed([TopicPartition(topic, p) for p in partitions], timeout=30)
            return {tp.partition: tp.offset for tp in done}
        finally:
            consumer.close()

    def owners(self, group: str) -> dict[int, str]:
        """``partition -> host`` of the members of the group."""
        future = self.admin.describe_consumer_groups([group])[group]
        found: dict[int, str] = {}
        for member in future.result(timeout=30).members:
            for tp in member.assignment.topic_partitions:
                if tp.topic == EVENTS:
                    found[tp.partition] = member.host.lstrip("/")
        return found

    def send(self, event: dict[str, Any], stream: str = "default") -> tuple[int, int]:
        """One event as the API writes it; its partition and offset."""
        from patternstudio.api.kafka_backend import event_key

        said: list[Any] = []
        self.producer.produce(
            EVENTS,
            key=event_key(event, ["user"]),
            value=json.dumps(event).encode(),
            headers=[("patternstudio-stream", stream.encode())],
            on_delivery=lambda err, msg: said.append(err or (msg.partition(), msg.offset())),
        )
        self.producer.flush(30)
        [result] = said
        assert isinstance(result, tuple), result
        return result

    def read(self, topic: str) -> list[dict[str, Any]]:
        """The alerts of a topic, as ``by_event_ids`` keeps them."""
        alerts, junk = cmp.read_alert_topic(self.dump(topic), cmp.by_event_ids)
        assert not junk, junk
        return alerts


class Pins:
    """Events of their own, each for a key of its own, sent before a step (``begin``) and after it (``end``):
    each key gives one alert of ``pin-seq``, ``pin-chain``, ``pin-window`` and ``pin-absence``, of which only
    the absence may come before the end."""

    def __init__(self, kafka: Kafka) -> None:
        self.kafka = kafka
        self.number = 10**9  # far from the numbers of the generator
        self.sent: dict[str, dict[str, list[str]]] = {}  # user -> type -> event ids

    def _send(self, user: str, kind: str) -> None:
        self.number += 1
        event = {"run": "pins", "number": self.number, "user": user, "type": kind, "amount": 500}
        partition, offset = self.kafka.send(event)
        self.sent.setdefault(user, {}).setdefault(kind, []).append(f"{EVENTS}:{partition}:{offset}")

    def begin(self, label: str, keys: int = 6) -> list[str]:
        users = [f"pin-{label}-{i}" for i in range(keys)]
        for user in users:
            for kind in ("pin-open", "pin-tick", "pin-tick", "pin-wait"):
                self._send(user, kind)
        return users

    def end(self, users: list[str]) -> None:
        for user in users:
            self._send(user, "pin-close")
            self._send(user, "pin-tick")

    def read_by(self, group: str, users: list[str], what: str) -> None:
        """Wait until the group has committed every event sent so far for these users."""
        need: dict[int, int] = {}
        for user in users:
            for ids in self.sent[user].values():
                for place in filter(None, map(_id, ids)):
                    need[place[0]] = max(need.get(place[0], 0), place[1] + 1)
        _wait(
            lambda: all(self.kafka.committed(group).get(p, 0) >= o for p, o in need.items()),
            f"{group} has read the pins of {what}",
            180,
        )

    def missing(self, users: list[str], bound: list[tuple[str, list[str]]]) -> list[str]:
        """The alerts that the users of one step did not get: open before the step, ended after it."""
        out = []
        for user in users:
            sent = self.sent[user]
            [open_], [close], last = sent["pin-open"], sent["pin-close"], sent["pin-tick"][-1]
            wanted = {"pin-seq": (open_, close), "pin-chain": (open_, close), "pin-window": (last,)}
            for rule_id, ids in wanted.items():
                if not any(r == rule_id and all(i in got for i in ids) for r, got in bound):
                    out.append(f"{rule_id} of {user}")
        return out


class Judge:
    """The alerts of a topic against a replay of the events topic up to its end now (module doc)."""

    def __init__(self, kafka: Kafka) -> None:
        self.kafka = kafka
        self.verdicts: list[Verdict] = []

    def check(self, what: str, alerts: str = ALERTS, limit_s: float = JUDGE_S) -> Verdict:
        began = time.monotonic()
        ends = self.kafka.ends()
        records = [r for r in self.kafka.dump(EVENTS) if r.offset < ends.get(r.partition, 0)]
        while True:
            replay = cmp.Replay(_changes(), keep=cmp.by_event_ids, create_time=True)
            for record in records:
                replay.feed(record)
            # due by now, but no record up to the ends passed it: may have come, need not
            overdue = replay.finish(int(time.time() * 1000))
            judged, bound = [], []
            for alert in self.kafka.read(alerts):
                rule = _bound(alert)
                places = [_id(i) for i in rule[1]] if rule else []
                if any(p is not None and p[1] >= ends.get(p[0], 0) for p in places):
                    continue  # binds an event after the ends: judged at the next check
                judged.append(alert)
                if rule:
                    bound.append(rule)
            report = cmp.compare(replay.expected, judged, 60_000, also_allowed=overdue.keys())
            verdict = Verdict(
                what, len(replay.expected), len(judged), report, bound, time.monotonic() - began
            )
            verdict.twice = _twice(judged)
            done = report.false or report.differs or verdict.twice or not report.missing
            if done or time.monotonic() - began > limit_s:
                break
            time.sleep(5)  # the workers have not got there yet
        print(f"{what}: {verdict.summary()}")
        self.verdicts.append(verdict)
        assert verdict.expected > 0
        assert report.missing == report.false == [], (what, report.missing[:10], report.false[:10])
        # a copy of an alert has its match_id (design 1); a second match_id is a second alert
        assert verdict.twice == [], (what, verdict.twice[:10])
        assert report.differs == [], (what, report.differs[:10])
        return verdict


def _twice(alerts: list[dict[str, Any]]) -> list[str]:
    """Rule and records that came with more than one ``match_id``: written again, not copied."""
    ids: dict[str, set[str]] = {}
    for alert in alerts:
        ids.setdefault(str(alert["match_id"]), set()).add(str(alert.get("raw_match_id")))
    return sorted(key for key, raw in ids.items() if len(raw) > 1)


# ------------------------------------------------------------------------------------------- Docker
OVERRIDE = """\
services:
  kafka:
    ports: !override ["127.0.0.1:{port}:{port}"]
    environment:
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:{port}
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,EXTERNAL://127.0.0.1:{port}
  worker-1:
    image: {runtime}
    ports: !override ["127.0.0.1::9100"]
  worker-2:
    image: {runtime}
    ports: !override ["127.0.0.1::9100"]
  api:
    image: {api}
    ports: !override ["127.0.0.1::8000"]
    environment:
      PATTERNSTUDIO_API_TOKENS: {token}
      PATTERNSTUDIO_API_EVENT_KEY_FIELDS: user
      PATTERNSTUDIO_API_ALLOW_PRIVATE_WEBHOOKS: "1"
"""


class Stack:
    """The Compose stack of 2.0.0 and the containers of 2.1 beside it, in its network."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.name = f"{PREFIX}-{uuid.uuid4().hex[:8]}"
        self.network = f"{self.name}_default"
        self.images = IMAGES or self.name
        self.built = not IMAGES
        self.port = _free_port()
        if LOGS:
            Path(LOGS).mkdir(parents=True, exist_ok=True)
        self.bootstrap = f"127.0.0.1:{self.port}"
        self.containers: list[str] = []  # made with docker run
        self.lives: dict[str, int] = {}
        self.http: dict[str, Any] = {}

    def image(self, kind: str, version: str) -> str:
        """``version``: ``2.0.0``, or ``2.1`` for the images of the tag v2.1.0."""
        return f"{self.images}-{kind}:{'2.1.0' if version == '2.1' else version}"

    # ------------------------------------------------------------ life
    def start(self) -> None:
        if self.built:
            done = subprocess.run(
                [
                    shutil.which("bash") or "bash",
                    "scripts/upgrade_images.sh",
                    self.images,
                    "2.0.0",
                    "2.1.0",
                ],
                cwd=REPO,
                capture_output=True,
                text=True,
                timeout=1800,
                check=False,
            )
            assert done.returncode == 0, done.stdout + done.stderr
        compose = subprocess.run(
            ["git", "show", f"{OLD_TAG}:docker-compose.runtime.yml"],
            cwd=REPO,
            capture_output=True,
            check=True,
        )
        (self.directory / "docker-compose.runtime.yml").write_bytes(compose.stdout)
        override = OVERRIDE.format(
            port=self.port,
            runtime=self.image("runtime", "2.0.0"),
            api=self.image("api", "2.0.0"),
            token=TOKEN,
        )
        (self.directory / "override.yml").write_text(override, encoding="utf-8")
        self.compose("up", "-d", "--no-build", "kafka", "kafka-init", "api")
        self.http["api20"] = self._client(self.compose_port("api", 8000))
        _wait(lambda: self._answers("api20"), "the API of 2.0 answers", 180)

    def close(self) -> None:
        self.keep_logs()
        for container in self.containers:
            docker("rm", "-f", container, check=False)
        self.compose("down", "-v", "-t", "10", check=False)
        for client in self.http.values():
            client.close()
        if self.built:
            for kind in ("runtime", "api"):
                for version in ("2.0.0", "2.1.0"):
                    docker("image", "rm", self.image(kind, version), check=False)

    def keep_logs(self) -> None:
        if not LOGS:
            return
        where = Path(LOGS)
        text = self.compose("logs", "--timestamps", check=False).stdout
        (where / "compose.log").write_text(text, encoding="utf-8")
        for container in self.containers:
            self.keep_log(container)

    def keep_log(self, container: str) -> None:
        """The log of a container of ``run``, in a file of its own for each life."""
        if LOGS:
            self.lives[container] = self.lives.get(container, 0) + 1
            where = Path(LOGS) / f"{container}.{self.lives[container]}.log"
            where.write_text(self.logs(container), encoding="utf-8")

    # ------------------------------------------------------------ Compose of 2.0.0
    def compose(self, *args: str, check: bool = True) -> Any:
        files = (
            "-f",
            str(self.directory / "docker-compose.runtime.yml"),
            "-f",
            str(self.directory / "override.yml"),
        )
        return docker("compose", "-p", self.name, *files, *args, check=check)

    def compose_port(self, service: str, port: int) -> int:
        out = self.compose("port", service, str(port)).stdout.strip().splitlines()[-1]
        return int(out.rpartition(":")[2])

    def kafka_tool(self, tool: str, *args: str) -> str:
        """A tool of Kafka in the broker's container, as the guide runs it."""
        done = self.compose(
            "exec",
            "-T",
            "kafka",
            f"/opt/kafka/bin/{tool}",
            "--bootstrap-server",
            "localhost:9092",
            *args,
        )
        return str(done.stdout)

    # ------------------------------------------------------------ containers of 2.1 (and of 2.0, beside the stack)
    def run(
        self,
        name: str,
        image: str,
        *args: str,
        port: int | None = None,
        volume: str = "",
        memory: str = "512m",
    ) -> str:
        container = f"{self.name}-{name}"
        env = [
            "-e",
            f"PATTERNSTUDIO_API_TOKENS={TOKEN}",
            "-e",
            "PATTERNSTUDIO_API_EVENT_KEY_FIELDS=user",
            "-e",
            "PATTERNSTUDIO_API_ALLOW_PRIVATE_WEBHOOKS=1",
        ]
        published = ["-p", f"127.0.0.1::{port}"] if port else []
        mounted = ["-v", volume] if volume else []
        if container in self.containers:  # replaced: keep the log of the one before
            self.keep_log(container)
        docker("rm", "-f", container, check=False)
        docker(
            "run",
            "-d",
            "--name",
            container,
            "--network",
            self.network,
            # what the Compose file of 2.0.0 gives its containers, as the guide runs them
            "--read-only",
            "--tmpfs",
            "/tmp",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges:true",
            "--memory",
            memory,
            "--log-opt",
            "max-size=10m",
            "--log-opt",
            "max-file=3",
            *env,
            *published,
            *mounted,
            image,
            *args,
        )
        if container not in self.containers:
            self.containers.append(container)
        return container

    def stop(self, container: str) -> None:
        docker("stop", "-t", "40", container)

    def logs(self, container: str) -> str:
        return str(docker("logs", container, check=False).stdout)

    def port_of(self, container: str, port: int) -> int:
        return int(
            docker("port", container, str(port)).stdout.strip().splitlines()[0].rpartition(":")[2]
        )

    def running(self) -> set[str]:
        return set(
            docker("ps", "--format", "{{.Names}}", "--filter", f"name={self.name}").stdout.split()
        )

    def ip(self, container: str) -> str:
        out = docker(
            "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", container
        )
        return str(out.stdout.strip())

    def worker(
        self,
        name: str,
        version: str,
        *more: str,
        group: str = GROUP,
        state: str = "patternstudio.state",
        alerts: str = ALERTS,
        events: str = f"--events={EVENTS}=default",
    ) -> str:
        """A worker with the options of the Compose file of 2.0.0; ``events`` may be ``--shared-events``."""
        return self.run(
            name,
            self.image("runtime", version),
            "worker",
            "--bootstrap=kafka:9092",
            events,
            f"--state-topic={state}",
            f"--group={group}",
            f"--alerts-topic={alerts}",
            "--dead-letter-topic=patternstudio.dead-letter",
            "--state-ttl-ms=86400000",
            "--metrics-port=9100",
            "--metrics-host=0.0.0.0",
            "--consumer-config=session.timeout.ms=10000",
            *more,
            port=9100,
        )

    def api(
        self,
        name: str,
        *more: str,
        events: str = f"--events-topic={EVENTS}=default",
        volume: str = "",
        client: bool = True,
    ) -> str:
        """An API of 2.1 with the config topic, as step 4 of the guide starts it."""
        container = self.run(
            name,
            self.image("api", "2.1"),
            "serve",
            "--host=0.0.0.0",
            "--port=8000",
            "--bootstrap=kafka:9092",
            "--config-topic=patternstudio.config",
            events,
            "--rules-topic=patternstudio.rules",
            f"--alerts-topic={ALERTS}",
            "--webhooks-topic=patternstudio.webhooks",
            *more,
            port=8000,
            volume=volume,
            memory="1g",
        )
        if client:
            new = self._client(self.port_of(container, 8000))
            old, self.http[name] = self.http.get(name), new  # never missing: RuleChanges reads it
            if old is not None:
                old.close()
        return container

    def metric(self, container: str, name: str) -> float:
        """A gauge of a worker; 0 while it does not answer yet."""
        try:
            port = self.port_of(container, 9100)
            text = httpx.get(f"http://127.0.0.1:{port}/metrics", timeout=10).text
        except (httpx.HTTPError, RuntimeError):
            return 0.0
        for line in text.splitlines():
            if line.startswith(f"patternstudio_{name} "):
                return float(line.split()[1])
        return 0.0

    def _client(self, port: int) -> Any:
        return httpx.Client(
            base_url=f"http://127.0.0.1:{port}",
            headers={"Authorization": f"Bearer {TOKEN}"},
            timeout=60,
        )

    def _answers(self, name: str, path: str = "/v2/health") -> bool:
        try:
            return bool(self.http[name].get(path).status_code == 200)
        except httpx.HTTPError:
            return False

    def ready(self, name: str) -> None:
        _wait(lambda: self._answers(name, "/v2/ready"), f"{name} is ready", 180)


# ------------------------------------------------------------------------------------------- traffic
class Generator:
    """``scripts/event_generator.py`` to Kafka, as a producer without the API, for the whole test."""

    def __init__(self, bootstrap: str, directory: Path) -> None:
        self.journal = directory / "journal.jsonl"
        self.out = directory / "generator.log"
        command = [
            sys.executable,
            str(REPO / "scripts" / "event_generator.py"),
            "--target",
            "kafka",
            "--bootstrap",
            bootstrap,
            "--events-topic",
            EVENTS,
            "--rate",
            str(RATE),
            "--seconds",
            "1000000",
            "--journal",
            str(self.journal),
            "--key-field",
            "user",
            "--keys",
            "100",
        ]
        with self.out.open("wb") as out:
            self.process = subprocess.Popen(command, stdout=out, stderr=subprocess.STDOUT, cwd=REPO)

    def stop(self) -> None:
        if self.process.poll() is None:
            self.process.terminate()
        with suppress(subprocess.TimeoutExpired):
            self.process.wait(30)

    def lost(self, records: list[cmp.DumpRecord]) -> list[int]:
        with self.journal.open(encoding="utf-8") as text:
            lines = [json.loads(line) for line in text if line.strip().endswith("}")]
        return cmp.lost_events(lines, records)


class RuleChanges:
    """A change of the description of ``r9-note`` (no alert changes) every second, through any instance."""

    def __init__(self, stack: Stack, names: list[str]) -> None:
        self.stack = stack
        self.names = names
        self.done = 0
        self.refused: list[str] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        body = next(r for r in ENABLED if r["id"] == "r9-note")
        n = 0
        while not self._stop.wait(1.0):
            n += 1
            try:
                client = self.stack.http[self.names[n % len(self.names)]]
                answer = client.put("/v2/rules/r9-note", json=body | {"description": f"change {n}"})
            except Exception as exc:  # noqa: BLE001 - an instance that restarts, or its client replaced
                self.refused.append(repr(exc))
                continue
            if answer.status_code == 200:
                self.done += 1
            else:
                self.refused.append(f"{answer.status_code} {answer.text[:200]}")

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(30)


# ------------------------------------------------------------------------------------------- the test
@pytest.fixture
def stack(tmp_path: Path) -> Iterator[Stack]:
    found = Stack(tmp_path)
    try:
        found.start()
        yield found
    finally:
        found.close()


def _ok(answer: Any, *codes: int) -> Any:
    assert answer.status_code in (codes or (200, 201, 204)), answer.text
    return answer.json() if answer.content else None


def _setup_2_0(api: Any) -> None:
    """Rules, versions, switched off, deleted; streams; a webhook: all through the API of 2.0."""
    for name, body in STREAMS.items():
        _ok(api.put(f"/v2/streams/{name}", json=body), 201)
    for rule in [*ENABLED, *DISABLED, GONE]:
        first = EARLIER.get(rule["id"], [rule])[0]
        _ok(api.post("/v2/rules", json=first), 201)
        for later in [*EARLIER.get(rule["id"], [])[1:], rule] if rule["id"] in EARLIER else []:
            _ok(api.put(f"/v2/rules/{rule['id']}", json=later))
    for rule in DISABLED:
        _ok(api.post(f"/v2/rules/{rule['id']}/disable"))
    _ok(api.delete("/v2/rules/gone"), 204)
    hook = {"url": "http://127.0.0.1:9/hook", "rule_ids": ["off-any"], "description": "of 2.0"}
    _ok(api.post("/v2/webhooks", json=hook), 201)


def _rules_of(api: Any) -> dict[str, tuple[bool, int, str]]:
    """``id -> (enabled, number of versions, description of the newest)``."""
    listed = _ok(api.get("/v2/rules?limit=100"))["rules"]
    out = {}
    for item in listed:
        rule_id = item["rule"]["id"]
        versions = _ok(api.get(f"/v2/rules/{rule_id}/versions?limit=100"))["versions"]
        out[rule_id] = (
            bool(item["rule"]["enabled"]),
            len(versions),
            item["rule"].get("description", ""),
        )
    return out


def _moves(history: list[dict[int, str]]) -> dict[str, int]:
    """How many times a partition went from a worker of one version to one of the other."""
    counts = {"2.0 to 2.1": 0, "2.1 to 2.0": 0}
    for before, after in itertools.pairwise(history):
        for partition, version in after.items():
            was = before.get(partition)
            if was is not None and was != version:
                counts[f"{was} to {version}"] += 1
    return counts


def test_upgrade_from_2_0_0_step_by_step(stack: Stack, tmp_path: Path) -> None:
    report: dict[str, Any] = {"mixed_s": MIXED_S, "images": stack.images, "built": stack.built}
    api20 = stack.http["api20"]
    _setup_2_0(api20)
    before = _rules_of(api20)
    assert len(before) == 20 and before["big-order"][1] == 3 and not before["off-login"][0]

    stack.compose("up", "-d", "--no-build", "--no-deps", "worker-1", "worker-2")
    kafka = Kafka(stack.bootstrap)
    judge, pins = Judge(kafka), Pins(kafka)
    generator = Generator(stack.bootstrap, tmp_path)

    def save_report() -> None:
        """After every step too: a run that CI kills on its time limit leaves what it had."""
        report["checks"] = [v.summary() for v in judge.verdicts]
        if LOGS:
            Path(LOGS).mkdir(parents=True, exist_ok=True)
            (Path(LOGS) / "upgrade-report.json").write_text(
                json.dumps(report, indent=2), encoding="utf-8"
            )

    def step(label: str, work: Callable[[], None]) -> None:
        users = pins.begin(label)
        pins.read_by(GROUP, users, label)  # the runs are open in the workers, not only in the log
        began = time.monotonic()
        work()
        pins.end(users)
        verdict = judge.check(f"after {label}")
        assert pins.missing(users, verdict.bound) == [], label
        report.setdefault("steps", {})[label] = round(time.monotonic() - began, 1)
        save_report()

    changes: RuleChanges | None = None
    try:
        time.sleep(20)
        judge.check("2.0.0 before the upgrade")

        # 1. back up the SQLite file; the plain listener of the Compose file has no permissions to add
        def step1() -> None:
            copy = "import sqlite3; sqlite3.connect('/data/rules.db').backup(sqlite3.connect('/data/rules-2.0.db'))"
            stack.compose("exec", "-T", "api", "python", "-c", copy)
            stack.compose("cp", "api:/data/rules-2.0.db", str(tmp_path / "rules-2.0.db"))
            with sqlite3.connect(tmp_path / "rules-2.0.db") as db:
                assert db.execute("SELECT count(*) FROM rules").fetchone()[0] == 20

        step("step 1", step1)

        # 2. the workers one by one; meanwhile 2.0 and 2.1 run together and exchange partitions
        history: list[dict[int, str]] = []

        def look(only: str = "") -> None:
            """Who owns each partition: ``2.0`` or ``2.1``; with ``only``, wait until that one owns all."""

            def owners() -> dict[int, str] | None:
                versions = {}
                for i in (1, 2):
                    for container, version in (
                        (f"{stack.name}-worker-{i}-1", "2.0"),
                        (f"{stack.name}-worker21-{i}", "2.1"),
                    ):
                        if container in stack.running():
                            versions[stack.ip(container)] = version
                found = {p: versions.get(host, "?") for p, host in kafka.owners(GROUP).items()}
                complete = len(found) == 3 and "?" not in found.values()
                return found if complete and (not only or set(found.values()) == {only}) else None

            found = _wait(owners, f"the partitions are owned ({only or 'any'})", 120)
            if not history or history[-1] != found:
                history.append(found)

        def new_worker(i: int, events: str = f"--events={EVENTS}=default") -> None:
            container = stack.worker(f"worker21-{i}", "2.1", events=events)
            _wait(lambda: stack.ip(container) in kafka.owners(GROUP).values(), "it owns partitions")

        def step2_mixed() -> None:
            look()
            stack.compose("stop", "-t", "40", "worker-1")
            look()
            new_worker(1)
            look()
            end = time.monotonic() + MIXED_S
            turn = 0
            while time.monotonic() < end:
                turn += 1  # by turns, the worker of 2.1 and the one of 2.0 leave and come back
                if turn % 2:
                    stack.stop(f"{stack.name}-worker21-1")
                    look()
                    new_worker(1)
                else:
                    stack.compose("stop", "-t", "40", "worker-2")
                    look()
                    stack.compose("start", "worker-2")
                    time.sleep(15)
                look()
                time.sleep(max(0.0, min(30.0, end - time.monotonic())))

        step("step 2, mixed", step2_mixed)

        def step2_back() -> None:  # everything to 2.0 once
            stack.stop(f"{stack.name}-worker21-1")
            stack.compose("start", "worker-1")
            look(only="2.0")

        step("step 2, back to 2.0", step2_back)

        def step2_forward() -> None:
            stack.compose("stop", "-t", "40", "worker-1")
            new_worker(1)
            look()
            stack.compose("stop", "-t", "40", "worker-2")
            new_worker(2)
            look(only="2.1")

        step("step 2, forward again", step2_forward)
        report["partition moves"] = _moves(history)
        assert all(report["partition moves"].values()), report["partition moves"]

        # 3. all workers are 2.1, running and caught up: the events topic switches to broker time
        workers = [f"{stack.name}-worker21-{i}" for i in (1, 2)]

        def step3() -> None:
            ends, done = kafka.ends(), kafka.committed(GROUP)
            lag = sum(ends[p] - done.get(p, 0) for p in ends)
            assert lag < RATE * 30, f"the workers lag by {lag} events"
            stack.kafka_tool(
                "kafka-configs.sh",
                "--alter",
                "--entity-type",
                "topics",
                "--entity-name",
                EVENTS,
                "--add-config",
                "message.timestamp.type=LogAppendTime",
            )
            _wait(
                lambda: sum(stack.metric(w, "partitions_broker_time") for w in workers) == 3,
                "broker time",
                120,
            )

        step("step 3", step3)
        report["2.0 after the switch"] = _a_2_0_worker_loses_its_open_runs(stack, kafka, pins)

        # 4. config and webhooks topics; the API of 2.0 stops; one of 2.1 imports its file
        _topics(stack, "patternstudio.state-r9", f"{ALERTS}-r9")
        r9 = stack.worker(
            "worker20-r9",
            "2.0.0",
            group=f"{GROUP}-r9",
            state="patternstudio.state-r9",
            alerts=f"{ALERTS}-r9",
        )

        def step4() -> None:
            stack.kafka_tool(
                "kafka-topics.sh",
                "--create",
                "--topic",
                "patternstudio.config",
                "--partitions",
                "1",
                "--replication-factor",
                "1",
                "--config",
                "cleanup.policy=compact",
            )
            stack.kafka_tool(
                "kafka-topics.sh",
                "--create",
                "--topic",
                "patternstudio.webhooks",
                "--partitions",
                "12",
                "--replication-factor",
                "1",
                "--config",
                "cleanup.policy=compact",
            )
            stack.compose("stop", "-t", "60", "api")
            stopped = time.monotonic()
            first = stack.api(
                "api21-1",
                "--import-db=/import/rules.db",
                volume=f"{stack.name}_api-data:/import:ro",
            )
            stack.ready("api21-1")
            report["API down at step 4 (s)"] = round(time.monotonic() - stopped, 1)
            assert re.search(
                r"rules\.db was imported into config topic 'patternstudio.config'",
                stack.logs(first),
            )
            api = stack.http["api21-1"]
            after = _rules_of(api)
            assert after == before, (before, after)
            assert _ok(api.get("/v2/rules/gone"), 404) is not None
            assert {s["name"] for s in _ok(api.get("/v2/streams"))["streams"]} == set(STREAMS)
            assert _ok(api.get("/v2/webhooks"))["webhooks"] == []  # in the memory of 2.0 only
            hook = {
                "url": "http://127.0.0.1:9/hook",
                "rule_ids": ["off-any"],
                "description": "again",
            }
            _ok(api.post("/v2/webhooks", json=hook), 201)

        step("step 4", step4)

        # 5. the other instances; the rules change all the time from here (R9)
        def step5() -> None:
            nonlocal changes
            for i in (2, 3):
                stack.api(f"api21-{i}")
            for i in (2, 3):
                stack.ready(f"api21-{i}")
            apis = [stack.http[f"api21-{i}"] for i in (1, 2, 3)]
            for api in apis:
                assert [w["description"] for w in _ok(api.get("/v2/webhooks"))["webhooks"]] == [
                    "again"
                ]
            changes = RuleChanges(stack, [f"api21-{i}" for i in (1, 2, 3)])
            time.sleep(30)

        step("step 5", step5)
        assert changes is not None
        r9_verdict = judge.check("worker of 2.0 next to the replicated API", alerts=f"{ALERTS}-r9")
        report["R9"] = {
            "reconnects": stack.logs(r9).count(RECONNECTS),
            "time markers taken for bad events (logged once a partition)": stack.logs(r9).count(
                "value is not JSON"
            ),
            "rule changes": changes.done,
            "alerts": r9_verdict.got,
        }
        stack.stop(r9)

        # 6. the shared topic: the workers one by one, then the APIs one by one
        def step6() -> None:
            shared = f"--shared-events={EVENTS}=default"
            for i in (1, 2):
                stack.stop(f"{stack.name}-worker21-{i}")
                new_worker(i, events=shared)
            for i in (1, 2, 3):
                stack.stop(f"{stack.name}-api21-{i}")
                stack.api(f"api21-{i}", events=f"--shared-events-topic={EVENTS}=default")
                stack.ready(f"api21-{i}")
            assert "is now a shared one" in stack.logs(f"{stack.name}-api21-1")
            refused = stack.api("api21-without", client=False)  # with --events-topic
            _wait(
                lambda: "belongs to instances with other settings" in stack.logs(refused),
                "the refusal",
                120,
            )
            stack.stop(refused)

        step("step 6", step6)
        changes.stop()
        report["rule changes"] = {"done": changes.done, "refused": changes.refused[:5]}
        # no event after the ends of this check: every alert is judged, also those of the last events
        generator.stop()
        judge.check("after the traffic stopped")
    finally:
        generator.stop()
        if changes is not None:
            changes.stop()
        save_report()
        print(json.dumps(report, indent=2))
    lost = generator.lost(kafka.dump(EVENTS))
    assert lost == [], f"{len(lost)} confirmed events are not in the topic"


def _topics(stack: Stack, state: str, alerts: str) -> None:
    """A state topic and an alerts topic for a group of its own, as kafka-init makes them."""
    stack.kafka_tool(
        "kafka-topics.sh",
        "--create",
        "--topic",
        state,
        "--partitions",
        "6",
        "--replication-factor",
        "1",
        "--config",
        "cleanup.policy=compact",
    )
    stack.kafka_tool(
        "kafka-topics.sh",
        "--create",
        "--topic",
        alerts,
        "--partitions",
        "3",
        "--replication-factor",
        "1",
    )


def _a_2_0_worker_loses_its_open_runs(stack: Stack, kafka: Kafka, pins: Pins) -> dict[str, Any]:
    """In a group of its own, a worker of 2.1 reads the whole topic and saves its partitions in broker time
    with open runs; then a worker of 2.0 takes them over (docs/runtime.md, "The time setting of the events
    topic": "no way back to 2.0 after that without losing the open sequences and windows")."""
    group, state, alerts = f"{GROUP}-side", "patternstudio.state-side", f"{ALERTS}-side"
    _topics(stack, state, alerts)
    new = stack.worker("side21", "2.1", group=group, state=state, alerts=alerts)
    _wait(
        lambda: stack.metric(new, "partitions_broker_time") == 3,
        "the side worker is in broker time",
        300,
    )
    users = pins.begin("side")
    ends = kafka.ends()
    _wait(
        lambda: all(kafka.committed(group).get(p, 0) >= ends[p] for p in ends),
        "the side worker caught up",
        300,
    )
    time.sleep(10)  # a snapshot with the open runs
    stack.stop(new)
    old = stack.worker("side20", "2.0.0", group=group, state=state, alerts=alerts)
    said = _wait(
        lambda: LOST_RUNS.findall(stack.logs(old)),
        "the worker of 2.0 says that open runs are lost",
        180,
    )
    pins.end(users)
    pins.read_by(
        group, users, "the side worker of 2.0"
    )  # past the closing events: no alert to come
    lost = pins.missing(users, [b for b in map(_bound, kafka.read(alerts)) if b])
    stack.stop(old)
    # every one of its sequences and windows was open when the worker of 2.0 took over, and is lost
    rules = ("pin-seq", "pin-chain", "pin-window")
    assert sorted(lost) == sorted(f"{r} of {u}" for u in users for r in rules), lost
    return {"log lines": len(said), "example": said[0], "lost alerts": len(lost)}

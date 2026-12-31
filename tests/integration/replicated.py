"""Three processes of the API that keep their state in one config topic, for the integration tests.

The fixture ``three_apis`` (``conftest.py``) gives a :class:`ThreeApis` with fresh topics. With
``PATTERNSTUDIO_CLUSTER=1`` the broker must be one of three, and the topics get three replicas, two
of them in sync.
"""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
from cluster import CLUSTER, REPLICAS, make_topics

BOOTSTRAP = os.environ.get("PATTERNSTUDIO_KAFKA", "")
REPO = Path(__file__).resolve().parents[2]
TOKEN = "integration-token-of-three-apis"
SECRET_KEY = bytes(
    range(32)
)  # a dummy key; PATTERNSTUDIO_API_SECRET_KEY_FILE of an Api can name another
DEADLINE_S = 90.0
STOP: int = getattr(signal, "CTRL_BREAK_EVENT", signal.SIGTERM)
NEW_GROUP: int = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)


PORT_FROM = int(os.environ.get("PATTERNSTUDIO_TEST_PORT_FROM", "0"))
"""Ports of the instances: free ones from here on; 0, the default, lets the system choose."""
_given: set[int] = set()


def free_port() -> int:
    """A port of 127.0.0.1 that is free now, never the same twice in one run."""
    for port in range(PORT_FROM, PORT_FROM + 1000) if PORT_FROM else [0] * 100:
        if port in _given:
            continue
        try:
            with socket.create_server(("127.0.0.1", port)) as free:
                found = int(free.getsockname()[1])
        except OSError:
            continue
        if found not in _given:
            _given.add(found)
            return found
    raise AssertionError(f"no free port from {PORT_FROM}")


def wait(condition: Callable[[], Any], what: str, limit_s: float = DEADLINE_S) -> None:
    deadline = time.monotonic() + limit_s
    while not condition():
        assert time.monotonic() < deadline, f"timed out: {what}"
        time.sleep(0.1)


def rule(rule_id: str, t: str, **extra: Any) -> dict[str, Any]:
    """An alert for each event with this ``t``; the events have the key field ``k``."""
    return {
        "ir_version": 3,
        "id": rule_id,
        "name": rule_id,
        "partition_by": ["k"],
        "pattern": {
            "kind": "event",
            "where": {"kind": "cmp", "field": "t", "op": "==", "value": t},
        },
        **extra,
    }


class Topics:
    """``config``, ``rules``, ``events``, ``alerts`` and ``webhooks``, and a group for workers.
    ``rules2`` is another rules topic, which is not there before :meth:`create`."""

    def __init__(self, prefix: str = "ps-ra") -> None:
        from confluent_kafka.admin import AdminClient

        run = uuid.uuid4().hex[:8]
        names = ("config", "rules", "events", "alerts", "webhooks", "group", "rules2")
        self.names = {name: f"{prefix}-{name}-{run}" for name in names}
        self.admin: Any = AdminClient({"bootstrap.servers": BOOTSTRAP})
        self.create("config", "rules", "events", "alerts", "webhooks")

    def __getitem__(self, name: str) -> str:
        return self.names[name]

    def create(self, *names: str) -> None:
        from confluent_kafka.admin import NewTopic

        new = []
        for name in names:
            compacted = name in ("config", "rules", "rules2", "webhooks")
            partitions = {"webhooks": 12}.get(name, 1 if compacted else 3)
            settings = {"cleanup.policy": "compact"} if compacted else {}
            if CLUSTER:
                settings["min.insync.replicas"] = "2"
            new.append(NewTopic(self[name], partitions, REPLICAS, config=settings))
        make_topics(self.admin, new)

    def exists(self, name: str) -> bool:
        """Asked without the name, which never creates it."""
        return self[name] in self.admin.list_topics(timeout=30).topics

    def delete(self, *names: str) -> None:
        there = [self[name] for name in names if self.exists(name)]
        if there:
            for future in self.admin.delete_topics(there).values():
                future.result(timeout=30)
            wait(lambda: not any(self.exists(name) for name in names), "the topics are deleted")

    def write(self, name: str, key: str, value: bytes | None) -> None:
        """A record without a transaction, as another program writes it."""
        from confluent_kafka import Producer

        producer: Any = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all"})
        producer.produce(self[name], key=key.encode(), value=value)
        assert producer.flush(30) == 0


class Api:
    """One process. ``start`` does not wait for it, ``wait_started`` does."""

    def __init__(
        self, name: str, topics: Topics, logs: Path, *, rules: str = "rules", **env: str
    ) -> None:
        """``rules``: which of the topics is the rules topic."""
        self.name = name
        self.rules = rules
        self.events_option = "--events-topic"
        self.extra: list[str] = []
        """More arguments of ``serve``."""
        self.program = ["-m", "patternstudio.api"]
        """What ``python`` runs: the API, or a wrapper of it (``stopping_api.py``)."""
        self.bootstrap = BOOTSTRAP
        self.topics = topics
        self.env = env
        self.log = logs / f"{name}.log"
        self.port = free_port()
        self.http = httpx.Client(
            base_url=f"http://127.0.0.1:{self.port}",
            headers={"Authorization": f"Bearer {TOKEN}"},
            timeout=30,
        )
        self.process: subprocess.Popen[bytes] | None = None

    def start(self) -> None:
        key = self.log.parent / "secret.key"  # one for every instance of the test
        if not key.exists():
            key.write_bytes(SECRET_KEY)
        command = [
            sys.executable, *self.program, "serve", "--port", str(self.port),
            "--bootstrap", self.bootstrap, "--config-topic", self.topics["config"],
            "--rules-topic", self.topics[self.rules], self.events_option, self.topics["events"],
            "--alerts-topic", self.topics["alerts"], "--webhooks-topic", self.topics["webhooks"],
            *self.extra,
        ]  # fmt: skip
        own = {
            "PYTHONPATH": str(REPO),
            "PATTERNSTUDIO_API_TOKENS": TOKEN,
            "PATTERNSTUDIO_API_EVENT_KEY_FIELDS": "k",
            "PATTERNSTUDIO_API_ALLOW_PRIVATE_WEBHOOKS": "1",
            "PATTERNSTUDIO_API_SECRET_KEY_FILE": str(key),
        }
        with self.log.open("ab") as out:
            self.process = subprocess.Popen(
                command,
                stdout=out,
                stderr=subprocess.STDOUT,
                env={**os.environ, **own, **self.env},
                creationflags=NEW_GROUP,
            )

    def _answers(self) -> bool:
        assert self.process is not None and self.process.poll() is None, self.logged()
        try:
            return self.http.get("/v2/health").status_code == 200
        except httpx.HTTPError:
            return False

    def wait_started(self) -> None:
        wait(self._answers, f"{self.name} answers\n{self.logged()}")

    def logged(self) -> str:
        return self.log.read_text(encoding="utf-8", errors="replace")

    def stop(self) -> int:
        """A clean stop; the exit code."""
        assert self.process is not None
        if self.process.poll() is None:
            self.process.send_signal(STOP)
        return self.process.wait(60)

    def kill(self) -> None:
        if self.process is not None and self.process.poll() is None:
            self.process.kill()
            self.process.wait(30)

    def metric(self, name: str) -> int:
        for line in self.http.get("/v2/metrics").text.splitlines():
            if line.startswith(f"patternstudio_{name} "):
                return int(line.split()[1])
        raise AssertionError(f"no metric {name}")


class ThreeApis(list[Api]):
    """The instances ``[0]`` to ``[2]``, running."""

    def __init__(self, topics: Topics, logs: Path) -> None:
        super().__init__(Api(f"api{i}", topics, logs) for i in range(3))
        self.topics = topics
        self.start()

    def start(self) -> None:
        """All at the same time."""
        for api in self:
            api.start()
        for api in self:
            api.wait_started()

    def stop(self) -> None:
        assert [api.stop() for api in self] == [0, 0, 0], self[0].logged()

    def close(self) -> None:
        for api in self:
            api.kill()
            api.http.close()


def documents(answer: httpx.Response) -> Any:
    assert answer.status_code == 200, answer.text
    return json.loads(answer.text)

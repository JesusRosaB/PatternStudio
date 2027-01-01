"""End-to-end: two worker processes over a real Kafka broker, one killed mid-stream.

Skipped unless ``PATTERNSTUDIO_KAFKA`` names a bootstrap server and ``confluent_kafka`` is
installed (``pip install patternstudio[kafka]``). With the brokers of the tests, which have no passwords::

    docker compose -f tests/integration/docker-compose.three.yml up -d
    PATTERNSTUDIO_KAFKA=127.0.0.1:27092,127.0.0.1:27093,127.0.0.1:27094 python -m pytest -m integration tests/integration

Scenario (fresh, uniquely named topics per run): a 3-partition events topic, a compacted
1-partition rules topic and an alerts topic; two ``python -m patternstudio.runtime worker``
processes in one group sharing a state directory. Rule ``a`` (``t == "A"``) is published
first; phase 1 events (``t = "A"``, keyed by ``k``) are produced; once alerts flow, rule
``b`` (``t == "B"``) is published mid-stream and, after a settle delay, phase 2 events
(``A`` and ``B``) follow; one worker is killed (SIGKILL on POSIX, TerminateProcess on
Windows) during phase 2. The union of the alerts, deduplicated by ``match_id``, must equal
the expected set exactly: one alert per ``A`` event for rule ``a`` and one per phase 2
``B`` event for rule ``b`` (ids recomputed from the produced offsets).
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
import urllib.request
import uuid
from pathlib import Path
from typing import Any

import pytest

from patternstudio.engine.match import make_match_id

pytestmark = pytest.mark.integration

BOOTSTRAP = os.environ.get("PATTERNSTUDIO_KAFKA", "")
if not BOOTSTRAP:
    pytest.skip("PATTERNSTUDIO_KAFKA is not set", allow_module_level=True)
ck: Any = pytest.importorskip("confluent_kafka")
admin_mod: Any = pytest.importorskip("confluent_kafka.admin")

from cluster import REPLICAS, make_topics

REPO = Path(__file__).resolve().parents[2]
KEYS = [f"k{i}" for i in range(12)]
DEADLINE_S = 180.0
STATE_TOPIC = {
    "cleanup.policy": "compact",
    "segment.ms": "600000",
    "segment.bytes": "67108864",
    "min.cleanable.dirty.ratio": "0.1",
}
"""The settings of the state topic in ``deploy/ha/init.sh``, for both compose files."""


def _rule(rule_id: str, t: str) -> bytes:
    return json.dumps(
        {
            "ir_version": 3,
            "id": rule_id,
            "name": rule_id,
            "pattern": {
                "kind": "event",
                "where": {"kind": "cmp", "field": "t", "op": "==", "value": t},
            },
            "partition_by": ["k"],
        }
    ).encode()


def _create_topics(names: dict[str, tuple[int, dict[str, str]]]) -> None:
    admin = admin_mod.AdminClient({"bootstrap.servers": BOOTSTRAP})
    make_topics(
        admin,
        [admin_mod.NewTopic(n, num_partitions=p, replication_factor=REPLICAS, config=c)
         for n, (p, c) in names.items()],
    )  # fmt: skip


def _delete_topics(names: list[str]) -> None:
    if not names:
        return
    admin = admin_mod.AdminClient({"bootstrap.servers": BOOTSTRAP})
    for future in admin.delete_topics(names).values():
        try:
            future.result(timeout=30)
        except Exception as exc:  # noqa: BLE001  (best-effort cleanup)
            print(f"topic cleanup failed: {exc}")


class _Producer:
    def __init__(self) -> None:
        self.p = ck.Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all"})
        self.delivered: list[tuple[str, int, int, bytes | None, bytes | None]] = []

    def send(self, topic: str, key: bytes, value: bytes | None) -> None:
        def _cb(err: Any, msg: Any) -> None:
            assert err is None, err
            self.delivered.append((msg.topic(), msg.partition(), msg.offset(), key, value))

        self.p.produce(topic, key=key, value=value, on_delivery=_cb)
        self.p.poll(0)

    def flush(self) -> None:
        assert self.p.flush(30) == 0


class _Alerts:
    """Reads the alerts topic from the beginning; collects match ids."""

    def __init__(self, topic: str) -> None:
        self.c = ck.Consumer(
            {
                "bootstrap.servers": BOOTSTRAP,
                "group.id": f"it-alerts-{uuid.uuid4().hex}",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        self.c.subscribe([topic])
        self.ids: set[str] = set()
        self.messages = 0

    def drain(self, seconds: float) -> None:
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            msg = self.c.poll(0.2)
            if msg is None or msg.error():
                continue
            self.messages += 1
            doc = json.loads(msg.value())
            assert msg.key().decode() == doc["match_id"]
            self.ids.add(doc["match_id"])

    def wait_for(self, expected: set[str], timeout: float) -> None:
        end = time.monotonic() + timeout
        while time.monotonic() < end and not expected <= self.ids:
            self.drain(1.0)


def _worker(
    name: str, topics: dict[str, str], state: Path | str, logs: Path, *extra: str
) -> subprocess.Popen[bytes]:
    """Starts a worker process that keeps its state in a directory (``Path``) or a topic (``str``);
    ``extra`` arguments come last, so they win."""
    cmd = [
        sys.executable, "-m", "patternstudio.runtime", "worker",
        "--bootstrap", BOOTSTRAP,
        topics.get("events_option", "--events"), f"{topics['events']}=default",
        "--rules-topic", topics["rules"],
        "--alerts-topic", topics["alerts"],
        "--group", topics["group"],
        "--state-dir" if isinstance(state, Path) else "--state-topic", str(state),
        "--snapshot-every-events", "5",
        "--snapshot-every-ms", "500",
        "--consumer-config", "session.timeout.ms=6000",
        "--consumer-config", "heartbeat.interval.ms=1000",
        "--log-level", "INFO",
        *extra,
    ]  # fmt: skip
    path = [str(REPO), *filter(None, [os.environ.get("PYTHONPATH")])]
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(path)}
    # on Windows a clean stop is Ctrl+Break, which goes to a process group
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
    with (logs / f"{name}.log").open("wb") as out:
        return subprocess.Popen(
            cmd, stdout=out, stderr=subprocess.STDOUT, env=env, cwd=REPO, creationflags=flags
        )


def _expected(delivered: list[tuple[str, int, int, bytes | None, bytes | None]], events: str,
              rules_from_b: int) -> set[str]:  # fmt: skip
    """Match ids the run must produce: rule a for every A event, rule b for every B event."""
    out: set[str] = set()
    for topic, partition, offset, key, value in delivered:
        if topic != events or value is None:
            continue
        event = json.loads(value)
        assert key is not None
        rule_id = {"A": "a", "B": "b"}[event["t"]]
        if rule_id == "b" and event["phase"] < rules_from_b:
            continue
        event_id = f"{topic}:{partition}:{offset}"
        out.add(make_match_id(rule_id, (key.decode(),), {}, (event_id,)))
    return out


def test_two_workers_one_killed_alerts_union_is_exact(tmp_path: Path) -> None:
    run = uuid.uuid4().hex[:8]
    topics = {
        "events": f"ps-it-events-{run}",
        "rules": f"ps-it-rules-{run}",
        "alerts": f"ps-it-alerts-{run}",
        "group": f"ps-it-group-{run}",
    }
    _create_topics(
        {
            topics["events"]: (3, {}),
            topics["rules"]: (1, {"cleanup.policy": "compact"}),
            topics["alerts"]: (1, {}),
        }
    )
    state = tmp_path / "state"  # shared by both workers
    procs: list[subprocess.Popen[bytes]] = []
    producer = _Producer()
    try:
        producer.send(topics["rules"], b"a", _rule("a", "A"))
        producer.flush()
        procs = [_worker(f"w{i}", topics, state, tmp_path) for i in (1, 2)]
        alerts = _Alerts(topics["alerts"])
        # phase 1: A events only
        for i in range(60):
            k = KEYS[i % len(KEYS)].encode()
            producer.send(topics["events"], k, json.dumps({"t": "A", "k": k.decode(), "phase": 1, "n": i}).encode())  # fmt: skip
        producer.flush()
        alerts.wait_for(_expected(producer.delivered, topics["events"], 2), DEADLINE_S)
        # rule b mid-stream; let both workers apply it before B events are produced
        producer.send(topics["rules"], b"b", _rule("b", "B"))
        producer.flush()
        time.sleep(5)
        # phase 2: A and B events; one worker is killed halfway
        for i in range(120):
            k = KEYS[i % len(KEYS)].encode()
            t = "B" if i % 3 == 0 else "A"
            producer.send(topics["events"], k, json.dumps({"t": t, "k": k.decode(), "phase": 2, "n": i}).encode())  # fmt: skip
            if i == 40:
                producer.flush()
                alerts.drain(2.0)
                procs[0].kill()  # SIGKILL: no checkpoint, no revoke
                procs[0].wait(timeout=30)
        producer.flush()
        expected = _expected(producer.delivered, topics["events"], 2)
        alerts.wait_for(expected, DEADLINE_S)
        alerts.drain(3.0)  # nothing unexpected arrives late
        assert alerts.ids == expected, (
            f"missing {len(expected - alerts.ids)}, unexpected {len(alerts.ids - expected)}"
        )
        assert alerts.messages >= len(expected)  # duplicates allowed (at-least-once)
        assert procs[1].poll() is None, "surviving worker died"
    finally:
        for proc in procs:
            if proc.poll() is None:
                proc.terminate()  # SIGTERM: clean stop (checkpoint) on POSIX
                try:
                    proc.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    proc.kill()
        _delete_topics([topics["events"], topics["rules"], topics["alerts"]])
    if sys.platform != "win32":
        assert procs[1].returncode == 0, (tmp_path / "w2.log").read_text(errors="replace")


def _metrics_text(port: int) -> str:
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5) as r:
            return str(r.read().decode())
    except OSError:
        return ""


def _step(t: str, **quantifier: Any) -> dict[str, Any]:
    where = {"kind": "cmp", "field": "t", "op": "==", "value": t}
    step: dict[str, Any] = {"event": {"kind": "event", "alias": t.lower(), "where": where}}
    if quantifier:
        step["quantifier"] = {"min": 1, "max": None, **quantifier}
    return step


def test_a_run_over_its_bound_is_an_overflow_in_the_dead_letter_topic(tmp_path: Path) -> None:
    """R26: a run of 1 001 events overflows a bound of 1 000; the dead-letter topic, the metric of
    the worker and ``GET /v2/rules/{id}`` of an API with ``--dead-letter-topic`` all show it."""
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from patternstudio.api.app import create_app
    from patternstudio.api.incidents import IncidentReader
    from patternstudio.api.kafka_backend import KafkaBackend
    from patternstudio.api.settings import Settings
    from patternstudio.runtime.deadletter import INCIDENT_HEADER

    run = uuid.uuid4().hex[:8]
    topics = {
        "events": f"ps-it-events-{run}",
        "rules": f"ps-it-rules-{run}",
        "alerts": f"ps-it-alerts-{run}",
        "dead": f"ps-it-dead-{run}",
        "group": f"ps-it-group-{run}",
    }
    _create_topics(
        {
            topics["events"]: (1, {}),
            topics["rules"]: (1, {"cleanup.policy": "compact"}),
            topics["alerts"]: (1, {}),
            topics["dead"]: (1, {}),
        }
    )
    rule = {
        "ir_version": 3,
        "id": "ov",
        "name": "ov",
        "partition_by": ["k"],
        "pattern": {
            "kind": "sequence",
            "steps": [_step("S"), _step("R", max_run_events=1000), _step("E")],
        },
    }
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    backend = KafkaBackend(
        BOOTSTRAP,
        events_topic=topics["events"],
        rules_topic=topics["rules"],
        alerts_topic=topics["alerts"],
        event_key_fields=("k",),
    )
    reader = IncidentReader(BOOTSTRAP, topics["dead"], poll_s=0.2, retry_s=1.0, refresh_s=2.0)
    token = "integration-token"
    app = create_app(
        Settings(tokens=(token,), db_path=str(tmp_path / "api.db")),
        backend=backend,
        incidents=reader,
    )
    procs: list[subprocess.Popen[bytes]] = []
    producer = _Producer()
    try:
        with TestClient(app, headers={"Authorization": f"Bearer {token}"}) as api:
            assert api.post("/v2/rules", json=rule).status_code == 201
            procs.append(
                _worker(
                    "w1", topics, tmp_path / "state", tmp_path,
                    "--dead-letter-topic", topics["dead"],
                    "--metrics-host", "127.0.0.1", "--metrics-port", str(port),
                    "--metrics-interval-ms", "200",
                )
            )  # fmt: skip
            events = [("S", 0), *(("R", i) for i in range(1, 1002))]
            for t, n in events:
                producer.send(topics["events"], b"k1", json.dumps({"t": t, "k": "k1", "n": n}).encode())  # fmt: skip
            producer.flush()
            line = 'patternstudio_run_overflow_total{rule="ov"} 1'
            end = time.monotonic() + DEADLINE_S
            while time.monotonic() < end and line not in _metrics_text(port):
                assert procs[0].poll() is None, "the worker died"
                time.sleep(0.5)
            assert line in _metrics_text(port)
            # the record in the dead-letter topic
            c = ck.Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"it-dead-{run}",
                             "auto.offset.reset": "earliest", "enable.auto.commit": False})  # fmt: skip
            c.subscribe([topics["dead"]])
            found: list[dict[str, Any]] = []
            end = time.monotonic() + DEADLINE_S
            try:
                while time.monotonic() < end and not found:
                    msg = c.poll(0.5)
                    if msg is None or msg.error():
                        continue
                    headers = dict(msg.headers() or [])
                    assert headers.get(INCIDENT_HEADER) == b"overflow"
                    assert msg.key() == b"ov"
                    found.append(json.loads(msg.value()))
            finally:
                c.close()
            assert [(r["kind"], r["rule_id"], r["key"]) for r in found] == [
                ("overflow", "ov", "k1")
            ]
            # the field of the rule
            end = time.monotonic() + DEADLINE_S
            body: dict[str, Any] = {}
            while time.monotonic() < end:
                body = api.get("/v2/rules/ov").json()
                if body["overflow"]["count"]:
                    break
                time.sleep(0.5)
            assert body["overflow"] == {"count": 1, "last_ms": found[0]["ts_ms"]}
            assert reader.unreadable == 0
    finally:
        for proc in procs:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    proc.kill()
        _delete_topics([topics["events"], topics["rules"], topics["alerts"], topics["dead"]])

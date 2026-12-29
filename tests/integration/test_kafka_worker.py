"""End-to-end: two worker processes over a real Kafka broker, one killed mid-stream.

Skipped unless ``PATTERNSTUDIO_KAFKA`` names a bootstrap server and ``confluent_kafka`` is
installed (``pip install patternstudio[kafka]``). With the compose stack::

    docker compose -f docker-compose.runtime.yml up -d kafka kafka-init
    PATTERNSTUDIO_KAFKA=127.0.0.1:29092 python -m pytest -m integration tests/integration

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
import subprocess
import sys
import time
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

from cluster import REPLICAS, wait_known

REPO = Path(__file__).resolve().parents[2]
KEYS = [f"k{i}" for i in range(12)]
DEADLINE_S = 180.0
STATE_TOPIC = {
    "cleanup.policy": "compact",
    "segment.ms": "600000",
    "segment.bytes": "67108864",
    "min.cleanable.dirty.ratio": "0.1",
}
"""The settings of the state topic in ``docker-compose.runtime.yml``."""


def _rule(rule_id: str, t: str) -> bytes:
    return json.dumps(
        {
            "ir_version": 2,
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
    futures = admin.create_topics(
        [admin_mod.NewTopic(n, num_partitions=p, replication_factor=REPLICAS, config=c)
         for n, (p, c) in names.items()]
    )  # fmt: skip
    for future in futures.values():
        future.result(timeout=30)
    wait_known({name: count for name, (count, _) in names.items()})


def _delete_topics(names: list[str]) -> None:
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
    state = tmp_path / "state"  # shared by both workers (see docker-compose.runtime.yml)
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

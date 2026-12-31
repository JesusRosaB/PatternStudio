"""End-to-end: the API with ``KafkaBackend`` and two worker processes over a real broker.

Skipped unless ``PATTERNSTUDIO_KAFKA`` names a bootstrap server and ``confluent_kafka`` is
installed, like ``test_kafka_worker.py``::

    docker compose -f tests/integration/docker-compose.three.yml up -d
    PATTERNSTUDIO_KAFKA=127.0.0.1:27092,127.0.0.1:27093,127.0.0.1:27094 python -m pytest -m integration tests/integration

Scenario (fresh topics per run; the API runs in this process): two rules are created through the
API; 60 events give 60 distinct alerts; one rule is disabled and its events give none; the API is
closed and a new one on the same SQLite file publishes the enabled rule again, and only that one,
and still gets its alerts.
"""

from __future__ import annotations

import os
import subprocess
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

pytestmark = pytest.mark.integration

BOOTSTRAP = os.environ.get("PATTERNSTUDIO_KAFKA", "")
if not BOOTSTRAP:
    pytest.skip("PATTERNSTUDIO_KAFKA is not set", allow_module_level=True)
ck: Any = pytest.importorskip("confluent_kafka")
pytest.importorskip("fastapi")

from fastapi.testclient import TestClient
from test_kafka_worker import _create_topics, _delete_topics, _worker

from patternstudio.api.app import create_app
from patternstudio.api.kafka_backend import KafkaBackend
from patternstudio.api.settings import Settings

TOKEN = "integration-token"
DEADLINE_S = 120.0
SETTLE_S = 5.0


def _rule(rule_id: str, t: str) -> dict[str, Any]:
    return {
        "ir_version": 3,
        "id": rule_id,
        "name": rule_id,
        "partition_by": ["k"],
        "pattern": {
            "kind": "event",
            "where": {"kind": "cmp", "field": "t", "op": "==", "value": t},
        },
    }


def _api(topics: dict[str, str], db: Path) -> TestClient:
    backend = KafkaBackend(
        BOOTSTRAP,
        events_topic=topics["events"],
        rules_topic=topics["rules"],
        alerts_topic=topics["alerts"],
        event_key_fields=("k",),
    )
    app = create_app(Settings(tokens=(TOKEN,), db_path=str(db)), backend=backend)
    return TestClient(app, headers={"Authorization": f"Bearer {TOKEN}"})


def _ingest(c: TestClient, t: str, n: int = 60) -> None:
    events = [{"t": t, "k": f"k{i % 12}", "n": i} for i in range(n)]
    r = c.post("/v2/events", json={"events": events})
    assert r.status_code == 202 and r.json() == {
        "accepted": n,
        "rejected": [],
        "failed": [],
        "warnings": [],
    }, r.text


def _alerts(c: TestClient, rule_id: str) -> dict[str, int]:
    """``match_id -> n`` of the event, for the alerts of a rule (duplicates collapse)."""
    alerts = c.get("/v2/alerts", params={"rule_id": rule_id, "limit": 1000}).json()["alerts"]
    return {a["match_id"]: next(iter(a["events"].values()))[0]["n"] for a in alerts}


def _wait(cond: Callable[[], bool], what: str) -> None:
    end = time.monotonic() + DEADLINE_S
    while not cond():
        assert time.monotonic() < end, f"timed out waiting for {what}"
        time.sleep(0.2)


def _published(topic: str) -> list[tuple[str, bool]]:
    """``(rule id, is a removal)`` of every message of the rules topic (one partition)."""
    consumer = ck.Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": uuid.uuid4().hex})
    try:
        part = ck.TopicPartition(topic, 0, 0)
        _, end = consumer.get_watermark_offsets(part, timeout=10)
        consumer.assign([part])
        out: list[tuple[str, bool]] = []
        deadline = time.monotonic() + 30
        while len(out) < end:
            assert time.monotonic() < deadline, "the rules topic could not be read"
            msg = consumer.poll(1.0)
            if msg is not None and not msg.error():
                out.append((msg.key().decode(), not msg.value()))
        return out
    finally:
        consumer.close()


def test_rules_events_and_alerts_through_the_api(tmp_path: Path) -> None:
    run = uuid.uuid4().hex[:8]
    topics = {name: f"ps-api-{name}-{run}" for name in ("events", "rules", "alerts", "group")}
    _create_topics(
        {
            topics["events"]: (3, {}),
            topics["rules"]: (1, {"cleanup.policy": "compact"}),
            topics["alerts"]: (3, {}),
        }
    )
    db, state = tmp_path / "rules.db", tmp_path / "state"
    procs: list[subprocess.Popen[bytes]] = []
    try:
        procs = [_worker(f"w{i}", topics, state, tmp_path) for i in (1, 2)]
        with _api(topics, db) as c:
            for doc in (_rule("a", "A"), _rule("b", "B")):
                r = c.post("/v2/rules", json=doc)
                assert r.status_code == 201 and r.json()["deploy_status"] == "deployed", r.text
            wrong = _rule("w", "A") | {"partition_by": []}
            assert c.post("/v2/rules", json=wrong).status_code == 409
            time.sleep(SETTLE_S)  # let both workers load the rules
            _ingest(c, "A")
            _wait(lambda: len(_alerts(c, "a")) >= 60, "60 alerts")
            time.sleep(1)
            assert sorted(_alerts(c, "a").values()) == list(range(60))

            assert c.post("/v2/rules/a/disable").status_code == 200
            time.sleep(SETTLE_S)
            _ingest(c, "A")
            _ingest(c, "B")  # shows that the workers got as far as these events
            _wait(lambda: len(_alerts(c, "b")) >= 60, "the alerts of the other rule")
            time.sleep(2)
            assert len(_alerts(c, "a")) == 60 and len(_alerts(c, "b")) == 60
        before = _published(topics["rules"])
        assert before == [("a", False), ("b", False), ("a", True)]

        with _api(topics, db) as c:
            assert _published(topics["rules"]) == [*before, ("b", False)]
            assert c.get("/v2/rules/b").json()["deploy_status"] == "deployed"
            assert c.get("/v2/alerts").json()["alerts"] == []  # the history is not persisted
            _ingest(c, "A")
            _ingest(c, "B")
            _wait(lambda: len(_alerts(c, "b")) >= 60, "alerts after the restart")
            time.sleep(2)
            assert _alerts(c, "a") == {}
            assert sorted(_alerts(c, "b").values()) == list(range(60))
        assert [p.poll() for p in procs] == [None, None], "a worker died"
    finally:
        for proc in procs:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    proc.kill()
        _delete_topics([topics["events"], topics["rules"], topics["alerts"]])

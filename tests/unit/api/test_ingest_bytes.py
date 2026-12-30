"""The bytes of the ingestion requests that are in flight have a limit (``MAX_INGEST_BYTES``).

Each request holds its body, parsed, until the broker confirms its events: up to
``INGEST_TIMEOUT_S``. Counting requests is not enough when each one is large, so the bytes are
counted too, by ``Content-Length`` and before the body is read."""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Callable
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.kafka_backend import KafkaBackend
from patternstudio.api.settings import Settings

from .conftest import TOKEN
from .fake_kafka import Cluster

H = {"Authorization": f"Bearer {TOKEN}"}
BODY = 20_000
BUDGET = 50_000
EVENTS = 15_000 // 213  # in one batch of 15 000 bytes


def until(cond: Callable[[], bool], timeout_s: float = 30) -> None:
    end = time.monotonic() + timeout_s
    while not cond():
        assert time.monotonic() < end, "condition not reached"
        time.sleep(0.001)


def spawn(fn: Callable[[], Any]) -> threading.Thread:
    t = threading.Thread(target=fn, daemon=True)
    t.start()
    return t


def batch(size: int) -> bytes:
    """A batch of small events whose body has about ``size`` bytes."""
    event = {"pad": "x" * 200}
    count = size // (len(json.dumps(event)) + 2)
    return json.dumps({"events": [event] * count}).encode()


def _backend(cluster: Cluster) -> KafkaBackend:
    return KafkaBackend(
        "broker-7:9092",
        events_topic="ev",
        rules_topic="ru",
        alerts_topic="al",
        ingest_timeout_s=60.0,
        max_late_requests=128,
        producer_factory=cluster.producer,
        consumer_factory=cluster.consumer,
    )


def test_requests_beyond_the_bytes_in_flight_are_busy_before_their_body_is_read() -> None:
    cluster = Cluster()
    settings = Settings(
        tokens=(TOKEN,), max_body_bytes=BODY, max_event_bytes=BODY, max_ingest_bytes=BUDGET
    )
    app = create_app(settings, backend=_backend(cluster))
    answers: list[Any] = []
    post = {"headers": {**H, "Content-Type": "application/json"}}
    with TestClient(app, headers=H) as c:
        cluster.stuck = True
        try:
            waiting = [
                spawn(lambda: answers.append(c.post("/v2/events", content=batch(15_000), **post)))
                for _ in range(3)
            ]
            until(lambda: len(cluster.producers[1].queue) == 3 * EVENTS)
            for body in (batch(15_000), b"{" + b" " * 9_000):  # the second is no JSON at all
                r = c.post(
                    "/v2/events",
                    content=body,
                    headers={**post["headers"], "Accept-Language": "es"},
                )
                error = r.json()["error"]
                assert (r.status_code, error["code"]) == (503, "ingest_busy"), r.text
                assert r.headers["Retry-After"] == "1" and "no se guardó nada" in error["message"]
            assert len(cluster.producers[1].queue) == 3 * EVENTS and answers == []
            small = {"t": 1}  # there is room for it
            waiting.append(spawn(lambda: answers.append(c.post("/v2/events/default", json=small))))
            until(lambda: len(cluster.producers[1].queue) == 3 * EVENTS + 1)
        finally:
            cluster.stuck = False
        for t in waiting:
            t.join(30)
        assert [r.status_code for r in answers] == [202] * 4
        r = c.post("/v2/events", content=batch(15_000), **post)
        assert r.status_code == 202  # the bytes were given back


def test_other_routes_do_not_count() -> None:
    cluster = Cluster()
    settings = Settings(tokens=(TOKEN,), max_body_bytes=BODY, max_ingest_bytes=BODY)
    app = create_app(settings, backend=_backend(cluster))
    with TestClient(app, headers=H) as c:
        cluster.stuck = True
        try:
            waiting = spawn(lambda: c.post("/v2/events", json=json.loads(batch(15_000))))
            until(lambda: len(cluster.producers[1].queue) == EVENTS)
            r = c.post("/v2/validate", json={"ir_version": 2, "id": "a", "name": "a"})
            assert r.status_code != 503
        finally:
            cluster.stuck = False
        waiting.join(30)


@pytest.mark.parametrize(
    "env, message",
    [
        ({"MAX_INGEST_BYTES": "0"}, "must be >= 1"),
        ({"MAX_INGEST_BYTES": "1000", "MAX_BODY_BYTES": "2000"}, "MAX_BODY_BYTES"),
    ],
)
def test_the_limit_holds_at_least_one_body(env: dict[str, str], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        Settings.from_env({f"PATTERNSTUDIO_API_{k}": v for k, v in env.items()})


def test_the_default_is_64_mib() -> None:
    assert Settings().max_ingest_bytes == 64 * 1024 * 1024
    assert Settings.from_env({}).max_ingest_bytes == 64 * 1024 * 1024

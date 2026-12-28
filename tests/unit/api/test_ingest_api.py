from __future__ import annotations

import json
import sqlite3
import threading
import time
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.backend import Backend, BackendError, IngestResult
from patternstudio.api.embedded import EmbeddedBackend
from patternstudio.api.kafka_backend import KafkaBackend
from patternstudio.api.settings import Settings
from patternstudio.runtime.clock import ManualClock

from .conftest import TOKEN
from .fake_kafka import MSG_TIMED_OUT, Cluster
from .live_rules import cmp, threshold

H = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}


def mk(backend: Any = None, **kw: Any) -> TestClient:
    app = create_app(Settings(tokens=(TOKEN,), **kw), backend=backend)
    return TestClient(app, raise_server_exceptions=False, headers=H)


@pytest.fixture
def c() -> Iterator[TestClient]:
    with mk() as client:
        yield client


def put(c: TestClient, doc: dict[str, Any]) -> None:
    r = c.post("/v2/rules", json=doc)
    assert r.status_code == 201, r.text
    assert r.json()["deploy_status"] == "deployed"


def send(c: TestClient, *events: Any, stream: str = "default") -> Any:
    r = c.post("/v2/events", json={"stream": stream, "events": list(events)})
    assert r.status_code == 202, r.text
    return r.json()


def alerts(c: TestClient, **params: Any) -> list[dict[str, Any]]:
    r = c.get("/v2/alerts", params=params)
    assert r.status_code == 200, r.text
    return list(r.json()["alerts"])


def code(r: Any) -> str:
    return str(r.json()["error"]["code"])


def test_ingest_event_matches_rule_and_alert_queryable(c: TestClient) -> None:
    put(c, threshold())
    assert send(c, {"t": 10}, {"t": 31}) == {
        "accepted": 2,
        "rejected": [],
        "failed": [],
        "warnings": [],
    }
    r = c.post("/v2/events/default", json={"t": 32})
    assert r.status_code == 202 and r.json() == {
        "accepted": 1,
        "rejected": [],
        "failed": [],
        "warnings": [],
    }
    got = alerts(c)
    assert [(a["rule_id"], a["seq"]) for a in got] == [("hot", 1), ("hot", 2)]
    assert next(iter(got[0]["events"].values())) == [{"t": 31}]


def test_batch_partial_rejection_reported_by_index(c: TestClient) -> None:
    put(c, threshold())
    out = send(c, {"t": 31}, 5, None, [1], "x", {"t": 32})
    assert out["accepted"] == 2
    assert [r["index"] for r in out["rejected"]] == [1, 2, 3, 4]
    assert {r["reason"] for r in out["rejected"]} == {"event must be a JSON object"}
    assert len(alerts(c)) == 2


def test_disabled_rule_does_not_fire_and_enable_restores(c: TestClient) -> None:
    put(c, threshold())
    assert c.post("/v2/rules/hot/disable").status_code == 200
    send(c, {"t": 31})
    assert alerts(c) == []
    assert c.post("/v2/rules/hot/enable").status_code == 200
    send(c, {"t": 32})
    assert len(alerts(c)) == 1


def test_delete_rule_stops_alerts(c: TestClient) -> None:
    put(c, threshold())
    send(c, {"t": 31})
    assert c.delete("/v2/rules/hot").status_code == 204
    send(c, {"t": 31})
    assert len(alerts(c)) == 1


def test_replace_rule_new_semantics_apply_to_next_event(c: TestClient) -> None:
    put(c, threshold())
    assert c.put("/v2/rules/hot", json=threshold(value=100)).status_code == 200
    send(c, {"t": 31}, {"t": 101})
    (only,) = alerts(c)
    assert next(iter(only["events"].values())) == [{"t": 101}]


def test_ingest_requires_token(c: TestClient) -> None:
    for method, url in (("POST", "/v2/events"), ("POST", "/v2/events/s"), ("GET", "/v2/alerts")):
        r = c.request(method, url, headers={"Authorization": "Bearer nope"})
        assert r.status_code == 401, url


def test_event_with_timestamp_field_uses_it_and_bad_timestamp_rejected_by_index() -> None:
    with mk(EmbeddedBackend(clock=ManualClock(777))) as c:
        put(c, threshold())
        out = send(c, {"t": 31, "timestamp": 5}, {"t": 31, "timestamp": "x"}, {"t": 31})
        assert out["accepted"] == 2
        assert out["rejected"] == [{"index": 1, "reason": "'timestamp' must be a number, got str"}]
        assert [a["ts_ms"] for a in alerts(c)] == [5, 777]


def test_huge_timestamp_reason_is_truncated(c: TestClient) -> None:
    (rej,) = send(c, {"timestamp": 10**3000})["rejected"]
    assert len(rej["reason"]) <= 200


def test_regex_field_cap_applies_to_ingest(c: TestClient) -> None:
    event = {"m": ["x" * 120] * 4}
    assert send(c, event)["accepted"] == 1  # no regex rule yet
    doc = threshold("rx")
    doc["pattern"]["where"] = cmp("m", "regex", "xy")
    put(c, doc)
    out = send(c, {"m": "xy"}, event)
    assert out["accepted"] == 1
    assert out["rejected"] == [{"index": 1, "reason": "regex field value too long"}]
    assert c.post("/v2/rules/rx/disable").status_code == 200
    assert send(c, event)["accepted"] == 1


def _nested(depth: int) -> Any:
    node: Any = 1
    for _ in range(depth - 1):
        node = [node]
    return {"x": node}


def test_oversize_event_and_surrogate_rejected_by_index(c: TestClient) -> None:
    big = {f"k{i}": "x" * 250 for i in range(300)}
    events = [{"t": 1}, big, {"a": "\ud800"}, {"\ud800": 1}, {"a": "x" * 257}]
    events += [_nested(64), _nested(65), _nested(300)]
    # ensure_ascii keeps the lone surrogate as an escape on the wire
    r = c.post("/v2/events", content=json.dumps({"events": events}))
    assert r.status_code == 202, r.text
    assert r.json() == {
        "accepted": 2,
        "rejected": [
            {"index": 1, "reason": "event too large"},
            {"index": 2, "reason": "event is not serialisable"},
            {"index": 3, "reason": "event is not serialisable"},
            {"index": 4, "reason": "string value too long"},
            {"index": 6, "reason": "value is nested too deeply"},
            {"index": 7, "reason": "value is nested too deeply"},
        ],
        "failed": [],
        "warnings": [],
    }


def test_non_finite_numbers_rejected_by_index(c: TestClient) -> None:
    r = c.post("/v2/events", content='{"events": [{"a": NaN}, {"timestamp": 1e999}, {"a": 1}]}')
    assert r.status_code == 202
    assert r.json()["accepted"] == 1
    assert [x["index"] for x in r.json()["rejected"]] == [0, 1]


def test_batch_over_limit_413() -> None:
    with mk(max_ingest_batch=2) as c:
        assert send(c, {}, {})["accepted"] == 2
        r = c.post("/v2/events", json={"events": [{}, {}, {}]})
        assert r.status_code == 413 and code(r) == "batch_too_large"


def test_stream_name_validation_422(c: TestClient) -> None:
    for bad in ("", "a b", "a/b", "x" * 65, "é", "a\n"):
        r = c.post("/v2/events", json={"stream": bad, "events": [{}]})
        assert r.status_code == 422, bad
    for bad in ("a%20b", "x" * 65, "a%0A"):
        assert c.post(f"/v2/events/{bad}", json={}).status_code == 422, bad
    assert send(c, {}, stream="A.b_c-9")["accepted"] == 1


@pytest.mark.parametrize(
    "body", ["[]", "{}", '{"events": {}}', '{"events": [], "x": 1}', '{"events": [], "\\ud800": 1}']
)
def test_malformed_batch_422(c: TestClient, body: str) -> None:
    r = c.post("/v2/events", content=body)
    assert r.status_code == 422 and code(r) == "validation_error"


@pytest.mark.parametrize("body", ["[]", "1", "null", '"x"'])
def test_single_event_must_be_an_object(c: TestClient, body: str) -> None:
    r = c.post("/v2/events/s", content=body)
    assert r.status_code == 422


class RejectingBackend(EmbeddedBackend):
    """Rejects the second event it is given, like a remote backend might."""

    def ingest(self, stream: str, events: Sequence[dict[str, Any]]) -> IngestResult:
        return IngestResult(len(events) - 1, [{"index": 1, "reason": "queue full"}], [1])


def test_backend_rejections_are_mapped_to_request_indexes() -> None:
    with mk(RejectingBackend()) as c:
        out = send(c, 1, {"a": 1}, 2, {"a": 2}, {"a": 3})
    assert out["accepted"] == 2
    assert [(r["index"], r["reason"]) for r in out["rejected"]] == [
        (0, "event must be a JSON object"),
        (2, "event must be a JSON object"),
        (3, "queue full"),
    ]
    assert out["failed"] == [3]


def test_backend_failure_is_503_without_details() -> None:
    class Down(EmbeddedBackend):
        def ingest(self, stream: str, events: Sequence[dict[str, Any]]) -> IngestResult:
            raise BackendError(r"C:\secret\x")

    with mk(Down()) as c:
        r = c.post("/v2/events", json={"events": [{}, 1, {}]})
        one = c.post("/v2/events/default", json={})
    assert r.status_code == 503 and code(r) == "backend_unavailable"
    assert "secret" not in r.text
    # a backend that does not say which: none of the valid ones is confirmed
    assert r.json()["error"]["details"] == {"failed": [0, 2]}
    assert one.json()["error"]["details"] == {"failed": [0]}


def test_api_rejections_are_counted_by_the_backend() -> None:
    backend = EmbeddedBackend()
    with mk(backend) as c:
        send(c, 1, {"timestamp": "x"}, {"a": 1})
    info = backend.info()
    assert (info["accepted"], info["rejected"]) == (1, 2)


def test_note_rejected_is_part_of_the_backend_protocol() -> None:
    assert callable(Backend.note_rejected)


UNREGISTERED = (
    "stream 'sesnors' is not registered: if its name is misspelled, no rule sees the events"
)


def on_kafka(cluster: Cluster, *, shared: bool = True) -> KafkaBackend:
    return KafkaBackend(
        "k:9092",
        events_topic="ev",
        rules_topic="ru",
        alerts_topic="al",
        shared=shared,
        delivery_timeout_s=0.1,
        cooldown_s=0.0,
        producer_factory=cluster.producer,
        consumer_factory=cluster.consumer,
    )


def register(c: TestClient, *names: str) -> None:
    for name in names:
        assert c.put(f"/v2/streams/{name}", json={"fields": {}}).status_code == 201


@pytest.mark.parametrize("db", [":memory:", "rules.db"])
def test_a_stream_that_is_not_registered_gives_one_warning_per_request(
    tmp_path: Path, db: str
) -> None:
    path = db if db == ":memory:" else str(tmp_path / db)
    with mk(on_kafka(Cluster()), db_path=path) as c:
        assert send(c, {}, stream="sesnors")["warnings"] == []  # none is registered: nobody cares
        register(c, "sensors", "default")
        out = send(c, {"t": 1}, {"t": 2}, 5, stream="sesnors")
        assert (out["accepted"], out["warnings"]) == (2, [UNREGISTERED])  # accepted all the same
        assert c.post("/v2/events/sesnors", json={}).json()["warnings"] == [UNREGISTERED]
        spanish = c.post("/v2/events/sesnors", json={}, headers={"Accept-Language": "es"}).json()
        assert "no está registrado" in spanish["warnings"][0]
        for known in ("sensors", "default"):
            assert send(c, {}, stream=known)["warnings"] == []


@pytest.mark.parametrize("shared", [None, False])
def test_without_a_shared_topic_there_is_no_warning(shared: bool | None) -> None:
    with mk(None if shared is None else on_kafka(Cluster(), shared=shared)) as c:
        register(c, "sensors")
        out = send(c, {}, stream="default")
    assert out == {"accepted": 1, "rejected": [], "failed": [], "warnings": []}


def test_events_are_stored_even_if_the_streams_cannot_be_read(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """An error after they were stored would make the client send them again."""

    def fail(self: Any) -> Any:
        raise sqlite3.OperationalError("disk I/O error at C:/secret")

    monkeypatch.setattr("patternstudio.api.streams.MemoryStreamRegistry.names", fail)
    cluster = Cluster()
    with mk(on_kafka(cluster)) as c:
        assert send(c, {"t": 1})["accepted"] == 1
    assert len(cluster.topic("ev")) == 1
    assert "OperationalError" in caplog.text and "secret" not in caplog.text


def test_a_failure_on_a_shared_topic_lists_the_events_to_send_again() -> None:
    cluster = Cluster()
    cluster.fail_all = MSG_TIMED_OUT
    with mk(on_kafka(cluster)) as c:
        r = c.post("/v2/events", json={"stream": "orders", "events": [{}, 1, {}]})
    assert r.status_code == 503 and r.json()["error"]["details"] == {"failed": [0, 2]}


def test_concurrent_requests_no_exception_no_deadlock(c: TestClient) -> None:
    put(c, threshold())
    end = time.monotonic() + 2.0
    bad: list[Any] = []

    def loop(fn: Any) -> None:
        i = 0
        try:
            while time.monotonic() < end:
                r = fn(i)
                if r.status_code >= 400:
                    bad.append(r.text)
                i += 1
        except Exception as exc:  # noqa: BLE001
            bad.append(repr(exc))

    def ingest(i: int) -> Any:
        return c.post("/v2/events", json={"events": [{"t": 40 + i}, {"t": 1}]})

    def replace(i: int) -> Any:
        return c.put("/v2/rules/hot", json=threshold(value=30 + i % 5))

    def toggle(i: int) -> Any:
        return c.post(f"/v2/rules/hot/{'disable' if i % 2 else 'enable'}")

    def query(i: int) -> Any:
        return c.get("/v2/alerts", params={"rule_id": "hot"})

    fns = [ingest, ingest, ingest, replace, toggle, toggle, query, query]
    threads = [threading.Thread(target=loop, args=(f,), daemon=True) for f in fns]
    for t in threads:
        t.start()
    for t in threads:
        t.join(20)
    assert not any(t.is_alive() for t in threads)
    assert bad == []

from __future__ import annotations

import json
import threading
import time
from collections.abc import Iterator, Sequence
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.backend import Backend, BackendError, IngestResult
from patternstudio.api.embedded import EmbeddedBackend
from patternstudio.api.settings import Settings
from patternstudio.runtime.clock import ManualClock

from .conftest import TOKEN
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
    assert send(c, {"t": 10}, {"t": 31}) == {"accepted": 2, "rejected": [], "failed": []}
    r = c.post("/v2/events/default", json={"t": 32})
    assert r.status_code == 202 and r.json() == {"accepted": 1, "rejected": [], "failed": []}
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

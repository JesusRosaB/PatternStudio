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
from patternstudio.runtime.event_dedup import EVENT_ID_HEADER, parse_event_id
from patternstudio.runtime.streams import STREAM_HEADER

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


# ------------------------------------------------------------------ Idempotency-Key (R25)
def keyed(c: TestClient, key: str, *events: Any, path: str = "/v2/events") -> Any:
    body: Any = {"events": list(events)} if path == "/v2/events" else events[0]
    return c.post(path, json=body, headers={"Idempotency-Key": key})


class Recorder:
    """The positions (field ``n``) of the events that reached the engine of ``backend``."""

    def __init__(
        self,
        backend: EmbeddedBackend,
        monkeypatch: pytest.MonkeyPatch,
        after: Any = None,
    ) -> None:
        self.saw: list[Any] = []
        engine = backend._engine
        on_event = engine.on_event

        def record(event: dict[str, Any], *args: Any, **kw: Any) -> Any:
            self.saw.append(event.get("n"))
            try:
                return on_event(event, *args, **kw)
            finally:
                if after is not None:
                    after(len(self.saw))

        monkeypatch.setattr(engine, "on_event", record)


@pytest.mark.parametrize(
    "key, ok",
    [("a" * 128, True), ("a" * 129, False), ("", False), ("a b", False), ("k:1.2_3-x", True)],
)
def test_key_syntax(key: str, ok: bool) -> None:
    cluster = Cluster()
    with mk(on_kafka(cluster, shared=False)) as c:
        for path in ("/v2/events", "/v2/events/default"):
            r = keyed(c, key, {"t": 1}, path=path)
            if ok:
                assert r.status_code == 202 and r.json()["idempotency_key"] == key
            else:
                assert r.status_code == 422 and code(r) == "invalid_idempotency_key", r.text
                spanish = c.post(
                    path,
                    json={"events": [{}]} if path == "/v2/events" else {},
                    headers={"Idempotency-Key": key, "Accept-Language": "es"},
                )
                assert "Idempotency-Key" in spanish.json()["error"]["message"]
                assert spanish.json()["error"]["message"] != r.json()["error"]["message"]
    assert len(cluster.topic("ev")) == (2 if ok else 0)  # a refused key stores nothing


@pytest.mark.parametrize("key", ["a/b", "ñ", "a\tb"])
def test_key_with_a_character_outside_the_set_is_refused(key: str) -> None:
    with mk(on_kafka(Cluster(), shared=False)) as c:
        r = c.post(
            "/v2/events",
            json={"events": [{}]},
            headers={"Idempotency-Key": key.encode()},
        )
    assert r.status_code == 422 and code(r) == "invalid_idempotency_key"


def event_ids(cluster: Cluster) -> list[str | None]:
    return [
        next((v.decode() for k, v in headers if k == EVENT_ID_HEADER and v is not None), None)
        for headers in cluster.headers
    ]


@pytest.mark.parametrize("shared", [False, True])
def test_key_is_echoed_and_headers_carry_positions(shared: bool) -> None:
    cluster = Cluster()
    with mk(on_kafka(cluster, shared=shared)) as c:
        r = keyed(c, "k1", {"t": 1}, {"t": 2}, {"t": 3})
        body = r.json()
        headers = event_ids(cluster)
        assert body["idempotency_key"] == "k1" and headers == ["k1/0", "k1/1", "k1/2"]
        assert body["accepted"] == 3
        if shared:
            assert all((STREAM_HEADER, b"default") in h for h in cluster.headers)
        # the position is the index in the request, also when the API refused an event before it
        cluster.headers.clear()
        assert keyed(c, "k2", {"t": 1}, 5, {"t": 3}).json()["accepted"] == 2
        assert event_ids(cluster) == ["k2/0", "k2/2"]
        cluster.headers.clear()
        keyed(c, "k3", {"t": 1}, path="/v2/events/default")
        assert event_ids(cluster) == ["k3/0"]


def test_without_a_key_there_is_no_header_and_no_echo() -> None:
    cluster = Cluster()
    with mk(on_kafka(cluster, shared=False)) as c:
        out = send(c, {"t": 1}, {"t": 2})
        one = c.post("/v2/events/default", json={"t": 3}).json()
    assert "idempotency_key" not in out and "idempotency_key" not in one
    assert cluster.headers == [()] * 3


def test_the_kafka_backend_writes_the_ids_it_is_given() -> None:
    cluster = Cluster()
    backend = on_kafka(cluster, shared=False)
    events = [{"t": n} for n in range(4)]
    backend.ingest("default", events, event_ids=[("k", n) for n in range(4)])
    assert event_ids(cluster) == [f"k/{n}" for n in range(4)]
    assert [parse_event_id(h[0][1] or b"") for h in cluster.headers] == [("k", n) for n in range(4)]


def test_one_server_counts_a_resent_batch_once() -> None:
    backend = EmbeddedBackend()
    with mk(backend) as c:
        put(c, threshold())
        for _ in range(3):
            r = keyed(c, "b1", {"t": 10}, {"t": 31})
            assert r.status_code == 202 and r.json()["accepted"] == 2, r.text
        alerts_ = len(alerts(c))
        assert alerts_ == 1
        # another key is another batch; no key is the behaviour of 2.1: each one counts
        keyed(c, "b2", {"t": 10}, {"t": 31})
        send(c, {"t": 31})
        send(c, {"t": 31})
        assert len(alerts(c)) == 4
        keyed(c, "b3", {"t": 31}, path="/v2/events/default")
        keyed(c, "b3", {"t": 31}, path="/v2/events/default")
        assert len(alerts(c)) == 5
    info = backend.info()
    assert info["event_repeats_dropped"] == 5 and info["event_dedup_keys_shed"] == 0


def test_partly_stored_batch_sent_again(monkeypatch: pytest.MonkeyPatch) -> None:
    """The first try stored 0 and 1 and ran out of time before 2: the key alone must not keep 2
    out of the engine when the batch is sent again."""
    late = False

    def saw(count: int) -> None:
        nonlocal late
        late = count == 2  # the budget is over after the second event

    backend = EmbeddedBackend(monotonic=lambda: 100.0 if late else 0.0, ingest_budget_s=5.0)
    recorder = Recorder(backend, monkeypatch, saw)
    batch = [{"n": n} for n in range(3)]
    with mk(backend) as c:
        first = keyed(c, "p", *batch).json()
        assert (first["accepted"], first["failed"]) == (2, [2])
        late = False
        again = keyed(c, "p", *batch).json()
    engine_saw = recorder.saw
    assert engine_saw == [0, 1, 2]
    assert (again["accepted"], again["failed"]) == (3, [])


def test_the_same_key_at_once_from_many_requests(monkeypatch: pytest.MonkeyPatch) -> None:
    backend = EmbeddedBackend()
    recorder = Recorder(backend, monkeypatch)
    batch = [{"n": n} for n in range(40)]  # several chunks of the engine lock
    with mk(backend) as c:
        results: list[Any] = []

        def post() -> None:
            results.append(keyed(c, "same", *batch))

        threads = [threading.Thread(target=post) for _ in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(20)
    assert [r.status_code for r in results] == [202] * 6
    assert sorted(recorder.saw) == list(range(40))  # each position once, whoever sent it


def test_key_after_the_window_counts_again_at_the_server(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = ManualClock(1_000_000)
    backend = EmbeddedBackend(clock=clock)
    recorder = Recorder(backend, monkeypatch)
    with mk(backend) as c:
        keyed(c, "w", {"n": 0})
        clock.advance(600_000)
        keyed(c, "w", {"n": 0})
        clock.advance(600_001)
        keyed(c, "w", {"n": 0})
    assert recorder.saw == [0, 0]


def test_the_bound_of_the_server_sheds_and_is_counted(caplog: pytest.LogCaptureFixture) -> None:
    backend = EmbeddedBackend(event_dedup_max_keys=2)
    with mk(backend) as c:
        for key in ("a", "b", "c"):
            keyed(c, key, {"t": 1})
        text = c.get("/v2/metrics").text
    assert backend.info()["event_dedup_keys_shed"] == 1
    assert "\npatternstudio_event_dedup_keys_shed_total 1\n" in text
    assert "\npatternstudio_event_repeats_dropped_total 0\n" in text
    assert "event_dedup_shedding" in caplog.text


def test_a_resent_batch_after_a_restart_of_one_server_counts_once(tmp_path: Path) -> None:
    db = tmp_path / "one.db"

    def app() -> TestClient:
        return mk(db_path=str(db))

    with app() as c:
        put(c, threshold())
        assert keyed(c, "r1", {"t": 31}).status_code == 202
    with app() as c:
        assert keyed(c, "r1", {"t": 31}).json()["accepted"] == 1
        c.app.state.backend.flush()  # type: ignore[attr-defined]
        found = alerts(c)
    assert len(found) == 1


def test_a_refused_event_is_not_seen(monkeypatch: pytest.MonkeyPatch) -> None:
    """Only an event that passed every check counts as seen: a resend of one that the server
    refused (too far ahead of its clock, a regex field too long) runs when it fits."""
    clock = ManualClock(1_000_000)
    backend = EmbeddedBackend(clock=clock)
    recorder = Recorder(backend, monkeypatch)
    ahead = {"n": 0, "timestamp": 1_000_000 + 3_600_000 + 60_000}  # one hour and a minute ahead
    with mk(backend) as c:
        first = keyed(c, "f", ahead).json()
        assert first["accepted"] == 0 and "ahead of the clock" in first["rejected"][0]["reason"]
        clock.advance(120_000)  # now 58 minutes ahead, and the key is still in the window
        assert keyed(c, "f", ahead).json()["accepted"] == 1
    assert recorder.saw == [0]
    # the regex cap, checked again under the engine lock: the backend is called directly
    backend.apply_rule(live_rule_regex())
    long = {"n": 1, "m": "x" * 300}
    out = backend.ingest("default", [long], event_ids=[("g", 0)])
    assert out.rejected == [{"index": 0, "reason": "regex field value too long"}]
    backend.remove_rule("rx")
    assert backend.ingest("default", [long], event_ids=[("g", 0)]).accepted == 1
    assert recorder.saw == [0, 1]
    assert backend.info()["event_repeats_dropped"] == 0


def live_rule_regex() -> Any:
    from patternstudio.ir.models import Rule

    doc = threshold("rx")
    doc["pattern"]["where"] = cmp("m", "regex", "xy")
    return Rule.model_validate(doc)


def test_an_event_the_engine_failed_on_is_not_seen(monkeypatch: pytest.MonkeyPatch) -> None:
    backend = EmbeddedBackend()
    recorder = Recorder(backend, monkeypatch)
    engine = backend._engine
    recording = engine.on_event
    failing = {"left": 1}

    def once(event: dict[str, Any], *args: Any, **kw: Any) -> Any:
        if event.get("n") == 1 and failing["left"]:
            failing["left"] -= 1
            raise RuntimeError("boom")
        return recording(event, *args, **kw)

    monkeypatch.setattr(engine, "on_event", once)
    batch = [{"n": n} for n in range(3)]
    with mk(backend) as c:
        first = keyed(c, "e", *batch).json()
        assert [r["index"] for r in first["rejected"]] == [1]
        again = keyed(c, "e", *batch).json()
    assert again["accepted"] == 3
    assert recorder.saw == [0, 2, 1]  # the resend runs only the one that failed

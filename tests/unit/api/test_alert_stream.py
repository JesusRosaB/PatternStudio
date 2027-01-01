from __future__ import annotations

import asyncio
import json
import threading
import time
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from patternstudio.api.alerts import AlertBuffer
from patternstudio.api.app import create_app
from patternstudio.api.embedded import EmbeddedBackend
from patternstudio.api.kafka_backend import KafkaBackend
from patternstudio.api.settings import Settings
from patternstudio.api.sse import AlertStream

from ..timing import join_all, within
from .conftest import TOKEN
from .fake_alerts import AlertTopic
from .live_rules import rule, threshold
from .serving import H, serving, wait_until
from .test_alert_log import backend as kafka

IDLE = 1  # the webhook dispatcher is a subscriber while the app runs


def mk(**kw: Any) -> tuple[FastAPI, EmbeddedBackend]:
    size = kw.pop("alert_buffer", 10_000)
    backend = EmbeddedBackend(alert_buffer=size)
    backend.apply_rule(rule(threshold("a", 30)))
    backend.apply_rule(rule(threshold("b", 100)))
    return create_app(Settings(tokens=(TOKEN,), **kw), backend=backend), backend


def fire(backend: EmbeddedBackend, *values: Any) -> None:
    assert backend.ingest("default", [{"t": v} for v in values]).rejected == []


def alert(n: int, **extra: Any) -> dict[str, Any]:
    return {"rule_id": "r", "ts_ms": n, **extra}


# ------------------------------------------------------------------ over HTTP
def test_sse_delivers_new_alerts_in_order() -> None:
    app, b = mk()
    fire(b, 50)
    with serving(app) as s:
        sse = s.open("/v2/alerts/stream")
        assert sse.status == 200
        assert sse.response.headers["content-type"].startswith("text/event-stream")
        assert sse.response.headers["cache-control"] == "no-store"
        fire(b, *range(31, 61))
        got = [sse.event() for _ in range(30)]
        assert [e["id"] for e in got] == [str(n) for n in range(2, 32)]  # nothing old
        assert {e["event"] for e in got} == {"alert"}
        assert json.loads(got[0]["data"]) == b.alerts().events_after(1)[0]
        sse.close()


def test_sse_last_event_id_replays_from_buffer() -> None:
    app, b = mk()
    fire(b, 41, 42, 43, 44)
    with serving(app) as s:
        for path, extra in (
            ("/v2/alerts/stream", {"Last-Event-ID": "2"}),
            ("/v2/alerts/stream?last_event_id=2", {}),
            ("/v2/alerts/stream?last_event_id=0", {"Last-Event-ID": "2"}),  # the header wins
        ):
            sse = s.open(path, {**H, **extra})
            assert [sse.event()["id"] for _ in range(2)] == ["3", "4"]
            sse.close()
        sse = s.open("/v2/alerts/stream?last_event_id=3")
        fire(b, 45)
        assert [sse.event()["id"] for _ in range(2)] == ["4", "5"]  # then live
        sse.close()


def test_sse_rule_id_filter_applies_to_replay_and_live() -> None:
    app, b = mk()
    fire(b, 50, 500)  # seq 1 = a; 2, 3 = a and b
    with serving(app) as s:
        sse = s.open("/v2/alerts/stream?rule_id=b&last_event_id=0")
        fire(b, 50, 500)
        assert [json.loads(sse.event()["data"])["rule_id"] for _ in range(2)] == ["b", "b"]
        sse.close()


def test_sse_gap_marker_when_the_ring_forgot_alerts() -> None:
    app, b = mk(alert_buffer=2)
    fire(b, 41, 42, 43, 44)
    with serving(app) as s:
        sse = s.open("/v2/alerts/stream", {**H, "Last-Event-ID": "1"})
        gap = sse.event()
        assert gap == {"event": "gap", "data": '{"oldest_seq": 3}'}
        assert [sse.event()["id"] for _ in range(2)] == ["3", "4"]
        sse.close()


def test_sse_sends_a_comment_at_once() -> None:
    """Firefox and WebKit resolve ``fetch`` only with the first bytes of the body."""
    app, _ = mk()  # heartbeat 15 s: the client of the test gives up after 5 s
    with serving(app) as s:
        sse = s.open("/v2/alerts/stream")
        assert sse.response.readline() + sse.response.readline() == b": open\n\n"
        sse.close()


def test_sse_keepalive() -> None:
    app, _ = mk(sse_heartbeat_s=0.05)
    with serving(app) as s:
        sse = s.open("/v2/alerts/stream")
        assert [sse.event() for _ in range(3)] == [{"comment": "keepalive"}] * 3
        sse.close()


def test_sse_requires_token_header_only() -> None:
    app, b = mk()
    with serving(app) as s:
        for path in ("/v2/alerts/stream", f"/v2/alerts/stream?token={TOKEN}&access_token={TOKEN}"):
            sse = s.open(path, {})
            assert sse.status == 401
            sse.close()
        assert b.alerts().subscriber_count == IDLE


def test_sse_client_disconnect_releases_subscription() -> None:
    app, b = mk()  # heartbeat 15 s: the release must not wait for a failed write
    with serving(app) as s:
        for _ in range(3):
            clients = [s.open("/v2/alerts/stream") for _ in range(5)]
            assert b.alerts().subscriber_count == IDLE + 5
            for c in clients:
                c.close()
            wait_until(lambda: b.alerts().subscriber_count == IDLE, 2)
        assert app.state.alert_streams.active == 0
    assert b.alerts().subscriber_count == 0


def test_many_streams_do_not_starve_the_other_routes() -> None:
    app, b = mk()
    with serving(app) as s:
        clients = [s.open("/v2/alerts/stream") for _ in range(60)]  # threadpool default: 40
        started = time.monotonic()
        other = s.open("/v2/alerts")
        assert other.status == 200 and within(time.monotonic() - started, 2)
        fire(b, 50)
        assert {c.event()["id"] for c in clients} == {"1"}
        for c in [*clients, other]:
            c.close()


def test_too_many_subscribers_503() -> None:
    app, b = mk()
    subs = [b.alerts().subscribe() for _ in range(100)]
    c = TestClient(app, headers=H)
    r = c.get("/v2/alerts/stream")
    assert r.status_code == 503 and r.headers["retry-after"] == "5"
    assert r.json()["error"]["code"] == "too_many_subscribers"
    assert app.state.alert_streams.active == 0
    for sub in subs:
        sub.close()


@pytest.mark.parametrize(
    ("query", "headers"),
    [
        ("last_event_id=-1", {}),
        ("last_event_id=x", {}),
        (f"last_event_id={2**63}", {}),
        ("rule_id=a%20b", {}),
        ("last_event_id=1", {"Last-Event-ID": "abc"}),
        ("", {"Last-Event-ID": "9" * 30}),
    ],
)
def test_invalid_params_422(query: str, headers: dict[str, str]) -> None:
    app, b = mk()
    r = TestClient(app, headers=H).get(f"/v2/alerts/stream?{query}", headers=headers)
    assert r.status_code == 422 and r.json()["error"]["code"] == "validation_error"
    assert b.alerts().subscriber_count == 0


# ------------------------------------------------------------------- shutdown
def test_server_shutdown_with_an_open_client_does_not_hang() -> None:
    app, b = mk()
    with serving(app) as s:
        sse = s.open("/v2/alerts/stream")
        assert s.stop() < 3
        assert sse.event() == {}  # a clean end of the stream
        assert b.alerts().subscriber_count == 0
        sse.close()


def test_lifespan_exit_ends_open_streams() -> None:
    """Also without ``ApiServer``: the app itself closes its streams at shutdown."""
    app, b = mk()
    scope = {
        "type": "http",
        "method": "GET",
        "path": "/v2/alerts/stream",
        "raw_path": b"/v2/alerts/stream",
        "root_path": "",
        "query_string": b"",
        "headers": [(b"authorization", f"Bearer {TOKEN}".encode())],
        "asgi": {"version": "3.0", "spec_version": "2.4"},
    }
    sent: list[Any] = []

    async def run() -> float:
        started_event = asyncio.Event()

        async def receive() -> Any:
            await asyncio.Event().wait()  # the client never leaves

        async def send(message: Any) -> None:
            sent.append(message)
            started_event.set()

        async with app.router.lifespan_context(app):
            task = asyncio.create_task(app(scope, receive, send))
            await asyncio.wait_for(started_event.wait(), 5)
            leaving = time.monotonic()
        await asyncio.wait_for(task, 30)
        return time.monotonic() - leaving

    assert within(asyncio.run(run()), 3)
    assert sent[-1] == {"type": "http.response.body", "body": b"", "more_body": False}
    assert b.alerts().subscriber_count == 0
    r = TestClient(app, headers=H).get("/v2/alerts/stream")
    assert r.status_code == 503 and r.json()["error"]["code"] == "shutting_down"


# ----------------------------------------------------------- one stream, no server
def stream(buf: AlertBuffer, **kw: Any) -> AlertStream:
    args: dict[str, Any] = {"rule_id": None, "last_event_id": None, "heartbeat_s": 0.05, **kw}
    return AlertStream(buf, buf.subscribe(), **args)


def text(s: AlertStream) -> str:
    chunk = s.next_chunk()
    assert chunk is not None
    return chunk.decode()


def test_frame_format_is_single_line_json() -> None:
    buf = AlertBuffer(10)
    s = stream(buf)
    buf.publish(alert(1, details={"x": "a\nb\r\u2028\u00e1"}))
    frame = text(s)
    head, data, end = frame.split("\n", 2)[0], frame.split("\n")[2], frame[-2:]
    assert head == "id: 1" and frame.split("\n")[1] == "event: alert" and end == "\n\n"
    assert frame.count("\n") == 4 and "\r" not in frame
    assert json.loads(data.removeprefix("data: "))["details"] == {"x": "a\nb\r\u2028\u00e1"}


def test_slow_subscriber_gets_a_dropped_event_and_the_stream_ends() -> None:
    buf = AlertBuffer(10, subscriber_queue=2)
    s = stream(buf)
    for n in range(3):
        buf.publish(alert(n))
    assert text(s) == "event: dropped\ndata: {}\n\n"
    assert s.next_chunk() is None


def test_an_alert_published_during_the_replay_is_not_repeated() -> None:
    buf = AlertBuffer(10)
    buf.publish(alert(1))
    sub = buf.subscribe()
    buf.publish(alert(2))  # both in the ring and in the subscription
    s = AlertStream(buf, sub, rule_id=None, last_event_id=0, heartbeat_s=0.05)
    assert text(s).count("event: alert") == 2
    assert text(s) == ": keepalive\n\n"


def test_an_id_from_before_a_restart_is_a_gap_and_live_alerts_still_arrive() -> None:
    buf = AlertBuffer(10)
    buf.publish(alert(1))
    s = stream(buf, last_event_id=500)
    assert text(s).startswith('event: gap\ndata: {"oldest_seq": 1}\n\nid: 1\n')
    buf.publish(alert(2))
    assert text(s).startswith("id: 2\n")


def test_no_gap_when_nothing_was_missed() -> None:
    buf = AlertBuffer(2)
    assert text(stream(buf, last_event_id=0)) == ": keepalive\n\n"
    for n in range(5):
        buf.publish(alert(n))
    assert text(stream(buf, last_event_id=5)) == ": keepalive\n\n"
    assert text(stream(buf, last_event_id=3)).startswith("id: 4\n")
    assert text(stream(buf, last_event_id=2)).startswith("event: gap\n")


def test_oversize_alert_is_replayed_as_a_stub_not_a_hole() -> None:
    buf = AlertBuffer(10, max_bytes=500)
    buf.publish(alert(1, blob="x" * 1000))
    frame = text(stream(buf, last_event_id=0))
    assert frame.startswith("id: 1\n") and '"truncated": true' in frame


def test_keepalive_while_only_other_rules_fire() -> None:
    buf = AlertBuffer(10)
    s = stream(buf, rule_id="other", heartbeat_s=0.2)
    stop = threading.Event()

    def publish() -> None:
        while not stop.wait(0.005):
            buf.publish(alert(1))

    t = threading.Thread(target=publish)
    t.start()
    try:
        assert text(s) == ": keepalive\n\n"
    finally:
        stop.set()
        join_all([t])


def test_settings() -> None:
    d = Settings.from_env({})
    assert d.sse_heartbeat_s == 15.0 and d.allow_private_webhooks is False
    s = Settings.from_env(
        {
            "PATTERNSTUDIO_API_SSE_HEARTBEAT_S": "2.5",
            "PATTERNSTUDIO_API_ALLOW_PRIVATE_WEBHOOKS": "true",
        }
    )
    assert s.sse_heartbeat_s == 2.5 and s.allow_private_webhooks is True
    for bad in (0, -1, float("inf"), float("nan")):
        with pytest.raises(ValueError, match="sse_heartbeat_s"):
            Settings(sse_heartbeat_s=bad)


# --------------------------------------------------------- replicated mode: cursors for ids
def cursors(
    topic: AlertTopic, *, heartbeat_s: float = 15.0, **kw: Any
) -> tuple[FastAPI, KafkaBackend]:
    b = kafka(topic, **kw)
    return create_app(Settings(tokens=(TOKEN,), sse_heartbeat_s=heartbeat_s), backend=b), b


def test_a_cursor_as_id_and_an_id_only_frame_on_connect() -> None:
    topic = AlertTopic()
    topic.fill(3)
    app, _ = cursors(topic)
    with serving(app) as s:
        sse = s.open("/v2/alerts/stream")
        assert sse.event() == {"id": "v1.topic-A.1-1-1"}
        topic.add(1)
        frame = sse.event()
        assert frame["id"] == "v1.topic-A.1-2-1" and frame["event"] == "alert"
        assert json.loads(frame["data"]) == {
            "match_id": "m4", "rule_id": "r", "ts_ms": 4, "written": 4
        }  # fmt: skip
        sse.close()
        for path, extra in (
            ("/v2/alerts/stream", {"Last-Event-ID": "v1.topic-A.1-1-1"}),
            ("/v2/alerts/stream?last_event_id=v1.topic-A.1-1-1", {}),
        ):
            sse = s.open(path, {**H, **extra})
            assert [sse.event()["id"] for _ in range(2)] == [
                "v1.topic-A.1-1-1", "v1.topic-A.1-2-1"
            ]  # fmt: skip
            sse.close()


def test_the_heartbeat_has_the_position_also_when_only_other_rules_fire() -> None:
    topic = AlertTopic(1)
    app, _ = cursors(topic, heartbeat_s=0.05)
    with serving(app) as s:
        sse = s.open("/v2/alerts/stream?rule_id=other")
        assert sse.event() == {"id": "v1.topic-A.0"}
        topic.fill(3)
        seen = [sse.event()]
        while seen[-1] != {"id": "v1.topic-A.3"}:
            seen.append(sse.event())
            assert len(seen) < 200
        assert all(set(frame) == {"id"} for frame in seen)
        topic.add(0, "other")
        while (frame := sse.event()).keys() == {"id"}:
            pass
        assert frame["id"] == "v1.topic-A.4" and frame["event"] == "alert"
        sse.close()


def test_integer_id_of_2_0() -> None:
    """A console tab or client of 2.0 comes back to an instance of 2.1."""
    topic = AlertTopic()
    topic.fill(3)
    app, _ = cursors(topic)
    with serving(app) as s:
        for path, extra in (
            ("/v2/alerts/stream", {"Last-Event-ID": "57"}),
            ("/v2/alerts/stream?last_event_id=57", {}),
            ("/v2/alerts/stream", {"Last-Event-ID": "garbage"}),
        ):
            sse = s.open(path, {**H, **extra})
            assert sse.status == 200
            assert sse.event() == {"event": "gap", "data": '{"cursor": "v1.topic-A.1-1-1"}'}
            assert sse.event() == {"id": "v1.topic-A.1-1-1"}
            sse.close()


def test_too_many_replays_503() -> None:
    topic = AlertTopic()
    topic.fill(30)
    topic.hold_replays = True
    app, _ = cursors(topic, alert_buffer=3)
    old = {**H, "Last-Event-ID": "v1.topic-A.0-0-0"}
    with serving(app) as s:
        clients = [s.open("/v2/alerts/stream", old) for _ in range(8)]
        assert {c.status for c in clients} == {200}
        ninth = s.open("/v2/alerts/stream", old)
        assert ninth.status == 503 and ninth.response.headers["retry-after"] == "5"
        assert json.loads(ninth.response.read())["error"]["code"] == "too_many_replays"
        assert app.state.alert_streams.active == 8
        topic.hold_replays = False
        for c in clients:
            ids = [c.event()["id"] for _ in range(31)]
            assert ids[0] == "v1.topic-A.0-0-0" and ids[-1] == "v1.topic-A.10-10-10"
        for c in [*clients, ninth]:
            c.close()


@pytest.mark.parametrize("text", ["garbage", "-1", "v1.x", "9" * 30, "v1.t." + "1-" * 600 + "1"])
def test_garbage_in_the_query_is_422_in_replicated_mode(text: str) -> None:
    app, _ = cursors(AlertTopic())
    with TestClient(app, headers=H) as c:
        r = c.get("/v2/alerts/stream", params={"last_event_id": text})
        assert r.status_code == 422 and r.json()["error"]["code"] == "validation_error"


def test_alerts_have_cursors_and_no_seq_in_replicated_mode() -> None:
    topic = AlertTopic()
    topic.fill(3)
    app, _ = cursors(topic)
    with TestClient(app, headers=H) as c:
        body = c.get("/v2/alerts").json()
    assert set(body) == {"alerts", "latest_cursor"}
    assert body["latest_cursor"] == body["alerts"][-1]["cursor"] == "v1.topic-A.1-1-1"
    assert not any("seq" in a for a in body["alerts"])


def test_alerts_that_were_not_read_yet_are_503_not_an_empty_list() -> None:
    topic = AlertTopic()
    topic.topic_id = None
    app, _ = cursors(topic, start_timeout_s=0.05)
    with TestClient(app, headers=H) as c:
        for path in ("/v2/alerts", "/v2/alerts/stream"):
            r = c.get(path, headers={"Accept-Language": "es"})
            assert r.status_code == 503 and r.headers["retry-after"] == "5"
            assert r.json()["error"]["code"] == "alerts_unavailable"
            assert "todavía" in r.json()["error"]["message"]


def test_shutdown_ends_a_replay() -> None:
    topic = AlertTopic()
    topic.fill(30)
    topic.hold_replays = True
    app, _ = cursors(topic, alert_buffer=3)
    with serving(app) as s:
        sse = s.open("/v2/alerts/stream", {**H, "Last-Event-ID": "v1.topic-A.0-0-0"})
        assert sse.event() == {"id": "v1.topic-A.0-0-0"}
        assert s.stop() < 5
        assert sse.event() == {}
        wait_until(lambda: not topic.replays)
        sse.close()

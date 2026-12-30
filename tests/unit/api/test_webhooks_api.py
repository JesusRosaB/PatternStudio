from __future__ import annotations

import json
import logging
import socket
import threading
import time
from collections.abc import Iterator, Mapping
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.alerts import AlertBuffer, Subscription
from patternstudio.api.app import create_app
from patternstudio.api.settings import Settings
from patternstudio.api.webhooks import MAX_REGISTRATIONS, WebhookRegistry

from ..timing import within
from .conftest import TOKEN
from .live_rules import threshold
from .serving import H, wait_until

URL = "https://hooks.example.com:8443/secret-path?key=secret-query"


def public(host: str, port: Any, *args: Any, **kw: Any) -> list[Any]:
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))]


class Recorder:
    def __init__(self, status: int = 200) -> None:
        self.status = status
        self.calls: list[tuple[str, dict[str, str], dict[str, Any]]] = []

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes, timeout: float) -> int:
        self.calls.append((url, dict(headers), json.loads(body)))
        return self.status


def mk(registry: WebhookRegistry | None = None, **kw: Any) -> TestClient:
    if registry is None:
        registry = WebhookRegistry(resolver=public, sender=Recorder())
    app = create_app(Settings(tokens=(TOKEN,), **kw), webhooks=registry)
    return TestClient(app, raise_server_exceptions=False, headers=H)


@pytest.fixture
def recorder() -> Recorder:
    return Recorder()


@pytest.fixture
def c(recorder: Recorder) -> Iterator[TestClient]:
    with mk(WebhookRegistry(resolver=public, sender=recorder)) as client:
        yield client


def add(c: TestClient, **body: Any) -> dict[str, Any]:
    r = c.post("/v2/webhooks", json={"url": URL, **body})
    assert r.status_code == 201, r.text
    return dict(r.json())


def put_rule(c: TestClient, *docs: dict[str, Any]) -> None:
    for doc in docs:
        assert c.post("/v2/rules", json=doc).status_code == 201


def send(c: TestClient, *values: Any) -> None:
    r = c.post("/v2/events", json={"events": [{"t": v} for v in values]})
    assert r.status_code == 202 and r.json()["rejected"] == []


def test_webhook_secret_headers_not_returned(
    c: TestClient, recorder: Recorder, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    recorder.status = 404
    made = c.post(
        "/v2/webhooks",
        json={"url": URL, "headers": {"X-Key": "secret-value"}, "description": "ops"},
    )
    assert made.status_code == 201
    doc = made.json()
    assert made.headers["location"] == f"/v2/webhooks/{doc['id']}"
    assert doc["id"].startswith("wh_") and len(doc["id"]) == 15
    assert doc["url"] == "https://hooks.example.com:8443/..."
    assert doc["header_names"] == ["X-Key"] and doc["rule_ids"] == []
    assert doc["description"] == "ops" and doc["created_at_ms"] > 0
    assert doc["stats"] == {
        "sent": 0,
        "dropped_overflow": 0,
        "dropped_client_error": 0,
        "dropped_failed": 0,
        "dropped_blocked": 0,
        "queue_depth": 0,
    }
    put_rule(c, threshold())
    send(c, 50)
    one = f"/v2/webhooks/{doc['id']}"
    wait_until(lambda: c.get(one).json()["stats"]["dropped_client_error"] == 1)
    assert recorder.calls[0][0] == URL and recorder.calls[0][1]["X-Key"] == "secret-value"
    everything = made.text + c.get(one).text + c.get("/v2/webhooks").text + caplog.text
    assert "secret" not in everything
    assert doc["id"] in caplog.text


def test_a_webhook_over_http_is_taken_with_a_warning(
    c: TestClient, caplog: pytest.LogCaptureFixture
) -> None:
    """Its alerts and header values travel unencrypted; deliveries are not signed either."""
    caplog.set_level(logging.WARNING)
    add(c)  # https
    assert not [r for r in caplog.records if "http://" in r.getMessage()]
    plain = c.post(
        "/v2/webhooks",
        json={"url": "http://hooks.example.com/in", "headers": {"X-Key": "value-1"}},
    )
    assert plain.status_code == 201
    [line] = [r.getMessage() for r in caplog.records if "http://" in r.getMessage()]
    assert plain.json()["id"] in line and "unencrypted" in line
    assert "value-1" not in caplog.text and "hooks.example.com" not in caplog.text


def test_list_get_delete(c: TestClient) -> None:
    a, b = add(c), add(c)
    assert [w["id"] for w in c.get("/v2/webhooks").json()["webhooks"]] == [a["id"], b["id"]]
    assert c.get(f"/v2/webhooks/{a['id']}").json() == a
    assert c.delete(f"/v2/webhooks/{a['id']}").status_code == 204
    for r in (c.get(f"/v2/webhooks/{a['id']}"), c.delete(f"/v2/webhooks/{a['id']}")):
        assert r.status_code == 404 and r.json()["error"]["code"] == "webhook_not_found"
    assert [w["id"] for w in c.get("/v2/webhooks").json()["webhooks"]] == [b["id"]]


def test_delete_and_shutdown_stop_the_threads() -> None:
    def threads(wid: str) -> int:
        return sum(wid in t.name for t in threading.enumerate())

    with mk() as c:
        a, b = add(c)["id"], add(c)["id"]
        assert threads(a) == threads(b) == 1
        c.delete(f"/v2/webhooks/{a}")
        wait_until(lambda: threads(a) == 0)
        assert threads(b) == 1
    wait_until(lambda: threads(b) == 0)
    assert not any(t.name == "patternstudio-webhook-dispatch" for t in threading.enumerate())


def test_webhook_limit_409(c: TestClient) -> None:
    ids = [add(c)["id"] for _ in range(20)]
    r = c.post("/v2/webhooks", json={"url": URL})
    assert r.status_code == 409 and r.json()["error"]["code"] == "webhook_limit"
    c.delete(f"/v2/webhooks/{ids[0]}")
    add(c)


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"url": 5},
        {"url": "https://a.example/" + "x" * 2048},
        {"headers": {f"X-{i}": "secret" for i in range(11)}},
        {"headers": {"X Y": "secret"}},
        {"headers": {"X" * 65: "secret"}},
        {"headers": {"X-A": "secret" * 200}},
        {"headers": {"X-A": "secret\r\nX-B: 1"}},
        {"headers": {"X-A": "secret\n"}},
        {"headers": {"Host": "secret"}},
        {"headers": {"X-A": 1}},
        {"rule_ids": ["bad id"]},
        {"rule_ids": ["r"] * 101},
        {"description": "d" * 201},
        {"unknown": 1},
        {"url": "ftp://a.example/secret"},
        {"url": "http://127.0.0.1/secret"},
        {"url": "http://localhost/secret"},
        {"url": "http://secret:pw@a.example/"},
    ],
)
def test_validation_422_without_echoing_values(c: TestClient, body: dict[str, Any]) -> None:
    r = c.post("/v2/webhooks", json={"url": URL, **body} if body else {})
    assert r.status_code == 422, r.text
    assert "secret" not in r.text
    assert c.get("/v2/webhooks").json() == {"webhooks": []}


def test_webhooks_need_a_token_in_the_header(c: TestClient) -> None:
    c.headers.pop("Authorization")
    for method, path in (
        ("POST", "/v2/webhooks"),
        ("GET", "/v2/webhooks"),
        ("GET", "/v2/webhooks/wh_0"),
        ("DELETE", "/v2/webhooks/wh_0"),
    ):
        for query in ("", f"?token={TOKEN}"):
            assert c.request(method, path + query).status_code == 401


def test_rule_ids_filter(c: TestClient, recorder: Recorder) -> None:
    everything, only_b = add(c)["id"], add(c, rule_ids=["b"])["id"]
    put_rule(c, threshold("a", 30), threshold("b", 100))
    send(c, 50, 500)

    def sent(wid: str) -> int:
        return int(c.get(f"/v2/webhooks/{wid}").json()["stats"]["sent"])

    wait_until(lambda: sent(everything) == 3 and sent(only_b) == 1)


def test_rebinding_after_registration_is_blocked_at_send() -> None:
    answers = {"ip": "93.184.216.34"}

    def resolver(host: str, port: Any, *args: Any, **kw: Any) -> list[Any]:
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (answers["ip"], port))]

    recorder = Recorder()
    with mk(WebhookRegistry(resolver=resolver, sender=recorder)) as c:
        wid = add(c)["id"]
        put_rule(c, threshold())
        answers["ip"] = "169.254.169.254"
        send(c, 50)
        wait_until(lambda: c.get(f"/v2/webhooks/{wid}").json()["stats"]["dropped_blocked"] == 1)
    assert recorder.calls == []


class _Endpoint:
    def __init__(self, delay_s: float = 0) -> None:
        self.bodies: list[dict[str, Any]] = []
        self.entered = threading.Event()
        self.release = threading.Event()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers["Content-Length"]))
                outer.entered.set()
                outer.release.wait(delay_s)
                outer.bodies.append(json.loads(body))
                try:
                    self.send_response(204)
                    self.end_headers()
                except OSError:
                    pass

            def log_message(self, format: str, *args: Any) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/in"
        threading.Thread(target=self.server.serve_forever, args=(0.02,), daemon=True).start()

    def close(self) -> None:
        self.release.set()
        self.server.shutdown()
        self.server.server_close()


def test_webhook_receives_alert_from_ingest() -> None:
    endpoint = _Endpoint()
    try:
        app = create_app(Settings(tokens=(TOKEN,), allow_private_webhooks=True))
        with TestClient(app, headers=H) as c:
            add(c, url=endpoint.url)
            put_rule(c, threshold())
            send(c, 50, 60)
            wait_until(lambda: len(endpoint.bodies) == 2)
            sent = [alert | {"cursor": str(alert["seq"])} for alert in endpoint.bodies]
            assert sent == c.get("/v2/alerts").json()["alerts"]
    finally:
        endpoint.close()


def test_hung_endpoint_does_not_slow_ingest_and_overflow_is_counted() -> None:
    endpoint = _Endpoint(delay_s=20)
    try:
        registry = WebhookRegistry(allow_private=True, queue_size=50)
        with mk(registry) as c:
            wid = add(c, url=endpoint.url)["id"]
            put_rule(c, threshold())

            def stats() -> dict[str, int]:
                return dict(c.get(f"/v2/webhooks/{wid}").json()["stats"])

            send(c, 50)
            wait_until(lambda: endpoint.entered.is_set())  # it holds this one, the rest must queue
            started = time.monotonic()
            for _ in range(5):
                send(c, *[50] * 100)
            assert within(time.monotonic() - started, 4)
            wait_until(lambda: stats()["dropped_overflow"] == 450)
            assert stats()["queue_depth"] == 50
            leaving = time.monotonic()
        assert within(time.monotonic() - leaving, 4)  # shutdown is bounded as well
    finally:
        endpoint.close()


def test_dispatcher_that_fell_behind_catches_up_from_the_ring() -> None:
    recorder = Recorder()
    registry = WebhookRegistry(resolver=public, sender=recorder)
    buf = AlertBuffer(5000, subscriber_queue=1)
    registry.start(buf)
    registry.add(URL)
    for n in range(500):
        buf.publish({"rule_id": "r", "ts_ms": n})
    registry.stop()
    assert [body["seq"] for _, _, body in recorder.calls] == list(range(1, 501))
    assert buf.subscribers_dropped > 0 and buf.subscriber_count == 0


def test_private_webhooks_setting_reaches_the_default_registry() -> None:
    for allowed, status in ((False, 422), (True, 201)):
        app = create_app(Settings(tokens=(TOKEN,), allow_private_webhooks=allowed))
        with TestClient(app, headers=H) as c:
            r = c.post("/v2/webhooks", json={"url": "http://127.0.0.1:9/x"})
            assert r.status_code == status


def test_no_false_missed_warning_for_an_alert_published_while_starting(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class Racing(AlertBuffer):
        def subscribe(self) -> Subscription:
            self.publish({"rule_id": "r", "ts_ms": 1})
            return super().subscribe()

    recorder = Recorder()
    registry = WebhookRegistry(resolver=public, sender=recorder)
    buf = Racing(10)
    registry.start(buf)
    registry.add(URL)
    buf.publish({"rule_id": "r", "ts_ms": 2})
    registry.stop()
    assert [body["seq"] for _, _, body in recorder.calls] == [2]
    assert "missed" not in caplog.text


@pytest.mark.parametrize("enabled", [False, True])
def test_env_proxy_setting_reaches_the_sender(
    enabled: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    endpoint, proxy = _Endpoint(), _Endpoint()
    monkeypatch.setenv("HTTP_PROXY", proxy.url.removesuffix("/in"))
    monkeypatch.delenv("NO_PROXY", raising=False)
    monkeypatch.delenv("no_proxy", raising=False)
    settings = Settings(tokens=(TOKEN,), allow_private_webhooks=True, webhook_use_env_proxy=enabled)
    try:
        with TestClient(create_app(settings), headers=H) as c:
            add(c, url=endpoint.url)
            put_rule(c, threshold())
            send(c, 50)
            wait_until(lambda: len(endpoint.bodies) + len(proxy.bodies) == 1)
        assert len(proxy.bodies) == enabled
    finally:
        endpoint.close()
        proxy.close()


def test_env_proxy_setting_from_env() -> None:
    assert Settings.from_env({}).webhook_use_env_proxy is False
    env = {"PATTERNSTUDIO_API_WEBHOOK_USE_ENV_PROXY": "1"}
    assert Settings.from_env(env).webhook_use_env_proxy is True


def test_registrations_that_wait_for_dns_leave_room_for_other_requests() -> None:
    release = threading.Event()
    waiting = threading.Semaphore(0)

    def slow(host: str, port: Any, *args: Any, **kw: Any) -> list[Any]:
        waiting.release()
        assert release.wait(30)
        return public(host, port)

    client = mk(WebhookRegistry(resolver=slow, sender=Recorder()))
    statuses: list[int] = []

    def register() -> None:
        statuses.append(client.post("/v2/webhooks", json={"url": URL}).status_code)

    threads = [threading.Thread(target=register) for _ in range(MAX_REGISTRATIONS)]
    try:
        for t in threads:
            t.start()
        for _ in threads:
            assert waiting.acquire(timeout=30)
        r = client.post("/v2/webhooks", json={"url": URL})
        assert (r.status_code, r.json()["error"]["code"]) == (429, "busy")
        assert r.headers["Retry-After"] == "1"
    finally:
        release.set()
        for t in threads:
            t.join(30)
    assert statuses == [201] * MAX_REGISTRATIONS
    assert client.post("/v2/webhooks", json={"url": URL}).status_code == 201  # the slots are free

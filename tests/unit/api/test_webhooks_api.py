from __future__ import annotations

import json
import logging
import re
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
from patternstudio.api.config_records import WebhookDefinition
from patternstudio.api.settings import Settings
from patternstudio.api.webhooks import MAX_REGISTRATIONS, WebhookRegistry
from patternstudio.sdk import verify_webhook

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
    for secret in ("secret-value", "secret-path", "secret-query", doc["secret"]):
        assert secret not in everything.replace(f'"secret":"{doc["secret"]}"', "", 1)
    assert doc["id"] in caplog.text


def test_a_webhook_over_http_is_taken_with_a_warning(caplog: pytest.LogCaptureFixture) -> None:
    """Only with the setting beyond loopback (D5): its alerts and header values travel
    unencrypted."""
    caplog.set_level(logging.WARNING)
    with mk(WebhookRegistry(resolver=public, sender=Recorder(), allow_http=True)) as c:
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
    assert c.get(f"/v2/webhooks/{a['id']}").json() == {k: v for k, v in a.items() if k != "secret"}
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
    assert all("PatternStudio-Signature" in headers for _, headers, _ in recorder.calls)  # stop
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


# ----------------------------------------------------------------------- signatures (R16, D5)


class RawRecorder(Recorder):
    """Also the bytes of each body, as they were sent."""

    def __init__(self, status: int = 200) -> None:
        super().__init__(status)
        self.raw: list[bytes] = []

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes, timeout: float) -> int:
        self.raw.append(body)
        return super().__call__(url, headers, body, timeout)


def test_secret_returned_once(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    recorder = RawRecorder()
    with mk(WebhookRegistry(resolver=public, sender=recorder)) as c:
        created = add(c)
        secret = created["secret"]
        assert re.fullmatch(r"whsec_[A-Za-z0-9_-]{43}", secret)
        get_one = c.get(f"/v2/webhooks/{created['id']}").json()
        assert "secret" not in get_one and get_one["signed"] is True
        listed = c.get("/v2/webhooks").json()["webhooks"]
        assert [w["id"] for w in listed] == [created["id"]] and "secret" not in listed[0]
        assert {k: v for k, v in created.items() if k != "secret"} == get_one
        put_rule(c, threshold())
        send(c, 50)
        wait_until(lambda: len(recorder.calls) == 1)
        _, headers, alert = recorder.calls[0]
        assert verify_webhook(secret, headers, recorder.raw[0]) == alert["match_id"]
        assert headers["Idempotency-Key"] == headers["PatternStudio-Match-Id"] == alert["match_id"]
        assert headers["PatternStudio-Delivery-Attempt"] == "1"
        assert secret not in c.get("/v2/webhooks").text + c.get("/v2/metrics").text
    assert secret not in caplog.text


@pytest.mark.parametrize(
    "url, allowed",
    [
        ("http://192.0.2.1/x", False),
        ("http://127.0.0.1:9/x", True),
        ("https://192.0.2.1/x", True),
        ("http://[::1]:9/x", True),
        ("http://localhost:9/x", True),
        ("http://hooks.example.com/x", False),
        ("http://10.0.0.1/x", False),
    ],
)
def test_http_targets(url: str, allowed: bool) -> None:
    def resolver(host: str, port: Any, *args: Any, **kw: Any) -> list[Any]:
        address = {"localhost": "127.0.0.1"}.get(host, "93.184.216.34")
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (address, port))]

    with mk(WebhookRegistry(resolver=resolver, sender=Recorder(), allow_private=True)) as c:
        r = c.post("/v2/webhooks", json={"url": url})
        status, code = r.status_code, r.json().get("error", {}).get("code")
        assert (status == 201) is allowed and (allowed or code == "webhook_http_refused")
        if not allowed:
            assert status == 422 and "PATTERNSTUDIO_API_WEBHOOK_ALLOW_HTTP" in r.text
            spanish = c.post("/v2/webhooks", json={"url": url}, headers={"Accept-Language": "es"})
            assert "PATTERNSTUDIO_API_WEBHOOK_ALLOW_HTTP" in spanish.text
            assert "http://" in spanish.json()["error"]["message"]
            assert spanish.json()["error"]["message"] != r.json()["error"]["message"]


def test_http_beyond_loopback_with_the_setting() -> None:
    assert Settings.from_env({}).webhook_allow_http is False
    env = {"PATTERNSTUDIO_API_WEBHOOK_ALLOW_HTTP": "true"}
    assert Settings.from_env(env).webhook_allow_http is True
    for allowed, status in ((False, 422), (True, 201)):
        settings = Settings(
            tokens=(TOKEN,), allow_private_webhooks=True, webhook_allow_http=allowed
        )
        with TestClient(create_app(settings), headers=H) as c:
            assert c.post("/v2/webhooks", json={"url": "http://10.0.0.1/x"}).status_code == status


def test_a_name_that_turns_away_from_loopback_is_blocked_at_send() -> None:
    answers = {"ip": "127.0.0.1"}

    def resolver(host: str, port: Any, *args: Any, **kw: Any) -> list[Any]:
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (answers["ip"], port))]

    recorder = Recorder()
    registry = WebhookRegistry(resolver=resolver, sender=recorder, allow_private=True)
    with mk(registry) as c:
        wid = add(c, url="http://receiver.test:9/in")["id"]
        put_rule(c, threshold())
        answers["ip"] = "10.1.2.3"
        send(c, 50)
        wait_until(lambda: c.get(f"/v2/webhooks/{wid}").json()["stats"]["dropped_blocked"] == 1)
    assert recorder.calls == []


def metric(c: TestClient, name: str) -> float:
    [value] = [
        float(line.split()[-1])
        for line in c.get("/v2/metrics").text.splitlines()
        if line.split(" ")[0] == name
    ]
    return value


def test_failed_reads_of_the_alert_log_are_a_metric() -> None:
    registry = WebhookRegistry(resolver=public, sender=RawRecorder())
    with mk(registry) as c:
        assert metric(c, "patternstudio_webhook_log_read_failures_total") == 0
        registry.log_read_failures = 3
        assert metric(c, "patternstudio_webhook_log_read_failures_total") == 3


def test_webhook_without_secret_is_counted_and_unsigned() -> None:
    recorder = RawRecorder()
    registry = WebhookRegistry(resolver=public, sender=recorder)
    with mk(registry) as c:
        assert metric(c, "patternstudio_webhooks_unsigned") == 0
        signed = add(c, url="https://hooks.example.com/signed")
        unsigned = WebhookDefinition("wh_old", "https://hooks.example.com/old", {}, (), "", 1)
        registry.register(unsigned)
        gauge = metric(c, "patternstudio_webhooks_unsigned")
        assert c.get("/v2/webhooks/wh_old").json()["signed"] is False
        put_rule(c, threshold())
        send(c, 50)
        wait_until(lambda: len(recorder.calls) == 2)
    delivered = {
        url.rsplit("/", 1)[1]: (headers, raw)
        for (url, headers, _), raw in zip(recorder.calls, recorder.raw, strict=True)
    }
    delivered_headers, _ = delivered["old"]
    assert gauge == 1 and "PatternStudio-Signature" not in delivered_headers
    assert delivered_headers["PatternStudio-Delivery-Attempt"] == "1"
    assert delivered_headers["Idempotency-Key"]
    headers, raw = delivered["signed"]
    assert verify_webhook(signed["secret"], headers, raw)


def test_rotation(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    writer = "ops:read+write:a-write-token-of-tests"
    recorder = RawRecorder()
    registry = WebhookRegistry(resolver=public, sender=recorder)
    app = create_app(Settings(tokens=(TOKEN, writer)), webhooks=registry)
    with TestClient(app, raise_server_exceptions=False, headers=H) as c:
        created = add(c)
        old, path = created["secret"], f"/v2/webhooks/{created['id']}/secret"
        refused = c.post(path, headers={"Authorization": "Bearer a-write-token-of-tests"})
        assert refused.status_code == 403
        before = time.time_ns() // 1_000_000
        r = c.post(path)
        after = time.time_ns() // 1_000_000
        assert r.status_code == 200, r.text
        new = r.json()["secret"]
        assert set(r.json()) == {"secret", "previous_valid_until_ms"}
        assert re.fullmatch(r"whsec_[A-Za-z0-9_-]{43}", new) and new != old
        until = r.json()["previous_valid_until_ms"]
        assert before + 86_400_000 <= until <= after + 86_400_000
        assert "secret" not in c.get(f"/v2/webhooks/{created['id']}").json()
        put_rule(c, threshold())
        send(c, 50)
        wait_until(lambda: len(recorder.calls) == 1)
        headers, raw = recorder.calls[0][1], recorder.raw[0]
        assert headers["PatternStudio-Signature"].count("sha256=") == 2
        assert verify_webhook(new, headers, raw) == verify_webhook(old, headers, raw)
        missing = c.post("/v2/webhooks/wh_000000000000/secret")
        assert (missing.status_code, missing.json()["error"]["code"]) == (404, "webhook_not_found")
    assert old not in caplog.text and new not in caplog.text


def test_rotation_of_an_unsigned_webhook() -> None:
    recorder = RawRecorder()
    registry = WebhookRegistry(resolver=public, sender=recorder)
    with mk(registry) as c:
        registry.register(WebhookDefinition("wh_old", URL, {}, (), "", 1))
        before = time.time_ns() // 1_000_000
        r = c.post("/v2/webhooks/wh_old/secret")
        assert r.status_code == 200
        assert before <= r.json()["previous_valid_until_ms"] <= time.time_ns() // 1_000_000
        assert metric(c, "patternstudio_webhooks_unsigned") == 0
        put_rule(c, threshold())
        send(c, 50)
        wait_until(lambda: len(recorder.calls) == 1)
        headers, raw = recorder.calls[0][1], recorder.raw[0]
        assert headers["PatternStudio-Signature"].count("sha256=") == 1
        assert verify_webhook(r.json()["secret"], headers, raw)


def test_a_signed_webhook_deleted_while_its_alert_waits_is_not_sent_unsigned() -> None:
    """Gone from the registry before its sender took the alert: nothing unsigned goes out."""
    recorder = RawRecorder()
    registry = WebhookRegistry(resolver=public, sender=recorder)
    with mk(registry) as c:
        wid = add(c)["id"]
        webhook = registry.get(wid)
        with registry._lock:
            del registry._webhooks[wid]  # what remove() does first
        webhook.sender.submit_bytes(b'{"match_id":"m1"}', "m1")
        wait_until(lambda: webhook.sender.stats()["queue_depth"] == 0)
        webhook.sender.close(5)
        assert webhook.sender.stats()["sent"] == 0
    assert recorder.calls == []

from __future__ import annotations

import json
import logging
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from patternstudio.engine.match import Match
from patternstudio.runtime.contracts import Sink
from patternstudio.runtime.serialize import match_to_json
from patternstudio.runtime.webhook import Endpoint, WebhookSender, WebhookSink
from patternstudio.runtime.webhook_http import parse_target, post_json

from ..timing import within

URL = "https://hooks.example.com/secret-path?key=secret-query"


def match(n: int = 1) -> Match:
    return Match("r", "rule r", "high", n, ("k",), {"e": [{"t": n}]}, {}, {"e": [n]}, (f"x:0:{n}",))


def wait_until(cond: Callable[[], bool], timeout_s: float = 30.0) -> None:
    end = time.monotonic() + timeout_s
    while not cond():
        assert time.monotonic() < end, "condition not reached"
        time.sleep(0.005)


class FakeSender:
    """Answers the scripted statuses, then 200; an ``OSError`` entry is raised."""

    def __init__(self, *script: int | Exception) -> None:
        self.script = list(script)
        self.calls: list[tuple[str, dict[str, str], bytes, float]] = []

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes, timeout: float) -> int:
        self.calls.append((url, dict(headers), body, timeout))
        step = self.script.pop(0) if self.script else 200
        if isinstance(step, Exception):
            raise step
        return step


class Gate:
    """A sender that blocks until released."""

    def __init__(self) -> None:
        self.entered = threading.Event()
        self.release = threading.Event()
        self.bodies: list[bytes] = []

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes, timeout: float) -> int:
        self.entered.set()
        self.release.wait(20)
        self.bodies.append(body)
        return 200


def test_webhook_posts_match_json_with_headers() -> None:
    fake = FakeSender()
    sink = WebhookSink(URL, headers={"X-Key": "v"}, timeout_s=2.5, sender=fake)
    assert isinstance(sink, Sink)
    sink.emit(match())
    sink.close()
    [(url, headers, body, timeout)] = fake.calls
    assert url == URL and timeout == 2.5
    assert headers == {
        "Content-Type": "application/json",
        "X-Key": "v",
        "PatternStudio-Delivery-Attempt": "1",
    }
    sent = json.loads(body)
    assert abs(sent.pop("emitted_at_ms") - time.time() * 1000) < 60_000
    assert sent == json.loads(match_to_json(match()))
    assert sink.stats()["sent"] == 1


def test_webhook_retries_5xx_then_succeeds() -> None:
    fake, delays = FakeSender(500, 429, 408, OSError("boom")), list[float]()
    sink = WebhookSink(URL, sender=fake, max_retries=4, backoff_s=0.5, sleep=delays.append)
    sink.emit(match())
    wait_until(lambda: sink.stats()["sent"] == 1)
    assert len(fake.calls) == 5
    assert delays == [0.5, 1.0, 2.0, 4.0]
    sink.close()


def test_retries_are_bounded_and_the_next_payload_is_still_sent() -> None:
    fake = FakeSender(503, 503, 503)
    sink = WebhookSink(URL, sender=fake, max_retries=2, sleep=lambda _: None)
    sink.emit(match(1))
    sink.emit(match(2))
    sink.close()
    assert len(fake.calls) == 4
    assert sink.stats()["dropped_failed"] == 1 and sink.stats()["sent"] == 1


@pytest.mark.parametrize("status", [301, 307, 400, 401, 404, 410])
def test_webhook_drops_4xx_and_counts(status: int) -> None:
    fake = FakeSender(status)
    sink = WebhookSink(URL, sender=fake)
    sink.emit(match())
    sink.close()
    assert len(fake.calls) == 1
    assert sink.stats()["dropped_client_error"] == 1 and sink.stats()["sent"] == 0


@pytest.mark.parametrize("error", [RuntimeError("secret-text"), ValueError("secret-text")])
def test_a_sender_that_raises_anything_does_not_kill_the_worker(
    error: Exception, caplog: pytest.LogCaptureFixture
) -> None:
    fake = FakeSender(error)
    sink = WebhookSink(URL, sender=fake)
    sink.emit(match(1))
    sink.emit(match(2))
    sink.close()
    assert sink.stats()["dropped_failed"] == 1 and sink.stats()["sent"] == 1
    assert "secret" not in caplog.text


def test_webhook_queue_full_drops_oldest_never_blocks_emit() -> None:
    gate = Gate()
    sink = WebhookSink(URL, sender=gate, queue_size=10)
    sink.emit(match(0))
    assert gate.entered.wait(5)
    started = time.monotonic()
    for n in range(1, 501):
        sink.emit(match(n))
    assert within(time.monotonic() - started, 1.0)
    assert sink.stats()["dropped_overflow"] == 490 and sink.stats()["queue_depth"] == 10
    gate.release.set()
    sink.close()
    assert [json.loads(b)["ts_ms"] for b in gate.bodies] == [0, *range(491, 501)]


def test_queue_is_bounded_by_bytes_too() -> None:
    gate = Gate()
    s = WebhookSender(URL, sender=gate, max_queue_bytes=1000)
    s.submit_bytes(b"first")
    assert gate.entered.wait(5)
    for _ in range(5):
        s.submit_bytes(b"x" * 400)
    assert s.stats()["queue_depth"] == 2 and s.stats()["dropped_overflow"] == 3
    s.submit_bytes(b"y" * 5000)  # alone over the bound: kept, it is the newest
    assert s.stats()["queue_depth"] == 1
    gate.release.set()
    s.close()
    assert gate.bodies == [b"first", b"y" * 5000]


def test_close_drains_within_bound() -> None:
    fake = FakeSender()
    sink = WebhookSink(URL, sender=fake)
    for n in range(50):
        sink.emit(match(n))
    sink.close()
    assert len(fake.calls) == 50 and not sink.alive
    sink.close()  # idempotent
    sink.emit(match())
    assert sink.stats()["dropped_failed"] == 1 and sink.stats()["queue_depth"] == 0


def test_close_gives_up_at_the_bound_and_counts_what_is_lost() -> None:
    gate = Gate()
    sink = WebhookSink(URL, sender=gate)
    for n in range(5):
        sink.emit(match(n))
    assert gate.entered.wait(5)
    started = time.monotonic()
    sink.close(timeout_s=0.2)
    assert within(time.monotonic() - started, 1.5)
    assert sink.stats()["dropped_failed"] == 4 and sink.stats()["queue_depth"] == 0
    gate.release.set()
    wait_until(lambda: not sink.alive)


def test_close_interrupts_the_backoff() -> None:
    fake = FakeSender(*[500] * 10)
    sink = WebhookSink(URL, sender=fake, backoff_s=25)
    sink.emit(match())
    wait_until(lambda: len(fake.calls) == 1)
    started = time.monotonic()
    sink.close(timeout_s=0.1)
    wait_until(lambda: not sink.alive)
    assert within(time.monotonic() - started, 2)
    assert sink.stats()["dropped_failed"] == 1


def test_resolve_hook_runs_before_every_attempt_and_can_block() -> None:
    fake, seen = FakeSender(500), list[str]()

    def resolve(url: str) -> list[str]:
        seen.append(url)
        if len(seen) > 1:
            raise ValueError("now private")
        return ["93.184.216.34"]

    s = WebhookSender(URL, sender=fake, resolve=resolve, sleep=lambda _: None)
    s.submit_bytes(b"{}")
    s.close()
    assert seen == [URL, URL] and len(fake.calls) == 1
    assert s.stats()["dropped_blocked"] == 1 and s.stats()["dropped_failed"] == 0


def test_extra_headers_of_one_request_win() -> None:
    seen: list[dict[str, str]] = []

    def sender(url: str, headers: Any, body: bytes, timeout: float) -> int:
        seen.append(dict(headers))
        return 204

    endpoint = Endpoint("http://h/x", {"idempotency-key": "mine", "X-A": "1"}, sender=sender)
    assert endpoint.post(b"{}", {"Idempotency-Key": "m1"}) == 204
    assert endpoint.post(b"{}") == 204
    kept = {"Content-Type": "application/json", "X-A": "1"}
    assert seen == [kept | {"Idempotency-Key": "m1"}, kept | {"idempotency-key": "mine"}]
    assert "http" not in repr(endpoint) and "mine" not in repr(endpoint)


def test_resolve_failure_is_retried() -> None:
    answers: list[Any] = [OSError("dns down"), ["93.184.216.34"]]

    def resolve(url: str) -> list[str]:
        a = answers.pop(0)
        if isinstance(a, Exception):
            raise a
        return list(a)

    s = WebhookSender(URL, sender=FakeSender(), resolve=resolve, sleep=lambda _: None)
    s.submit_bytes(b"{}")
    s.close()
    assert s.stats()["sent"] == 1


def test_logs_hold_no_path_query_or_header_values(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    fake = FakeSender(404, OSError(f"cannot reach {URL}"))
    sink = WebhookSink(URL, headers={"X-Key": "secret-value"}, sender=fake, max_retries=0)
    sink.emit(match(1))
    sink.emit(match(2))
    sink.close()
    assert "hooks.example.com" in caplog.text and "secret" not in caplog.text
    assert "secret" not in repr(sink)


@pytest.mark.parametrize(
    "headers",
    [
        {"X-A": "a\r\nX-B: b"},
        {"X-A": "a\nb"},
        {"X-A": "\x00"},
        {"X-A": "\u20ac"},
        {"X A": "a"},
        {"": "a"},
        {"Host": "internal"},
        {"content-length": "1"},
        {"Transfer-Encoding": "chunked"},
        {"X-A": "1", "x-a": "2"},
    ],
)
def test_bad_headers_rejected_without_echoing_values(headers: dict[str, str]) -> None:
    with pytest.raises(ValueError, match="header") as err:
        WebhookSender(URL, headers=headers, sender=FakeSender())
    assert "X-B" not in str(err.value)


@pytest.mark.parametrize(
    "url",
    [
        "ftp://example.com/",
        "example.com",
        "http://",
        "http:///x",
        "http://user:pw@example.com/",
        "http://user@example.com/",
        "http://example.com:0/",
        "http://example.com:99999/",
        "http://example.com:x/",
        "http://example.com/a b",
        "http://example.com/a\r\nHost: x",
        "http://example.com\\@internal/",
        "http://ex\u00e4mple.com/",
        "http://[::1/",
        "http://%6cocalhost/",
        "",
    ],
)
def test_bad_urls_rejected(url: str) -> None:
    with pytest.raises(ValueError):
        parse_target(url)


def test_parse_target() -> None:
    t = parse_target("HTTPS://Example.com?a=1#frag")
    assert (t.scheme, t.host, t.port, t.path) == ("https", "example.com", 443, "/?a=1")
    v6 = parse_target("http://[2001:DB8::1]:8080/x")
    assert (v6.host, v6.port, v6.path) == ("2001:db8::1", 8080, "/x")


@pytest.mark.parametrize(
    "kw",
    [
        {"timeout_s": 0},
        {"timeout_s": float("nan")},
        {"queue_size": 0},
        {"max_retries": -1},
        {"backoff_s": -1},
    ],
)
def test_bad_arguments_rejected(kw: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        WebhookSender(URL, sender=FakeSender(), **kw)


# ------------------------------------------------------- the real transport, over loopback
class Receiver:
    def __init__(self) -> None:
        self.requests: list[tuple[str, dict[str, str], bytes]] = []
        self.status = 200
        self.location: str | None = None
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers["Content-Length"]))
                outer.requests.append((self.path, dict(self.headers.items()), body))
                self.send_response(outer.status)
                if outer.location is not None:
                    self.send_header("Location", outer.location)
                self.send_header("Content-Length", "0")
                self.end_headers()

            do_GET = do_POST

            def log_message(self, format: str, *args: Any) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = int(self.server.server_address[1])
        threading.Thread(target=self.server.serve_forever, args=(0.02,), daemon=True).start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def receiver(monkeypatch: pytest.MonkeyPatch) -> Iterator[Receiver]:
    for name in ("http_proxy", "https_proxy", "all_proxy", "no_proxy"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.upper(), raising=False)
    r = Receiver()
    yield r
    r.close()


def test_default_transport_posts_and_reports_the_status(receiver: Receiver) -> None:
    url = f"http://127.0.0.1:{receiver.port}/in?q=1"
    sink = WebhookSink(url, headers={"X-Key": "v"})
    sink.emit(match())
    sink.close()
    assert sink.stats()["sent"] == 1
    [(path, headers, body)] = receiver.requests
    assert path == "/in?q=1" and json.loads(body)["match_id"] == match().match_id
    assert headers["Content-Type"] == "application/json" and headers["X-Key"] == "v"
    receiver.status = 503
    assert post_json(url, {}, b"{}", 5) == 503


def test_redirect_not_followed(receiver: Receiver) -> None:
    receiver.status, receiver.location = 302, f"http://127.0.0.1:{receiver.port}/other"
    sink = WebhookSink(f"http://127.0.0.1:{receiver.port}/in")
    sink.emit(match())
    sink.close()
    assert [r[0] for r in receiver.requests] == ["/in"]
    assert sink.stats()["dropped_client_error"] == 1


def test_connects_to_the_given_address_with_the_original_host(receiver: Receiver) -> None:
    # ``hook.invalid`` never resolves: only the pinned address can be used
    url = f"http://hook.invalid:{receiver.port}/in"
    assert post_json(url, {}, b"{}", 5, ["127.0.0.1"]) == 200
    assert receiver.requests[0][1]["Host"] == f"hook.invalid:{receiver.port}"


def test_https_checks_the_certificate_for_the_name_not_the_address(
    receiver: Receiver, monkeypatch: pytest.MonkeyPatch
) -> None:
    names: list[str] = []

    def second_context(*args: Any, **kw: Any) -> Any:
        raise AssertionError("one TLS context per attempt is enough")

    monkeypatch.setattr("ssl._create_default_https_context", second_context)

    class Context:
        def wrap_socket(self, sock: Any, server_hostname: str) -> Any:
            names.append(server_hostname)
            return sock

    monkeypatch.setattr("ssl.create_default_context", Context)
    url = f"https://hook.invalid:{receiver.port}/in"
    assert post_json(url, {}, b"{}", 5, ["127.0.0.1"]) == 200
    assert names == ["hook.invalid"]


def test_https_refuses_an_untrusted_or_plain_endpoint(receiver: Receiver) -> None:
    with pytest.raises(OSError):
        post_json(f"https://127.0.0.1:{receiver.port}/", {}, b"{}", 2)
    assert receiver.requests == []


def test_env_proxy_is_ignored_by_default(
    receiver: Receiver, monkeypatch: pytest.MonkeyPatch
) -> None:
    proxy = Receiver()
    monkeypatch.setenv("HTTP_PROXY", f"http://127.0.0.1:{proxy.port}")
    url = f"http://hook.invalid:{receiver.port}/in"
    try:
        s = WebhookSender(url, resolve=lambda _: ["127.0.0.1"])
        s.submit_bytes(b"{}")
        s.close()
        assert s.stats()["sent"] == 1 and proxy.requests == []
        assert [r[0] for r in receiver.requests] == ["/in"]
        s = WebhookSender(url, resolve=lambda _: ["127.0.0.1"], use_env_proxy=True)
        s.submit_bytes(b"{}")
        s.close()
        assert [r[0] for r in proxy.requests] == [url] and len(receiver.requests) == 1
    finally:
        proxy.close()


def test_env_proxy_when_enabled_still_does_not_follow_redirects(
    receiver: Receiver, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("http_proxy", f"http://127.0.0.1:{receiver.port}")
    receiver.status, receiver.location = 302, "http://other.invalid/"
    status = post_json("http://hook.invalid/in", {"X-Key": "v"}, b"{}", 5, use_env_proxy=True)
    assert status == 302
    assert [r[0] for r in receiver.requests] == ["http://hook.invalid/in"]


def test_connection_refused_is_an_oserror(receiver: Receiver) -> None:
    receiver.close()
    with pytest.raises(OSError):
        post_json(f"http://127.0.0.1:{receiver.port}/", {}, b"{}", 0.5)


@pytest.mark.parametrize("reply", [b"garbage\r\n\r\n", b""])
def test_bad_reply_is_an_oserror(reply: bytes) -> None:
    with _raw_server(lambda c: c.sendall(reply)) as port, pytest.raises(OSError):
        post_json(f"http://127.0.0.1:{port}/", {}, b"{}", 2)


def test_a_dripping_endpoint_cannot_exceed_the_total_timeout() -> None:
    def drip(conn: Any) -> None:
        conn.sendall(b"HTTP/1.1 200 OK\r\n")
        for _ in range(100):
            conn.sendall(b"X")
            time.sleep(0.05)

    with _raw_server(drip) as port:
        started = time.monotonic()
        with pytest.raises(OSError):
            post_json(f"http://127.0.0.1:{port}/", {}, b"{}", 0.4)
        assert within(time.monotonic() - started, 2)


class _raw_server:
    """One-connection TCP server that reads the request, then runs ``reply(conn)``."""

    def __init__(self, reply: Callable[[Any], None]) -> None:
        self.reply = reply

    def __enter__(self) -> int:
        import socket

        self.sock = socket.create_server(("127.0.0.1", 0))
        threading.Thread(target=self._serve, daemon=True).start()
        return int(self.sock.getsockname()[1])

    def _serve(self) -> None:
        try:
            conn, _ = self.sock.accept()
            with conn:
                conn.recv(65536)
                self.reply(conn)
        except OSError:
            pass

    def __exit__(self, *_: object) -> None:
        self.sock.close()


def test_core_webhook_module_is_stdlib_only() -> None:
    code = (
        "import sys, patternstudio.runtime.webhook\n"
        "print([m for m in sys.modules if m.split('.')[0] in "
        "('fastapi', 'starlette', 'httpx', 'requests') or m.startswith('patternstudio.api')])\n"
    )
    out = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=False, timeout=60
    )
    assert out.stdout.strip() == "[]", out.stderr

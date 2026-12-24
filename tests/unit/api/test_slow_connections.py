"""Connections that are silent or slow to send a request must not block the server."""

from __future__ import annotations

import http.client
import socket
import time
from collections.abc import Iterator

import pytest
import uvicorn
from fastapi import FastAPI

from patternstudio.api import __main__ as cli
from patternstudio.api.app import create_app
from patternstudio.api.server import ApiServer
from patternstudio.api.settings import Settings

from .conftest import TOKEN
from .serving import Served, serving, wait_until

HEAD_S, BODY_S, LIMIT = 0.5, 0.7, 5
AUTH = f"Authorization: Bearer {TOKEN}\r\n".encode()


def _server(app: FastAPI, head_s: float = HEAD_S) -> ApiServer:
    config = uvicorn.Config(
        app, log_config=None, lifespan="on", limit_concurrency=LIMIT, timeout_keep_alive=1
    )
    return ApiServer(config, head_timeout_s=head_s, body_timeout_s=BODY_S)


@pytest.fixture
def served() -> Iterator[Served]:
    app = create_app(Settings(tokens=(TOKEN,), sse_heartbeat_s=0.2))
    with serving(app, _server) as s:
        yield s


def _connect(served: Served, data: bytes = b"") -> socket.socket:
    sock = socket.create_connection(("127.0.0.1", served.port), timeout=10)
    if data:
        sock.sendall(data)
    return sock


def _health(served: Served) -> int:
    conn = http.client.HTTPConnection("127.0.0.1", served.port, timeout=10)
    try:
        conn.request("GET", "/v2/health")
        return conn.getresponse().status
    finally:
        conn.close()


def _open_connections(served: Served) -> int:
    return len(served.server.server_state.connections)


def _closed_while_sending(sock: socket.socket, data: bytes, every_s: float = 0.05) -> bool:
    """Send one byte now and then until the server closes the connection."""
    end = time.monotonic() + 10
    try:
        while time.monotonic() < end:
            sock.sendall(data)
            time.sleep(every_s)
    except OSError:
        return True
    return False


def test_silent_connections_are_closed_and_the_server_recovers() -> None:
    app = create_app(Settings(tokens=(TOKEN,)))
    # a longer time, so that all connections are open at once on a slow machine too
    with serving(app, lambda a: _server(a, 3.0)) as served:
        silent = [_connect(served) for _ in range(LIMIT)]
        try:
            wait_until(lambda: _open_connections(served) == LIMIT)
            assert _health(served) == 503  # the limit counts connections that never sent a byte
            wait_until(lambda: _open_connections(served) == 0)
            assert _health(served) == 200
        finally:
            for sock in silent:
                sock.close()


def test_a_head_sent_byte_by_byte_does_not_extend_the_time(served: Served) -> None:
    with _connect(served, b"GET /v2/health HTTP/1.1\r\nX-Slow: ") as sock:
        assert _closed_while_sending(sock, b"a")


def test_a_body_sent_byte_by_byte_does_not_extend_the_time(served: Served) -> None:
    head = b"POST /v2/events HTTP/1.1\r\nHost: x\r\nContent-Length: 100000\r\n"
    head += b"Content-Type: application/json\r\n" + AUTH + b"\r\n"
    with _connect(served, head) as sock:
        assert _closed_while_sending(sock, b" ")


def test_a_slow_second_request_is_cut_too(served: Served) -> None:
    """The first byte of the next request ends uvicorn's own keep-alive timer."""
    with _connect(served, b"GET /v2/health HTTP/1.1\r\nHost: x\r\n\r\n") as sock:
        assert sock.recv(100).startswith(b"HTTP/1.1 200")
        assert _closed_while_sending(sock, b"G")


def test_a_long_response_is_not_cut(served: Served) -> None:
    stream = served.open("/v2/alerts/stream")
    try:
        assert stream.status == 200
        end = time.monotonic() + 1.0 + 2 * (HEAD_S + BODY_S)
        while time.monotonic() < end:
            assert stream.event()  # {} is the end of the stream
    finally:
        stream.close()


def test_a_connection_can_be_used_again(served: Served) -> None:
    conn = http.client.HTTPConnection("127.0.0.1", served.port, timeout=10)
    try:
        for _ in range(4):  # longer than the time for one head, in total
            conn.request("GET", "/v2/health")
            response = conn.getresponse()
            assert response.status == 200
            response.read()
            time.sleep(HEAD_S / 2)
    finally:
        conn.close()


def test_the_settings_reach_the_server(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[ApiServer] = []
    monkeypatch.setattr(ApiServer, "run", lambda self: seen.append(self))
    monkeypatch.setattr(cli, "_configure_logging", lambda: None)
    monkeypatch.setattr(cli.signal, "signal", lambda *_: None)
    env = {"MAX_CONNECTIONS": "9", "REQUEST_HEAD_TIMEOUT_S": "1.5"}
    env |= {"REQUEST_BODY_TIMEOUT_S": "2.5", "KEEP_ALIVE_S": "3"}
    settings = Settings.from_env({f"PATTERNSTUDIO_API_{k}": v for k, v in env.items()})
    cli.serve(cli.build_parser().parse_args(["serve", "--embedded"]), settings)
    (server,) = seen
    assert (server.config.limit_concurrency, server.config.timeout_keep_alive) == (9, 3)
    assert server._request_timeouts == (1.5, 2.5)
    assert server.config.http == "h11"


@pytest.mark.parametrize("field", ["request_head_timeout_s", "request_body_timeout_s"])
@pytest.mark.parametrize("value", [0, -1, float("inf"), float("nan")])
def test_a_timeout_must_be_positive_and_finite(field: str, value: float) -> None:
    with pytest.raises(ValueError, match=field):
        Settings(**{field: value})  # type: ignore[arg-type]

"""Connections that are silent, slow to send or do not read must not block the server."""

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

HEAD_S, BODY_S, READ_S, LIMIT = 0.5, 0.7, 0.7, 5
AUTH = f"Authorization: Bearer {TOKEN}\r\n".encode()


def _server(
    app: FastAPI, head_s: float = HEAD_S, read_s: float = READ_S, limit: int = LIMIT
) -> ApiServer:
    config = uvicorn.Config(
        app, log_config=None, lifespan="on", limit_concurrency=limit, timeout_keep_alive=1
    )
    return ApiServer(config, head_timeout_s=head_s, body_timeout_s=BODY_S, read_timeout_s=read_s)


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


REQUEST = b"GET /v2/rules HTTP/1.1\r\nHost: x\r\n\r\n"  # no token: 401 is enough


def _pipelining(served: Served, requests: int = 20_000) -> socket.socket:
    """A client that sends many requests at once and does not read the answers."""
    # Linux lets the send buffer grow to megabytes, and reports room in it only after a third of it
    # was read: with the short times of these tests, a slow reader would look like a stalled one.
    # Accepted connections inherit the size.
    for listener in served.server.servers[0].sockets:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 65536)
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
    sock.settimeout(10)
    sock.connect(("127.0.0.1", served.port))
    sock.setblocking(False)
    data = memoryview(REQUEST * requests)
    end = time.monotonic() + 1.0
    try:
        while data and time.monotonic() < end:
            try:
                data = data[sock.send(data) :]
            except BlockingIOError:  # the server has stopped reading, too
                time.sleep(0.01)
    except OSError:  # closed already
        pass
    sock.setblocking(True)
    sock.settimeout(10)
    return sock


def _stalled(served: Served) -> int:
    return sum(c.flow.write_paused for c in list(served.server.server_state.connections))


def test_clients_that_do_not_read_are_closed() -> None:
    """They never finish a request, so no other timer runs, and each keeps its place for good."""
    app = create_app(Settings(tokens=(TOKEN,)))
    # room for the several requests that a new client has in progress for a moment
    with serving(app, lambda a: _server(a, read_s=3.0, limit=20)) as served:
        clients = [_pipelining(served) for _ in range(3)]
        try:
            wait_until(lambda: _stalled(served) == len(clients))
            wait_until(lambda: _open_connections(served) == 0)
            assert _health(served) == 200
        finally:
            for sock in clients:
                sock.close()


CLOSE = REQUEST.replace(b"Host: x", b"Host: x\r\nConnection: close")


def _leaving(served: Served, requests: int, last: bytes) -> socket.socket:
    """A client that does not read, and whose last bytes make the server close the connection
    when some answers are still in its own buffer."""
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    sock.settimeout(10)
    sock.connect(("127.0.0.1", served.port))
    sock.sendall(REQUEST * requests + last)
    return sock


def _closing_unread(served: Served) -> int:
    transports = [c.transport for c in list(served.server.server_state.connections)]
    return sum(t.is_closing() and t.get_write_buffer_size() > 0 for t in transports)


@pytest.mark.parametrize("last", [CLOSE, b"not http\r\n\r\n"], ids=["close", "invalid"])
def test_clients_that_leave_without_reading_give_their_place_back(last: bytes) -> None:
    app = create_app(Settings(tokens=(TOKEN,)))
    with serving(app, lambda a: _server(a, 1.0, read_s=2.0, limit=20)) as served:
        # accepted connections inherit it: how much the system holds is then about the same anywhere
        served.sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 16384)
        clients = []
        try:
            for i in range(19):
                clients.append(_leaving(served, 150 + 50 * (i % 7), last))
                time.sleep(0.03)
            wait_until(lambda: _closing_unread(served) > 0, timeout_s=5)
            started = time.monotonic()
            wait_until(lambda: _open_connections(served) == 0, timeout_s=15)
            assert time.monotonic() - started < 6  # the read time, and some more
            assert _health(served) == 200
        finally:
            for sock in clients:
                sock.close()


def test_a_closing_connection_still_delivers_to_a_slow_reader(served: Served) -> None:
    with _leaving(served, 350, CLOSE) as sock:
        received = b""
        while data := sock.recv(4096):
            received += data
            time.sleep(0.01)
    assert received.count(b"HTTP/1.1 ") == 351


def test_a_slow_reader_is_not_cut(served: Served) -> None:
    """The time starts again whenever the client has made room."""
    with _pipelining(served) as sock:
        wait_until(lambda: _stalled(served) == 1)
        started, received = time.monotonic(), 0
        while time.monotonic() < started + 3 * READ_S:
            received += len(sock.recv(16384))
            time.sleep(0.02)
        assert received > 0
        assert _open_connections(served) == 1


def test_a_long_response_is_not_cut(served: Served) -> None:
    stream = served.open("/v2/alerts/stream")
    try:
        assert stream.status == 200
        end = time.monotonic() + 1.0 + 2 * (HEAD_S + BODY_S + READ_S)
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
    env |= {"REQUEST_BODY_TIMEOUT_S": "2.5", "KEEP_ALIVE_S": "3", "RESPONSE_READ_TIMEOUT_S": "3.5"}
    settings = Settings.from_env({f"PATTERNSTUDIO_API_{k}": v for k, v in env.items()})
    cli.serve(cli.build_parser().parse_args(["serve", "--embedded"]), settings)
    (server,) = seen
    assert (server.config.limit_concurrency, server.config.timeout_keep_alive) == (9, 3)
    assert server._timeouts == (1.5, 2.5, 3.5)
    assert server.config.http == "h11"


@pytest.mark.parametrize(
    "field", ["request_head_timeout_s", "request_body_timeout_s", "response_read_timeout_s"]
)
@pytest.mark.parametrize("value", [0, -1, float("inf"), float("nan")])
def test_a_timeout_must_be_positive_and_finite(field: str, value: float) -> None:
    with pytest.raises(ValueError, match=field):
        Settings(**{field: value})  # type: ignore[arg-type]

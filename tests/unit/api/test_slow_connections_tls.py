"""The cases of ``test_slow_connections.py`` with TLS, served by ``ApiServer`` with a certificate.

The limits of ``ApiServer`` start when the handshake is done: until then asyncio alone has the
connection, and it gives it 60 s.
"""

from __future__ import annotations

import http.client
import math
import socket
import ssl
import time
from collections.abc import Iterator
from contextlib import contextmanager

import pytest
import uvicorn
from fastapi import FastAPI

from patternstudio.api.app import create_app
from patternstudio.api.server import ApiServer
from patternstudio.api.settings import Settings

from ..certs import TestCerts, make_test_certs
from .conftest import TOKEN
from .serving import H, Served, Sse, wait_until

HEAD_TIMEOUT_S, BODY_TIMEOUT_S, READ_TIMEOUT_S, LIMIT = 0.5, 0.7, 0.7, 5
AUTH = f"Authorization: Bearer {TOKEN}\r\n".encode()
REQUEST = b"GET /v2/rules HTTP/1.1\r\nHost: x\r\n\r\n"  # no token: 401 is enough
CLOSE = REQUEST.replace(b"Host: x", b"Host: x\r\nConnection: close")


@pytest.fixture(scope="module")
def certs(tmp_path_factory: pytest.TempPathFactory) -> TestCerts:
    return make_test_certs(tmp_path_factory.mktemp("certs"), ["127.0.0.1", "localhost"])


class TlsServed(Served):
    def __init__(
        self,
        app: FastAPI,
        certs: TestCerts,
        *,
        head_s: float = HEAD_TIMEOUT_S,
        read_s: float = READ_TIMEOUT_S,
        limit: int = LIMIT,
    ) -> None:
        config = uvicorn.Config(
            app,
            log_config=None,
            lifespan="on",
            limit_concurrency=limit,
            timeout_keep_alive=1,
            ssl_certfile=str(certs.cert),
            ssl_keyfile=str(certs.key),
        )
        server = ApiServer(
            config, head_timeout_s=head_s, body_timeout_s=BODY_TIMEOUT_S, read_timeout_s=read_s
        )
        super().__init__(app, lambda _: server)
        self.context = ssl.create_default_context(cafile=str(certs.ca))

    def connections(self) -> int:
        """Those that uvicorn knows: the ones whose handshake is done."""
        return len(self.server.server_state.connections)

    def connect(self, data: bytes = b"", receive_buffer: int | None = None) -> ssl.SSLSocket:
        """A connection whose handshake is done."""
        sock = socket.socket()
        try:
            if receive_buffer:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, receive_buffer)
            sock.settimeout(10)
            sock.connect(("127.0.0.1", self.port))
            tls = self.context.wrap_socket(sock, server_hostname="127.0.0.1")
        except BaseException:
            sock.close()
            raise
        if data:
            tls.sendall(data)
        return tls

    def https(self) -> http.client.HTTPSConnection:
        return http.client.HTTPSConnection("127.0.0.1", self.port, timeout=10, context=self.context)

    def health(self) -> int:
        conn = self.https()
        try:
            conn.request("GET", "/v2/health")
            return conn.getresponse().status
        finally:
            conn.close()


@contextmanager
def serving_tls(
    certs: TestCerts,
    *,
    head_s: float = HEAD_TIMEOUT_S,
    read_s: float = READ_TIMEOUT_S,
    limit: int = LIMIT,
) -> Iterator[TlsServed]:
    app = create_app(Settings(tokens=(TOKEN,), sse_heartbeat_s=0.2))
    served = TlsServed(app, certs, head_s=head_s, read_s=read_s, limit=limit)
    served.start()
    try:
        yield served
    finally:
        if served.thread.is_alive():
            served.stop()


@pytest.fixture
def tls_server(certs: TestCerts) -> Iterator[TlsServed]:
    with serving_tls(certs) as served:
        yield served


def connect_only(port: int) -> socket.socket:
    """A TCP connection that never starts the handshake."""
    return socket.create_connection(("127.0.0.1", port), timeout=10)


def seconds_until_closed(sock: socket.socket) -> float:
    """How long the server takes to close the connection; infinite if it is still open after a
    few times the head timeout. Closes ``sock``."""
    started = time.monotonic()
    with sock:
        sock.settimeout(HEAD_TIMEOUT_S + 3)
        try:
            while sock.recv(4096):
                pass
        except TimeoutError:
            return math.inf
        except OSError:  # reset
            pass
    return time.monotonic() - started


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="ApiServer's timers start after the handshake; asyncio gives it 60 s "
    "(ssl_handshake_timeout), which uvicorn does not set",
)
def test_client_that_never_finishes_the_handshake_is_cut(tls_server: TlsServed) -> None:
    assert seconds_until_closed(connect_only(tls_server.port)) < HEAD_TIMEOUT_S + 2
    assert tls_server.connections() == 0


def test_connections_without_a_handshake_take_no_place(tls_server: TlsServed) -> None:
    """``limit_concurrency`` does not count them: they do not bring the 503 that the same
    number of silent connections brings without TLS, and it does not limit them either."""
    silent = [connect_only(tls_server.port) for _ in range(2 * LIMIT)]
    try:
        assert tls_server.health() == 200
        assert tls_server.connections() <= 1  # the health request's own, if not gone yet
    finally:
        for sock in silent:
            sock.close()


def test_silent_connections_are_closed_and_the_server_recovers(certs: TestCerts) -> None:
    # a longer time, so that all connections are open at once on a slow machine too
    with serving_tls(certs, head_s=3.0) as served:
        silent = [served.connect() for _ in range(LIMIT)]
        try:
            wait_until(lambda: served.connections() == LIMIT)
            assert served.health() == 503
            wait_until(lambda: served.connections() == 0)
            assert served.health() == 200
        finally:
            for sock in silent:
                sock.close()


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


def test_a_head_sent_byte_by_byte_does_not_extend_the_time(tls_server: TlsServed) -> None:
    with tls_server.connect(b"GET /v2/health HTTP/1.1\r\nX-Slow: ") as sock:
        assert _closed_while_sending(sock, b"a")


def test_a_body_sent_byte_by_byte_does_not_extend_the_time(tls_server: TlsServed) -> None:
    head = b"POST /v2/events HTTP/1.1\r\nHost: x\r\nContent-Length: 100000\r\n"
    head += b"Content-Type: application/json\r\n" + AUTH + b"\r\n"
    with tls_server.connect(head) as sock:
        assert _closed_while_sending(sock, b" ")


def test_a_slow_second_request_is_cut_too(tls_server: TlsServed) -> None:
    """The first byte of the next request ends uvicorn's own keep-alive timer."""
    with tls_server.connect(b"GET /v2/health HTTP/1.1\r\nHost: x\r\n\r\n") as sock:
        assert sock.recv(100).startswith(b"HTTP/1.1 200")
        assert _closed_while_sending(sock, b"G")


def test_a_connection_with_no_next_request_is_closed(tls_server: TlsServed) -> None:
    with tls_server.connect(b"GET /v2/health HTTP/1.1\r\nHost: x\r\n\r\n") as sock:
        assert sock.recv(100).startswith(b"HTTP/1.1 200")
        wait_until(lambda: tls_server.connections() == 0, timeout_s=10)


def _read(sock: ssl.SSLSocket, size: int) -> bytes:
    """At least ``size`` bytes, less only at the end. One ``recv`` of a TLS socket returns one
    record, here one answer of some 200 bytes: the client would read far slower than without TLS."""
    data = bytearray()
    while len(data) < size:
        piece = sock.recv(16384)
        if not piece:
            break
        data += piece
    return bytes(data)


def _pipelining(served: TlsServed, requests: int = 20_000) -> ssl.SSLSocket:
    """A client that sends many requests at once and does not read the answers."""
    # as without TLS: a small send buffer, so that a slow reader does not look like a stalled one
    for listener in served.server.servers[0].sockets:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 65536)
    sock = served.connect(receive_buffer=65536)
    sock.setblocking(False)
    data = memoryview(REQUEST * requests)
    end = time.monotonic() + 1.0
    try:
        while data and time.monotonic() < end:
            try:
                # in pieces: a TLS socket sends all of one call or nothing
                data = data[sock.send(data[:16384]) :]
            except (BlockingIOError, ssl.SSLWantWriteError, ssl.SSLWantReadError):
                time.sleep(0.01)  # the server has stopped reading, too
    except OSError:  # closed already
        pass
    sock.settimeout(10)
    return sock


def _stalled(served: TlsServed) -> int:
    return sum(c.flow.write_paused for c in list(served.server.server_state.connections))


def test_clients_that_do_not_read_are_closed(certs: TestCerts) -> None:
    """They never finish a request, so no other timer runs, and each keeps its place for good."""
    # room for the several requests that a new client has in progress for a moment
    with serving_tls(certs, read_s=3.0, limit=20) as served:
        clients = [_pipelining(served) for _ in range(3)]
        try:
            wait_until(lambda: _stalled(served) == len(clients))
            wait_until(lambda: served.connections() == 0)
            assert served.health() == 200
        finally:
            for sock in clients:
                sock.close()


def _leaving(served: TlsServed, requests: int, last: bytes) -> ssl.SSLSocket:
    """A client that does not read, and whose last bytes make the server close the connection
    when some answers are still in its own buffer."""
    sock = served.connect(receive_buffer=4096)
    sock.sendall(REQUEST * requests + last)
    return sock


def _unsent(transport: object) -> int:
    """What a closing TLS connection still holds: in the TLS layer and in the socket's transport
    below it. ``get_write_buffer_size`` of the first does not count the second."""
    tls = getattr(transport, "_ssl_protocol", None)
    if tls is None or tls._transport is None:
        return 0
    return int(transport.get_write_buffer_size() + tls._transport.get_write_buffer_size())  # type: ignore[attr-defined]


def _closing_unread(served: TlsServed) -> int:
    transports = [c.transport for c in list(served.server.server_state.connections)]
    return sum(t.is_closing() and _unsent(t) > 0 for t in transports)


@pytest.mark.parametrize("last", [CLOSE, b"not http\r\n\r\n"], ids=["close", "invalid"])
def test_clients_that_leave_without_reading_give_their_place_back(
    certs: TestCerts, last: bytes
) -> None:
    with serving_tls(certs, head_s=1.0, read_s=2.0, limit=20) as served:
        # accepted connections inherit it: how much the system holds is then about the same anywhere
        served.sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 16384)
        clients: list[ssl.SSLSocket] = []
        try:
            for i in range(19):
                clients.append(_leaving(served, 150 + 50 * (i % 7), last))
                time.sleep(0.03)
            wait_until(lambda: _closing_unread(served) > 0, timeout_s=5)
            started = time.monotonic()
            wait_until(lambda: served.connections() == 0, timeout_s=15)
            assert time.monotonic() - started < 6  # the read time, and some more
            assert served.health() == 200
        finally:
            for sock in clients:
                sock.close()


def test_a_closing_connection_still_delivers_to_a_slow_reader(tls_server: TlsServed) -> None:
    with _leaving(tls_server, 350, CLOSE) as sock:
        received = b""
        while data := _read(sock, 4096):
            received += data
            time.sleep(0.01)
    assert received.count(b"HTTP/1.1 ") == 351


def test_a_slow_reader_is_not_cut(certs: TestCerts) -> None:
    """The time starts again whenever the client has made room.

    With TLS "room" is much more than without: asyncio's TLS layer holds 512 KiB, not 64, before
    it pauses, and the client has to take about that within the read time. So the time here is
    longer than in the other tests.
    """
    read_s = 1.5
    with serving_tls(certs, read_s=read_s) as served, _pipelining(served) as sock:
        wait_until(lambda: _stalled(served) == 1)
        started, received = time.monotonic(), 0
        while time.monotonic() < started + 3 * read_s:
            received += len(_read(sock, 16384))
            time.sleep(0.02)
        assert received > 0
        assert served.connections() == 1


class TlsSse(Sse):
    def __init__(self, served: TlsServed, path: str) -> None:
        self.conn = served.https()
        self.conn.request("GET", path, headers=H)
        self.response = self.conn.getresponse()
        self.status = self.response.status


def test_a_long_response_is_not_cut(tls_server: TlsServed) -> None:
    stream = TlsSse(tls_server, "/v2/alerts/stream")
    try:
        assert stream.status == 200
        end = time.monotonic() + 1.0 + 2 * (HEAD_TIMEOUT_S + BODY_TIMEOUT_S + READ_TIMEOUT_S)
        while time.monotonic() < end:
            assert stream.event()  # {} is the end of the stream
    finally:
        stream.close()


def test_a_connection_can_be_used_again(tls_server: TlsServed) -> None:
    conn = tls_server.https()
    try:
        for _ in range(4):  # longer than the time for one head, in total
            conn.request("GET", "/v2/health")
            response = conn.getresponse()
            assert response.status == 200
            response.read()
            time.sleep(HEAD_TIMEOUT_S / 2)
    finally:
        conn.close()

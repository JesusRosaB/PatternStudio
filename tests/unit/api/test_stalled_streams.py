"""SSE clients that stop reading, and what ``ApiServer`` does about them at shutdown."""

from __future__ import annotations

import logging
import socket
import time
from typing import Any

import pytest
import uvicorn

from patternstudio.api.app import create_app
from patternstudio.api.embedded import EmbeddedBackend
from patternstudio.api.server import ApiServer
from patternstudio.api.settings import Settings

from .conftest import TOKEN
from .serving import serving, wait_until

COUNT = 300


def mk(**kw: Any) -> tuple[Any, EmbeddedBackend]:
    backend = EmbeddedBackend()
    return create_app(Settings(tokens=(TOKEN,), **kw), backend=backend), backend


def stalled_client(port: int) -> socket.socket:
    """Opens the stream and never reads."""
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    sock.connect(("127.0.0.1", port))
    sock.sendall(
        f"GET /v2/alerts/stream HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {TOKEN}\r\n\r\n".encode()
    )
    return sock


def flood(backend: EmbeddedBackend) -> None:
    """15 MB: far more than the socket and server buffers hold."""
    for n in range(COUNT):
        backend.alerts().publish({"rule_id": "r", "ts_ms": n, "blob": "x" * 50_000})


def test_stalled_client_does_not_keep_the_server_from_exiting(
    caplog: pytest.LogCaptureFixture,
) -> None:
    app, b = mk()  # the send timeout (10 s) is longer than the graceful shutdown
    with serving(app) as s:
        sock = stalled_client(s.port)
        try:
            wait_until(lambda: app.state.alert_streams.active == 1)
            flood(b)
            time.sleep(1)  # let the buffers fill, so that the server is blocked in a send
            assert s.stop(8) < 5
            assert app.state.alert_streams.active == 0
            assert b.alerts().subscriber_count == 0  # the lifespan shutdown ran too
        finally:
            sock.close()
    assert "graceful shutdown exceeded" in caplog.text  # it was the timeout that ended it
    assert [r for r in caplog.records if r.exc_info] == []


def test_stalled_client_is_cut_and_the_others_keep_receiving(
    caplog: pytest.LogCaptureFixture,
) -> None:
    app, b = mk(sse_send_timeout_s=1.0)
    streams = app.state.alert_streams
    with serving(app) as s:
        healthy = s.open("/v2/alerts/stream")
        sock = stalled_client(s.port)
        try:
            wait_until(lambda: streams.active == 2)
            flood(b)
            assert [healthy.event()["id"] for _ in range(COUNT)] == [
                str(n) for n in range(1, COUNT + 1)
            ]
            wait_until(lambda: streams.active == 1)
            assert streams.stats() == {"active": 1, "stalled_dropped": 1}
            b.alerts().publish({"rule_id": "r", "ts_ms": 1})
            assert healthy.event()["id"] == str(COUNT + 1)
        finally:
            sock.close()
            healthy.close()
    assert "stopped reading" in caplog.text
    assert [r for r in caplog.records if r.exc_info] == []


def test_server_default_graceful_timeout() -> None:
    app, _ = mk()
    assert ApiServer(uvicorn.Config(app)).config.timeout_graceful_shutdown == 2
    explicit = uvicorn.Config(app, timeout_graceful_shutdown=7)
    assert ApiServer(explicit).config.timeout_graceful_shutdown == 7


def test_server_warns_when_it_cannot_find_the_streams(caplog: pytest.LogCaptureFixture) -> None:
    app, _ = mk()
    caplog.clear()  # what the app logs as it is made (its token has no scopes)
    config = uvicorn.Config(app, log_config=None)
    ApiServer(config)
    assert caplog.records == []

    async def wrapper(scope: Any, receive: Any, send: Any) -> None:
        await app(scope, receive, send)

    for unknown in ("some.module:app", wrapper):
        caplog.clear()
        ApiServer(uvicorn.Config(unknown, log_config=None))
        [record] = caplog.records
        assert record.levelno == logging.WARNING and record.exc_info is None
        assert "alert streams" in record.getMessage()


def test_send_timeout_setting() -> None:
    assert Settings().sse_send_timeout_s == 10.0
    env = {"PATTERNSTUDIO_API_SSE_SEND_TIMEOUT_S": "2.5"}
    assert Settings.from_env(env).sse_send_timeout_s == 2.5
    for bad in (0, -1, float("inf"), float("nan")):
        with pytest.raises(ValueError, match="sse_send_timeout_s"):
            Settings(sse_send_timeout_s=bad)

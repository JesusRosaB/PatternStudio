"""A real server on a loopback port: ``TestClient`` cannot read an endless response."""

from __future__ import annotations

import http.client
import socket
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any

import uvicorn
from fastapi import FastAPI

from patternstudio.api.server import ApiServer

from .conftest import TOKEN

H = {"Authorization": f"Bearer {TOKEN}"}


def wait_until(cond: Callable[[], bool], timeout_s: float = 30.0) -> None:
    end = time.monotonic() + timeout_s
    while not cond():
        assert time.monotonic() < end, "condition not reached"
        time.sleep(0.01)


class Served:
    def __init__(self, app: FastAPI, server: Callable[[FastAPI], ApiServer] | None = None) -> None:
        self.sock = socket.create_server(("127.0.0.1", 0))
        self.port = int(self.sock.getsockname()[1])
        self.server = (
            ApiServer(uvicorn.Config(app, log_config=None, lifespan="on"))
            if server is None
            else server(app)
        )
        self.thread = threading.Thread(
            target=self.server.run, kwargs={"sockets": [self.sock]}, daemon=True
        )

    def start(self) -> None:
        self.thread.start()
        wait_until(lambda: self.server.started)

    def stop(self, timeout_s: float = 5.0) -> float:
        """Ask the server to exit; seconds until it did."""
        started = time.monotonic()
        self.server.should_exit = True
        self.thread.join(timeout_s)
        assert not self.thread.is_alive(), "the server did not stop"
        return time.monotonic() - started

    def open(self, path: str, headers: dict[str, str] | None = None) -> Sse:
        return Sse(self.port, path, H if headers is None else headers)


class Sse:
    """One streaming GET; ``event()`` returns the next frame as a dict of its fields."""

    def __init__(self, port: int, path: str, headers: dict[str, str]) -> None:
        self.conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        self.conn.request("GET", path, headers=headers)
        self.response = self.conn.getresponse()
        self.status = self.response.status

    def event(self) -> dict[str, Any]:
        """``{}`` at the end of the stream; a comment line is returned under ``comment``. The
        comment that opens every stream is skipped."""
        frame: dict[str, Any] = {}
        while line := self.response.readline():
            text = line.decode().rstrip("\n")
            if not text:
                if frame == {"comment": "open"}:
                    frame = {}
                    continue
                return frame
            name, _, value = text.partition(": " if not text.startswith(":") else ":")
            key = name or "comment"
            assert key not in frame, "a frame repeats a field"
            frame[key] = value.strip()
        return frame

    def close(self) -> None:
        self.response.close()
        self.conn.close()


@contextmanager
def serving(app: FastAPI, server: Callable[[FastAPI], ApiServer] | None = None) -> Iterator[Served]:
    served = Served(app, server)
    served.start()
    try:
        yield served
    finally:
        if served.thread.is_alive():
            served.stop()

"""A minimal Prometheus scrape endpoint (stdlib ``http.server`` in a daemon thread).

The server never touches a worker: it serves whatever string its ``text`` callable returns,
normally ``lambda: worker.metrics_text``, an immutable ``str`` that the worker thread
replaces atomically in :meth:`Worker.publish_metrics` (``WorkerConfig.metrics_interval_ms``).
Rendering the registry (:meth:`Metrics.from_worker`) reads worker internals and is therefore
only ever done on the worker thread; a scrape costs a string copy, and the exported values
are at most one publication interval old.

Paths: ``/metrics`` (and ``/``) -> ``200`` with ``text/plain; version=0.0.4``;
``/healthz`` -> ``200 ok`` when ``health()`` returns ``"ok"`` (the default without a
``health`` callable), else ``503`` with that text (e.g. ``starting``); anything else ``404``.

There is no authentication, so the default address is ``127.0.0.1``. At most
``MAX_CONNECTIONS`` connections are served at once, each for ``CONNECTION_LIFETIME_S`` at most:
one more is closed without an answer.
"""

from __future__ import annotations

import logging
import socket
import threading
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

logger = logging.getLogger(__name__)

DEFAULT_METRICS_HOST = "127.0.0.1"
REQUEST_TIMEOUT_S = 5.0
"""How long a connection may stay silent."""
CONNECTION_LIFETIME_S = 15.0
"""How long a connection may last, also one that keeps sending a byte now and then."""
MAX_CONNECTIONS = 16
CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"


class _BoundedServer(ThreadingHTTPServer):
    """One thread per connection, for ``MAX_CONNECTIONS`` at once."""

    daemon_threads = True

    def __init__(self, *args: Any) -> None:
        self._guard = threading.Lock()
        self._open: dict[Any, float] = {}  # connection -> when it is cut
        super().__init__(*args)

    def process_request(self, request: Any, client_address: Any) -> None:
        with self._guard:
            full = len(self._open) >= MAX_CONNECTIONS
            if not full:
                self._open[request] = time.monotonic() + CONNECTION_LIFETIME_S
        if full:
            logger.debug("metrics http: too many connections, one was closed")
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:  # no thread was started
            with self._guard:
                self._open.pop(request, None)
            raise

    def process_request_thread(self, request: Any, client_address: Any) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            with self._guard:
                self._open.pop(request, None)

    def service_actions(self) -> None:
        """Called by ``serve_forever`` about twice a second: cut what lasts too long."""
        now = time.monotonic()
        with self._guard:
            for request, end in self._open.items():
                if now >= end:
                    try:
                        request.shutdown(socket.SHUT_RDWR)  # its thread then ends by itself
                    except OSError:
                        pass

    def handle_error(self, request: Any, client_address: Any) -> None:
        logger.debug("metrics http: a connection failed", exc_info=True)  # noqa: LOG014 - called in one


class MetricsServer:
    """Serves ``text()`` over HTTP from a daemon thread; :meth:`start` / :meth:`stop`."""

    def __init__(
        self,
        text: Callable[[], str],
        host: str = DEFAULT_METRICS_HOST,
        port: int = 0,
        *,
        health: Callable[[], str] | None = None,
    ) -> None:
        self._text = text
        self._health = health
        self._host = host
        self._requested_port = port
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @property
    def port(self) -> int:
        """The bound port (useful with ``port=0``); raises before :meth:`start`."""
        if self._server is None:
            raise RuntimeError("metrics server not started")
        return int(self._server.server_address[1])

    def start(self) -> None:
        text = self._text
        health = self._health

        class _Handler(BaseHTTPRequestHandler):
            timeout = REQUEST_TIMEOUT_S  # else a silent client keeps its thread for ever

            def do_GET(self) -> None:
                path = self.path.split("?", 1)[0]
                if path in ("/metrics", "/"):
                    try:
                        body = text().encode("utf-8")
                    except Exception:
                        logger.exception("metrics text unavailable")
                        self.send_error(500)
                        return
                    self._reply(200, CONTENT_TYPE, body)
                elif path == "/healthz":
                    try:
                        state = "ok" if health is None else str(health())
                    except Exception:
                        logger.exception("health state unavailable")
                        state = "error"
                    status = 200 if state == "ok" else 503
                    self._reply(status, "text/plain; charset=utf-8", (state + "\n").encode())
                else:
                    self.send_error(404)

            def _reply(self, status: int, content_type: str, body: bytes) -> None:
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: object) -> None:
                logger.debug("metrics http: " + format, *args)

        server = _BoundedServer((self._host, self._requested_port), _Handler)
        self._server = server
        self._thread = threading.Thread(
            target=server.serve_forever, name="patternstudio-metrics", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        server, self._server = self._server, None
        if server is None:
            return
        server.shutdown()
        server.server_close()
        if self._thread is not None:
            self._thread.join(timeout=5)

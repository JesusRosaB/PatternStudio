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
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

logger = logging.getLogger(__name__)

REQUEST_TIMEOUT_S = 5.0
CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"


class MetricsServer:
    """Serves ``text()`` over HTTP from a daemon thread; :meth:`start` / :meth:`stop`."""

    def __init__(
        self,
        text: Callable[[], str],
        host: str = "0.0.0.0",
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

        server = ThreadingHTTPServer((self._host, self._requested_port), _Handler)
        server.daemon_threads = True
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

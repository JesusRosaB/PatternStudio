"""A minimal Prometheus scrape endpoint (stdlib ``http.server`` in a daemon thread).

The server never touches a worker: it serves whatever string its ``text`` callable returns,
normally ``lambda: worker.metrics_text``, an immutable ``str`` that the worker thread
replaces atomically in :meth:`Worker.publish_metrics` (``WorkerConfig.metrics_interval_ms``).
Rendering the registry (:meth:`Metrics.from_worker`) reads worker internals and is therefore
only ever done on the worker thread; a scrape costs a string copy, and the exported values
are at most one publication interval old.

Paths: ``/metrics`` (and ``/``) -> ``200`` with ``text/plain; version=0.0.4``;
``/healthz`` -> JSON, ``200 {"status": "ok"}`` when ``health()`` returns ``"ok"`` (the default
without a ``health`` callable), else ``503`` with ``"status"`` ``"starting"`` or ``"unhealthy"``;
anything else ``404``.

With a ``token``, ``/metrics`` needs ``Authorization: Bearer TOKEN`` (else ``401``), and
``/healthz`` gives its ``"reasons"`` (what ``health()`` said) only with it; its status code is the
same either way, so a health check needs no token. With a ``warnings`` callable, a non-empty list
that it returns comes as ``"warnings"`` next to the reasons, under the same rule: what is not as it
should be without making the worker unhealthy (``event_dedup_shedding``). Without a token
everyone gets the reasons, so the default address is ``127.0.0.1``: :func:`check_address` refuses
another one without a token,
unless the caller says that it is insecure. With ``tls`` (:func:`tls_context`) it serves HTTPS;
the handshake is made in the thread of the connection, within ``REQUEST_TIMEOUT_S``.

At most ``MAX_CONNECTIONS`` connections are served at once, each for ``CONNECTION_LIFETIME_S`` at
most: one more is closed without an answer.
"""

from __future__ import annotations

import hmac
import ipaddress
import json
import logging
import socket
import ssl
import threading
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

DEFAULT_METRICS_HOST = "127.0.0.1"
REQUEST_TIMEOUT_S = 5.0
"""How long a connection may stay silent."""
CONNECTION_LIFETIME_S = 15.0
"""How long a connection may last, also one that keeps sending a byte now and then."""
MAX_CONNECTIONS = 16
CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"
JSON_TYPE = "application/json"


def is_loopback(host: str) -> bool:
    """Whether only this machine can reach ``host``: ``localhost`` or a loopback address."""
    if host.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host.strip("[]")).is_loopback
    except ValueError:
        return False  # a name, which may lead anywhere


def check_address(host: str, token: str | None, insecure: bool) -> None:
    """Raises ``ValueError`` for an address beyond this machine without a token, unless
    ``insecure``: the metrics and the reasons of ``/healthz`` would be open to all."""
    if token is None and not insecure and not is_loopback(host):
        raise ValueError(
            f"--metrics-host {host} is reachable from other machines, and the metrics would have "
            "no authentication: give --metrics-token-file (and --metrics-tls-cert with "
            "--metrics-tls-key), or --metrics-insecure if the network is yours alone"
        )


def read_token(path: Path) -> str:
    """The bearer token in ``path``: one word, around which spaces and line ends are dropped.
    Raises ``ValueError`` naming the file, never what it holds."""
    try:
        token = path.read_text(encoding="utf-8").strip()
    except (OSError, UnicodeError) as exc:
        why = exc.strerror if isinstance(exc, OSError) and exc.strerror else type(exc).__name__
        raise ValueError(f"--metrics-token-file {path} cannot be read: {why}") from None
    if not token or any(c.isspace() for c in token) or not token.isascii():
        raise ValueError(f"--metrics-token-file {path} must hold one token of ASCII characters")
    return token


def tls_context(cert: Path, key: Path) -> ssl.SSLContext:
    """A server context with the certificate (and its chain) in ``cert`` and its key in ``key``;
    TLS 1.2 at least. Raises ``ValueError`` naming the files."""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    try:
        context.load_cert_chain(str(cert), str(key), password=lambda: b"")
    except OSError as exc:
        why = exc.strerror or getattr(exc, "reason", None) or type(exc).__name__
        raise ValueError(
            f"--metrics-tls-cert {cert} and --metrics-tls-key {key} cannot serve TLS: {why}"
        ) from None
    return context


class _BoundedServer(ThreadingHTTPServer):
    """One thread per connection, for ``MAX_CONNECTIONS`` at once."""

    daemon_threads = True

    def __init__(self, *args: Any, tls: ssl.SSLContext | None = None) -> None:
        self._guard = threading.Lock()
        self._open: dict[Any, float] = {}  # connection -> when it is cut
        self._tls = tls
        super().__init__(*args)

    def get_request(self) -> tuple[Any, Any]:
        request, address = super().get_request()
        if self._tls is not None:
            # no handshake here: a client that never ends it would hold up every other one
            request = self._tls.wrap_socket(
                request, server_side=True, do_handshake_on_connect=False
            )
        return request, address

    def finish_request(self, request: Any, client_address: Any) -> None:
        if self._tls is not None:
            request.settimeout(REQUEST_TIMEOUT_S)
            request.do_handshake()  # in the thread of the connection; a failure is handle_error's
        super().finish_request(request, client_address)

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
                        # that of the socket itself, also under TLS: its thread then ends by itself
                        socket.socket.shutdown(request, socket.SHUT_RDWR)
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
        warnings: Callable[[], list[str]] | None = None,
        token: str | None = None,
        tls: ssl.SSLContext | None = None,
    ) -> None:
        self._text = text
        self._health = health
        self._warnings = warnings
        self._token = None if token is None else token.encode("ascii")
        self._tls = tls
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
        warnings = self._warnings
        token = self._token

        class _Handler(BaseHTTPRequestHandler):
            timeout = REQUEST_TIMEOUT_S  # else a silent client keeps its thread for ever

            def _allowed(self) -> bool:
                if token is None:
                    return True
                scheme, _, given = self.headers.get("Authorization", "").partition(" ")
                # the same time for any wrong token
                same = hmac.compare_digest(given.strip().encode("utf-8", "replace"), token)
                return scheme.lower() == "bearer" and same

            def do_GET(self) -> None:
                path = self.path.split("?", 1)[0]
                if path in ("/metrics", "/"):
                    if not self._allowed():
                        self.send_response(401)
                        self.send_header("WWW-Authenticate", "Bearer")
                        self.send_header("Content-Type", "text/plain; charset=utf-8")
                        self.send_header("Content-Length", "13")
                        self.end_headers()
                        self.wfile.write(b"unauthorized\n")
                        return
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
                    if state in ("ok", "starting"):
                        answer: dict[str, Any] = {"status": state, "reasons": []}
                    else:
                        answer = {"status": "unhealthy", "reasons": [state]}
                    try:
                        warned = [] if warnings is None else list(warnings())
                    except Exception:
                        logger.exception("health warnings unavailable")
                        warned = []
                    if warned:
                        answer["warnings"] = warned
                    if not self._allowed():
                        del answer["reasons"]  # they name topics, partitions and brokers
                        answer.pop("warnings", None)
                    body = (json.dumps(answer) + "\n").encode()
                    self._reply(200 if state == "ok" else 503, JSON_TYPE, body)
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

        server = _BoundedServer((self._host, self._requested_port), _Handler, tls=self._tls)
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

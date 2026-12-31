"""One webhook POST over the stdlib: URL and header checks, and :func:`post_json`.

``http.client`` never follows redirects and lets the caller pick the address to connect to.
"""

from __future__ import annotations

import http.client
import io
import ipaddress
import re
import socket
import ssl
import time
import urllib.error
import urllib.request
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from email.message import Message
from typing import IO, Any, cast
from urllib.parse import urlsplit

__all__ = ["Target", "check_headers", "parse_target", "post_json"]

_PORTS = {"http": 80, "https": 443}
_VISIBLE_ASCII = re.compile(r"[!-~]+")
_NAME = re.compile(r"[a-z0-9._-]+")
_HEADER_NAME = re.compile(r"[A-Za-z0-9-]+")
_HEADER_VALUE = re.compile(r"[\t\x20-\x7e\xa0-\xff]*")
# set by the transport; a caller's value could desynchronise the request framing
_RESERVED = frozenset(
    ("host", "content-type", "content-length", "transfer-encoding", "connection", "expect")
    + ("keep-alive", "te", "trailer", "upgrade", "proxy-authorization", "proxy-connection")
    # of the signed deliveries (``webhook_signing``)
    + ("patternstudio-signature", "patternstudio-match-id", "patternstudio-delivery-attempt")
)


@dataclass(frozen=True, slots=True)
class Target:
    """A parsed URL. ``path`` includes the query and may hold secrets: never log it."""

    scheme: str
    host: str
    port: int
    path: str


def parse_target(url: str) -> Target:
    """Parse and check an ``http(s)`` URL; ``ValueError`` messages never quote it."""
    if not _VISIBLE_ASCII.fullmatch(url) or "\\" in url:
        raise ValueError("url must be printable ASCII without spaces or backslashes")
    try:
        parts = urlsplit(url)
        host, port = parts.hostname, parts.port
    except ValueError:
        raise ValueError("url has an invalid host or port") from None
    if parts.scheme not in _PORTS:
        raise ValueError("url scheme must be http or https")
    if "@" in parts.netloc:
        raise ValueError("url must not contain credentials")
    if not host:
        raise ValueError("url has no host")
    if not _NAME.fullmatch(host):
        try:
            if "%" in host:
                raise ValueError
            ipaddress.IPv6Address(host)
        except ValueError:
            raise ValueError("url has an invalid host or port") from None
    if port == 0:
        raise ValueError("url port must be between 1 and 65535")
    path = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
    return Target(parts.scheme, host, port or _PORTS[parts.scheme], path)


class PlainHttpRefused(ValueError):
    """A plain ``http://`` destination that the D5 rule refuses (``api.ssrf.HttpRefused``)."""


def check_headers(headers: Mapping[str, str]) -> None:
    """Raise ``ValueError`` (never quoting a value) for headers that cannot be sent safely."""
    seen: set[str] = set()
    for name, value in headers.items():
        if not _HEADER_NAME.fullmatch(name):
            raise ValueError("header names must be letters, digits and '-'")
        if name.lower() in _RESERVED:
            raise ValueError(f"header {name!r} is set by the sender")
        if name.lower() in seen:
            raise ValueError(f"header {name!r} is repeated")
        if not _HEADER_VALUE.fullmatch(value):
            raise ValueError(f"header {name!r} has a value with invalid characters")
        seen.add(name.lower())


def _connect(addresses: Sequence[str], port: int, deadline: float) -> socket.socket:
    error: OSError = OSError("no address to connect to")
    for address in addresses:
        try:
            return socket.create_connection((address, port), _left(deadline))
        except OSError as exc:
            error = exc
    raise error


def _left(deadline: float) -> float:
    left = deadline - time.monotonic()
    if left <= 0:
        raise TimeoutError("the webhook request took too long")
    return left


class _Reader(io.RawIOBase):
    """Reads a socket until a deadline, however slowly the peer sends."""

    def __init__(self, sock: socket.socket, deadline: float) -> None:
        self._sock = sock
        self._deadline = deadline

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Any) -> int:
        self._sock.settimeout(_left(self._deadline))
        return self._sock.recv_into(buffer)

    def makefile(self, _mode: str) -> io.BufferedReader:
        """What ``HTTPResponse`` asks of a socket."""
        return io.BufferedReader(self)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: IO[bytes],
        code: int,
        msg: str,
        headers: Message,
        newurl: str,
    ) -> None:
        return None


def _post_by_proxy(
    url: str, scheme: str, proxy: str, headers: Mapping[str, str], body: bytes, timeout: float
) -> int:
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({scheme: proxy}), _NoRedirect()
    )
    request = urllib.request.Request(url, body, dict(headers), method="POST")
    try:
        with opener.open(request, timeout=timeout) as response:
            return int(response.status)
    except urllib.error.HTTPError as exc:
        exc.close()
        return exc.code


def _post_direct(
    target: Target,
    headers: Mapping[str, str],
    body: bytes,
    timeout: float,
    addresses: Sequence[str],
) -> int:
    deadline = time.monotonic() + timeout
    sock = _connect(addresses, target.port, deadline)
    try:
        conn: http.client.HTTPConnection
        if target.scheme == "https":
            sock.settimeout(_left(deadline))
            context = ssl.create_default_context()
            # certificate and SNI are checked for the name in the URL, not for the address
            sock = context.wrap_socket(sock, server_hostname=target.host.removesuffix("."))
            conn = http.client.HTTPSConnection(target.host, target.port, context=context)
        else:
            conn = http.client.HTTPConnection(target.host, target.port)
        sock.settimeout(_left(deadline))
        conn.sock = sock  # already connected: ``request`` does not open another one
        conn.request("POST", target.path, body, {**headers, "Connection": "close"})
        response = http.client.HTTPResponse(
            cast(socket.socket, _Reader(sock, deadline)), method="POST"
        )
        response.begin()  # status line and headers; the body is never read
        return response.status
    finally:
        sock.close()


def post_json(
    url: str,
    headers: Mapping[str, str],
    body: bytes,
    timeout: float,
    addresses: Sequence[str] | None = None,
    *,
    use_env_proxy: bool = False,
) -> int:
    """POST ``body`` and return the status; every connection or protocol error is ``OSError``.

    Connects to ``addresses`` (tried in order) instead of resolving the host again, keeping the
    host name for the ``Host`` header and for TLS. ``timeout`` bounds the whole exchange except
    name resolution. Redirects are not followed.

    Proxies are ignored unless ``use_env_proxy`` is set and ``http_proxy``/``https_proxy`` (and
    ``no_proxy``) in the environment say so. The proxy then resolves the host and opens the
    connection: ``addresses`` is not used, so a check made on them no longer protects against DNS
    rebinding, and ``timeout`` bounds each socket operation instead of the exchange.
    """
    target = parse_target(url)
    proxies = urllib.request.getproxies_environment() if use_env_proxy else {}
    proxy = proxies.get(target.scheme)
    try:
        bypass = urllib.request.proxy_bypass_environment  # type: ignore[attr-defined]
        if proxy and not bypass(target.host):
            return _post_by_proxy(url, target.scheme, proxy, headers, body, timeout)
        return _post_direct(target, headers, body, timeout, addresses or [target.host])
    except http.client.HTTPException as exc:
        raise OSError(f"bad HTTP reply ({type(exc).__name__})") from None

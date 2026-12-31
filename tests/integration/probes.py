"""What a stranger gets from a published port: a client without TLS, without a password or without a token.

Each probe answers with one word, or with the status code of HTTP:

* ``closed``: nothing listens, or the connection ends before any answer;
* ``tls_required``: Kafka does not answer a request without TLS;
* ``sasl_failed``: with TLS, Kafka answers no request before a login, and refuses a wrong password;
* ``open``: Kafka answered a stranger. The tests fail on it.

The Kafka requests are written by hand (ApiVersions v0, Metadata v0, SaslHandshake v1, SaslAuthenticate v0), so
that no client library decides for the probe what to do when the broker refuses it. Only the HTTP probe needs a
library, httpx, so that the others also run in a container without it.
"""

from __future__ import annotations

import socket
import ssl
import struct

TIMEOUT_S = 10.0
API_VERSIONS, METADATA, SASL_HANDSHAKE, SASL_AUTHENTICATE = 18, 3, 17, 36
SASL_AUTHENTICATION_FAILED = 58


def _request(key: int, version: int, correlation: int, body: bytes = b"") -> bytes:
    client = b"stranger"
    header = struct.pack(">hhih", key, version, correlation, len(client)) + client
    return struct.pack(">i", len(header) + len(body)) + header + body


def _read(sock: socket.socket, size: int) -> bytes:
    data = b""
    while len(data) < size:
        part = sock.recv(size - len(data))
        if not part:
            raise ConnectionError("closed")
        data += part
    return data


def _answer(sock: socket.socket, correlation: int) -> bytes | None:
    """The body of the answer with this correlation id, or None if the connection ended without one."""
    try:
        (size,) = struct.unpack(">i", _read(sock, 4))
        if not 4 <= size <= 1_048_576:
            return None  # not Kafka: a TLS alert, for instance
        data = _read(sock, size)
    except (OSError, ConnectionError):
        return None
    if struct.unpack(">i", data[:4])[0] != correlation:
        return None
    return data[4:]


def _connect(host: str, port: int) -> socket.socket | None:
    try:
        return socket.create_connection((host, port), timeout=TIMEOUT_S)
    except OSError:
        return None


def kafka_without_tls(host: str, port: int) -> str:
    sock = _connect(host, port)
    if sock is None:
        return "closed"
    with sock:
        sock.sendall(_request(API_VERSIONS, 0, 1))
        return "open" if _answer(sock, 1) is not None else "tls_required"


def kafka_without_password(host: str, port: int, server_name: str | None = None) -> str:
    """With TLS (any certificate), first a request without a login, then a login with a wrong password."""
    tls = ssl.create_default_context()
    tls.check_hostname, tls.verify_mode = False, ssl.CERT_NONE
    for attempt in ("no login", "wrong password"):
        sock = _connect(host, port)
        if sock is None:
            return "closed"
        try:
            with tls.wrap_socket(sock, server_hostname=server_name or host) as conn:
                if attempt == "no login":
                    conn.sendall(_request(METADATA, 0, 2, struct.pack(">i", 0)))
                    if _answer(conn, 2) is not None:
                        return "open"
                    continue
                mechanism = b"PLAIN"
                conn.sendall(
                    _request(SASL_HANDSHAKE, 1, 3, struct.pack(">h", len(mechanism)) + mechanism)
                )
                handshake = _answer(conn, 3)
                if handshake is None or struct.unpack(">h", handshake[:2])[0] != 0:
                    return "sasl_failed"
                login = b"\0stranger\0wrong-password"
                conn.sendall(
                    _request(SASL_AUTHENTICATE, 0, 4, struct.pack(">i", len(login)) + login)
                )
                answer = _answer(conn, 4)
                if (
                    answer is None
                    or struct.unpack(">h", answer[:2])[0] == SASL_AUTHENTICATION_FAILED
                ):
                    return "sasl_failed"
                return "open"
        except (OSError, ssl.SSLError):
            return "closed" if attempt == "no login" else "sasl_failed"
    return "sasl_failed"


def http_without_token(url: str) -> int | str:
    """The status code of a GET without a token, with TLS that checks no certificate."""
    import httpx

    try:
        return httpx.get(url, verify=False, timeout=TIMEOUT_S).status_code
    except httpx.HTTPError:
        return "closed"

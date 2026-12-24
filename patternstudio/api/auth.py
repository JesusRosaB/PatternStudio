"""Bearer-token auth. Tokens are kept as sha256 digests and compared in constant time."""

from __future__ import annotations

import hashlib
import hmac

from starlette.requests import HTTPConnection

from patternstudio.api.errors import ApiError

ANONYMOUS = "anonymous"


def digest(token: str) -> bytes:
    return hashlib.sha256(token.encode("utf-8")).digest()


def token_id(token_digest: bytes) -> str:
    return token_digest.hex()[:8]


def digests(tokens: tuple[str, ...]) -> tuple[bytes, ...]:
    return tuple(digest(t) for t in tokens if t)


def unauthorized() -> ApiError:
    return ApiError(
        401,
        "unauthorized",
        "missing or invalid bearer token",
        headers={"WWW-Authenticate": "Bearer"},
    )


def _extract(header: str | None) -> str | None:
    if header is None:
        return None
    scheme, sep, token = header.partition(" ")
    if not sep or scheme.lower() != "bearer" or not token or token != token.strip():
        return None
    return token


def authenticate(authorization: str | None, known: tuple[bytes, ...]) -> str | None:
    """Return the token id for a valid Authorization header, else None."""
    token = _extract(authorization)
    if token is None:
        return None
    candidate = digest(token)
    matched: bytes | None = None
    for k in known:
        if hmac.compare_digest(candidate, k):  # no early exit
            matched = k
    return None if matched is None else token_id(matched)


def require_token(request: HTTPConnection) -> str:
    """FastAPI dependency: opaque token id validated by ``AuthMiddleware`` (never the token)."""
    tid = getattr(request.state, "token_id", None)
    if not isinstance(tid, str):
        raise unauthorized()
    return tid

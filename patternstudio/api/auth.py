"""Bearer-token auth. Tokens are kept as sha256 digests and compared in constant time."""

from __future__ import annotations

import hashlib
import hmac

from fastapi import Request

from patternstudio.api.errors import ApiError

ANONYMOUS = "anonymous"


def digest(token: str) -> bytes:
    return hashlib.sha256(token.encode("utf-8")).digest()


def token_id(token_digest: bytes) -> str:
    return token_digest.hex()[:8]


def digests(tokens: tuple[str, ...]) -> tuple[bytes, ...]:
    return tuple(digest(t) for t in tokens if t)


def _unauthorized() -> ApiError:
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


def require_token(request: Request) -> str:
    """FastAPI dependency: returns an opaque token id (never the token)."""
    if request.app.state.settings.auth_disabled:
        return ANONYMOUS
    token = _extract(request.headers.get("authorization"))
    if token is None:
        raise _unauthorized()
    candidate = digest(token)
    matched: bytes | None = None
    for known in request.app.state.token_digests:
        if hmac.compare_digest(candidate, known):  # no early exit
            matched = known
    if matched is None:
        raise _unauthorized()
    return token_id(matched)

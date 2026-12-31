"""Bearer-token auth. Tokens are kept as sha256 digests and compared in constant time."""

from __future__ import annotations

import hmac
from collections.abc import Sequence

from starlette.requests import HTTPConnection

from patternstudio.api.errors import ApiError
from patternstudio.api.scopes import Token, digest, token_id

__all__ = ["ANONYMOUS", "authenticate", "digest", "require_token", "token_id", "unauthorized"]

ANONYMOUS = "anonymous"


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


def authenticate(authorization: str | None, known: Sequence[Token]) -> Token | None:
    """The token of a valid Authorization header, else None. The header carries the secret only."""
    secret = _extract(authorization)
    if secret is None:
        return None
    candidate = digest(secret)
    matched: Token | None = None
    for k in known:
        if hmac.compare_digest(candidate, k.digest):  # no early exit
            matched = k
    return matched


def require_token(request: HTTPConnection) -> str:
    """FastAPI dependency: opaque token id validated by ``AuthMiddleware`` (never the token)."""
    tid = getattr(request.state, "token_id", None)
    if not isinstance(tid, str):
        raise unauthorized()
    return tid

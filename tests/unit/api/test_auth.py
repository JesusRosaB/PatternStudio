"""Bearer tokens: constant-time comparison of digests, ``whoami`` and the scope dependency."""

from __future__ import annotations

import hmac
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api import auth
from patternstudio.api.app import create_app
from patternstudio.api.errors import ApiError
from patternstudio.api.scopes import parse_tokens, require
from patternstudio.api.settings import Settings

TOKENS = parse_tokens("a:read:fake-a-secret,b:write+ingest:fake-b-secret,fake-bare", source="env")


def test_authenticate_finds_the_token() -> None:
    assert auth.authenticate("Bearer fake-b-secret", TOKENS) == TOKENS[1]
    assert auth.authenticate("bearer fake-bare", TOKENS) == TOKENS[2]
    for header in (None, "", "Bearer", "Bearer ", "Basic fake-a-secret", "Bearer  fake-a-secret"):
        assert auth.authenticate(header, TOKENS) is None
    assert auth.authenticate("Bearer a:read:fake-a-secret", TOKENS) is None  # the secret only


def test_authenticate_compares_every_digest_in_constant_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[bytes, bytes]] = []
    original = hmac.compare_digest

    def counting(x: Any, y: Any) -> bool:
        calls.append((x, y))
        return original(x, y)

    monkeypatch.setattr(auth.hmac, "compare_digest", counting)
    assert auth.authenticate("Bearer fake-a-secret", TOKENS) == TOKENS[0]
    assert len(calls) == len(TOKENS)  # no early exit after the first one matched
    assert all(len(x) == len(y) == 32 for x, y in calls)  # digests, never the secrets


def test_whoami_of_a_named_token() -> None:
    c = TestClient(create_app(Settings(tokens=("ops:write+read:fake-ops-secret",))))
    r = c.get("/v2/whoami", headers={"Authorization": "Bearer fake-ops-secret"})
    assert r.status_code == 200 and r.json() == {"name": "ops", "scopes": ["read", "write"]}
    assert c.get("/v2/whoami", headers={"Authorization": "Bearer wrong"}).status_code == 401


def test_whoami_without_auth_is_anonymous_admin() -> None:
    c = TestClient(create_app(Settings(auth_disabled=True)))
    assert c.get("/v2/whoami").json() == {"name": "anonymous", "scopes": ["admin"]}
    assert c.post("/v2/events", json={}).status_code != 403


def _request(scopes: frozenset[str] | None) -> Any:
    return SimpleNamespace(state=SimpleNamespace(token_scopes=scopes))


def test_require_is_a_dependency_where_admin_implies_every_scope() -> None:
    check = require("write")
    check(_request(frozenset({"write"})))
    check(_request(frozenset({"admin"})))
    with pytest.raises(ApiError) as raised:
        check(_request(frozenset({"read", "ingest"})))
    assert (raised.value.status, raised.value.code) == (403, "forbidden")
    assert "write" in raised.value.message and raised.value.details == {"scope": "write"}
    with pytest.raises(ApiError) as raised:
        check(_request(None))  # no token was checked
    assert raised.value.status == 401


def test_require_needs_a_known_scope() -> None:
    with pytest.raises(ValueError, match="bogus"):
        require("bogus")  # type: ignore[arg-type]

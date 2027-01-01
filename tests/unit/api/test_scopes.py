"""Token scopes (R14, D4, P12): the route table, 403 ``forbidden`` and the token syntax."""

from __future__ import annotations

import logging
import os
import re
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocket, WebSocketDisconnect

from patternstudio.api.app import create_app
from patternstudio.api.auth import digest
from patternstudio.api.openapi import build_openapi
from patternstudio.api.scopes import (
    OPEN_ROUTES,
    ROUTE_SCOPES,
    SCOPES,
    parse_tokens,
    routes_of,
)
from patternstudio.api.settings import Settings
from tests.skips import skip_when

LIMITED = tuple(s for s in SCOPES if s != "admin")
SECRET = {s: f"fake-{s}-only-secret" for s in SCOPES}
WITHOUT = {s: f"fake-all-but-{s}-secret" for s in SCOPES}
BARE = "fake-bare-token-of-2-1"
ITEMS = (
    *(f"{s}-only:{s}:{SECRET[s]}" for s in SCOPES),
    *(f"no-{s}:{'+'.join(o for o in LIMITED if o != s)}:{WITHOUT[s]}" for s in SCOPES),
    BARE,
)
SAMPLES = {"rule_id": "r1", "version": "1", "name": "s1", "stream": "s1", "webhook_id": "w1"}
# a query that makes the route answer at once (an alert stream would stay open)
QUERIES = {"/v2/alerts/stream": "?last_event_id=not-an-id"}


def _concrete(path: str) -> str:
    return re.sub(r"\{(\w+)\}", lambda m: SAMPLES[m.group(1)], path) + QUERIES.get(path, "")


SCOPED_CASES = sorted(
    (method, _concrete(path), scope)
    for (method, path), scope in ROUTE_SCOPES.items()
    if scope is not None and path.startswith("/v2/")
)


@pytest.fixture(scope="module")
def client() -> TestClient:
    return TestClient(create_app(Settings(tokens=ITEMS)), raise_server_exceptions=False)


def _call(c: TestClient, method: str, path: str, token: str | None) -> Any:
    headers = {} if token is None else {"Authorization": f"Bearer {token}"}
    body = {} if method in ("POST", "PUT") else None
    return c.request(method, path, headers=headers, json=body)


def test_every_route_has_a_scope() -> None:
    app = create_app(Settings(tokens=ITEMS))
    assert routes_of(app) ^ set(ROUTE_SCOPES) == set()  # no missing, no stale entry


def test_the_table_has_the_scopes_of_the_design() -> None:
    assert ROUTE_SCOPES[("POST", "/v2/events")] == "ingest"
    assert ROUTE_SCOPES[("POST", "/v2/events/{stream}")] == "ingest"
    assert ROUTE_SCOPES[("POST", "/v2/ai-generate")] == "write"
    assert ROUTE_SCOPES[("GET", "/v2/metrics")] == "metrics"
    assert ROUTE_SCOPES[("GET", "/v2/templates")] == "read"
    assert ROUTE_SCOPES[("GET", "/v2/whoami")] is None
    rotation = ("POST", "/v2/webhooks/{webhook_id}/secret")
    assert ROUTE_SCOPES[rotation] == "admin"  # P12, and the only one
    assert [key for key, scope in ROUTE_SCOPES.items() if scope == "admin"] == [rotation]
    for method in ("POST", "PUT", "DELETE"):
        for (m, path), scope in ROUTE_SCOPES.items():
            if (m, path) == rotation:
                continue
            if m == method and path.startswith(("/v2/rules", "/v2/streams", "/v2/webhooks")):
                read_only = path in ("/v2/rules/validate",)
                assert scope == ("read" if read_only else "write"), (m, path)


@pytest.mark.parametrize("method, path, scope", SCOPED_CASES)
def test_missing_scope_is_403(client: TestClient, method: str, path: str, scope: str) -> None:
    r = _call(client, method, path, WITHOUT[scope])
    error = r.json()["error"]
    assert (r.status_code, error["code"], scope in error["message"]) == (403, "forbidden", True)
    assert error["details"] == {"scope": scope}
    assert _call(client, method, path, SECRET[scope]).status_code != 403


@pytest.mark.parametrize("method, path, scope", SCOPED_CASES)
def test_admin_has_every_scope(client: TestClient, method: str, path: str, scope: str) -> None:
    assert _call(client, method, path, SECRET["admin"]).status_code != 403


@pytest.mark.parametrize("method, path, scope", SCOPED_CASES)
def test_one_scope_allows_nothing_else(
    client: TestClient, method: str, path: str, scope: str
) -> None:
    for other in LIMITED:
        if other != scope:
            assert _call(client, method, path, SECRET[other]).status_code == 403, other


@pytest.mark.parametrize("method, path", sorted(OPEN_ROUTES))
def test_open_routes(client: TestClient, method: str, path: str) -> None:
    assert _call(client, method, path, None).status_code not in (401, 403)


@pytest.mark.parametrize("path", ["/", "/ui", "/ui/", "/ui/index.html"])
def test_console_files_are_open(client: TestClient, path: str) -> None:
    r = client.get(path, follow_redirects=False)
    assert r.status_code not in (401, 403)


def test_whoami_needs_a_token_and_no_scope(client: TestClient) -> None:
    assert client.get("/v2/whoami").status_code == 401
    for scope in SCOPES:
        r = client.get("/v2/whoami", headers={"Authorization": f"Bearer {SECRET[scope]}"})
        assert r.json() == {"name": f"{scope}-only", "scopes": [scope]}


def test_unknown_paths_still_answer_404_with_any_token(client: TestClient) -> None:
    r = client.get("/v2/nothing-here", headers={"Authorization": f"Bearer {SECRET['read']}"})
    assert r.status_code == 404


def test_a_route_without_an_entry_needs_admin() -> None:
    app = create_app(Settings(tokens=ITEMS))

    @app.get("/v2/not-in-the-table")
    def extra() -> dict[str, bool]:
        return {"ok": True}

    c = TestClient(app)
    reader = c.get("/v2/not-in-the-table", headers={"Authorization": f"Bearer {SECRET['read']}"})
    assert reader.status_code == 403 and reader.json()["error"]["details"] == {"scope": "admin"}
    boss = c.get("/v2/not-in-the-table", headers={"Authorization": f"Bearer {SECRET['admin']}"})
    assert boss.status_code == 200


def test_a_forbidden_body_is_not_read(client: TestClient) -> None:
    r = client.post(
        "/v2/rules",
        content=b"{not json",
        headers={"Authorization": f"Bearer {SECRET['read']}", "Content-Type": "application/json"},
    )
    assert r.status_code == 403  # not 400: the scope is checked before the body


def test_forbidden_in_spanish(client: TestClient) -> None:
    r = client.post(
        "/v2/events",
        json={},
        headers={"Authorization": f"Bearer {SECRET['read']}", "Accept-Language": "es"},
    )
    message = r.json()["error"]["message"]
    assert r.status_code == 403 and "ingest" in message and "token" in message
    assert message != "this token lacks the scope ingest"


def test_bare_token_is_admin_and_warns_once(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING):
        app = create_app(
            Settings(tokens=(BARE, "fake-other-bare-token", "x:read:fake-x-secret-0001"))
        )
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    r = TestClient(app).get("/v2/whoami", headers={"Authorization": f"Bearer {BARE}"})
    whoami_scopes = r.json()["scopes"]
    assert whoami_scopes == ["admin"] and len(warnings) == 1
    assert (
        "2 token(s)" in warnings[0].getMessage() and "a name and scopes" in warnings[0].getMessage()
    )
    assert BARE not in caplog.text and "fake-other-bare-token" not in caplog.text
    assert r.json()["name"] == digest(BARE).hex()[:8]


def test_named_tokens_give_no_warning(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING):
        create_app(Settings(tokens=("x:read:fake-x-secret-0001",)))
    assert not [r for r in caplog.records if r.levelno == logging.WARNING]


@pytest.mark.parametrize(
    "text, error",
    [
        ("a:bogus:s", "bogus"),
        ("a:read:", "secret"),
        ("a:read:x,a:write:y", "a"),
        ("a b:read:s", "name"),
        ("a::s", "scope"),
        ("a:read", "name:scope+scope:secret"),
        ("x:read:same-secret,y:write:same-secret", "'x' and 'y'"),
        ("same-secret,y:write:same-secret", "same secret"),
    ],
)
def test_parse_errors_name_the_item(text: str, error: str) -> None:
    with pytest.raises(ValueError) as raised:
        parse_tokens(text, source="env")
    assert error in str(raised.value)


@pytest.mark.parametrize("text", ["a:read:hidden-secret-1", "a:READ:hidden-secret-1"])
def test_parse_errors_never_show_the_secret(text: str) -> None:
    with pytest.raises(ValueError) as raised:
        parse_tokens(text + ",a:write:hidden-secret-2", source="env")
    assert "hidden-secret" not in str(raised.value)


def test_a_2_1_token_with_colons_is_not_shown() -> None:
    with pytest.raises(ValueError) as raised:
        parse_tokens("abc9:Xy7_9zQ:rest", source="env")
    message = str(raised.value)
    assert "unknown scope" in message and "item 1" in message
    assert all(part not in message for part in ("abc9", "Xy7_9zQ", "rest"))


def test_parse_tokens() -> None:
    tokens = parse_tokens(" ops:read+write:se:cr:et , , feed:ingest:f-1,legacy ", source="env")
    ops, feed, legacy = tokens
    assert (ops.name, ops.scopes, ops.digest) == ("ops", {"read", "write"}, digest("se:cr:et"))
    assert (feed.name, feed.scopes) == ("feed", {"ingest"})
    assert legacy.scopes == {"admin"} and legacy.bare and not ops.bare
    assert "se:cr:et" not in repr(tokens)
    assert parse_tokens("same,same", source="env") == parse_tokens("same", source="env")


def test_a_file_has_one_item_per_line() -> None:
    text = "# the console\nui:read+write:fake,with,commas\n\n  feed:ingest:fake-feed  \n"
    ui, feed = parse_tokens(text, source="file")
    assert ui.digest == digest("fake,with,commas") and feed.name == "feed"
    with pytest.raises(ValueError, match="line 2"):
        parse_tokens("# x\na:nope:s\n", source="file")


def test_settings_read_the_token_file(tmp_path: Path) -> None:
    path = tmp_path / "tokens"
    path.write_text("ui:read:fake-file-secret\n", encoding="utf-8")
    if os.name != "nt":
        path.chmod(0o600)
    s = Settings.from_env(
        {
            "PATTERNSTUDIO_API_TOKENS": "feed:ingest:fake-env",
            "PATTERNSTUDIO_API_TOKENS_FILE": str(path),
        }
    )
    assert s.tokens == ("feed:ingest:fake-env", "ui:read:fake-file-secret")
    assert "fake-file-secret" not in repr(s)


def test_settings_name_the_variable_of_a_bad_item(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="PATTERNSTUDIO_API_TOKENS: item 1"):
        Settings.from_env({"PATTERNSTUDIO_API_TOKENS": "a:bogus:fake"})
    path = tmp_path / "tokens"
    path.write_text("a:bogus:fake\n", encoding="utf-8")
    with pytest.raises(ValueError, match="PATTERNSTUDIO_API_TOKENS_FILE .*line 1"):
        Settings.from_env({"PATTERNSTUDIO_API_TOKENS_FILE": str(path)})
    with pytest.raises(ValueError, match="cannot be read"):
        Settings.from_env({"PATTERNSTUDIO_API_TOKENS_FILE": str(tmp_path / "missing")})
    with pytest.raises(ValueError, match="named 'a'"):  # across the variable and the file
        Settings(tokens=("a:read:fake-1", "a:write:fake-2"))


@skip_when(os.name == "nt", "platform", "POSIX permissions")
def test_token_file_readable_by_others_warns(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = tmp_path / "tokens"
    path.write_text("ui:read:fake-file-secret\n", encoding="utf-8")
    path.chmod(0o644)
    with caplog.at_level(logging.WARNING):
        Settings.from_env({"PATTERNSTUDIO_API_TOKENS_FILE": str(path)})
    warning = caplog.text
    assert str(path) in warning and "fake-file-secret" not in warning
    caplog.clear()
    path.chmod(0o600)
    with caplog.at_level(logging.WARNING):
        Settings.from_env({"PATTERNSTUDIO_API_TOKENS_FILE": str(path)})
    assert str(path) not in caplog.text


def test_openapi_lists_403_and_scope() -> None:
    schema = build_openapi(create_app(Settings()))
    scoped_ops = []
    for path, item in schema["paths"].items():
        for method, op in item.items():
            scope = ROUTE_SCOPES[(method.upper(), path)]
            if scope is None:
                assert "403" not in op["responses"] and "x-patternstudio-scope" not in op
            else:
                scoped_ops.append(op)
                assert op["x-patternstudio-scope"] == scope
    assert scoped_ops
    assert all("403" in op["responses"] and op["x-patternstudio-scope"] for op in scoped_ops)


def _get(c: TestClient, path: str, scope: str) -> Any:
    return c.get(path, headers={"Authorization": f"Bearer {SECRET[scope]}"})


def test_a_router_included_with_a_prefix_needs_admin() -> None:
    from fastapi import APIRouter

    app = create_app(Settings(tokens=ITEMS))
    router = APIRouter()

    @router.get("/thing")
    def thing() -> dict[str, bool]:
        return {"ok": True}

    app.include_router(router, prefix="/v2/prefixed")
    c = TestClient(app)
    for scope in LIMITED:
        r = _get(c, "/v2/prefixed/thing", scope)
        assert (r.status_code, r.json()["error"]["code"]) == (403, "forbidden"), scope
    assert _get(c, "/v2/prefixed/thing", "admin").status_code == 200
    assert c.get("/v2/prefixed/thing").status_code == 401


def test_a_route_added_after_the_start_needs_admin() -> None:
    app = create_app(Settings(tokens=ITEMS))
    c = TestClient(app)
    assert _get(c, "/v2/rules", "read").status_code == 200  # the middleware is built now

    @app.get("/v2/late")
    def late() -> dict[str, bool]:
        return {"ok": True}

    r = _get(c, "/v2/late", "read")
    assert r.status_code == 403 and r.json()["error"]["details"] == {"scope": "admin"}
    assert _get(c, "/v2/late", "admin").status_code == 200


def test_a_websocket_route_without_an_entry_needs_admin() -> None:
    app = create_app(Settings(tokens=ITEMS))

    @app.websocket("/v2/socket")
    async def socket(ws: WebSocket) -> None:
        await ws.accept()
        await ws.send_text("hello")
        await ws.close()

    assert ("WEBSOCKET", "/v2/socket") in routes_of(app) - set(ROUTE_SCOPES)
    c = TestClient(app)
    with (
        pytest.raises(WebSocketDisconnect) as closed,
        c.websocket_connect(
            "/v2/socket", headers={"Authorization": f"Bearer {SECRET['read']}"}
        ) as ws,
    ):
        ws.receive_text()
    assert closed.value.code == 1008
    with c.websocket_connect(
        "/v2/socket", headers={"Authorization": f"Bearer {SECRET['admin']}"}
    ) as ws:
        assert ws.receive_text() == "hello"


def test_the_app_has_no_websocket_route() -> None:
    assert not [k for k in routes_of(create_app(Settings())) if k[0] == "WEBSOCKET"]


def test_a_name_may_not_be_the_id_of_a_bare_token() -> None:
    bare_id = digest(BARE).hex()[:8]
    for text in (f"{BARE},{bare_id}:read:fake-x-secret", f"{bare_id}:read:fake-x-secret,{BARE}"):
        with pytest.raises(ValueError, match="id of a token without a name"):
            parse_tokens(text, source="env")


def test_a_short_named_secret_warns_once_without_pieces(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING):
        create_app(Settings(tokens=("x:admin:rest", "y:read+write:abc", "z:read:" + "s" * 16)))
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1 and warnings[0].startswith("2 named token(s)")
    assert "shorter than 16 characters" in warnings[0] and "upgrade notes" in warnings[0]
    assert all(piece not in caplog.text for piece in ("rest", "abc", "'x'", "'y'"))


def test_parse_errors_name_the_place_of_an_empty_secret() -> None:
    with pytest.raises(ValueError) as raised:
        parse_tokens("ok:read:fake-1,named:read:", source="env")
    assert "item 2" in str(raised.value) and "named" not in str(raised.value)

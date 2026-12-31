from __future__ import annotations

import re
import subprocess
import sys
from collections.abc import Callable, Iterable, Iterator
from typing import Any

import pytest
from fastapi import FastAPI, Request, WebSocket
from fastapi.exceptions import RequestValidationError
from fastapi.testclient import TestClient
from starlette.routing import Mount, Route
from starlette.websockets import WebSocketDisconnect

import patternstudio
from patternstudio.api.app import create_app
from patternstudio.api.settings import Settings

from .conftest import TOKEN

Auth = Callable[[str], dict[str, str]]


def _assert_error(body: dict[str, object], code: str) -> None:
    assert set(body) == {"error"}
    err = body["error"]
    assert isinstance(err, dict)
    assert err["code"] == code
    assert isinstance(err["message"], str)
    assert "details" in err


def test_health_open_without_token_and_reports_version(client: TestClient) -> None:
    r = client.get("/v2/health")
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "ok" and body["version"] == patternstudio.__version__


def test_health_reports_the_limits_a_client_needs_to_split_batches() -> None:
    s = Settings(tokens=(TOKEN,), max_ingest_batch=7, max_body_bytes=2_000_000, max_event_bytes=999)
    c = TestClient(create_app(s))
    limits = c.get("/v2/health").json()["limits"]  # open: no token
    assert limits == {
        "max_ingest_batch": 7,
        "max_body_bytes": 2_000_000,
        "max_event_bytes": 999,
        "max_dryrun_events": s.max_dryrun_events,
    }


def test_protected_route_401_when_no_tokens_configured() -> None:
    c = TestClient(create_app(Settings()), raise_server_exceptions=False)
    r = c.get("/v2/rules")
    assert r.status_code == 401
    r = c.get("/v2/rules", headers={"Authorization": "Bearer "})
    assert r.status_code == 401
    r = c.get("/v2/rules", headers={"Authorization": "Bearer anything"})
    assert r.status_code == 401


def test_wrong_malformed_missing_bearer_all_401_same_body(client: TestClient) -> None:
    cases: list[tuple[str, dict[str, str]]] = [
        ("/v2/rules", {}),
        ("/v2/rules", {"Authorization": f"Basic {TOKEN}"}),
        ("/v2/rules", {"Authorization": "Bearer"}),
        ("/v2/rules", {"Authorization": "Bearer wrong"}),
        ("/v2/rules", {"Authorization": f"Bearer  {TOKEN}"}),  # two spaces
        (f"/v2/rules?token={TOKEN}", {}),
        (f"/v2/rules?access_token={TOKEN}", {}),
    ]
    bodies = []
    for url, headers in cases:
        r = client.get(url, headers=headers)
        assert r.status_code == 401, (url, headers)
        assert r.headers["www-authenticate"] == "Bearer"
        _assert_error(r.json(), "unauthorized")
        bodies.append(r.json())
    assert all(b == bodies[0] for b in bodies)


def test_valid_token_passes(client: TestClient, auth: Auth) -> None:
    r = client.get("/v2/rules", headers=auth(TOKEN))
    assert r.status_code == 200
    assert TOKEN not in r.text
    # scheme is case-insensitive
    r = client.get("/v2/rules", headers={"Authorization": f"bearer {TOKEN}"})
    assert r.status_code == 200
    r = client.get("/v2/rules", headers={"Authorization": f"BEARER {TOKEN}"})
    assert r.status_code == 200


def test_multiple_tokens() -> None:
    c = TestClient(create_app(Settings(tokens=("a1", "b2"))))
    assert c.get("/v2/rules", headers={"Authorization": "Bearer b2"}).status_code == 200
    assert c.get("/v2/rules", headers={"Authorization": "Bearer a1"}).status_code == 200
    assert c.get("/v2/rules", headers={"Authorization": "Bearer c3"}).status_code == 401


def test_auth_disabled_flag_opens_routes_only_when_explicit() -> None:
    open_c = TestClient(create_app(Settings(auth_disabled=True)))
    assert open_c.get("/v2/rules").status_code == 200
    closed = TestClient(create_app(Settings()), raise_server_exceptions=False)
    assert closed.get("/v2/rules").status_code == 401
    assert Settings().auth_disabled is False


def test_error_body_shape_for_404_422_413_and_unhandled_500_without_traceback() -> None:
    app = create_app(Settings(tokens=(TOKEN,), max_body_bytes=100))

    @app.post("/v2/_echo")
    async def echo(payload: dict[str, int]) -> dict[str, int]:
        return payload

    @app.get("/v2/_boom")
    async def boom() -> None:
        raise RuntimeError("secret detail C:\\private\\path")

    c = TestClient(app, raise_server_exceptions=False, headers={"Authorization": f"Bearer {TOKEN}"})
    r = c.get("/v2/nope")
    assert r.status_code == 404
    _assert_error(r.json(), "not_found")

    r = c.post("/v2/_echo", json={"a": "not-an-int"})
    assert r.status_code == 422
    _assert_error(r.json(), "validation_error")

    r = c.post("/v2/_echo", content=b"x" * 500, headers={"Content-Type": "application/json"})
    assert r.status_code == 413
    _assert_error(r.json(), "payload_too_large")

    r = c.get("/v2/_boom")
    assert r.status_code == 500
    _assert_error(r.json(), "internal_error")
    assert "secret" not in r.text and "Traceback" not in r.text and "private" not in r.text

    r = c.put("/v2/health")
    assert r.status_code == 405
    _assert_error(r.json(), "method_not_allowed")


def test_body_over_limit_413_before_parsing() -> None:
    app = create_app(Settings(tokens=(TOKEN,), max_body_bytes=100))
    parsed: list[bool] = []

    @app.post("/v2/_raw")
    async def raw(request: Request) -> dict[str, int]:
        body = await request.body()
        parsed.append(True)  # only reached when the whole body was accepted
        return {"n": len(body)}

    c = TestClient(app, raise_server_exceptions=False, headers={"Authorization": f"Bearer {TOKEN}"})
    big = b"x" * 101
    # Content-Length path
    r = c.post("/v2/_raw", content=big)
    assert r.status_code == 413

    # chunked path (no Content-Length)
    def gen() -> Iterator[bytes]:
        for _ in range(11):
            yield b"y" * 10

    r = c.post("/v2/_raw", content=gen())
    assert r.status_code == 413
    _assert_error(r.json(), "payload_too_large")
    assert parsed == []  # handler never saw a complete oversize body
    # exactly at the limit passes, in both modes
    assert c.post("/v2/_raw", content=b"x" * 100).json() == {"n": 100}

    def gen_ok() -> Iterator[bytes]:
        for _ in range(10):
            yield b"y" * 10

    assert c.post("/v2/_raw", content=gen_ok()).json() == {"n": 100}


def test_cors_off_by_default_and_exact_origin_when_configured() -> None:
    origin = "https://ui.example.com"
    off = TestClient(create_app(Settings(tokens=(TOKEN,))))
    r = off.get("/v2/health", headers={"Origin": origin})
    assert "access-control-allow-origin" not in r.headers

    on = TestClient(create_app(Settings(tokens=(TOKEN,), cors_origins=(origin,))))
    r = on.get("/v2/health", headers={"Origin": origin})
    assert r.headers["access-control-allow-origin"] == origin
    r = on.get("/v2/health", headers={"Origin": "https://evil.example.com"})
    assert "access-control-allow-origin" not in r.headers
    # preflight does not bypass auth of the real request
    r = on.options(
        "/v2/rules",
        headers={"Origin": origin, "Access-Control-Request-Method": "GET"},
    )
    assert r.headers["access-control-allow-origin"] == origin
    assert on.get("/v2/rules", headers={"Origin": origin}).status_code == 401


def test_settings_from_env_and_repr_masks_tokens() -> None:
    s = Settings.from_env(
        {
            "PATTERNSTUDIO_API_TOKENS": " a-token , b-token,,",
            "PATTERNSTUDIO_API_DB": "/data/x.db",
            "PATTERNSTUDIO_API_CORS": "https://a.example, https://b.example",
            "PATTERNSTUDIO_API_MAX_BODY_BYTES": "2048",
            "PATTERNSTUDIO_API_AUTH_DISABLED": "true",
        }
    )
    assert s.tokens == ("a-token", "b-token")
    assert s.db_path == "/data/x.db"
    assert s.cors_origins == ("https://a.example", "https://b.example")
    assert s.max_body_bytes == 2048
    assert s.auth_disabled is True
    assert "a-token" not in repr(s) and "b-token" not in repr(s)
    assert "a-token" not in str(s)
    d = Settings.from_env({})
    assert d.tokens == () and d.auth_disabled is False and d.db_path == ":memory:"


def test_import_patternstudio_without_api_extra() -> None:
    code = (
        "import sys\n"
        "for m in ('fastapi', 'starlette', 'uvicorn', 'httpx'):\n"
        "    sys.modules[m] = None\n"
        "import patternstudio, patternstudio.runtime\n"
        "print('ok')\n"
    )
    out = subprocess.run(
        [sys.executable, "-c", code], check=False, capture_output=True, text=True, timeout=60
    )
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == "ok"


def test_create_app_returns_fastapi() -> None:
    assert isinstance(create_app(Settings()), FastAPI)


def _unauth_app() -> TestClient:
    app = create_app(Settings(tokens=(TOKEN,)))

    @app.post("/v2/_open_by_mistake")
    async def forgot_depends(payload: dict[str, int]) -> dict[str, int]:
        return payload

    @app.websocket("/v2/_ws")
    async def ws(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("hi")
        await websocket.close()

    return TestClient(app, raise_server_exceptions=False)


def test_default_deny_invalid_json_401_not_422() -> None:
    c = _unauth_app()
    r = c.post(
        "/v2/_open_by_mistake",
        content=b"{not json",
        headers={"Content-Type": "application/json"},
    )
    assert r.status_code == 401
    assert r.headers["www-authenticate"] == "Bearer"
    _assert_error(r.json(), "unauthorized")


def test_default_deny_route_without_depends_and_unknown_path() -> None:
    c = _unauth_app()
    ref = c.get("/v2/rules").json()
    for method, url in [
        ("post", "/v2/_open_by_mistake"),
        ("get", "/v2/does-not-exist"),
        ("get", "/anything"),
        ("put", "/v2/health"),
    ]:
        r = c.request(method, url, json={"a": 1})
        assert r.status_code == 401, url
        assert r.json() == ref
        assert r.headers["www-authenticate"] == "Bearer"
    ok = c.post("/v2/_open_by_mistake", json={"a": 1}, headers={"Authorization": f"Bearer {TOKEN}"})
    assert ok.status_code == 200
    assert c.get("/v2/health").status_code == 200


def _routes(routes: Iterable[Any]) -> Iterator[tuple[str, str]]:
    """Every (method, path) that the app serves, in the OpenAPI document or not."""
    for route in routes:
        if isinstance(route, Route):
            for method in route.methods or ():
                yield method.lower(), route.path
        elif isinstance(route, Mount):
            yield "get", route.path + "/"
        else:  # recent versions of FastAPI keep the included routers as they are
            yield from _routes(route.original_router.routes)


# the health check, and the static files of the console with the redirects to them
OPEN_ROUTES = (
    {("get", "/v2/health")}
    | {(m, "/v2/ready") for m in ("get", "head", "options")}
    | {(method, path) for method in ("get", "head") for path in ("/", "/ui", "/ui/")}
)


def test_every_route_but_the_open_ones_refuses_requests_without_a_valid_token() -> None:
    """Whatever a route declares: one that is added later is covered too."""
    app = create_app(Settings(tokens=(TOKEN,)))

    @app.get("/v2/_hidden", include_in_schema=False)
    def hidden() -> None: ...

    c = TestClient(app, raise_server_exceptions=False)
    routes = set(_routes(app.routes))
    documented = {(m, p) for p, item in app.openapi()["paths"].items() for m in item}
    assert len(documented) > 25 and ("get", "/v2/health") in documented
    assert routes >= documented | {("get", "/v2/_hidden")}
    for method, path in sorted(routes - OPEN_ROUTES):
        url = re.sub(r"\{[^}]*\}", "1", path)
        for headers in ({}, {"Authorization": "Bearer wrong"}, {"Authorization": TOKEN}):
            r = c.request(method, url, headers=headers)
            assert r.status_code == 401, (method, path)
            _assert_error(r.json(), "unauthorized")
            assert r.headers["www-authenticate"] == "Bearer"


def test_default_deny_websocket_rejected_without_token() -> None:
    c = _unauth_app()
    with pytest.raises(WebSocketDisconnect), c.websocket_connect("/v2/_ws"):
        pass
    with c.websocket_connect("/v2/_ws", headers={"Authorization": f"Bearer {TOKEN}"}) as ws:
        assert ws.receive_text() == "hi"


def test_chunked_oversize_on_typed_body_endpoint_is_413() -> None:
    app = create_app(Settings(tokens=(TOKEN,), max_body_bytes=100))

    @app.post("/v2/_echo")
    async def echo(payload: dict[str, str]) -> dict[str, str]:
        return payload

    c = TestClient(app, raise_server_exceptions=False)

    def gen() -> Iterator[bytes]:
        yield b'{"k": "'
        for _ in range(20):
            yield b"y" * 10
        yield b'"}'

    r = c.post(
        "/v2/_echo",
        content=gen(),
        headers={"Content-Type": "application/json", "Authorization": f"Bearer {TOKEN}"},
    )
    assert r.status_code == 413
    _assert_error(r.json(), "payload_too_large")


def test_from_env_bad_int_names_the_variable() -> None:
    with pytest.raises(ValueError, match="PATTERNSTUDIO_API_MAX_BODY_BYTES"):
        Settings.from_env({"PATTERNSTUDIO_API_MAX_BODY_BYTES": "lots"})


def test_preflight_bypasses_auth_only_with_an_origin() -> None:
    origin = "https://ui.example.com"
    c = TestClient(create_app(Settings(tokens=(TOKEN,), cors_origins=(origin,))))
    preflight = {"Access-Control-Request-Method": "GET"}
    assert c.options("/v2/rules", headers={**preflight, "Origin": origin}).status_code == 200
    for path in ("/v2/rules", "/v2/nope"):  # not a browser: no route information without a token
        assert c.options(path, headers=preflight).status_code == 401


def test_cors_methods_headers_restricted_and_no_credentials() -> None:
    origin = "https://ui.example.com"
    c = TestClient(create_app(Settings(tokens=(TOKEN,), cors_origins=(origin,))))
    r = c.options(
        "/v2/health",
        headers={
            "Origin": origin,
            "Access-Control-Request-Method": "DELETE",
            "Access-Control-Request-Headers": "authorization",
        },
    )
    assert r.status_code == 200
    assert "access-control-allow-credentials" not in r.headers
    assert "*" not in r.headers["access-control-allow-methods"]
    assert "*" not in r.headers["access-control-allow-headers"]
    bad = c.options(
        "/v2/health",
        headers={
            "Origin": origin,
            "Access-Control-Request-Method": "TRACE",
            "Access-Control-Request-Headers": "x-evil",
        },
    )
    assert bad.status_code == 400


def test_validation_error_body_is_bounded(client: TestClient, auth: Auth) -> None:
    fields = {f"k{i}": "z" for i in range(70_000)}
    r = client.put("/v2/streams/x", json={"fields": fields}, headers=auth())
    assert r.status_code == 422 and len(r.content) < 20_000
    details = r.json()["error"]["details"]
    assert len(details) == 20
    assert set(details[0]) == {"loc", "msg", "type"} and details[0]["loc"][:2] == ["body", "fields"]


def test_validation_error_texts_and_loc_are_truncated() -> None:
    app = create_app(Settings(tokens=(TOKEN,)))

    @app.get("/v2/_bad")
    async def bad() -> None:
        loc = ("body", "k" * 5000, *range(300))
        raise RequestValidationError([{"loc": loc, "msg": "m" * 5000, "type": "t"}] * 50)

    r = TestClient(app).get("/v2/_bad", headers={"Authorization": f"Bearer {TOKEN}"})
    details = r.json()["error"]["details"]
    assert r.status_code == 422 and len(details) == 20 and len(r.content) < 20_000
    assert len(details[0]["msg"]) == 160 and len(details[0]["loc"][1]) == 160
    assert len(details[0]["loc"]) == 10

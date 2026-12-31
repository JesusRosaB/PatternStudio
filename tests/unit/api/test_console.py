from __future__ import annotations

import asyncio
import mimetypes
import os
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

import patternstudio.api
from patternstudio.api.app import create_app
from patternstudio.api.console import ConsoleFiles
from patternstudio.api.settings import Settings

from .conftest import TOKEN

CSP = (
    "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; "
    "connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; "
    "form-action 'self'"
)
AuthFn = Callable[[str], dict[str, str]]


def raw_get(
    app: Any, path: str, method: str = "GET", root_path: str = "", token: str | None = None
) -> tuple[int, bytes]:
    """Send ``path`` as a server passes it on, decoded: an HTTP client resolves ``..`` itself."""
    sent: list[dict[str, Any]] = []
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "root_path": root_path,
        "query_string": b"",
        "headers": [] if token is None else [(b"authorization", f"Bearer {token}".encode())],
        "client": ("127.0.0.1", 1),
        "server": ("testserver", 80),
    }

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    asyncio.run(app(scope, receive, send))
    return sent[0]["status"], b"".join(m.get("body", b"") for m in sent[1:])


def test_console_served_without_token(client: TestClient) -> None:
    r = client.get("/ui/")
    assert r.status_code == 200 and r.headers["content-type"].startswith("text/html")
    assert client.head("/ui/").status_code == 200
    assert client.get("/v2/rules").status_code == 401
    assert client.get("/uix").status_code == 401
    assert client.post("/ui/").status_code == 401


def test_console_page_uses_only_its_own_files(client: TestClient) -> None:
    page = client.get("/ui/").text
    urls = re.findall(r'(?:src|href)="([^"]*)"', page)
    assert any(u.endswith(".js") for u in urls) and any(u.endswith(".css") for u in urls)
    for url in urls:
        assert url.startswith("/ui/"), url
        assert client.get(url).status_code == 200, url
    # the content security policy blocks inline scripts
    assert all("src=" in tag for tag in re.findall(r"<script[^>]*>", page))


def test_console_is_read_only(client: TestClient, auth: AuthFn) -> None:
    for method in ("POST", "PUT", "DELETE"):
        assert client.request(method, "/ui/", headers=auth(TOKEN)).status_code == 405


@pytest.mark.parametrize("path", ["/", "/ui"])
def test_console_redirects(client: TestClient, path: str) -> None:
    for method in ("GET", "HEAD"):
        r = client.request(method, path, follow_redirects=False)
        assert r.status_code == 307 and r.headers["location"] == "/ui/"
    assert client.post(path, follow_redirects=False).status_code == 401


def test_console_headers(client: TestClient) -> None:
    ok = client.get("/ui/")
    for r in (ok, client.get("/ui/missing.js")):
        assert r.headers["content-security-policy"] == CSP
        assert r.headers["x-content-type-options"] == "nosniff"
        assert r.headers["referrer-policy"] == "no-referrer"
    assert ok.headers["cache-control"] == "no-cache"
    again = client.get("/ui/", headers={"If-None-Match": ok.headers["etag"]})
    assert again.status_code == 304 and again.headers["cache-control"] == "no-cache"


def test_console_missing_file_is_a_404_in_the_error_format(client: TestClient) -> None:
    r = client.get("/ui/assets/missing.js")
    assert r.status_code == 404 and r.json()["error"]["code"] == "not_found"


@pytest.mark.parametrize("path", ["/ui/../app.py", "/ui/%2e%2e/app.py", "/ui/..%5capp.py"])
def test_console_no_traversal(client: TestClient, path: str) -> None:
    r = client.get(path)
    assert r.status_code in (401, 404) and "create_app" not in r.text


@pytest.mark.parametrize(
    "path",
    [
        "/ui/../app.py",
        "/ui/..\\app.py",
        "/ui/assets/../../app.py",
        "/ui//" + str(Path(patternstudio.api.__file__).with_name("app.py")),
        "/ui/NUL",
        "/ui/../v2/rules",
    ],
)
def test_console_no_traversal_with_a_raw_path(client: TestClient, path: str) -> None:
    status, body = raw_get(client.app, path)
    assert status == 404 and b"create_app" not in body


MARK = "marked-path"


@pytest.fixture
def touched(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The paths with ``MARK`` that reach the file system. They stop here: on Windows resolving
    ``\\\\host\\share`` opens a connection to that host, and a test must not do that either."""
    seen: list[str] = []

    def guard(name: str) -> None:
        real = getattr(os.path if name == "realpath" else os, name)

        def stub(path: Any, *args: Any, **kwargs: Any) -> Any:
            if MARK in str(path):
                seen.append(f"{name} {path}")
                raise FileNotFoundError(path)
            return real(path, *args, **kwargs)

        monkeypatch.setattr(os.path if name == "realpath" else os, name, stub)

    guard("realpath")
    guard("stat")
    return seen


def test_the_guard_sees_a_path_that_is_looked_up(client: TestClient, touched: list[str]) -> None:
    assert raw_get(client.app, f"/ui/{MARK}")[0] in (404, 500)
    assert touched


@pytest.mark.parametrize(
    "path",
    [
        f"\\\\{MARK}\\share\\x",
        f"a/\\\\{MARK}\\share\\x",
        f"\\\\?\\UNC\\{MARK}\\share\\x",
        f"\\{MARK}",
        f"C:\\{MARK}",
        f"C:{MARK}",
        f"{MARK}:stream",
        f"{MARK}\x00b",
        f"..\\..\\{MARK}",
        f"../../{MARK}",
        f"..\\{MARK}",
        f"../{MARK}",
    ],
)
@pytest.mark.parametrize("method", ["GET", "HEAD"])
def test_console_never_looks_up_a_path_outside_its_folder(
    client: TestClient, touched: list[str], path: str, method: str
) -> None:
    if os.name != "nt" and path.startswith("a/"):
        path = path[2:]
    assert raw_get(client.app, f"/ui/{path}", method)[0] == 404
    assert touched == []


@pytest.mark.parametrize("path", [f"/{MARK}", f"//{MARK}/share", f"\\{MARK}", f"C:/{MARK}"])
def test_console_lookup_refuses_absolute_paths(
    tmp_path: Path, touched: list[str], path: str
) -> None:
    assert ConsoleFiles(directory=tmp_path).lookup_path(path) == ("", None)
    assert touched == []


def test_console_exemption_does_not_open_the_api_under_a_root_path(client: TestClient) -> None:
    # a server started with the root path /ui passes on /ui/v2/rules, which routes to /v2/rules
    assert raw_get(client.app, "/ui/v2/rules", root_path="/ui", token=TOKEN)[0] == 200
    assert raw_get(client.app, "/ui/v2/rules", root_path="/ui")[0] == 401


def test_console_off(auth: AuthFn) -> None:
    app = create_app(Settings(tokens=(TOKEN,), console=False))
    c = TestClient(app, raise_server_exceptions=False)
    for path in ("/ui/", "/ui", "/"):
        assert c.get(path).status_code == 401
        assert c.get(path, headers=auth(TOKEN)).status_code == 404


def test_console_routes_are_not_in_the_openapi_document(client: TestClient) -> None:
    app: Any = client.app
    assert all(p.startswith("/v2/") for p in app.openapi()["paths"])


def test_console_paths_are_not_metric_labels(client: TestClient, auth: AuthFn) -> None:
    client.get("/ui/")
    client.get("/ui/some-made-up-path")
    text = client.get("/v2/metrics", headers=auth(TOKEN)).text
    assert "some-made-up-path" not in text


def test_console_scripts_have_a_type_a_browser_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Windows reads the types from the registry, where .js is text/plain on some machines
    monkeypatch.setattr(mimetypes, "guess_type", lambda *a, **k: ("text/plain", None))
    for name in ("a.js", "a.css", "a.svg"):
        (tmp_path / name).write_text("x", encoding="utf-8")
    c = TestClient(ConsoleFiles(directory=tmp_path, html=True))
    types = [c.get(f"/a.{ext}").headers["content-type"] for ext in ("js", "css", "svg")]
    assert types == ["text/javascript; charset=utf-8", "text/css; charset=utf-8", "image/svg+xml"]


def test_console_setting_from_env() -> None:
    name = "PATTERNSTUDIO_API_CONSOLE"
    assert Settings().console is True and Settings.from_env({}).console is True
    for value in ("0", "false", "False", "no", "off"):
        assert Settings.from_env({name: value}).console is False
    for value in ("1", "true", " "):
        assert Settings.from_env({name: value}).console is True
    with pytest.raises(ValueError, match=name):
        Settings.from_env({name: "flase"})

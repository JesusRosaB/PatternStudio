"""The web console: static files under ``/ui/``, public because they hold no data.

Every data call of the console goes to ``/v2`` and needs a token. The content security policy
allows this origin only, so the page cannot load from or send to any other host.
"""

from __future__ import annotations

import os
from pathlib import Path, PurePath

from starlette.exceptions import HTTPException
from starlette.requests import Request
from starlette.responses import RedirectResponse, Response
from starlette.routing import BaseRoute, Mount, Route
from starlette.staticfiles import StaticFiles
from starlette.types import Scope

UI_DIR = Path(__file__).with_name("ui")
SECURITY_HEADERS = {
    "Content-Security-Policy": (
        "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; "
        "connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; "
        "form-action 'self'"
    ),
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
}
# Python takes the types from the Windows registry, where .js can be text/plain: with ``nosniff``
# a browser then refuses to run the script
CONTENT_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".svg": "image/svg+xml",
}


class ConsoleFiles(StaticFiles):
    def lookup_path(self, path: str) -> tuple[str, os.stat_result | None]:
        r"""Refuse absolute and parent paths before the file system sees them.

        Some versions of Starlette (0.48) resolve them first and compare later. On Windows resolving
        ``\\host\share`` connects to that host, which anyone could then choose without a token.
        """
        outside = path == ".." or path.startswith(("/", "\\", "../", "..\\"))
        if outside or ":" in path or "\x00" in path:
            return "", None
        return super().lookup_path(path)

    async def get_response(self, path: str, scope: Scope) -> Response:
        try:
            response = await super().get_response(path, scope)
        except HTTPException as exc:
            exc.headers = {**(exc.headers or {}), **SECURITY_HEADERS}
            raise
        response.headers.update(SECURITY_HEADERS)
        response.headers["Cache-Control"] = "no-cache"  # keep a copy, but ask (ETag) before use
        if response.status_code == 200:
            suffix = PurePath(path).suffix.lower() or ".html"  # a directory is its index.html
            if suffix in CONTENT_TYPES:
                response.headers["Content-Type"] = CONTENT_TYPES[suffix]
        return response


async def _to_console(_: Request) -> Response:
    return RedirectResponse("/ui/")


def console_routes() -> list[BaseRoute]:
    """Plain Starlette routes, which the OpenAPI document leaves out."""
    return [
        Route("/", _to_console),
        Route("/ui", _to_console),
        Mount("/ui", ConsoleFiles(directory=UI_DIR, html=True)),
    ]


def is_console_request(scope: Scope) -> bool:
    """Whether an HTTP request reads the console, which needs no token.

    With a root path the router strips a prefix that ``path`` still has, so ``/ui/v2/rules`` could
    be ``/v2/rules``: such requests get no exemption.
    """
    if scope["method"] not in ("GET", "HEAD") or scope.get("root_path"):
        return False
    path: str = scope["path"]
    return path in ("/", "/ui") or path.startswith("/ui/")

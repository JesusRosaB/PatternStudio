"""FastAPI app factory for the ``/v2`` API."""

from __future__ import annotations

import logging
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.openapi.utils import get_openapi
from fastapi.responses import JSONResponse
from starlette.datastructures import Headers
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.types import ASGIApp, Message, Receive, Scope, Send

import patternstudio
from patternstudio.api.auth import ANONYMOUS, authenticate, digests, unauthorized
from patternstudio.api.context import ApiContext
from patternstudio.api.deploy import Deployer, NullDeployer
from patternstudio.api.errors import ApiError, error_body, error_response
from patternstudio.api.routes_dryrun import build_dryrun_router
from patternstudio.api.routes_rules import build_rules_router
from patternstudio.api.routes_streams import build_streams_router
from patternstudio.api.routes_validate import build_validate_router
from patternstudio.api.settings import Settings
from patternstudio.api.store import RuleStore, SqliteRuleStore
from patternstudio.api.streams import MemoryStreamRegistry, SqliteStreamRegistry, StreamRegistry

log = logging.getLogger("patternstudio.api")

_HTTP_CODES = {
    400: "bad_request",
    401: "unauthorized",
    403: "forbidden",
    404: "not_found",
    405: "method_not_allowed",
    409: "conflict",
    413: "payload_too_large",
    415: "unsupported_media_type",
    422: "validation_error",
    429: "rate_limited",
}


class _TooLarge(Exception):
    pass


class BodyLimitMiddleware:
    """Pure ASGI: rejects with 413 by Content-Length and by counting streamed bytes."""

    def __init__(self, app: ASGIApp, max_bytes: int) -> None:
        self.app = app
        self.max_bytes = max_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        response = error_response(
            413, "payload_too_large", f"request body exceeds {self.max_bytes} bytes"
        )
        for name, value in scope["headers"]:
            if name == b"content-length":
                try:
                    too_big = int(value) > self.max_bytes
                except ValueError:
                    too_big = False
                if too_big:
                    await response(scope, receive, send)
                    return
        seen = 0
        started = False
        overflowed = False

        async def limited_receive() -> Message:
            nonlocal seen, overflowed
            message = await receive()
            if message["type"] == "http.request":
                seen += len(message.get("body", b""))
                if seen > self.max_bytes:
                    overflowed = True
                    raise _TooLarge
            return message

        async def guarded_send(message: Message) -> None:
            nonlocal started
            if overflowed and not started:
                return  # discard whatever the app answered (e.g. FastAPI's 400)
            if message["type"] == "http.response.start":
                started = True
            await send(message)

        try:
            await self.app(scope, limited_receive, guarded_send)
        except _TooLarge:
            pass
        if overflowed and not started:
            await response(scope, receive, send)


class AuthMiddleware:
    """Default-deny auth for every http/websocket request; only ``GET /v2/health`` is open."""

    def __init__(self, app: ASGIApp, settings: Settings, cors: bool) -> None:
        self.app = app
        self.disabled = settings.auth_disabled
        self.known = digests(settings.tokens)
        self.cors = cors

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        kind = scope["type"]
        if kind not in ("http", "websocket"):
            await self.app(scope, receive, send)
            return
        if self.disabled:
            scope.setdefault("state", {})["token_id"] = ANONYMOUS
            await self.app(scope, receive, send)
            return
        headers = Headers(scope=scope)
        if kind == "http":
            method = scope["method"]
            if method == "GET" and scope["path"] == "/v2/health":
                await self.app(scope, receive, send)
                return
            if self.cors and method == "OPTIONS" and "access-control-request-method" in headers:
                await self.app(scope, receive, send)
                return
        tid = authenticate(headers.get("authorization"), self.known)
        if tid is None:
            if kind == "websocket":
                await send({"type": "websocket.close", "code": 1008})
                return
            err = unauthorized()
            await error_response(err.status, err.code, err.message, None, err.headers)(
                scope, receive, send
            )
            return
        scope.setdefault("state", {})["token_id"] = tid
        await self.app(scope, receive, send)


def create_app(
    settings: Settings,
    *,
    store: RuleStore | None = None,
    backend: object | None = None,
    nl: object | None = None,
    deployer: Deployer | None = None,
    streams: StreamRegistry | None = None,
) -> FastAPI:
    """Build the app. ``backend``/``nl`` are accepted for later tasks and ignored."""
    del backend, nl
    app = FastAPI(
        title="PatternStudio API",
        version=patternstudio.__version__,
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )
    app.state.settings = settings
    app.state.token_digests = digests(settings.tokens)
    if streams is None:
        in_memory = settings.db_path == ":memory:" or settings.db_path.startswith("file::memory:")
        streams = MemoryStreamRegistry() if in_memory else SqliteStreamRegistry(settings.db_path)
    ctx = ApiContext(
        settings=settings,
        store=store if store is not None else SqliteRuleStore(settings.db_path),
        deployer=deployer if deployer is not None else NullDeployer(),
        streams=streams,
    )

    @app.exception_handler(ApiError)
    async def _api_error(_: Request, exc: ApiError) -> JSONResponse:
        return error_response(exc.status, exc.code, exc.message, exc.details, exc.headers)

    @app.exception_handler(StarletteHTTPException)
    async def _http_error(_: Request, exc: StarletteHTTPException) -> JSONResponse:
        code = _HTTP_CODES.get(exc.status_code, "http_error")
        headers = dict(exc.headers) if exc.headers else None
        return error_response(exc.status_code, code, str(exc.detail), None, headers)

    @app.exception_handler(RequestValidationError)
    async def _validation_error(_: Request, exc: RequestValidationError) -> JSONResponse:
        details = [
            {
                "loc": [str(p) for p in e.get("loc", ())],
                "msg": str(e.get("msg", "")),
                "type": str(e.get("type", "")),
            }
            for e in exc.errors()
        ]
        return error_response(422, "validation_error", "request validation failed", details)

    @app.exception_handler(RecursionError)
    async def _too_deep(_: Request, exc: RecursionError) -> JSONResponse:
        return error_response(422, "invalid_json", "request body is nested too deeply")

    @app.exception_handler(Exception)
    async def _unhandled(request: Request, exc: Exception) -> JSONResponse:
        log.error("unhandled %s on %s %s", type(exc).__name__, request.method, request.url.path)
        return JSONResponse(error_body("internal_error", "internal server error"), status_code=500)

    @app.get("/v2/health")
    async def health() -> dict[str, str]:
        return {"status": "ok", "version": patternstudio.__version__}

    app.include_router(build_rules_router(ctx))
    app.include_router(build_validate_router(ctx))
    app.include_router(build_streams_router(ctx))
    app.include_router(build_dryrun_router(ctx))

    def _openapi() -> dict[str, Any]:
        if app.openapi_schema is None:
            schema = get_openapi(title=app.title, version=app.version, routes=app.routes)
            schema.setdefault("components", {}).setdefault("securitySchemes", {})["bearerAuth"] = {
                "type": "http",
                "scheme": "bearer",
            }
            schema["security"] = [{"bearerAuth": []}]
            schema["paths"]["/v2/health"]["get"]["security"] = []  # the only open route
            app.openapi_schema = schema
        return app.openapi_schema

    app.openapi = _openapi  # type: ignore[method-assign]

    app.add_middleware(AuthMiddleware, settings=settings, cors=bool(settings.cors_origins))
    if settings.cors_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=list(settings.cors_origins),
            allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
            allow_headers=["Authorization", "Content-Type"],
            allow_credentials=False,
        )
    app.add_middleware(BodyLimitMiddleware, max_bytes=settings.max_body_bytes)
    return app

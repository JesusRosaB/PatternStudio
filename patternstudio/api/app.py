"""FastAPI app factory for the ``/v2`` API.

With a :class:`~patternstudio.api.replica.Replica` the state is in Kafka, and any number of
processes may serve it. Without one, run **one** API worker process per rule database file: the
rule write lock, the embedded engine and the alert buffer live in the process, so several workers
over one file would each hold a different runtime state (``uvicorn --workers 1``, the default).
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Callable, Iterable
from contextlib import asynccontextmanager
from functools import partial
from typing import TYPE_CHECKING, Any, TypedDict

from fastapi import Depends, FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool
from starlette.datastructures import Headers
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import HTTPConnection
from starlette.routing import BaseRoute, Match
from starlette.types import ASGIApp, Message, Receive, Scope, Send

import patternstudio
from patternstudio.api.auth import ANONYMOUS, authenticate, token_id, unauthorized
from patternstudio.api.backend import Backend, BackendDeployer
from patternstudio.api.changes import Changes, LocalChanges
from patternstudio.api.console import console_routes, is_console_request
from patternstudio.api.context import (
    CONFIG_POSITION,
    POSITION_HEADERS,
    ApiContext,
    stale_headers,
)
from patternstudio.api.deploy import Deployer
from patternstudio.api.embedded import EmbeddedBackend
from patternstudio.api.errors import ApiError, error_body, error_response
from patternstudio.api.incidents import IncidentReader
from patternstudio.api.messages import lang_of, request_lang, translate, translate_details
from patternstudio.api.metrics import ObservabilityMiddleware, RouteTemplates
from patternstudio.api.openapi import build_openapi
from patternstudio.api.replica import Replica, StartStopped, StoredWebhooks
from patternstudio.api.routes_ai import build_ai_router
from patternstudio.api.routes_alerts_stream import build_alerts_stream_router
from patternstudio.api.routes_dryrun import build_dryrun_router
from patternstudio.api.routes_events import build_events_router
from patternstudio.api.routes_metrics import build_metrics_router
from patternstudio.api.routes_rules import build_rules_router
from patternstudio.api.routes_streams import build_streams_router
from patternstudio.api.routes_validate import build_validate_router
from patternstudio.api.routes_webhooks import build_webhooks_router
from patternstudio.api.schemas import MAX_DETAILS, trunc
from patternstudio.api.scopes import (
    OPEN_ROUTES,
    ROUTE_SCOPES,
    SCOPES,
    UNLISTED,
    Token,
    allows,
    flat_routes,
    forbidden,
    tokens_of,
    warn_of_tokens,
)
from patternstudio.api.scopes import Scope as TokenScope
from patternstudio.api.settings import Settings
from patternstudio.api.sqlite_alert_log import SqliteAlertLog, connect
from patternstudio.api.sqlite_webhooks import SqliteWebhookStore, secret_box_for
from patternstudio.api.sse import AlertStreams
from patternstudio.api.startup import republish_rules
from patternstudio.api.store import RuleStore, SqliteEngineSnapshot, SqliteRuleStore
from patternstudio.api.streams import MemoryStreamRegistry, SqliteStreamRegistry, StreamRegistry
from patternstudio.api.webhook_delivery import WebhookDelivery
from patternstudio.api.webhooks import WebhookRegistry, Webhooks
from patternstudio.runtime.process_memory import default_state_limit

if TYPE_CHECKING:
    import sqlite3
from patternstudio.nl.provider import NLProvider

log = logging.getLogger("patternstudio.api")

MAX_LOC_PARTS = 10  # of the location of one validation error
WEBSOCKET = "WEBSOCKET"  # the method of a websocket route in ROUTE_SCOPES
ADMIN = frozenset({"admin"})  # what a request has when auth is disabled
OPEN = OPEN_ROUTES  # without a token; load balancers check /v2/ready with HEAD or OPTIONS as well
NOTHING_PERSISTS = (
    "no --db: nothing persists. Rules, streams, webhooks and alerts are lost on exit; give --db "
    "FILE (or PATTERNSTUDIO_API_DB) to keep them"
)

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


async def _lifespan_step(what: str, step: Callable[..., None], *args: Any) -> None:
    """Run a blocking step; a failure is logged by type here, as servers log it with its text."""
    try:
        await run_in_threadpool(step, *args)
    except StartStopped:  # somebody asked for it, and it is in the log
        raise
    except Exception as exc:
        log.error("%s failed: %s", what, type(exc).__name__)
        raise


class _TooLarge(Exception):
    pass


INGEST_BUSY_BYTES = "too many bytes of events are waiting; nothing was stored"


class IngestBytesMiddleware:
    """Pure ASGI: a limit for the bodies of ``POST /v2/events`` and ``/v2/events/{stream}`` that
    are in flight together, from before the body is read until the answer is sent. Each request
    counts with its ``Content-Length``, or ``max_body_bytes`` without one (the limit of
    :class:`BodyLimitMiddleware`). Above ``max_bytes``: 503 ``ingest_busy`` with
    ``Retry-After: 1`` at once, and nothing was read or stored. All runs on the event loop, so a
    plain counter is enough."""

    def __init__(self, app: ASGIApp, max_bytes: int, max_body_bytes: int) -> None:
        self.app = app
        self.max_bytes = max_bytes
        self.max_body_bytes = max_body_bytes
        self.in_flight = 0

    def _weight(self, scope: Scope) -> int | None:
        """The bytes of an ingestion request; ``None`` for other requests."""
        if scope["type"] != "http" or scope["method"] != "POST":
            return None
        path: str = scope["path"]
        if path != "/v2/events" and not path.startswith("/v2/events/"):
            return None
        for name, value in scope["headers"]:
            if name == b"content-length":
                try:
                    return max(0, min(int(value), self.max_body_bytes))
                except ValueError:
                    break  # BodyLimitMiddleware counts what comes
        return self.max_body_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        weight = self._weight(scope)
        if weight is None:
            await self.app(scope, receive, send)
            return
        if self.in_flight + weight > self.max_bytes:
            lang = request_lang(Headers(scope=scope).get("accept-language"))
            response = error_response(
                503,
                "ingest_busy",
                translate(INGEST_BUSY_BYTES, lang),
                headers={"Retry-After": "1"},
            )
            await response(scope, receive, send)
            return
        self.in_flight += weight
        try:
            await self.app(scope, receive, send)
        finally:
            self.in_flight -= weight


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


class LimitsOut(TypedDict):
    max_ingest_batch: int
    max_body_bytes: int
    max_event_bytes: int
    max_dryrun_events: int


class HealthOut(TypedDict):
    status: str
    version: str
    limits: LimitsOut


class ReadyOut(TypedDict):
    ready: bool


class Readiness:
    """Whether this instance should get requests (``GET /v2/ready``): it has started and is not
    stopping, and with a config topic its state was confirmed within the last ``CONFIRMED_S``.
    Alerts that cannot be read are no reason: rules and ingestion still work."""

    def __init__(self, replica: Replica | None) -> None:
        self._replica = replica
        self.started = False
        self.stopping = False

    def ready(self) -> bool:
        if not self.started or self.stopping:
            return False
        return self._replica is None or self._replica.confirmed()


class WhoamiOut(TypedDict):
    name: str
    scopes: list[TokenScope]


def _key(scope: Scope, route: Any) -> tuple[str, str]:
    """The key of :data:`ROUTE_SCOPES` for a request and the route that takes it."""
    method = scope["method"] if scope["type"] == "http" else WEBSOCKET
    return method, str(getattr(route, "path_format", ""))


def _needed(
    routes: Iterable[BaseRoute], scope: Scope
) -> tuple[tuple[str, str] | None, TokenScope | None]:
    """The key of the route that takes the request, and the scope it needs (:data:`ROUTE_SCOPES`;
    ``admin`` for a route without an entry). ``(None, None)``: no route matches fully here (404 or
    405 follow); a route that the router finds anyway is refused by :func:`scope_backstop`."""
    for route in routes:
        match, _ = route.matches(scope)
        if match == Match.FULL:
            key = _key(scope, route)
            return key, ROUTE_SCOPES.get(key, UNLISTED)
    return None, None


def scope_backstop(connection: HTTPConnection) -> None:
    """App-wide dependency: the route that the router chose must be the one whose scope the auth
    middleware checked. Otherwise (a router included with a prefix, a matching that differs) only
    ``admin`` may go on. With auth disabled every request has ``admin``."""
    scope = connection.scope
    checked = scope.get("state", {}).get("scope_key")
    if checked is not None and checked == _key(scope, scope.get("route")):
        return
    held = scope.get("state", {}).get("token_scopes")
    if held is None:
        raise unauthorized()
    if not allows(held, UNLISTED):
        raise forbidden(UNLISTED)


class AuthMiddleware:
    """Default-deny auth for every http/websocket request, then the scope of the route.

    Open are ``GET /v2/health``, ``GET``, ``HEAD`` and ``OPTIONS /v2/ready`` and, unless it is
    off, the static files of the console. The scope is checked before the body is read.
    """

    def __init__(
        self,
        app: ASGIApp,
        settings: Settings,
        cors: bool,
        tokens: tuple[Token, ...],
        router: Any,
    ) -> None:
        self.app = app
        self.disabled = settings.auth_disabled
        self.known = tokens
        self.cors = cors
        self.console = settings.console
        self.router = router  # its routes are read at each request: routes added later count too

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        kind = scope["type"]
        if kind not in ("http", "websocket"):
            await self.app(scope, receive, send)
            return
        if self.disabled:
            state = scope.setdefault("state", {})
            state.update(token_id=ANONYMOUS, token_name=ANONYMOUS, token_scopes=ADMIN)
            await self.app(scope, receive, send)
            return
        headers = Headers(scope=scope)
        if kind == "http":
            method = scope["method"]
            if (method, scope["path"]) in OPEN:
                scope.setdefault("state", {})["scope_key"] = (method, scope["path"])
                await self.app(scope, receive, send)
                return
            if self.console and is_console_request(scope):
                await self.app(scope, receive, send)
                return
            preflight = "origin" in headers and "access-control-request-method" in headers
            if self.cors and method == "OPTIONS" and preflight:
                await self.app(scope, receive, send)
                return
        token = authenticate(headers.get("authorization"), self.known)
        if token is None:
            if kind == "websocket":
                await send({"type": "websocket.close", "code": 1008})
                return
            err = unauthorized()
            await error_response(err.status, err.code, err.message, None, err.headers)(
                scope, receive, send
            )
            return
        state = scope.setdefault("state", {})
        state.update(token_id=token_id(token.digest), token_name=token.name)
        state["token_scopes"] = token.scopes
        key, needed = _needed(flat_routes(self.router.routes), scope)
        if needed is not None and not allows(token.scopes, needed):
            if kind == "websocket":
                await send({"type": "websocket.close", "code": 1008})
                return
            err = forbidden(needed)
            lang = request_lang(headers.get("accept-language"))
            message = translate(err.message, lang)
            await error_response(err.status, err.code, message, err.details)(scope, receive, send)
            return
        state["scope_key"] = key
        await self.app(scope, receive, send)


def _owning[T](path: str, make: Callable[[sqlite3.Connection], T]) -> T:
    """``make`` with a connection of its own to ``path``, which is closed if ``make`` fails."""
    conn = connect(path)
    try:
        return make(conn)
    except BaseException:
        conn.close()
        raise


def _close_all(opened: list[Callable[[], None]]) -> None:
    """Close each of ``opened``, the newest first, also after one of them failed; empty it."""
    failed: BaseException | None = None
    while opened:
        try:
            opened.pop()()
        except Exception as exc:  # noqa: BLE001 - the others are closed first
            log.error("a connection to the database file was not closed: %s", type(exc).__name__)
            failed = failed or exc
    if failed is not None:
        raise failed


def create_app(
    settings: Settings,
    *,
    store: RuleStore | None = None,
    backend: Backend | None = None,
    nl: NLProvider | None = None,
    deployer: Deployer | None = None,
    streams: StreamRegistry | None = None,
    webhooks: WebhookRegistry | None = None,
    replica: Replica | None = None,
    delivery: WebhookDelivery | None = None,
    incidents: IncidentReader | None = None,
) -> FastAPI:
    """Build the app.

    ``nl`` is the provider behind ``POST /v2/ai-generate`` (``None``: built from
    ``settings.ai_provider``, else the route answers 503 ``ai_not_configured``).

    ``backend`` (default: an :class:`EmbeddedBackend`) receives events and serves alerts, and
    rules are deployed to it unless ``deployer`` is given. The app lifespan re-publishes the
    stored rules, then starts the backend and the webhook dispatcher; at shutdown it ends the
    open alert streams, stops the backend and gives the webhooks a moment to send their queues.
    Serve the app with :class:`patternstudio.api.server.ApiServer`, which does not wait for
    stream clients to leave.

    ``replica`` keeps rules, streams and webhooks in Kafka; then ``backend`` must be one that takes
    the rules from there, and ``store``, ``streams`` and ``deployer`` are not used. The app starts
    the replica in place of the publication of the stored rules, and stops it last. It can be
    started once. ``delivery`` sends the alerts to the webhooks of the replica; without it they are
    only stored.

    Without a replica, a database file (``settings.db_path``) keeps the rules, the streams and the
    webhooks, with their secrets encrypted (:func:`~.sqlite_webhooks.secret_box_for`), and with the
    embedded backend that this makes also the alert log and how far each webhook was delivered
    (R23). Raises ``ValueError`` for a secret key that cannot be read or is not the one of the
    database.

    ``incidents`` reads the dead-letter topic of the workers (Kafka) for the overflows that
    ``GET /v2/rules/{id}`` shows; the app starts and stops it. Without it they come from the
    backend, if it counts them (the embedded one does), else they are 0.
    """
    in_memory = settings.db_path == ":memory:" or settings.db_path.startswith("file::memory:")
    if replica is not None:
        store, streams = replica.rules, replica.streams
    opened: list[Callable[[], None]] = []  # what ``app.state.close_database`` closes
    kept_webhooks: SqliteWebhookStore | None = None
    alert_log: SqliteAlertLog | None = None
    snapshots: SqliteEngineSnapshot | None = None
    try:  # nothing is left open when the app cannot be made
        if store is None:  # first: it moves an older file to the new schema, after a backup
            sqlite_store = SqliteRuleStore(
                settings.db_path, max_versions=settings.max_rule_versions
            )
            opened.append(sqlite_store.close)
            store = sqlite_store
        if streams is None:
            if in_memory:
                streams = MemoryStreamRegistry()
            else:
                sqlite_streams = SqliteStreamRegistry(settings.db_path)
                opened.append(sqlite_streams.close)
                streams = sqlite_streams
        if replica is None and not in_memory:
            box = secret_box_for(
                settings.db_path, settings.secret_key_file, settings.previous_secret_key_file
            )
            kept_webhooks = _owning(settings.db_path, partial(SqliteWebhookStore, box=box))
            opened.append(kept_webhooks.close)
            if backend is None:
                alert_log = _owning(
                    settings.db_path, partial(SqliteAlertLog, max_rows=settings.alert_log_max)
                )
                opened.append(alert_log.close)
                snapshots = _owning(settings.db_path, SqliteEngineSnapshot)
                opened.append(snapshots.close)
        if backend is None:
            backend = EmbeddedBackend(
                alert_buffer=settings.alert_buffer,
                alert_buffer_bytes=settings.alert_buffer_bytes,
                ingest_budget_s=settings.ingest_batch_budget_s,
                state_ttl_ms=settings.state_ttl_ms,
                max_future_skew_ms=settings.max_future_skew_ms,
                max_run_events_cap=settings.max_run_events_cap,
                max_state_bytes=(
                    default_state_limit()
                    if settings.max_state_bytes is None
                    else settings.max_state_bytes
                ),
                alert_log=alert_log,
                snapshots=snapshots,
                snapshot_interval_s=settings.snapshot_interval_s,
                event_time=settings.watermark_policy(),
            )
    except BaseException:
        _close_all(opened)
        raise
    if webhooks is None:
        webhooks = WebhookRegistry(
            allow_private=settings.allow_private_webhooks,
            allow_http=settings.webhook_allow_http,
            use_env_proxy=settings.webhook_use_env_proxy,
        )
    if kept_webhooks is not None:
        webhooks.keep_in(kept_webhooks, alert_log)
    changes: Changes
    shown_webhooks: Webhooks
    if replica is not None:
        changes = replica.changes
        shown_webhooks = StoredWebhooks(replica.webhooks, webhooks, delivery)
    else:
        changes = LocalChanges(
            store,
            deployer if deployer is not None else BackendDeployer(backend),
            streams,
            webhooks,
            timeout_s=settings.rule_lock_timeout_s,
        )
        shown_webhooks = webhooks
    ctx = ApiContext(
        settings=settings,
        store=store,
        changes=changes,
        streams=streams,
        backend=backend,
        webhooks=shown_webhooks,
        replica=replica,
        alert_streams=AlertStreams(settings.sse_heartbeat_s, settings.sse_send_timeout_s),
        nl=nl,
        incident_counts=incidents.counts
        if incidents is not None
        else getattr(backend, "incident_counts", None),
    )
    readiness = Readiness(replica)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        if replica is None and in_memory:
            log.warning(NOTHING_PERSISTS)
        ctx.alert_streams.reopen()
        try:
            if replica is None:
                await run_in_threadpool(republish_rules, ctx)
            else:
                await _lifespan_step("start of the replicated state", replica.start)
            try:
                await _lifespan_step("backend start", ctx.backend.start)
                await _lifespan_step("webhooks start", ctx.webhooks.start, ctx.backend.alerts())
                if incidents is not None:
                    incidents.start()
                readiness.started = True
                yield
            finally:
                readiness.stopping = True
                if incidents is not None:
                    await run_in_threadpool(incidents.stop)
                ctx.alert_streams.close_all()
                try:
                    await _lifespan_step("backend stop", ctx.backend.stop)
                finally:
                    await _lifespan_step("webhooks stop", ctx.webhooks.stop)
        finally:
            if replica is not None:
                await _lifespan_step("stop of the replicated state", replica.stop)

    app = FastAPI(
        lifespan=lifespan,
        title="PatternStudio API",
        version=patternstudio.__version__,
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        dependencies=[Depends(scope_backstop)],
    )
    app.state.settings = settings
    app.state.backend = backend
    app.state.replica = replica
    app.state.alert_streams = ctx.alert_streams
    app.state.metrics = ctx.metrics
    app.state.readiness = readiness

    def close_database() -> None:
        """Close the connections to the database file that this made, after the app stopped
        (``serve`` does it), so that, for example, ``rotate-secret-key --db`` may lock it."""
        _close_all(opened)

    app.state.close_database = close_database
    tokens = tokens_of(settings.tokens)
    if not settings.auth_disabled:
        warn_of_tokens(settings.tokens)

    @app.exception_handler(ApiError)
    async def _api_error(request: Request, exc: ApiError) -> JSONResponse:
        lang = lang_of(request)
        message = translate(exc.message, lang)
        details = translate_details(exc.details, lang)
        headers = {**stale_headers(request), **(exc.headers or {})}
        return error_response(exc.status, exc.code, message, details, headers or None)

    @app.exception_handler(StarletteHTTPException)
    async def _http_error(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        code = _HTTP_CODES.get(exc.status_code, "http_error")
        headers = dict(exc.headers) if exc.headers else None
        message = translate(str(exc.detail), lang_of(request))
        return error_response(exc.status_code, code, message, None, headers)

    @app.exception_handler(RequestValidationError)
    async def _validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
        details = [
            {
                "loc": [trunc(str(p)) for p in e.get("loc", ())[:MAX_LOC_PARTS]],
                "msg": trunc(str(e.get("msg", ""))),
                "type": str(e.get("type", "")),
            }
            for e in exc.errors()[:MAX_DETAILS]
        ]
        lang = lang_of(request)
        message = translate("request validation failed", lang)
        return error_response(422, "validation_error", message, translate_details(details, lang))

    @app.exception_handler(RecursionError)
    async def _too_deep(_: Request, exc: RecursionError) -> JSONResponse:
        return error_response(422, "invalid_json", "request body is nested too deeply")

    @app.exception_handler(Exception)
    async def _unhandled(request: Request, exc: Exception) -> JSONResponse:
        log.error("unhandled %s on %s %s", type(exc).__name__, request.method, request.url.path)
        return JSONResponse(error_body("internal_error", "internal server error"), status_code=500)

    @app.get("/v2/health", response_model=HealthOut)
    async def health() -> HealthOut:
        """Open (no token). ``limits`` are what the server enforces: clients split batches."""
        return {
            "status": "ok",
            "version": patternstudio.__version__,
            "limits": {
                "max_ingest_batch": settings.max_ingest_batch,
                "max_body_bytes": settings.max_body_bytes,
                "max_event_bytes": settings.max_event_bytes,
                "max_dryrun_events": settings.max_dryrun_events,
            },
        }

    @app.get("/v2/ready", response_model=ReadyOut)
    async def ready() -> ReadyOut:
        """Open (no token), for load balancers. 200 once the instance has started, unless it is
        stopping; with a config topic also only while its state was confirmed within the last
        30 s. Otherwise 503 ``not_ready``, without details."""
        if not readiness.ready():
            raise ApiError(503, "not_ready", "this instance is not ready")
        return {"ready": True}

    @app.get("/v2/whoami", response_model=WhoamiOut)
    async def whoami(request: Request) -> WhoamiOut:
        """The name and the scopes of the token. Any valid token may ask; ``admin`` implies every
        other scope. A token without a name (as in 2.1) has the first 8 hex digits of its
        SHA-256 digest as name, and ``admin``."""
        held = request.state.token_scopes
        return {"name": request.state.token_name, "scopes": [s for s in SCOPES if s in held]}

    @app.api_route("/v2/ready", methods=["HEAD", "OPTIONS"], include_in_schema=False)
    async def ready_check() -> ReadyOut:
        """The same, for the checks of load balancers that do not send ``GET``."""
        return await ready()

    app.include_router(build_rules_router(ctx))
    app.include_router(build_validate_router(ctx))
    app.include_router(build_streams_router(ctx))
    app.include_router(build_dryrun_router(ctx))
    app.include_router(build_events_router(ctx))
    app.include_router(build_alerts_stream_router(ctx))
    app.include_router(build_webhooks_router(ctx))
    app.include_router(build_ai_router(ctx))
    app.include_router(build_metrics_router(ctx))
    if settings.console:
        app.router.routes.extend(console_routes())

    def _openapi() -> dict[str, Any]:
        if app.openapi_schema is None:
            app.openapi_schema = build_openapi(app)
        return app.openapi_schema

    app.openapi = _openapi  # type: ignore[method-assign]

    # inside the check of the token: a request without one takes no room
    app.add_middleware(
        IngestBytesMiddleware,
        max_bytes=settings.max_ingest_bytes,
        max_body_bytes=settings.max_body_bytes,
    )
    app.add_middleware(
        AuthMiddleware,
        settings=settings,
        cors=bool(settings.cors_origins),
        tokens=tokens,
        router=app.router,
    )
    if settings.cors_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=list(settings.cors_origins),
            allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
            allow_headers=[
                "Authorization",
                "Content-Type",
                "Last-Event-ID",
                "Idempotency-Key",
                "Accept-Language",
                CONFIG_POSITION,
            ],
            expose_headers=list(POSITION_HEADERS),
            allow_credentials=False,
        )
    app.add_middleware(BodyLimitMiddleware, max_bytes=settings.max_body_bytes)
    app.add_middleware(ObservabilityMiddleware, metrics=ctx.metrics, templates=RouteTemplates(app))
    return app

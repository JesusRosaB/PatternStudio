"""``/v2/events`` ingestion and ``GET /v2/alerts``."""

from __future__ import annotations

import re
import threading
from typing import Annotated, Any, NotRequired, TypedDict

from anyio import CapacityLimiter, to_thread
from fastapi import APIRouter, Body, Header, Query, Request
from pydantic import BaseModel, ConfigDict, Field

from patternstudio.api.backend import AlertsNotRead, BackendError, CursorFeed, Rejection
from patternstudio.api.context import ApiContext, alerts_not_read, ensure_alerts_readable, log
from patternstudio.api.errors import ApiError
from patternstudio.api.ingest import ingest_events
from patternstudio.api.messages import lang_of, translate, translate_details
from patternstudio.api.schemas import RULE_ID_PATTERN, STREAM_NAME_PATTERN, StreamName

_INT64 = 2**63 - 1
IDEMPOTENCY_KEY_PATTERN = r"^[A-Za-z0-9_.:-]{1,128}$"
_IDEMPOTENCY_KEY_RE = re.compile(IDEMPOTENCY_KEY_PATTERN)
IdempotencyKey = Annotated[
    str | None,
    Header(
        alias="Idempotency-Key",
        description="1-128 characters of A-Z a-z 0-9 _ . : -, new for each batch. A batch sent "
        "again with the same key, the same events in the same order, within 10 minutes counts "
        "once: each event has the id <key>/<index>. Another text is 422 invalid_idempotency_key.",
    ),
]


class EventBatch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    stream: str = Field(default="default", pattern=STREAM_NAME_PATTERN)
    events: list[Any]


class IngestOut(TypedDict):
    accepted: int
    rejected: list[Rejection]
    failed: list[int]
    warnings: list[str]
    idempotency_key: NotRequired[str]
    """The ``Idempotency-Key`` of the request; absent without one."""


def _idempotency_key(value: str | None) -> str | None:
    if value is None or _IDEMPOTENCY_KEY_RE.fullmatch(value):
        return value
    raise ApiError(
        422,
        "invalid_idempotency_key",
        "the Idempotency-Key header must have 1 to 128 characters: letters A-Z and a-z, digits "
        "and _ . : -",
    )


class AlertsOut(TypedDict):
    alerts: list[dict[str, Any]]
    latest_seq: NotRequired[int]
    latest_cursor: str


def _stream_warnings(ctx: ApiContext, stream: str) -> list[str]:
    """A misspelled stream is valid, and on a shared topic nothing else would tell the sender."""
    if not ctx.backend.info().get("shared_events"):
        return []
    try:
        registered = ctx.streams.names()
    except Exception as exc:  # noqa: BLE001 - the events are stored: an error would repeat them
        log.warning("the registered streams could not be read: %s", type(exc).__name__)
        return []
    if not registered or stream in registered:
        return []
    return [
        f"stream {stream!r} is not registered: if its name is misspelled, no rule sees the events"
    ]


def build_events_router(ctx: ApiContext) -> APIRouter:
    router = APIRouter(prefix="/v2", tags=["events"])
    # Ingestion may wait for a broker for a long time, so it does not use the few threads that all
    # routes share, and it takes at most half of the connections.
    places = threading.BoundedSemaphore(ctx.settings.ingest_places)

    async def _ingest(
        stream: str, events: list[Any], request: Request, key: str | None
    ) -> IngestOut:
        if not places.acquire(blocking=False):
            raise ApiError(
                503,
                "ingest_busy",
                "too many ingestion requests are waiting; nothing was stored",
                headers={"Retry-After": "1"},
            )
        try:
            # ``places`` is the limit; a limiter of its own keeps the call out of the shared one
            return await to_thread.run_sync(
                _ingest_now, stream, events, request, key, limiter=CapacityLimiter(1)
            )
        finally:
            places.release()

    def _ingest_now(stream: str, events: list[Any], request: Request, key: str | None) -> IngestOut:
        try:
            result = ingest_events(ctx.backend, ctx.settings, stream, events, key)
        except BackendError as exc:
            log.error("ingest failed: %s", type(exc).__name__)
            raise ApiError(
                503,
                "backend_unavailable",
                "the backend could not accept the events",
                {"failed": list(exc.failed or ())},
            ) from None
        lang = lang_of(request)
        out: IngestOut = {
            "accepted": result.accepted,
            "rejected": translate_details(result.rejected, lang),
            "failed": result.failed,
            "warnings": [translate(w, lang) for w in _stream_warnings(ctx, stream)],
        }
        if key is not None:
            out["idempotency_key"] = key
        return out

    @router.post("/events", status_code=202, response_model=IngestOut)
    async def ingest_batch(
        body: EventBatch, request: Request, idempotency_key: IdempotencyKey = None
    ) -> IngestOut:
        """Ingest a batch; the events that were not accepted are reported by index.

        ``failed`` lists those of ``rejected`` that are worth sending again: valid events whose
        storage failed or is unknown. The others would be rejected again. ``warnings`` is empty
        unless the server takes several streams and this one is not among the registered ones.
        With ``Idempotency-Key``, send the whole batch again after a failure, in the same order
        with the same key; ``idempotency_key`` echoes it.
        """
        key = _idempotency_key(idempotency_key)
        if len(body.events) > ctx.settings.max_ingest_batch:
            raise ApiError(
                413,
                "batch_too_large",
                f"at most {ctx.settings.max_ingest_batch} events per batch",
            )
        return await _ingest(body.stream, body.events, request, key)

    @router.post("/events/{stream}", status_code=202, response_model=IngestOut)
    async def ingest_one(
        stream: StreamName,
        event: Annotated[Any, Body()],
        request: Request,
        idempotency_key: IdempotencyKey = None,
    ) -> IngestOut:
        """Ingest one event: the body is the event object itself. ``Idempotency-Key`` as for a
        batch: the event is at index 0."""
        key = _idempotency_key(idempotency_key)
        if not isinstance(event, dict):
            raise ApiError(422, "validation_error", "the body must be one JSON object (the event)")
        return await _ingest(stream, [event], request, key)

    @router.get("/alerts", response_model=AlertsOut)
    def query_alerts(
        rule_id: Annotated[str | None, Query(pattern=RULE_ID_PATTERN)] = None,
        since_ms: Annotated[int | None, Query(ge=-_INT64 - 1, le=_INT64)] = None,
        limit: Annotated[int, Query(ge=1, le=1000)] = 100,
    ) -> AlertsOut:
        """The newest ``limit`` matching alerts still in memory, oldest first.

        ``cursor`` of an alert, or ``latest_cursor``, is the id from which
        ``GET /v2/alerts/stream`` goes on after it. ``seq`` and ``latest_seq`` are missing with a
        config topic, because each instance would count differently.
        """
        ensure_alerts_readable(ctx)
        feed = ctx.backend.alerts()
        if isinstance(feed, CursorFeed):
            try:
                cursor = feed.latest_cursor()  # first, see below
                found = feed.query(rule_id=rule_id, since_ms=since_ms, limit=limit)
            except AlertsNotRead:
                raise alerts_not_read() from None
            return {"alerts": found, "latest_cursor": cursor}
        # read first: an alert published in between is then repeated to a client that resumes
        # from latest_seq, never skipped
        latest = feed.latest_seq
        found = feed.query(rule_id=rule_id, since_ms=since_ms, limit=limit)
        return {
            "alerts": [{**alert, "cursor": str(alert["seq"])} for alert in found],
            "latest_seq": latest,
            "latest_cursor": str(latest),
        }

    return router

"""``/v2/events`` ingestion and ``GET /v2/alerts``."""

from __future__ import annotations

from typing import Annotated, Any, TypedDict

from fastapi import APIRouter, Body, Query, Request
from pydantic import BaseModel, ConfigDict, Field

from patternstudio.api.backend import BackendError, Rejection
from patternstudio.api.context import ApiContext, ensure_alerts_readable, log
from patternstudio.api.errors import ApiError
from patternstudio.api.ingest import ingest_events
from patternstudio.api.messages import lang_of, translate_details
from patternstudio.api.schemas import RULE_ID_PATTERN, STREAM_NAME_PATTERN, StreamName

_INT64 = 2**63 - 1


class EventBatch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    stream: str = Field(default="default", pattern=STREAM_NAME_PATTERN)
    events: list[Any]


class IngestOut(TypedDict):
    accepted: int
    rejected: list[Rejection]


class AlertsOut(TypedDict):
    alerts: list[dict[str, Any]]
    latest_seq: int


def build_events_router(ctx: ApiContext) -> APIRouter:
    router = APIRouter(prefix="/v2", tags=["events"])

    def _ingest(stream: str, events: list[Any], request: Request) -> IngestOut:
        try:
            result = ingest_events(ctx.backend, ctx.settings, stream, events)
        except BackendError as exc:
            log.error("ingest failed: %s", type(exc).__name__)
            raise ApiError(
                503, "backend_unavailable", "the backend could not accept the events"
            ) from None
        rejected = translate_details(result.rejected, lang_of(request))
        return {"accepted": result.accepted, "rejected": rejected}

    @router.post("/events", status_code=202, response_model=IngestOut)
    def ingest_batch(body: EventBatch, request: Request) -> IngestOut:
        """Ingest a batch; invalid events are reported by index, the others are accepted."""
        if len(body.events) > ctx.settings.max_ingest_batch:
            raise ApiError(
                413,
                "batch_too_large",
                f"at most {ctx.settings.max_ingest_batch} events per batch",
            )
        return _ingest(body.stream, body.events, request)

    @router.post("/events/{stream}", status_code=202, response_model=IngestOut)
    def ingest_one(
        stream: StreamName, event: Annotated[Any, Body()], request: Request
    ) -> IngestOut:
        """Ingest one event: the body is the event object itself."""
        if not isinstance(event, dict):
            raise ApiError(422, "validation_error", "the body must be one JSON object (the event)")
        return _ingest(stream, [event], request)

    @router.get("/alerts", response_model=AlertsOut)
    def query_alerts(
        rule_id: Annotated[str | None, Query(pattern=RULE_ID_PATTERN)] = None,
        since_ms: Annotated[int | None, Query(ge=-_INT64 - 1, le=_INT64)] = None,
        limit: Annotated[int, Query(ge=1, le=1000)] = 100,
    ) -> AlertsOut:
        """The newest ``limit`` matching alerts still in memory, oldest first."""
        ensure_alerts_readable(ctx)
        feed = ctx.backend.alerts()
        # read first: an alert published in between is then repeated to a client that resumes
        # from latest_seq, never skipped
        latest = feed.latest_seq
        return {
            "alerts": feed.query(rule_id=rule_id, since_ms=since_ms, limit=limit),
            "latest_seq": latest,
        }

    return router

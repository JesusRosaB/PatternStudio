"""``GET /v2/alerts/stream``: live alerts as server-sent events."""

from __future__ import annotations

import re
from typing import Annotated

from fastapi import APIRouter, Header, Query
from fastapi.responses import StreamingResponse

from patternstudio.api.alerts import TooManySubscribers
from patternstudio.api.context import ApiContext, ensure_alerts_readable
from patternstudio.api.errors import ApiError
from patternstudio.api.schemas import RULE_ID_PATTERN
from patternstudio.api.sse import AlertStreamResponse, StreamsClosed

_INT64 = 2**63 - 1
_SEQ = re.compile(r"[0-9]{1,19}")


def _header_seq(value: str) -> int:
    if not _SEQ.fullmatch(value) or int(value) > _INT64:
        raise ApiError(422, "validation_error", "Last-Event-ID must be the id of an alert event")
    return int(value)


def build_alerts_stream_router(ctx: ApiContext) -> APIRouter:
    router = APIRouter(prefix="/v2", tags=["events"])

    @router.get(
        "/alerts/stream",
        response_class=StreamingResponse,
        responses={200: {"content": {"text/event-stream": {}}}},
    )
    def stream_alerts(
        rule_id: Annotated[str | None, Query(pattern=RULE_ID_PATTERN)] = None,
        last_event_id: Annotated[int | None, Query(ge=0, le=_INT64)] = None,
        last_event_id_header: Annotated[str | None, Header(alias="Last-Event-ID")] = None,
    ) -> AlertStreamResponse:
        """New alerts as they happen; ``id`` is the alert's ``seq``.

        With a last event id (the ``Last-Event-ID`` header wins over the parameter) the later
        alerts still in memory come first, after a ``gap`` event when some were forgotten or
        the server restarted. A ``dropped`` event ends the stream of a client that reads too
        slowly: reconnect with the last id. The token goes in the ``Authorization`` header.
        """
        last = _header_seq(last_event_id_header) if last_event_id_header else last_event_id
        ensure_alerts_readable(ctx)
        try:
            return ctx.alert_streams.open(ctx.backend.alerts(), rule_id=rule_id, last_event_id=last)
        except TooManySubscribers:
            code, message = "too_many_subscribers", "too many open alert streams"
        except StreamsClosed:
            code, message = "shutting_down", "the server is shutting down"
        raise ApiError(503, code, message, headers={"Retry-After": "5"})

    return router

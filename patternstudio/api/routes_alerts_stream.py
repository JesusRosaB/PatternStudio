"""``GET /v2/alerts/stream``: live alerts as server-sent events."""

from __future__ import annotations

import re
from typing import Annotated

from fastapi import APIRouter, Header, Query
from fastapi.responses import StreamingResponse

from patternstudio.api.alerts import TooManySubscribers
from patternstudio.api.backend import AlertsNotRead, CursorFeed, TooManyReplays
from patternstudio.api.context import ApiContext, alerts_not_read, ensure_alerts_readable
from patternstudio.api.cursor import MAX_LENGTH, Cursor
from patternstudio.api.errors import ApiError
from patternstudio.api.schemas import RULE_ID_PATTERN
from patternstudio.api.sse import AlertStreamResponse, StreamsClosed

_INT64 = 2**63 - 1
_SEQ = re.compile(r"[0-9]{1,19}")


def _is_number(value: str) -> bool:
    return _SEQ.fullmatch(value) is not None and int(value) <= _INT64


def _is_cursor(value: str) -> bool:
    try:
        Cursor.parse(value)
    except ValueError:
        return False
    return True


def _last_id(header: str | None, parameter: str | None, cursors: bool) -> str | None:
    """The id to go on from. With cursors any header is taken: a browser or a client of 2.0 sends
    the last id it got by itself, and an error would only make it try again with the same id. The
    stream tells it with a gap where it goes on."""
    if header:
        if not cursors and not _is_number(header):
            raise ApiError(
                422, "validation_error", "Last-Event-ID must be the id of an alert event"
            )
        return header
    if parameter is not None and not (_is_number(parameter) or (cursors and _is_cursor(parameter))):
        raise ApiError(422, "validation_error", "last_event_id must be the id of an alert event")
    return parameter


def build_alerts_stream_router(ctx: ApiContext) -> APIRouter:
    router = APIRouter(prefix="/v2", tags=["events"])

    @router.get(
        "/alerts/stream",
        response_class=StreamingResponse,
        responses={200: {"content": {"text/event-stream": {}}}},
    )
    def stream_alerts(
        rule_id: Annotated[str | None, Query(pattern=RULE_ID_PATTERN)] = None,
        last_event_id: Annotated[str | None, Query(max_length=MAX_LENGTH)] = None,
        last_event_id_header: Annotated[str | None, Header(alias="Last-Event-ID")] = None,
    ) -> AlertStreamResponse:
        """New alerts as they happen. Send the last ``id`` back unread to go on after it.

        With a last event id (the ``Last-Event-ID`` header wins over the parameter) the later
        alerts still in memory come first, after a ``gap`` event when some were forgotten or
        the server restarted. A ``dropped`` event ends the stream of a client that reads too
        slowly: reconnect with the last id. The token goes in the ``Authorization`` header.

        With a config topic an id is valid on every instance, and alerts that are no longer in
        memory are read from Kafka. ``gap`` then has a ``cursor`` in place of ``oldest_seq``: the
        id from which the stream goes on. A frame with only an ``id`` moves the position. An
        alert whose ``match_id`` came before, with a ``ts_ms`` within ``ALERT_DEDUP_WINDOW_S`` of
        its own, is a repeat and not sent.
        """
        feed = ctx.backend.alerts()
        last = _last_id(last_event_id_header, last_event_id, isinstance(feed, CursorFeed))
        ensure_alerts_readable(ctx)
        try:
            return ctx.alert_streams.open(feed, rule_id=rule_id, last_event_id=last)
        except AlertsNotRead:
            raise alerts_not_read() from None
        except TooManyReplays:
            code, message = "too_many_replays", "too many streams are reading old alerts"
        except TooManySubscribers:
            code, message = "too_many_subscribers", "too many open alert streams"
        except StreamsClosed:
            code, message = "shutting_down", "the server is shutting down"
        raise ApiError(503, code, message, headers={"Retry-After": "5"})

    return router

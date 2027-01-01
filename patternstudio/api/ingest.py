"""Event validation in front of any ``Backend``: bad events are rejected by index.

The checks give the same verdict as the worker's ``decode_record`` (object, depth, timestamp,
strict JSON) plus the API's size and regex-field limits, so a backend only receives events it
can process.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from patternstudio.api.backend import Backend, BackendError, IngestResult, Rejection
from patternstudio.api.limits import check_event_limits, exceeds_depth
from patternstudio.api.settings import Settings
from patternstudio.runtime.decode import MAX_DEPTH, DecodeError, event_timestamp

MAX_REASON = 200


def check_event(event: object, settings: Settings, regex_fields: frozenset[str]) -> str | None:
    """Why ``event`` cannot be ingested, or ``None``."""
    if not isinstance(event, dict):
        return "event must be a JSON object"
    if exceeds_depth(event, MAX_DEPTH):  # first: iterative, protects the recursive checks
        return "value is nested too deeply"
    reason = check_event_limits(
        event,
        max_event_bytes=settings.max_event_bytes,
        max_string_len=settings.max_event_string_len,
        regex_fields=regex_fields,
    )
    if reason is not None:
        return reason
    try:
        event_timestamp(event, 0)  # validity only: the backend applies its own clock
    except DecodeError as exc:
        return exc.reason[:MAX_REASON]
    return None


def ingest_events(
    backend: Backend,
    settings: Settings,
    stream: str,
    events: Sequence[Any],
    idempotency_key: str | None = None,
) -> IngestResult:
    """Validate ``events``, pass the good ones to ``backend`` and merge the rejections.

    With ``idempotency_key`` each good event goes with its id ``(key, index in the request)``, so
    that a resend of the same batch gives each event the same id whatever was rejected. Without it
    ``backend.ingest`` is called as in 2.1, without ``event_ids``.

    Raises the ``BackendError`` of ``backend.ingest``, with ``failed`` in request indexes."""
    regex_fields = frozenset(backend.info()["regex_fields"])
    good: list[dict[str, Any]] = []
    positions: list[int] = []  # request index of each good event
    rejected: list[Rejection] = []
    for index, event in enumerate(events):
        reason = check_event(event, settings, regex_fields)
        if reason is None:
            good.append(event)
            positions.append(index)
        else:
            rejected.append({"index": index, "reason": reason})
    if rejected:
        backend.note_rejected(len(rejected))
    if not good:
        return IngestResult(0, rejected)
    try:
        if idempotency_key is None:
            result = backend.ingest(stream, good)
        else:
            ids = [(idempotency_key, index) for index in positions]
            result = backend.ingest(stream, good, event_ids=ids)
    except BackendError as exc:
        exc.failed = tuple(positions if exc.failed is None else (positions[i] for i in exc.failed))
        raise
    rejected += [
        {"index": positions[r["index"]], "reason": r["reason"][:MAX_REASON]}
        for r in result.rejected
    ]
    rejected.sort(key=lambda r: r["index"])
    return IngestResult(result.accepted, rejected, [positions[i] for i in result.failed])

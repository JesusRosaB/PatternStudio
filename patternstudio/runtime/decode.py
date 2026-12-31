"""Decoding of log records into engine events.

A record value must be a UTF-8 encoded JSON **object** in strict JSON: ``NaN``, ``Infinity``
and ``-Infinity`` literals are rejected, and so are numbers that only parse to a non-finite
float (``1e400``), so every decoded event can later be written to a strict-JSON snapshot.
The event timestamp is ``event["timestamp"]`` when the field is present: it must then be an
``int`` or ``float`` of epoch milliseconds (not ``bool``) within the int64 range; a float is
truncated toward zero. Without the field the record's ``ts_ms`` is used. The value must be
``bytes``, and dict/list nesting may not exceed :data:`MAX_DEPTH` levels (the top-level object
counts as 1), so later recursive code (snapshots, key normalisation) stays far from the
interpreter's recursion limit.

A JSON object with a duplicated key keeps the **last** value (``json`` default; no error).

A timestamp far in the future (a device with a wrong clock, microseconds sent as
milliseconds) decodes, but the worker and the embedded API refuse the event with
:func:`check_future_skew`: it would push an event-time watermark ahead and make every later event
late, for good.

Anything else raises :class:`DecodeError`, whose ``reason`` is a short, stack-trace-free
description suitable for a dead-letter sink.
"""

from __future__ import annotations

import json
import math
from typing import Any, NoReturn

from patternstudio.runtime.contracts import Record

TIMESTAMP_FIELD = "timestamp"

MAX_DEPTH = 64
"""Deepest accepted dict/list nesting; the top-level object is depth 1."""

DEFAULT_MAX_FUTURE_SKEW_MS = 3_600_000
"""How far ahead of the clock, or of its append time, an event timestamp may be: one hour."""

_MIN_TS = -(2**63)
_MAX_TS = 2**63 - 1


class DecodeError(ValueError):
    """A record value is not a valid event; ``reason`` says why."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class _NonFinite(ValueError):
    pass


def _reject_constant(name: str) -> NoReturn:
    raise _NonFinite(f"non-finite number {name}")


def _parse_float(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise _NonFinite(f"number {text[:32]} is out of float range")
    return value


def _timestamp(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise DecodeError(f"{TIMESTAMP_FIELD!r} must be a number, got {type(value).__name__}")
    if not (_MIN_TS <= value <= _MAX_TS):  # also false for NaN
        raise DecodeError(f"{TIMESTAMP_FIELD!r} {value!r} is outside the int64 range")
    return int(value)


def event_timestamp(event: dict[str, Any], default_ms: int) -> int:
    """Epoch milliseconds of ``event``: its ``timestamp`` field, else ``default_ms``.

    The single definition of an event's time (see the module doc), shared by
    :func:`decode_record` and the API; raises :class:`DecodeError` for an invalid field.
    """
    if TIMESTAMP_FIELD in event:
        return _timestamp(event[TIMESTAMP_FIELD])
    return default_ms


def check_future_skew(
    ts_ms: int, now_ms: int, max_skew_ms: int | None, what: str = "the clock"
) -> None:
    """Raise :class:`DecodeError` if ``ts_ms`` is more than ``max_skew_ms`` ahead of ``now_ms``
    (``None``: no limit). ``what`` is the name of ``now_ms`` in the reason."""
    if max_skew_ms is not None and ts_ms > now_ms + max_skew_ms:
        raise DecodeError(
            f"event time {ts_ms} is {ts_ms - now_ms} ms ahead of {what} (limit {max_skew_ms})"
        )


def _check_depth(event: dict[str, Any]) -> None:
    """Reject containers nested deeper than :data:`MAX_DEPTH` (iterative, no recursion)."""
    stack: list[tuple[Any, int]] = [(event, 1)]
    while stack:
        value, depth = stack.pop()
        if depth > MAX_DEPTH:
            raise DecodeError("value is nested too deeply")
        children = value.values() if isinstance(value, dict) else value
        stack.extend((c, depth + 1) for c in children if isinstance(c, (dict, list)))


def decode_record(rec: Record) -> tuple[dict[str, Any], int]:
    """``(event, ts_ms)`` of ``rec``; raises :class:`DecodeError` for any invalid value."""
    raw: Any = rec.value
    if not isinstance(raw, (bytes, bytearray)):
        raise DecodeError(f"value must be bytes, got {type(raw).__name__}")
    try:
        text = bytes(raw).decode("utf-8")
    except UnicodeDecodeError as exc:
        raise DecodeError(f"value is not UTF-8: {exc.reason} at byte {exc.start}") from None
    try:
        event = json.loads(text, parse_constant=_reject_constant, parse_float=_parse_float)
    except _NonFinite as exc:
        raise DecodeError(str(exc)) from None
    except RecursionError:
        raise DecodeError("value is nested too deeply") from None
    except ValueError as exc:  # JSONDecodeError, int digit limit
        raise DecodeError(f"value is not JSON: {str(exc)[:200]}") from None
    if not isinstance(event, dict):
        raise DecodeError(f"value must be a JSON object, got {type(event).__name__}")
    _check_depth(event)
    return event, event_timestamp(event, rec.ts_ms)

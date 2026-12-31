"""The stream of a record of a shared topic.

A **shared topic** holds the events of many streams. Each record names its stream in the Kafka
header :data:`STREAM_HEADER`; a producer that cannot set headers can name it in a top-level field
of the event instead, if the topic is configured with one. A record that names no stream belongs
to the default stream of the topic.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from patternstudio.runtime.contracts import Headers
from patternstudio.runtime.decode import DecodeError

STREAM_HEADER = "patternstudio-stream"
STREAM_NAME_RE = re.compile(r"[A-Za-z0-9_.-]{1,64}")
MAX_KNOWN_NAMES = 1024
_known: dict[bytes, str] = {}
"""Values of the header that were valid names, and the names: most records have one header, and
a topic has few streams. Filled up to ``MAX_KNOWN_NAMES``, never emptied."""


@dataclass(frozen=True)
class SharedTopic:
    """How the records of a shared topic name their stream. ``field`` is read only when a
    record has no header."""

    default: str = "default"
    field: str | None = None

    def __post_init__(self) -> None:
        if STREAM_NAME_RE.fullmatch(self.default) is None:
            raise ValueError(
                f"the default stream must match {STREAM_NAME_RE.pattern}, got {self.default!r}"
            )


def record_stream(
    headers: Headers, event: Mapping[str, Any], shared: SharedTopic, *, unreadable: bool
) -> str:
    """The stream of one record: its header, else the field of ``shared``, else the default.

    ``unreadable`` is ``Record.headers_unreadable``. It has no default, so that no caller can
    take such a record, whose ``headers`` are empty, for one that names no stream. Raises
    :class:`DecodeError` for it and for a name that is not valid: the record then belongs to
    no stream.
    """
    if unreadable:
        raise DecodeError(f"the headers are unreadable, so header {STREAM_HEADER!r} is unknown")
    if len(headers) == 1:  # the usual record: no other header, and a name seen before
        header, raw = headers[0]
        if header == STREAM_HEADER and raw is not None:
            known = _known.get(raw)
            if known is not None:
                return known
    values = {value for name, value in headers if name == STREAM_HEADER}
    if values:
        if len(values) > 1:
            raise DecodeError(f"header {STREAM_HEADER!r} is given twice with different values")
        raw = values.pop()
        if raw is None:
            raise DecodeError(f"header {STREAM_HEADER!r} has no value")
        try:
            name = raw.decode("utf-8")
        except UnicodeDecodeError:
            raise DecodeError(f"header {STREAM_HEADER!r} is not UTF-8") from None
        name = _checked(name, f"header {STREAM_HEADER!r}")
        if len(_known) < MAX_KNOWN_NAMES:
            _known[raw] = name
        return name
    if shared.field is None or shared.field not in event:
        return shared.default
    value = event[shared.field]
    source = f"field {shared.field!r}"
    if not isinstance(value, str):
        raise DecodeError(f"{source} must be a stream name, got {type(value).__name__}")
    return _checked(value, source)


def _checked(name: str, source: str) -> str:
    if STREAM_NAME_RE.fullmatch(name) is None:
        raise DecodeError(
            f"{source} is not a stream name ({STREAM_NAME_RE.pattern}): {name[:64]!r}"
        )
    return name

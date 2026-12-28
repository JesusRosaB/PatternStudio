"""JSON serialisation of matches (the alert schema written by the Kafka sink).

:func:`match_to_dict` returns every :class:`~patternstudio.engine.match.Match` field plus
``match_id`` (a lazily computed property, not a dataclass field, so ``dataclasses.asdict``
would omit it)::

    {
      "match_id": "<sha1 hex>",          # deterministic: dedup key (Kafka message key)
      "rule_id": "...", "rule_name": "...", "severity": "...",
      "ts_ms": 1700000000000,            # match time (epoch ms)
      "emitted_at_ms": 1700000000250,    # when the alert was sent, only if the caller says so
      "partition_key": [...],            # values of the rule's partition_by fields
      "events": {"<alias>": [{...event...}, ...]},
      "event_ts": {"<alias>": [ts_ms, ...]},
      "event_ids": ["<topic>:<partition>:<offset>", ...],
      "details": {...}
    }

``ts_ms`` can be long before ``emitted_at_ms``: an absence that was due during an outage alerts
after it, with the time at which it was due. A repeated alert has the same ``match_id`` and another
``emitted_at_ms``.

The result is always strict JSON (``json.dumps(..., allow_nan=False)`` cannot fail on it):
tuples and sets become lists (sets sorted by ``repr``), dict keys become ``str``, non-finite
floats become the strings ``"NaN"``, ``"Infinity"`` and ``"-Infinity"`` and any other
non-JSON value becomes its ``repr``. A match can therefore never block a sink by being
unserialisable. Decoded events never hold non-finite floats (``decode_record`` rejects them);
engine ``details`` might.
"""

from __future__ import annotations

import json
import math
from typing import Any

from patternstudio.engine.match import Match

__all__ = ["match_to_dict", "match_to_json", "match_to_truncated_json", "to_jsonable"]


def to_jsonable(value: Any) -> Any:
    """``value`` converted to plain JSON types (see the module doc)."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if math.isfinite(value):
            return value
        if math.isnan(value):
            return "NaN"
        return "Infinity" if value > 0 else "-Infinity"
    if isinstance(value, dict):
        return {str(k): to_jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [to_jsonable(v) for v in value]
    if isinstance(value, (set, frozenset)):
        return [to_jsonable(v) for v in sorted(value, key=repr)]
    return repr(value)


def _times(match: Match, emitted_at_ms: int | None) -> dict[str, int]:
    times = {"ts_ms": match.ts_ms}
    return times if emitted_at_ms is None else {**times, "emitted_at_ms": emitted_at_ms}


def match_to_dict(match: Match, emitted_at_ms: int | None = None) -> dict[str, Any]:
    """The alert document of ``match`` (strict-JSON-ready, ``match_id`` included).
    ``emitted_at_ms``: the clock at which the alert is sent; ``None`` leaves the field out."""
    return {
        "match_id": match.match_id,
        "rule_id": match.rule_id,
        "rule_name": match.rule_name,
        "severity": match.severity,
        **_times(match, emitted_at_ms),
        "partition_key": to_jsonable(match.partition_key),
        "events": to_jsonable(match.events),
        "event_ts": to_jsonable(match.event_ts),
        "event_ids": to_jsonable(match.event_ids),
        "details": to_jsonable(match.details),
    }


def match_to_truncated_json(match: Match, emitted_at_ms: int | None = None) -> bytes:
    """A small fallback alert for a match too large for the sink: identity, rule, partition
    key, times and event ids, ``"truncated": true``; no ``events``, ``event_ts``, ``details``."""
    doc = {
        "match_id": match.match_id,
        "rule_id": match.rule_id,
        "rule_name": match.rule_name,
        "severity": match.severity,
        **_times(match, emitted_at_ms),
        "partition_key": to_jsonable(match.partition_key),
        "event_ids": to_jsonable(match.event_ids),
        "truncated": True,
    }
    return json.dumps(doc, allow_nan=False, ensure_ascii=True, separators=(",", ":")).encode()


def match_to_json(match: Match, emitted_at_ms: int | None = None) -> bytes:
    """Compact, ASCII-only strict JSON of :func:`match_to_dict` (UTF-8/ASCII bytes)."""
    text = json.dumps(
        match_to_dict(match, emitted_at_ms),
        allow_nan=False,
        ensure_ascii=True,
        separators=(",", ":"),
    )
    return text.encode("ascii")

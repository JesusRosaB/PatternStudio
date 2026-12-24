"""Dry-run / replay: run events through a FRESH engine, never touching live state.

Events are wrapped into runtime ``Record`` objects and decoded with ``decode_record``, so the
timestamp rules (``timestamp`` field, else the event index in ms) and validation match the
worker. Regex safety is a heuristic (see :mod:`patternstudio.api.safety`); callers must run
``ensure_safe_regex`` first, and :mod:`patternstudio.api.limits` bounds the strings regexes see.
Time is always explicit (event timestamps and ``final_watermark_ms``), so a dry-run is
deterministic for both processing- and event-time rules.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass, field
from time import perf_counter
from typing import Any

from patternstudio.api.limits import MAX_EVENT_BYTES, MAX_STRING_LEN, check_event_limits
from patternstudio.engine.engine import Engine
from patternstudio.ir.models import Rule
from patternstudio.runtime.contracts import Record
from patternstudio.runtime.decode import DecodeError, decode_record
from patternstudio.runtime.serialize import match_to_dict

MAX_MATCHES = 10_000
HINT = "pending deadlines: pass final_watermark_ms"


@dataclass
class DryResult:
    matches: list[dict[str, Any]] = field(default_factory=list)
    event_errors: list[dict[str, Any]] = field(default_factory=list)
    stats: dict[str, Any] = field(default_factory=dict)


def _pending_deadlines(engine: Engine) -> bool:
    deadlines: dict[str, list[Any]] = getattr(engine, "_deadlines", {})
    return any(deadlines.values())


def run_dry(
    rule: Rule,
    events: Sequence[Any],
    *,
    final_watermark_ms: int | None = None,
    stream: str = "default",
    max_event_bytes: int = MAX_EVENT_BYTES,
    max_string_len: int = MAX_STRING_LEN,
) -> DryResult:
    started = perf_counter()
    engine = Engine()
    engine.add_rule(rule.model_copy(update={"enabled": True}))  # a disabled rule is dry-runnable
    result = DryResult()
    processed = 0
    truncated = False

    def collect(found: list[Any]) -> None:
        nonlocal truncated
        for m in found:
            if len(result.matches) >= MAX_MATCHES:
                truncated = True
                return
            result.matches.append(match_to_dict(m))

    def reject(index: int, reason: str) -> None:
        result.event_errors.append({"index": index, "reason": reason})

    for index, item in enumerate(events):
        if not isinstance(item, dict):
            reject(index, "event must be a JSON object")
            continue
        reason = check_event_limits(
            item, max_event_bytes=max_event_bytes, max_string_len=max_string_len
        )
        if reason is not None:
            reject(index, reason)
            continue
        try:
            raw = json.dumps(item, allow_nan=False).encode("utf-8")
        except (ValueError, TypeError, RecursionError):
            reject(index, "event is not valid JSON")
            continue
        try:
            event, ts_ms = decode_record(Record("dry-run", 0, index, None, raw, index))
        except DecodeError as exc:
            reject(index, exc.reason)
            continue
        processed += 1
        collect(engine.on_event(event, ts_ms, stream, f"dry-run:0:{index}"))
    if final_watermark_ms is not None:
        collect(engine.on_watermark(final_watermark_ms))

    stats: dict[str, Any] = {
        "events_processed": processed,
        "events_rejected": len(result.event_errors),
        "matches": len(result.matches),
        "engine": dict(engine.stats),
    }
    if truncated:
        stats["matches_truncated"] = True
    if final_watermark_ms is None and _pending_deadlines(engine):
        stats["hint"] = HINT
    stats["elapsed_ms"] = round((perf_counter() - started) * 1000, 3)
    result.stats = stats
    return result

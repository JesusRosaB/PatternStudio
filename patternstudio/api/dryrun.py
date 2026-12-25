"""Dry-run / replay: run events through a FRESH engine, never touching live state.

``run_dry`` is a pure function; the route executes it in a sandboxed child process
(:mod:`patternstudio.api.sandbox`) because regex backtracking and unbounded loops cannot be
interrupted in-process.

Events are wrapped into runtime ``Record`` objects and decoded with ``decode_record``, so the
timestamp rules (``timestamp`` field, else the event index in ms) and validation match the
worker. Regex time is bounded by the caller (see :mod:`patternstudio.api.safety`), who must run
``ensure_safe_regex`` first, and :mod:`patternstudio.api.limits` bounds the strings regexes see.

Time is explicit (event timestamps and ``final_watermark_ms``), so a dry-run is deterministic
for processing- and event-time rules. The watermark advances ONCE, after the last event, never
between events. All events are of ``stream``, unless ``streams`` has the one of each event.

Work bounds: processing stops (``stats.stopped_early``) once the match cap
(:data:`MAX_MATCHES`) is exceeded (``matches_truncated``) or the cumulative JSON size of the
returned matches would exceed :data:`MAX_RESPONSE_BYTES` (``response_truncated``).

Rejected events are listed in ``event_errors`` (at most :data:`MAX_EVENT_ERRORS`; beyond that
``stats.event_errors_truncated`` is set while ``events_rejected`` keeps counting).

Stats: ``stats.matches`` is the number of matches RETURNED; ``stats.engine.matches`` is the
engine's own counter of matches it COMPUTED (it can be larger when truncated).
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from time import perf_counter
from typing import Any

from patternstudio.api.limits import (
    MAX_EVENT_BYTES,
    MAX_STRING_LEN,
    check_event_limits,
    regex_fields_of,
)
from patternstudio.engine.engine import Engine
from patternstudio.engine.matcher import DEFAULT_MAX_RUN_EVENTS
from patternstudio.ir.models import AllOf, AnyOf, PatternNode, Rule, SequenceNode
from patternstudio.runtime.contracts import Record
from patternstudio.runtime.decode import DecodeError, decode_record
from patternstudio.runtime.serialize import match_to_dict

MAX_MATCHES = 10_000
MAX_RESPONSE_BYTES = 2 * 1024 * 1024
MAX_EVENT_ERRORS = 1_000
HINT = "pending deadlines: pass final_watermark_ms"


@dataclass
class DryResult:
    matches: list[dict[str, Any]] = field(default_factory=list)
    event_errors: list[dict[str, Any]] = field(default_factory=list)
    stats: dict[str, Any] = field(default_factory=dict)


def _uses_deadlines(rule: Rule) -> bool:
    """True when the rule has a ``not`` step (absence) anywhere."""
    nodes: list[PatternNode] = [rule.pattern]
    while nodes:
        node = nodes.pop()
        if isinstance(node, SequenceNode):
            if any(s.mode == "not" for s in node.steps):
                return True
        elif isinstance(node, (AllOf, AnyOf)):
            nodes.extend(node.items)
    return False


def run_dry(
    rule: Rule,
    events: Sequence[Any],
    *,
    final_watermark_ms: int | None = None,
    stream: str = "default",
    streams: Sequence[str] | None = None,
    max_event_bytes: int = MAX_EVENT_BYTES,
    max_string_len: int = MAX_STRING_LEN,
    max_run_events: int = DEFAULT_MAX_RUN_EVENTS,
    rejected_by_index: Mapping[int, str] | None = None,
) -> DryResult:
    started = perf_counter()
    engine = Engine(max_run_events=max_run_events)
    engine.add_rule(rule.model_copy(update={"enabled": True}))  # a disabled rule is dry-runnable
    regex_fields = regex_fields_of(rule)
    result = DryResult()
    processed = 0
    rejected = 0
    flags: dict[str, bool] = {}
    size = 0

    def collect(found: list[Any]) -> bool:
        """Add matches; False once a cap stopped collection."""
        nonlocal size
        for m in found:
            if len(result.matches) >= MAX_MATCHES:
                flags["matches_truncated"] = True
                return False
            doc = match_to_dict(m)
            doc_size = len(json.dumps(doc, allow_nan=False, separators=(",", ":")))
            if size + doc_size > MAX_RESPONSE_BYTES:
                flags["response_truncated"] = True
                return False
            size += doc_size
            result.matches.append(doc)
        return True

    def reject(index: int, reason: str) -> None:
        nonlocal rejected
        rejected += 1
        if len(result.event_errors) < MAX_EVENT_ERRORS:
            result.event_errors.append({"index": index, "reason": reason})
        else:
            flags["event_errors_truncated"] = True

    stopped = False
    pre = rejected_by_index or {}
    for index, item in enumerate(events):
        if index in pre:  # already rejected by the caller (e.g. the sandbox parent)
            reject(index, pre[index])
            continue
        if not isinstance(item, dict):
            reject(index, "event must be a JSON object")
            continue
        reason = check_event_limits(
            item,
            max_event_bytes=max_event_bytes,
            max_string_len=max_string_len,
            regex_fields=regex_fields,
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
        source = stream if streams is None else streams[index]
        if not collect(engine.on_event(event, ts_ms, source, f"dry-run:0:{index}")):
            stopped = True
            break
    if final_watermark_ms is not None and not stopped:
        stopped = not collect(engine.on_watermark(final_watermark_ms))

    stats: dict[str, Any] = {
        "events_processed": processed,
        "events_rejected": rejected,
        "matches": len(result.matches),
        "engine": dict(engine.stats),
    }
    stats.update(flags)
    if stopped:
        stats["stopped_early"] = True
    elif final_watermark_ms is None and _uses_deadlines(rule) and engine.has_pending_deadlines():
        stats["hint"] = HINT
    stats["elapsed_ms"] = round((perf_counter() - started) * 1000, 3)
    result.stats = stats
    return result

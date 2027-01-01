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

``type_mismatches`` lists the conditions whose field has another JSON type in some events than
the condition compares (R9 of 3.0: a ``"75"`` never matches ``> 50``). One entry per place
(``path`` of the node in the rule document), field, expected and found type, with the number of
events. A condition compares numbers (``>``, ``>=``, ``<``, ``<=``, ``between``), texts (text
operators) or the type of its literal (``==``, ``!=``, ``in``); a missing or ``null`` field, a
``ref`` and a field of an earlier step (``alias.field``) are not checked. The field that a window
aggregates is expected to be a number (R11: a window records numbers only), and is listed before
the conditions of its ``where``.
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
from patternstudio.engine.matcher import DEFAULT_MAX_RUN_EVENTS_CAP
from patternstudio.engine.predicates import json_type
from patternstudio.ir.models import (
    AllOf,
    And,
    AnyOf,
    Cmp,
    EventNode,
    Not,
    Or,
    PatternNode,
    Predicate,
    Ref,
    Rule,
    SequenceNode,
    WindowNode,
)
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
    type_mismatches: list[dict[str, Any]] = field(default_factory=list)


_REPORTED = ("number", "string", "boolean")
_GOT_ORDER = ("number", "string", "boolean", "array", "object", "other")  # null: not checked
_TEXT_OPS = frozenset({"contains", "starts_with", "ends_with", "regex"})


@dataclass(frozen=True)
class _Check:
    """A condition of the rule: in the events of ``stream``, ``field`` should be ``expected``."""

    path: str
    stream: str
    field: str
    expected: str


def _expected(cmp: Cmp) -> str | None:
    """The JSON type that ``cmp`` compares, if it is a number, a text or a boolean."""
    value = cmp.value
    if isinstance(value, Ref):
        return None
    if cmp.op in (">", ">=", "<", "<=", "between"):
        return "number"
    if cmp.op in _TEXT_OPS:
        return "string"
    if cmp.op == "in":
        if isinstance(value, str):
            return "string"
        kinds = {json_type(m) for m in value} if isinstance(value, list) else set()
        kind = kinds.pop() if len(kinds) == 1 else None
    elif cmp.op in ("==", "!="):
        kind = json_type(value)
    else:
        return None
    return kind if kind in _REPORTED else None


def _checks(rule: Rule) -> list[_Check]:
    """The conditions of ``rule`` on fields of the event itself, in document order, once each."""
    aliases: set[str] = set()
    found: list[tuple[str, str, Predicate | None]] = []
    nodes: list[tuple[str, PatternNode]] = [("pattern", rule.pattern)]
    while nodes:
        path, node = nodes.pop(0)
        if isinstance(node, WindowNode):  # the aggregated field: a number, like ``> 0``
            found.append((path, node.stream, Cmp(field=node.field, op=">", value=0)))
        if isinstance(node, (EventNode, WindowNode)):
            found.append((path, node.stream, node.where))
            if isinstance(node, EventNode) and node.alias:
                aliases.add(node.alias)
        elif isinstance(node, SequenceNode):
            for i, step in enumerate(node.steps):
                nodes.append((f"{path}.steps.{i}.event", step.event))
                if step.quantifier is not None and step.quantifier.until is not None:
                    until = f"{path}.steps.{i}.quantifier.until"
                    found.append((until, step.event.stream, step.quantifier.until))
        elif isinstance(node, (AllOf, AnyOf)):
            nodes.extend((f"{path}.items.{j}", item) for j, item in enumerate(node.items))
    checks: dict[_Check, None] = {}
    for path, stream, where in sorted(found, key=lambda f: _document_order(f[0])):
        for cmp in _cmps(where):
            expected = _expected(cmp)
            alias, dot, _ = cmp.field.partition(".")
            if expected is not None and not (dot and alias in aliases):
                checks[_Check(path, stream, cmp.field, expected)] = None
    return list(checks)


def _document_order(path: str) -> list[tuple[int, str]]:
    """Indices by their number (``steps.10`` after ``steps.2``), keys by their text."""
    return [(int(p), "") if p.isdigit() else (-1, p) for p in path.split(".")]


def _cmps(pred: Predicate | None) -> list[Cmp]:
    if isinstance(pred, Cmp):
        return [pred]
    if isinstance(pred, (And, Or)):
        return [c for p in pred.items for c in _cmps(p)]
    if isinstance(pred, Not):
        return _cmps(pred.item)
    return []


class _Mismatches:
    """Counts, per condition and type found, the events that do not have the expected type."""

    def __init__(self, rule: Rule) -> None:
        self._checks = _checks(rule)
        self._counts: dict[tuple[int, str], int] = {}

    def see(self, event: Mapping[str, Any], stream: str) -> None:
        for i, check in enumerate(self._checks):
            if check.stream != stream:
                continue
            value = event.get(check.field)
            if value is None:
                continue
            got = json_type(value)
            if got != check.expected:
                self._counts[i, got] = self._counts.get((i, got), 0) + 1

    def report(self) -> list[dict[str, Any]]:
        keys = sorted(self._counts, key=lambda k: (k[0], _GOT_ORDER.index(k[1])))
        return [
            {
                "path": self._checks[i].path,
                "field": self._checks[i].field,
                "expected": self._checks[i].expected,
                "got": got,
                "events": self._counts[i, got],
            }
            for i, got in keys
        ]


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
    max_run_events_cap: int = DEFAULT_MAX_RUN_EVENTS_CAP,
    rejected_by_index: Mapping[int, str] | None = None,
) -> DryResult:
    started = perf_counter()
    engine = Engine(max_run_events_cap=max_run_events_cap)
    engine.add_rule(rule.model_copy(update={"enabled": True}))  # a disabled rule is dry-runnable
    regex_fields = regex_fields_of(rule)
    mismatches = _Mismatches(rule)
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
        mismatches.see(event, source)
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
    result.type_mismatches = mismatches.report()
    return result

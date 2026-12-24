"""Per-event resource limits shared by dry-run (Task 5) and ingestion (Task 6).

Regex predicates run over ``str(value)`` of event fields, and the static regex guard is only a
heuristic: polynomial patterns (e.g. ``a*a*a*b``) are still quadratic or worse on long inputs.
Capping the serialized event size, every string value and key, and the ``str()`` length of every
field a regex reads bounds the work a hostile event can cause. Walks are iterative, so they are
safe on arbitrarily deep input.
"""

from __future__ import annotations

import json
from typing import Any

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
    Rule,
    SequenceNode,
    WindowNode,
)

MAX_EVENT_BYTES = 65_536
MAX_STRING_LEN = 256


def check_event_limits(
    event: dict[str, Any],
    *,
    max_event_bytes: int = MAX_EVENT_BYTES,
    max_string_len: int = MAX_STRING_LEN,
    regex_fields: frozenset[str] = frozenset(),
) -> str | None:
    """A reason string when ``event`` breaks a limit, else ``None``.

    Checks: every string value and dict key <= ``max_string_len`` characters; the UTF-8 size of
    the serialisation <= ``max_event_bytes`` (lone surrogates and non-serialisable values are
    reported, never raised); and for each path in ``regex_fields`` the ``len(str(value))`` of
    the value the engine would read (any type, containers included) <= ``max_string_len``.
    """
    stack: list[Any] = [event]
    nodes = 0
    while stack:
        node = stack.pop()
        nodes += 1
        if nodes > max_event_bytes:  # every node costs >= 1 byte: surely too large
            return "event too large"
        if isinstance(node, str):
            if len(node) > max_string_len:
                return "string value too long"
        elif isinstance(node, dict):
            for key in node:
                if isinstance(key, str) and len(key) > max_string_len:
                    return "key too long"
            stack.extend(node.values())
        elif isinstance(node, list):
            stack.extend(node)
    try:
        size = len(json.dumps(event, ensure_ascii=False, allow_nan=False).encode("utf-8"))
    except (ValueError, TypeError, RecursionError):  # incl. UnicodeEncodeError
        return "event is not serialisable"
    if size > max_event_bytes:
        return "event too large"
    if regex_field_too_long(event, regex_fields, max_string_len):
        return "regex field value too long"
    return None


def regex_field_too_long(event: dict[str, Any], regex_fields: frozenset[str], max_len: int) -> bool:
    """True when ``len(str(value))`` of a value read through ``regex_fields`` is > ``max_len``."""
    for path in regex_fields:
        # the engine reads ``event.get(path)`` (flat key), or ``bound_event.get(name)`` for
        # ``alias.name`` when the alias is bound: cover both spellings.
        names = [path]
        _, sep, name = path.partition(".")
        if sep:
            names.append(name)
        for n in names:
            value = event.get(n)
            if value is not None and len(str(value)) > max_len:
                return True
    return False


def exceeds_depth(value: Any, max_depth: int) -> bool:
    """True when dict/list nesting is deeper than ``max_depth`` (root container = 1); iterative."""
    stack: list[tuple[Any, int]] = [(value, 1)]
    while stack:
        node, depth = stack.pop()
        if isinstance(node, dict):
            children: Any = node.values()
        elif isinstance(node, list):
            children = node
        else:
            continue
        if depth > max_depth:
            return True
        stack.extend((c, depth + 1) for c in children if isinstance(c, (dict, list)))
    return False


def _pred_fields(pred: Predicate | None, out: set[str]) -> None:
    stack: list[Predicate | None] = [pred]
    while stack:
        p = stack.pop()
        if isinstance(p, Cmp):
            if p.op == "regex":
                out.add(p.field)
        elif isinstance(p, (And, Or)):
            stack.extend(p.items)
        elif isinstance(p, Not):
            stack.append(p.item)


def regex_fields_of(rule: Rule) -> frozenset[str]:
    """``field`` of every ``regex`` comparison in ``rule`` (all predicates, steps, windows)."""
    out: set[str] = set()
    nodes: list[PatternNode] = [rule.pattern]
    while nodes:
        node = nodes.pop()
        if isinstance(node, EventNode):
            _pred_fields(node.where, out)
        elif isinstance(node, SequenceNode):
            for step in node.steps:
                _pred_fields(step.event.where, out)
                if step.quantifier is not None:
                    _pred_fields(step.quantifier.until, out)
        elif isinstance(node, WindowNode):
            _pred_fields(node.where, out)
            if node.op == "regex":
                out.add(node.field)
        elif isinstance(node, (AllOf, AnyOf)):
            nodes.extend(node.items)
    return frozenset(out)

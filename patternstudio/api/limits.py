"""Per-event resource limits shared by dry-run (Task 5) and ingestion (Task 6).

Capping the serialized event size and every string value and key bounds the work a hostile event
can cause: a regex reads only texts, and RE2 searches one in a time that grows with its length
(design R29). Walks are iterative, so they are safe on arbitrarily deep input.
"""

from __future__ import annotations

import json
from typing import Any

MAX_EVENT_BYTES = 65_536
MAX_STRING_LEN = 256


def check_event_limits(
    event: dict[str, Any],
    *,
    max_event_bytes: int = MAX_EVENT_BYTES,
    max_string_len: int = MAX_STRING_LEN,
) -> str | None:
    """A reason string when ``event`` breaks a limit, else ``None``.

    Checks: every string value and dict key <= ``max_string_len`` characters; the UTF-8 size of
    the serialisation <= ``max_event_bytes`` (lone surrogates and non-serialisable values are
    reported, never raised).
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
    return None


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

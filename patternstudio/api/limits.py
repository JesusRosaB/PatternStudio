"""Per-event resource limits shared by dry-run (Task 5) and ingestion (Task 6).

Regex predicates run over event strings, and the static regex guard is only a heuristic:
polynomial patterns (e.g. ``a*a*a*b``) are still quadratic or worse on long inputs. Capping the
serialized event size and every string value bounds the work a hostile event can cause.
The walk is iterative, so it is safe on arbitrarily deep input.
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

    Checks every string value (not keys) for ``max_string_len`` characters first, then the
    UTF-8 size of the compact serialisation against ``max_event_bytes``.
    """
    stack: list[Any] = [event]
    nodes = 0
    while stack:
        node = stack.pop()
        nodes += 1
        if isinstance(node, str):
            if len(node) > max_string_len:
                return "string value too long"
        elif isinstance(node, dict):
            stack.extend(node.values())
        elif isinstance(node, list):
            stack.extend(node)
        if nodes > max_event_bytes:  # every node costs >= 1 byte: surely too large
            return "event too large"
    try:
        size = len(json.dumps(event, allow_nan=False, separators=(",", ":")).encode("utf-8"))
    except (ValueError, TypeError, RecursionError):
        return "event is not serialisable"
    if size > max_event_bytes:
        return "event too large"
    return None

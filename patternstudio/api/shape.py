"""Iterative (non-recursive) shape pre-check of untrusted rule JSON, run BEFORE pydantic.

The IR unions (``And``/``Or``, ``AllOf``/``AnyOf``) are undiscriminated, so pydantic's cost and
error size grow exponentially with nesting. This walk bounds pattern depth, predicate depth,
raw nesting of unrecognised structure and total node count, and rejects lone surrogates and
non-finite numbers, so the model validator only ever sees small, bounded input.
"""

from __future__ import annotations

import math

from patternstudio.api.errors import ApiError

MAX_PATTERN_DEPTH = 10
MAX_PRED_DEPTH = 10
MAX_FREE_DEPTH = 20  # raw dict/list nesting where the structure is not recognised
MAX_NODES = 20_000
# Validation cost proxy: the unions make pydantic work ~2**depth per node, and every failing node
# multiplies error construction, so each dict costs 2**(pattern depth + predicate depth - 2).
# Measured (invalid input, worst case): budget 2500 ~ 0.4 s, 5000 ~ 2 s.
MAX_COST = 2500

_PATTERN_KINDS = frozenset({"event", "sequence", "window", "all_of", "any_of"})
_PRED_KINDS = frozenset({"and", "or", "not"})
_V1_PRED_TYPES = frozenset({"AND", "OR", "NOT"})


def _reject(message: str) -> ApiError:
    return ApiError(422, "invalid_rule", message, [{"path": "$", "message": message}])


def _check_text(s: str) -> None:
    try:
        s.encode("utf-8")
    except UnicodeEncodeError:
        raise _reject("rule contains invalid unicode (lone surrogate)") from None


def check_payload_shape(payload: object) -> None:
    """Raise ``ApiError`` 422 ``invalid_rule`` when the JSON is too deep, too big or malformed."""
    # (node, pattern depth, predicate depth, free depth)
    stack: list[tuple[object, int, int, int]] = [(payload, 0, 0, 0)]
    nodes = 0
    cost = 0
    while stack:
        node, p, q, free = stack.pop()
        nodes += 1
        if nodes > MAX_NODES:
            raise _reject("rule is too large or too complex")
        if isinstance(node, str):
            _check_text(node)
        elif isinstance(node, float):
            if not math.isfinite(node):
                raise _reject("non-finite number (NaN or Infinity) in rule")
        elif isinstance(node, dict):
            kind = node.get("kind")
            typ = node.get("type")
            if isinstance(kind, str) and kind in _PATTERN_KINDS:
                p, q, free = p + 1, 0, 0
            elif (isinstance(kind, str) and kind in _PRED_KINDS) or (
                isinstance(typ, str) and typ in _V1_PRED_TYPES
            ):
                q, free = q + 1, 0
            else:
                free += 1
            cost += 1 << max(0, p + q - 2)
            if cost > MAX_COST:
                raise _reject("rule is too complex")
            if p > MAX_PATTERN_DEPTH or q > MAX_PRED_DEPTH or free > MAX_FREE_DEPTH:
                raise _reject("rule nesting too deep")
            for key, value in node.items():
                if isinstance(key, str):
                    _check_text(key)
                stack.append((value, p, q, free))
        elif isinstance(node, list):
            if free + 1 > MAX_FREE_DEPTH:
                raise _reject("rule nesting too deep")
            stack.extend((v, p, q, free + 1) for v in node)

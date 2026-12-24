"""Cheap iterative (non-recursive) guards for untrusted rule JSON, run BEFORE pydantic.

The IR unions are discriminated on ``kind``, so pydantic validation is linear in the size of the
rule. These guards only bound the resources a hostile payload can ask for: raw JSON nesting
depth, total node count, pattern / predicate nesting, and reject lone surrogates and NaN or
Infinity. The walk never recurses, so it is safe on arbitrarily deep input.
"""

from __future__ import annotations

import math

from patternstudio.api.errors import ApiError

MAX_JSON_DEPTH = 64  # dict/list nesting, root = 1
MAX_NODES = 20_000  # every dict, list and scalar
MAX_STRUCT_DEPTH = 32  # nested pattern nodes / nested and-or-not predicates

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
    # (node, raw depth, pattern depth, predicate depth)
    stack: list[tuple[object, int, int, int]] = [(payload, 1, 0, 0)]
    nodes = 0
    while stack:
        node, depth, p, q = stack.pop()
        nodes += 1
        if nodes > MAX_NODES:
            raise _reject("rule is too large or too complex")
        if isinstance(node, str):
            _check_text(node)
        elif isinstance(node, float):
            if not math.isfinite(node):
                raise _reject("non-finite number (NaN or Infinity) in rule")
        elif isinstance(node, (dict, list)):
            if depth > MAX_JSON_DEPTH:
                raise _reject("rule nesting too deep")
            if isinstance(node, list):
                stack.extend((v, depth + 1, p, q) for v in node)
                continue
            kind = node.get("kind")
            typ = node.get("type")
            if isinstance(kind, str) and kind in _PATTERN_KINDS:
                p += 1
            elif (isinstance(kind, str) and kind in _PRED_KINDS) or (
                isinstance(typ, str) and typ in _V1_PRED_TYPES
            ):
                q += 1
            if p > MAX_STRUCT_DEPTH or q > MAX_STRUCT_DEPTH:
                raise _reject("rule nesting too deep")
            for key, value in node.items():
                if isinstance(key, str):
                    _check_text(key)
                stack.append((value, depth + 1, p, q))

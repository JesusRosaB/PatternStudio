"""The one reader of rule format 2: :func:`upgrade` turns a stored rule document into a rule of
format 3 (design R7).

What changes from 2 to 3:

* ``ir_version`` becomes 3.
* ``output`` goes: 2.1 accepted it only empty (``null`` or ``{}``), so nothing is lost. A filled one
  was never valid and is refused.
* Every window gets ``emit: "every_event"``, the only behaviour of 2.1, so an upgraded rule raises
  the alerts it raised before (D2). New rules of tumbling and session windows alert ``on_close``.
* A repeating step without ``max`` gets the default ``max_run_events`` of 3.0 (P6): 1 000, where
  2.1 held 200.
* Literals are checked (R10): a 2 rule that compares text, a boolean or nothing with ``>``,
  ``>=``, ``<``, ``<=`` or ``between`` is refused as ``invalid_literal``. In 2.1 it never matched.
* Regexes run on RE2 (R29, :data:`patternstudio.ir.validate.REGEX_CHECK`): a 2 rule with a
  backreference, a lookaround, a possessive repeat, an atomic group or another pattern that RE2
  refuses is refused as ``regex_unsupported``, naming the construct and its position.

Stored documents are never rewritten: readers call :func:`upgrade` each time they read one.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping
from typing import Any, Literal

from pydantic import ValidationError

from patternstudio.ir.models import UNKNOWN_RULE_FORMAT, Rule
from patternstudio.ir.validate import RuleValidationError

Reason = Literal["invalid_literal", "regex_unsupported", "invalid_rule", "unknown_rule_format"]

NEW_IN_3 = {"window": ("emit",), "quantifier": ("max_run_events",)}
"""Keys of format 3 that a document of format 2 cannot hold."""


class UpgradeError(ValueError):
    """A document that :func:`upgrade` cannot turn into a rule of format 3.

    ``reason``: ``unknown_rule_format`` (not format 2 or 3), ``invalid_literal`` and
    ``regex_unsupported`` (refused by the checks of 3.0, R10 and R29), ``invalid_rule`` (anything
    else). ``detail``: a message for people, without the values of the document. When the cause is
    a validation error of pydantic, it is chained as ``__cause__``.
    """

    def __init__(self, reason: Reason, detail: str) -> None:
        super().__init__(f"{reason}: {detail}")
        self.reason: Reason = reason
        self.detail = detail


def _version(doc: Mapping[str, Any]) -> int | None:
    """2 or 3; ``None`` for anything else, ``true``, ``2.0`` and ``"2"`` included."""
    version = doc.get("ir_version")
    return version if type(version) is int and version in (2, 3) else None


def _nodes(node: Any) -> list[dict[str, Any]]:
    """The pattern nodes of a document, ``node`` first; anything that is not a node is left out
    (validation names it)."""
    out: list[dict[str, Any]] = []
    stack = [node]
    while stack:
        current = stack.pop()
        if not isinstance(current, dict):
            continue
        out.append(current)
        items = current.get("items")
        if current.get("kind") in ("all_of", "any_of") and isinstance(items, list):
            stack.extend(items)
    return out


def _quantifiers(node: dict[str, Any]) -> list[dict[str, Any]]:
    steps = node.get("steps") if node.get("kind") == "sequence" else None
    if not isinstance(steps, list):
        return []
    found = [s.get("quantifier") for s in steps if isinstance(s, dict)]
    return [q for q in found if isinstance(q, dict)]


def _from_2(doc: dict[str, Any]) -> dict[str, Any]:
    """``doc`` (a deep copy of a format 2 document) changed in place into format 3."""
    if "output" in doc and not (doc["output"] is None or doc["output"] == {}):
        raise UpgradeError("invalid_rule", "'output' was never supported: a 2 rule holds it empty")
    doc.pop("output", None)
    doc["ir_version"] = 3
    for node in _nodes(doc.get("pattern")):
        for quantifier in _quantifiers(node):
            if any(key in quantifier for key in NEW_IN_3["quantifier"]):
                raise UpgradeError("invalid_rule", "a rule of format 2 has no max_run_events")
        if node.get("kind") == "window":
            if any(key in node for key in NEW_IN_3["window"]):
                raise UpgradeError("invalid_rule", "a rule of format 2 has no emit")
            node["emit"] = "every_event"  # D2: the alerts of 2.1
    return doc


def _refused(exc: ValidationError) -> UpgradeError:
    errors = exc.errors(include_url=False, include_input=False)
    causes = [e.get("ctx", {}).get("error") for e in errors]
    if causes and all(isinstance(c, RuleValidationError) for c in causes):
        first = causes[0]
        assert isinstance(first, RuleValidationError)
        return UpgradeError(first.code, f"{first.path}: {first}")
    parts = []
    for e in errors[:5]:
        path = ".".join(str(p) for p in e.get("loc", ())) or "$"
        parts.append(f"{path}: {str(e.get('msg', 'invalid')).removeprefix('Value error, ')}")
    return UpgradeError("invalid_rule", "; ".join(parts) or "rule is invalid")


def upgrade(doc: Mapping[str, Any]) -> Rule:
    """The rule of format 3 that ``doc`` (format 2 or 3) says; raises :class:`UpgradeError`.

    Pure (``doc`` is not changed) and idempotent: ``upgrade(upgrade(d).model_dump()) ==
    upgrade(d)``. A format 3 document is only validated.
    """
    if not isinstance(doc, Mapping):
        raise UpgradeError("invalid_rule", "a rule is a JSON object")
    version = _version(doc)
    if version is None:
        raise UpgradeError("unknown_rule_format", UNKNOWN_RULE_FORMAT)
    try:
        document = copy.deepcopy(dict(doc))
        if version == 2:
            document = _from_2(document)
        return Rule.model_validate(document)
    except UpgradeError:
        raise
    except ValidationError as exc:
        raise _refused(exc) from exc
    except RuleValidationError as exc:
        raise UpgradeError(exc.code, f"{exc.path}: {exc}") from exc
    except (ValueError, TypeError, OverflowError, RecursionError, AttributeError, KeyError):
        raise UpgradeError("invalid_rule", "rule could not be processed") from None

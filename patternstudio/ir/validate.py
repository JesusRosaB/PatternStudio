"""Semantic validation of IR v2 rules."""

from __future__ import annotations

import math
import re
from collections.abc import Iterable
from typing import Any

from pydantic import ValidationError

from patternstudio.ir.models import (
    AGGREGATORS,
    AllOf,
    And,
    AnyOf,
    Cmp,
    EventNode,
    Not,
    Or,
    PatternNode,
    Predicate,
    Quantifier,
    Ref,
    Rule,
    SequenceNode,
    Step,
    WindowNode,
)

MAX_SEQUENCE_EVENTS = 1000
"""Most events the steps of one sequence may name (:func:`named_events`)."""


class RuleValidationError(ValueError):
    """Raised when a rule is structurally valid but semantically invalid."""


def _refs(pred: Predicate | None) -> list[str]:
    if pred is None:
        return []
    if isinstance(pred, Cmp):
        return [pred.value.ref] if isinstance(pred.value, Ref) else []
    if isinstance(pred, (And, Or)):
        return [r for p in pred.items for r in _refs(p)]
    if isinstance(pred, Not):
        return _refs(pred.item)
    return []


def _number(x: Any) -> float:
    try:
        return float(x)
    except (TypeError, ValueError, OverflowError):
        return math.nan


def _check_value(op: str, value: Any, where: str) -> None:
    """Refuse bounds that ``between`` can never match (and that always hold under ``not``).

    The other operators accept any literal: stored rules with a missing or non-numeric value exist.
    """
    if op == "between":
        bounds = [_number(x) for x in value] if isinstance(value, list) else []
        if len(bounds) != 2 or any(math.isnan(b) for b in bounds):
            raise RuleValidationError(f"'between' in {where} needs a list of two numbers")
        if bounds[0] > bounds[1]:
            raise RuleValidationError(f"'between' in {where} needs the low bound first")


def _check_pred(pred: Predicate | None, scope: set[str] | None, where: str) -> None:
    _check_refs(pred, scope, where)
    _check_conditions(pred, where)


def _check_conditions(pred: Predicate | None, where: str) -> None:
    if isinstance(pred, Cmp):
        if not isinstance(pred.value, Ref):  # a ref may name a list
            _check_value(pred.op, pred.value, where)
    elif isinstance(pred, (And, Or)):
        if not pred.items:
            raise RuleValidationError(f"{pred.kind!r} in {where} needs at least one condition")
        for item in pred.items:
            _check_conditions(item, where)
    elif isinstance(pred, Not):
        _check_conditions(pred.item, where)


def refusal(exc: ValidationError) -> str | None:
    """Why :func:`validate_rule` refused a rule that is otherwise well formed; ``None`` if ``exc``
    reports anything else."""
    errors = exc.errors(include_url=False, include_input=False)
    causes = [e.get("ctx", {}).get("error") for e in errors]
    if causes and all(isinstance(c, RuleValidationError) for c in causes):
        return "; ".join(map(str, causes))
    return None


_DEFAULT_ALIAS = re.compile(r"^step_\d+$")


def _check_refs(pred: Predicate | None, scope: set[str] | None, where: str) -> None:
    """Refs in ``pred`` must name an alias bound earlier in the same sequence.

    ``scope`` is None where no bindings exist at evaluation time (an event pattern outside a
    sequence, e.g. a top-level or ``all_of``/``any_of`` event child, and a window ``where``):
    such a Ref could never resolve, so the predicate could never match.
    """
    refs = _refs(pred)
    if not refs:
        return
    if scope is None:
        raise RuleValidationError(
            f"reference {refs[0]!r} in {where}: Refs are only allowed inside a sequence, "
            "to an alias bound by an earlier step"
        )
    for ref in refs:
        alias, _, name = ref.partition(".")
        if not name:
            raise RuleValidationError(f"reference {ref!r} must have the form 'alias.field'")
        if alias not in scope:
            raise RuleValidationError(f"reference to unknown or later alias: {ref!r}")


def _define(alias: str | None, aliases: set[str]) -> None:
    if alias is None:
        return
    if _DEFAULT_ALIAS.match(alias):
        raise RuleValidationError(
            f"alias {alias!r} is reserved: 'step_<n>' names unaliased sequence steps"
        )
    if alias in aliases:
        raise RuleValidationError(f"duplicate alias: {alias!r}")
    aliases.add(alias)


def _check_node(node: PatternNode, aliases: set[str]) -> None:
    """``aliases``: every alias defined so far in the rule (aliases are unique per rule,
    because composite matches merge the bindings of their children)."""
    if isinstance(node, EventNode):
        _check_pred(node.where, None, "an event pattern outside a sequence")
        _define(node.alias, aliases)
    elif isinstance(node, SequenceNode):
        _check_sequence(node, aliases)
    elif isinstance(node, WindowNode):
        _check_window(node)
    elif isinstance(node, (AllOf, AnyOf)):
        if not node.items:
            raise RuleValidationError("composite pattern must have at least one item")
        if isinstance(node, AllOf) and node.within_ms is not None and node.within_ms <= 0:
            raise RuleValidationError("all_of within_ms must be positive")
        for item in node.items:
            _check_node(item, aliases)


def named_events(steps: Iterable[Step]) -> int:
    """Events a match can bind as far as the quantifiers say: the ``max`` of each ``match`` step, or
    its ``min`` if it has no ``max``. The engine holds this many for one run at least."""
    total = 0
    for step in steps:
        q = step.quantifier
        if step.mode == "match":
            total += 1 if q is None else q.min if q.max is None else q.max
    return total


def _check_sequence(node: SequenceNode, aliases: set[str]) -> None:
    if not node.steps:
        raise RuleValidationError("sequence must have at least one step")
    if node.within_ms is not None and node.within_ms <= 0:
        raise RuleValidationError("within_ms must be positive")
    if node.steps[0].mode == "not":
        raise RuleValidationError("a sequence must start with a 'match' step, not a 'not' step")
    scope: set[str] = set()  # aliases a Ref may use: earlier steps of THIS sequence
    for step in node.steps:
        ev = step.event
        if step.mode == "not" and ev.alias is not None:
            raise RuleValidationError("a 'not' step may not define an alias")
        if step.mode == "not" and step.quantifier not in (None, Quantifier()):
            raise RuleValidationError("a 'not' step may not have a quantifier")
        q = step.quantifier
        if q is not None:
            if q.min < 0:
                raise RuleValidationError("quantifier min must be >= 0")
            if q.max is not None and q.min > q.max:
                raise RuleValidationError("quantifier min must be <= max")
            if q.max is not None and q.max < 1:
                raise RuleValidationError("quantifier max must be >= 1 (or None)")
            _check_pred(q.until, scope, "a quantifier 'until'")
        _check_pred(ev.where, scope, "a sequence step")
        _define(ev.alias, aliases)
        if ev.alias is not None:
            scope.add(ev.alias)
    if named_events(node.steps) > MAX_SEQUENCE_EVENTS:
        raise RuleValidationError(
            f"the quantifiers of a sequence may add up to at most {MAX_SEQUENCE_EVENTS} events "
            "(count larger numbers with a window)"
        )
    last = node.steps[-1]
    if last.mode == "not" and node.within_ms is None:
        raise RuleValidationError("a trailing 'not' step requires within_ms")


def _check_window(node: WindowNode) -> None:
    _check_pred(node.where, None, "a window 'where'")
    if isinstance(node.value, Ref) or (isinstance(node.value, dict) and "ref" in node.value):
        raise RuleValidationError("a window 'value' must be a literal, not a reference")
    _check_value(node.op, node.value, "a window")
    w = node.window
    if w.type == "session":
        if w.gap_ms is None or w.gap_ms <= 0:
            raise RuleValidationError("session window requires positive gap_ms")
    elif w.size_ms is None or w.size_ms <= 0:
        raise RuleValidationError(f"{w.type} window requires positive size_ms")
    if node.agg not in AGGREGATORS:
        raise RuleValidationError(f"unknown aggregator: {node.agg!r}")


def validate_rule(rule: Rule) -> None:
    """Raise RuleValidationError if the rule is semantically invalid."""
    if rule.cooldown_ms < 0:
        raise RuleValidationError("cooldown_ms must be >= 0")
    if rule.allowed_lateness_ms < 0:
        raise RuleValidationError("allowed_lateness_ms must be >= 0")
    if len(set(rule.partition_by)) != len(rule.partition_by):
        raise RuleValidationError(f"duplicate partition_by field in {rule.partition_by!r}")
    if rule.output:  # accepting it would promise alerts with a content that no part of v2 makes
        raise RuleValidationError("'output' is reserved and not supported yet: leave it out")
    _check_node(rule.pattern, set())

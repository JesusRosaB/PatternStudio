"""Semantic validation of IR v2 rules."""

from __future__ import annotations

import re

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
    Ref,
    Rule,
    SequenceNode,
    WindowNode,
)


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
        alias = ref.split(".", 1)[0]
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
        _check_refs(node.where, None, "an event pattern outside a sequence")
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
        q = step.quantifier
        if q is not None:
            if q.min < 0:
                raise RuleValidationError("quantifier min must be >= 0")
            if q.max is not None and q.min > q.max:
                raise RuleValidationError("quantifier min must be <= max")
            if q.max is not None and q.max < 1:
                raise RuleValidationError("quantifier max must be >= 1 (or None)")
            _check_refs(q.until, scope, "a quantifier 'until'")
        _check_refs(ev.where, scope, "a sequence step")
        _define(ev.alias, aliases)
        if ev.alias is not None:
            scope.add(ev.alias)
    last = node.steps[-1]
    if last.mode == "not" and node.within_ms is None:
        raise RuleValidationError("a trailing 'not' step requires within_ms")


def _check_window(node: WindowNode) -> None:
    _check_refs(node.where, None, "a window 'where'")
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
    _check_node(rule.pattern, set())

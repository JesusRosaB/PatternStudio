"""Semantic validation of IR v2 rules."""

from __future__ import annotations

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


def _check_refs(pred: Predicate | None, aliases: set[str]) -> None:
    for ref in _refs(pred):
        alias = ref.split(".", 1)[0]
        if alias not in aliases:
            raise RuleValidationError(f"reference to unknown or later alias: {ref!r}")


def _define(alias: str | None, aliases: set[str]) -> None:
    if alias is None:
        return
    if alias in aliases:
        raise RuleValidationError(f"duplicate alias: {alias!r}")
    aliases.add(alias)


def _check_node(node: PatternNode, aliases: set[str]) -> None:
    if isinstance(node, EventNode):
        _check_refs(node.where, aliases)
        _define(node.alias, aliases)
    elif isinstance(node, SequenceNode):
        _check_sequence(node, aliases)
    elif isinstance(node, WindowNode):
        _check_window(node, aliases)
    elif isinstance(node, (AllOf, AnyOf)):
        if not node.items:
            raise RuleValidationError("composite pattern must have at least one item")
        for item in node.items:
            _check_node(item, aliases)


def _check_sequence(node: SequenceNode, aliases: set[str]) -> None:
    if not node.steps:
        raise RuleValidationError("sequence must have at least one step")
    if node.within_ms is not None and node.within_ms <= 0:
        raise RuleValidationError("within_ms must be positive")
    if node.steps[0].mode == "not":
        raise RuleValidationError("a sequence must start with a 'match' step, not a 'not' step")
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
            _check_refs(q.until, aliases)
        _check_refs(ev.where, aliases)
        _define(ev.alias, aliases)
    last = node.steps[-1]
    if last.mode == "not" and node.within_ms is None:
        raise RuleValidationError("a trailing 'not' step requires within_ms")


def _check_window(node: WindowNode, aliases: set[str]) -> None:
    _check_refs(node.where, aliases)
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
    _check_node(rule.pattern, set())

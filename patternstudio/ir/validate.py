"""Semantic validation of rules (format 3)."""

from __future__ import annotations

import math
import re
from collections.abc import Callable, Iterable
from typing import Any, Literal, get_args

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
    WindowOp,
)
from patternstudio.ir.regex import check_pattern

MAX_SEQUENCE_EVENTS = 1000
"""Most events the steps of one sequence may name (:func:`named_events`)."""


Code = Literal["invalid_rule", "invalid_literal", "regex_unsupported"]


class RuleValidationError(ValueError):
    """Raised when a rule is structurally valid but semantically invalid.

    ``code`` names the kind of problem: ``invalid_literal`` for a value that its operator cannot
    compare (R10), ``regex_unsupported`` for a pattern that :data:`REGEX_CHECK` refuses, and
    ``invalid_rule`` for anything else. ``path`` is where, as dotted keys and indices of the rule
    document (``pattern.where.value``), or ``$`` for the whole rule.
    """

    def __init__(self, message: str, code: Code = "invalid_rule", path: str = "$") -> None:
        super().__init__(message)
        self.code: Code = code
        self.path = path


REGEX_CHECK: Callable[[str], None] = check_pattern
"""Called with each ``regex`` literal of a rule; a ``ValueError`` it raises refuses the rule as
``regex_unsupported`` with its message. It compiles the pattern with RE2
(:func:`patternstudio.ir.regex.check_pattern`, design R29), so a rule holds only patterns that RE2
runs: without backtracking, in a time at most proportional to the length of the text times the size
of the pattern. Tests may assign ``patternstudio.ir.validate.REGEX_CHECK``; a name
imported from here would not see the change."""

NUMERIC_OPS = frozenset({">", ">=", "<", "<="})
"""Operators that compare numbers: their literal must be a number (``bool`` is not one)."""

TEXT_OPS = frozenset({"contains", "starts_with", "ends_with", "regex"})
"""Operators that read texts: their literal must be a text."""

WINDOW_OPS = frozenset(get_args(WindowOp))
"""Operators that can compare the aggregate of a window, a number."""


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


def is_number(x: Any) -> bool:
    """A JSON number: an ``int`` (not ``bool``) or a finite ``float`` (not NaN or infinite)."""
    if isinstance(x, bool):
        return False
    return isinstance(x, int) or (isinstance(x, float) and math.isfinite(x))


def _check_value(op: str, value: Any, where: str, path: str) -> None:
    """Refuse literals that their operator cannot compare (R10): numeric operators take a number,
    ``between`` a list of two numbers, low bound first, text operators a text, ``in`` a list or a
    text. Such a condition could never hold, so under a ``not`` it would hold for every event.
    ``regex`` goes to :data:`REGEX_CHECK`."""
    if op in TEXT_OPS and not isinstance(value, str):
        raise RuleValidationError(
            f"{op!r} in {where} needs a text, not {_kind(value)}", "invalid_literal", path
        )
    if op == "in" and not isinstance(value, (list, str)):
        raise RuleValidationError(
            f"'in' in {where} needs a list or a text, not {_kind(value)}", "invalid_literal", path
        )
    if op in NUMERIC_OPS and not is_number(value):
        raise RuleValidationError(
            f"{op!r} in {where} needs a number, not {_kind(value)}", "invalid_literal", path
        )
    if op == "between":
        if not (isinstance(value, list) and len(value) == 2 and all(map(is_number, value))):
            raise RuleValidationError(
                f"'between' in {where} needs a list of two numbers", "invalid_literal", path
            )
        if value[0] > value[1]:
            raise RuleValidationError(
                f"'between' in {where} needs the low bound first", "invalid_literal", path
            )
    if op == "regex" and isinstance(value, str):
        try:
            REGEX_CHECK(value)
        except ValueError as exc:
            raise RuleValidationError(
                f"regex in {where} is not supported: {exc}", "regex_unsupported", path
            ) from None


def _kind(value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "a boolean"
    if isinstance(value, str):
        return "text"
    if isinstance(value, (int, float)):
        return "a number" if is_number(value) else "a number that is not finite"
    return "a list" if isinstance(value, list) else "an object"


def _check_pred(pred: Predicate | None, scope: set[str] | None, where: str, path: str) -> None:
    _check_refs(pred, scope, where, path)
    _check_conditions(pred, where, path)


def _check_conditions(pred: Predicate | None, where: str, path: str) -> None:
    if isinstance(pred, Cmp):
        if not isinstance(pred.value, Ref):  # a ref may name a list or a number
            _check_value(pred.op, pred.value, where, f"{path}.value")
    elif isinstance(pred, (And, Or)):
        if not pred.items:
            raise RuleValidationError(
                f"{pred.kind!r} in {where} needs at least one condition", path=f"{path}.items"
            )
        for i, item in enumerate(pred.items):
            _check_conditions(item, where, f"{path}.items.{i}")
    elif isinstance(pred, Not):
        _check_conditions(pred.item, where, f"{path}.item")


def refusal(exc: ValidationError) -> str | None:
    """Why :func:`validate_rule` refused a rule that is otherwise well formed; ``None`` if ``exc``
    reports anything else."""
    errors = exc.errors(include_url=False, include_input=False)
    causes = [e.get("ctx", {}).get("error") for e in errors]
    if causes and all(isinstance(c, RuleValidationError) for c in causes):
        return "; ".join(map(str, causes))
    return None


_DEFAULT_ALIAS = re.compile(r"^step_\d+$")


def _check_refs(pred: Predicate | None, scope: set[str] | None, where: str, path: str) -> None:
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
            "to an alias bound by an earlier step",
            path=path,
        )
    for ref in refs:
        alias, _, name = ref.partition(".")
        if not name:
            raise RuleValidationError(
                f"reference {ref!r} must have the form 'alias.field'", path=path
            )
        if alias not in scope:
            raise RuleValidationError(f"reference to unknown or later alias: {ref!r}", path=path)


def _define(alias: str | None, aliases: set[str], path: str) -> None:
    if alias is None:
        return
    if _DEFAULT_ALIAS.match(alias):
        raise RuleValidationError(
            f"alias {alias!r} is reserved: 'step_<n>' names unaliased sequence steps", path=path
        )
    if alias in aliases:
        raise RuleValidationError(f"duplicate alias: {alias!r}", path=path)
    aliases.add(alias)


def _check_node(node: PatternNode, aliases: set[str], path: str) -> None:
    """``aliases``: every alias defined so far in the rule (aliases are unique per rule,
    because composite matches merge the bindings of their children). ``path``: of ``node``."""
    if isinstance(node, EventNode):
        _check_pred(node.where, None, "an event pattern outside a sequence", f"{path}.where")
        _define(node.alias, aliases, f"{path}.alias")
    elif isinstance(node, SequenceNode):
        _check_sequence(node, aliases, path)
    elif isinstance(node, WindowNode):
        _check_window(node, path)
    elif isinstance(node, (AllOf, AnyOf)):
        if not node.items:
            raise RuleValidationError(
                "composite pattern must have at least one item", path=f"{path}.items"
            )
        if isinstance(node, AllOf) and node.within_ms is not None and node.within_ms <= 0:
            raise RuleValidationError("all_of within_ms must be positive", path=f"{path}.within_ms")
        for i, item in enumerate(node.items):
            _check_node(item, aliases, f"{path}.items.{i}")


def named_events(steps: Iterable[Step]) -> int:
    """Events a match can bind as far as the quantifiers say: the ``max`` of each ``match`` step, or
    its ``min`` if it has no ``max``. The engine holds this many for one run at least."""
    total = 0
    for step in steps:
        q = step.quantifier
        if step.mode == "match":
            total += 1 if q is None else q.min if q.max is None else q.max
    return total


def run_bounds(rule: Rule) -> list[tuple[str, int]]:
    """The ``max_run_events`` of every repeating step without ``max`` in ``rule`` (R26), with its
    path in the document, in document order."""
    found: list[tuple[str, int]] = []
    nodes: list[tuple[PatternNode, str]] = [(rule.pattern, "pattern")]
    while nodes:
        node, path = nodes.pop()
        if isinstance(node, SequenceNode):
            for i, step in enumerate(node.steps):
                q = step.quantifier
                if step.mode == "match" and q is not None and q.max_run_events is not None:
                    at = f"{path}.steps.{i}.quantifier.max_run_events"
                    found.append((at, q.max_run_events))
        elif isinstance(node, (AllOf, AnyOf)):
            nodes.extend((item, f"{path}.items.{i}") for i, item in enumerate(node.items))
    return sorted(
        found, key=lambda item: [int(p) if p.isdigit() else p for p in item[0].split(".")]
    )


def _check_quantifier(q: Quantifier, scope: set[str], path: str) -> None:
    if q.min < 0:
        raise RuleValidationError("quantifier min must be >= 0", path=f"{path}.min")
    if q.max is not None and q.min > q.max:
        raise RuleValidationError("quantifier min must be <= max", path=f"{path}.min")
    if q.max is not None and q.max < 1:
        raise RuleValidationError("quantifier max must be >= 1 (or None)", path=f"{path}.max")
    if q.max_run_events is not None:
        if q.max is not None:
            raise RuleValidationError(
                "max_run_events bounds a step without max: leave it out when max is set",
                path=f"{path}.max_run_events",
            )
        if q.max_run_events < 1:
            raise RuleValidationError(
                "quantifier max_run_events must be >= 1", path=f"{path}.max_run_events"
            )
        if q.max_run_events < q.min:
            raise RuleValidationError(
                "quantifier max_run_events must be at least min", path=f"{path}.max_run_events"
            )
    _check_pred(q.until, scope, "a quantifier 'until'", f"{path}.until")


def _check_sequence(node: SequenceNode, aliases: set[str], path: str) -> None:
    if not node.steps:
        raise RuleValidationError("sequence must have at least one step", path=f"{path}.steps")
    if node.within_ms is not None and node.within_ms <= 0:
        raise RuleValidationError("within_ms must be positive", path=f"{path}.within_ms")
    if node.steps[0].mode == "not":
        raise RuleValidationError(
            "a sequence must start with a 'match' step, not a 'not' step", path=f"{path}.steps.0"
        )
    scope: set[str] = set()  # aliases a Ref may use: earlier steps of THIS sequence
    for i, step in enumerate(node.steps):
        at = f"{path}.steps.{i}"
        ev = step.event
        if step.mode == "not" and ev.alias is not None:
            raise RuleValidationError("a 'not' step may not define an alias", path=f"{at}.event")
        if step.mode == "not" and step.quantifier not in (None, Quantifier()):
            raise RuleValidationError(
                "a 'not' step may not have a quantifier", path=f"{at}.quantifier"
            )
        if step.quantifier is not None:
            _check_quantifier(step.quantifier, scope, f"{at}.quantifier")
        _check_pred(ev.where, scope, "a sequence step", f"{at}.event.where")
        _define(ev.alias, aliases, f"{at}.event.alias")
        if ev.alias is not None:
            scope.add(ev.alias)
    if named_events(node.steps) > MAX_SEQUENCE_EVENTS:
        raise RuleValidationError(
            f"the quantifiers of a sequence may add up to at most {MAX_SEQUENCE_EVENTS} events "
            "(count larger numbers with a window)",
            path=f"{path}.steps",
        )
    last = node.steps[-1]
    if last.mode == "not" and node.within_ms is None:
        raise RuleValidationError(
            "a trailing 'not' step requires within_ms", path=f"{path}.within_ms"
        )


def _check_window(node: WindowNode, path: str) -> None:
    _check_pred(node.where, None, "a window 'where'", f"{path}.where")
    if isinstance(node.value, Ref) or (isinstance(node.value, dict) and "ref" in node.value):
        raise RuleValidationError(
            "a window 'value' must be a literal, not a reference", path=f"{path}.value"
        )
    if node.op not in WINDOW_OPS:
        raise RuleValidationError(
            f"a window compares a number: {node.op!r} cannot compare it",
            "invalid_literal",
            f"{path}.op",
        )
    if node.op in ("==", "!=") and not is_number(node.value):
        raise RuleValidationError(
            f"{node.op!r} in a window needs a number, not {_kind(node.value)}",
            "invalid_literal",
            f"{path}.value",
        )
    _check_value(node.op, node.value, "a window", f"{path}.value")
    w = node.window
    if w.type == "session":
        if w.gap_ms is None or w.gap_ms <= 0:
            raise RuleValidationError(
                "session window requires positive gap_ms", path=f"{path}.window.gap_ms"
            )
    elif w.size_ms is None or w.size_ms <= 0:
        raise RuleValidationError(
            f"{w.type} window requires positive size_ms", path=f"{path}.window.size_ms"
        )
    if w.type == "sliding" and node.emit == "on_close":
        raise RuleValidationError(
            "a sliding window alerts at every event: 'on_close' is for tumbling and session "
            "windows",
            path=f"{path}.emit",
        )
    if node.agg not in AGGREGATORS:
        raise RuleValidationError(f"unknown aggregator: {node.agg!r}", path=f"{path}.agg")


def validate_rule(rule: Rule) -> None:
    """Raise RuleValidationError if the rule is semantically invalid."""
    if rule.cooldown_ms < 0:
        raise RuleValidationError("cooldown_ms must be >= 0", path="cooldown_ms")
    if rule.allowed_lateness_ms < 0:
        raise RuleValidationError("allowed_lateness_ms must be >= 0", path="allowed_lateness_ms")
    if len(set(rule.partition_by)) != len(rule.partition_by):
        raise RuleValidationError(
            f"duplicate partition_by field in {rule.partition_by!r}", path="partition_by"
        )
    _check_regex_budget(rule.pattern)
    _check_node(rule.pattern, set(), "pattern")


MAX_REGEX_PER_RULE = 64
"""Most ``regex`` conditions with a literal pattern that one rule may hold."""
MAX_REGEX_CHARS_PER_RULE = 16_000
"""Most characters that the literal patterns of one rule may have together. With
:data:`patternstudio.ir.regex.MAX_MEMORY` per pattern, these bound the memory and the compile time
that the regexes of one rule can take (design R29)."""


def _pred_patterns(pred: Predicate | None, out: list[str]) -> None:
    stack: list[Predicate | None] = [pred]
    while stack:
        p = stack.pop()
        if isinstance(p, Cmp):
            if p.op == "regex" and isinstance(p.value, str):
                out.append(p.value)
        elif isinstance(p, (And, Or)):
            stack.extend(p.items)
        elif isinstance(p, Not):
            stack.append(p.item)


def regex_patterns(node: PatternNode) -> list[str]:
    """The literal patterns of every ``regex`` condition under ``node``."""
    out: list[str] = []
    nodes: list[PatternNode] = [node]
    while nodes:
        current = nodes.pop()
        if isinstance(current, EventNode):
            _pred_patterns(current.where, out)
        elif isinstance(current, SequenceNode):
            for step in current.steps:
                _pred_patterns(step.event.where, out)
                if step.quantifier is not None:
                    _pred_patterns(step.quantifier.until, out)
        elif isinstance(current, WindowNode):
            _pred_patterns(current.where, out)
            if current.op == "regex" and isinstance(current.value, str):
                out.append(current.value)
        elif isinstance(current, (AllOf, AnyOf)):
            nodes.extend(current.items)
    return out


def _check_regex_budget(node: PatternNode) -> None:
    """Refuse a rule whose regexes together exceed the budget, before any is compiled."""
    patterns = regex_patterns(node)
    if len(patterns) > MAX_REGEX_PER_RULE:
        raise RuleValidationError(
            f"a rule may have at most {MAX_REGEX_PER_RULE} regex conditions, "
            f"this one has {len(patterns)}",
            "regex_unsupported",
            "pattern",
        )
    chars = sum(map(len, patterns))
    if chars > MAX_REGEX_CHARS_PER_RULE:
        raise RuleValidationError(
            f"the regexes of a rule may have at most {MAX_REGEX_CHARS_PER_RULE} characters "
            f"together, these have {chars}",
            "regex_unsupported",
            "pattern",
        )

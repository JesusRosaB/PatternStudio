"""Static regex safety check (ReDoS guard) for rule predicates.

Python's ``re`` cannot be interrupted, so a catastrophic pattern would hang a worker thread.
Before a rule is stored or evaluated every ``regex`` predicate must pass this check:

* the value must be a literal ``str`` (never a ``Ref`` or another type), at most
  ``MAX_PATTERN_LEN`` characters, and compile;
* the pattern is analysed on the PARSED form (``re._parser``), so verbose mode, comments, inline
  flags and escapes cannot desynchronise the analysis from what the engine runs;
* a repeated sub-pattern (any max > 1, including ``{n}``) must be fixed width: it may contain no
  variable repeat, alternation or back-reference (rejects ``(a+)+``, ``(a|aa){30}``, ``(aa?)+``,
  ``(a+){20}``, ``(\\w+\\s?)*``);
* a repeat whose body is empty or zero width (``(?:){9999}``, ``(?=a){5}``, ``(?:a{0}){3}``) is
  rejected, and the product of nested repeat maxima is capped at ``MAX_REPEAT_PRODUCT``;
* at most ``MAX_VARIABLE_ELEMENTS`` variable-width elements (variable repeats, i.e. min != max,
  plus every alternation and conditional group, repeated or not) in one pattern.

Residual risk: this is a heuristic over a private stdlib API; when it is unavailable or the parse
fails the rule is rejected (fail closed). It is conservative: ``(foo|bar)+`` is refused. It does
NOT bound polynomial patterns within the budget, e.g. ``a*a*a*b`` is O(n^3) on a long run of
``a``; that residual risk is bounded only by input size (Task 6 mitigation: event and string
length caps on ingest and dry-run).
"""

from __future__ import annotations

import importlib
import re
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

MAX_PATTERN_LEN = 200
MAX_VARIABLE_ELEMENTS = 3
MAX_REPEAT_PRODUCT = 1000
_WIDTH_CAP = 1_000_000

try:  # private stdlib modules: fail closed when they are missing or changed
    _parser: Any = importlib.import_module("re._parser")
    _c: Any = importlib.import_module("re._constants")
    _REPEATS = frozenset({_c.MAX_REPEAT, _c.MIN_REPEAT, _c.POSSESSIVE_REPEAT})
    _SUBPATTERN, _BRANCH, _ATOMIC = _c.SUBPATTERN, _c.BRANCH, _c.ATOMIC_GROUP
    _ASSERTS = frozenset({_c.ASSERT, _c.ASSERT_NOT})
    _GROUPREF, _GROUPREF_EXISTS, _AT = _c.GROUPREF, _c.GROUPREF_EXISTS, _c.AT
    _AVAILABLE = True
except (ImportError, AttributeError):  # pragma: no cover
    _AVAILABLE = False


def _fixed_width(sub: Any) -> bool:
    for op, av in sub.data:
        if op in _REPEATS:
            lo, hi, inner = av
            if lo != hi or not _fixed_width(inner):
                return False
        elif op == _SUBPATTERN:
            if not _fixed_width(av[-1]):
                return False
        elif op in _ASSERTS:
            if not _fixed_width(av[1]):
                return False
        elif op == _ATOMIC:
            if not _fixed_width(av):
                return False
        elif op in (_BRANCH, _GROUPREF, _GROUPREF_EXISTS):
            return False
    return True


def _max_width(sub: Any) -> int:
    """Upper bound of the characters ``sub`` can consume (capped); anchors/lookarounds are 0."""
    total = 0
    for op, av in sub.data:
        if op in _REPEATS:
            total += min(av[1], _WIDTH_CAP) * _max_width(av[2])
        elif op == _SUBPATTERN:
            total += _max_width(av[-1])
        elif op == _BRANCH:
            total += max((_max_width(b) for b in av[1]), default=0)
        elif op == _GROUPREF_EXISTS:
            total += max(_max_width(av[1]), 0 if av[2] is None else _max_width(av[2]))
        elif op == _ATOMIC:
            total += _max_width(av)
        elif op in _ASSERTS or op == _AT:
            pass
        else:  # literal, set, any, category, back-reference
            total += 1
        total = min(total, _WIDTH_CAP)
    return total


class _Scan:
    def __init__(self) -> None:
        self.variable = 0
        self.reason: str | None = None

    def walk(self, sub: Any, mult: int = 1) -> None:
        for op, av in sub.data:
            if self.reason is not None:
                return
            if op in _REPEATS:
                lo, hi, inner = av
                if lo != hi:
                    self.variable += 1
                if hi > 1 and not _fixed_width(inner):
                    self.reason = "repeated group contains a repeat, alternation or back-reference"
                    return
                if hi > 1 and _max_width(inner) == 0:
                    self.reason = "repeat of an empty or zero-width body"
                    return
                factor = 1 if hi >= _c.MAXREPEAT else hi
                if mult * factor > MAX_REPEAT_PRODUCT:
                    self.reason = f"nested repeat counts exceed {MAX_REPEAT_PRODUCT}"
                    return
                self.walk(inner, mult * max(factor, 1))
            elif op == _SUBPATTERN:
                self.walk(av[-1], mult)
            elif op == _BRANCH:
                self.variable += 1
                for branch in av[1]:
                    self.walk(branch, mult)
            elif op in _ASSERTS:
                self.walk(av[1], mult)
            elif op == _ATOMIC:
                self.walk(av, mult)
            elif op == _GROUPREF_EXISTS:
                self.variable += 1
                self.walk(av[1], mult)
                if av[2] is not None:
                    self.walk(av[2], mult)


def _pattern_problem(pattern: str) -> str | None:
    if len(pattern) > MAX_PATTERN_LEN:
        return f"regex longer than {MAX_PATTERN_LEN} characters"
    try:
        re.compile(pattern)
    except (re.error, RecursionError, OverflowError):
        return "invalid regex"
    if not _AVAILABLE:  # pragma: no cover
        return "regex safety analysis unavailable"
    try:
        parsed = _parser.parse(pattern, 0)
        scan = _Scan()
        scan.walk(parsed)
    except (re.error, RecursionError, OverflowError, ValueError, IndexError, TypeError):
        return "regex could not be analysed"
    if scan.reason is not None:
        return f"unsafe regex (possible catastrophic backtracking): {scan.reason}"
    if scan.variable > MAX_VARIABLE_ELEMENTS:
        return (
            "unsafe regex (possible catastrophic backtracking): more than "
            f"{MAX_VARIABLE_ELEMENTS} variable-width elements"
        )
    return None


def _check_regex_value(op: str, value: object, path: str, out: list[str]) -> None:
    if op != "regex":
        return
    if not isinstance(value, str):
        out.append(f"{path}: regex value must be a literal string")
        return
    problem = _pattern_problem(value)
    if problem:
        out.append(f"{path}: {problem}")


def _check_pred(pred: Predicate | None, path: str, out: list[str]) -> None:
    if pred is None:
        return
    if isinstance(pred, Cmp):
        _check_regex_value(pred.op, pred.value, path, out)
    elif isinstance(pred, (And, Or)):
        for k, item in enumerate(pred.items):
            _check_pred(item, f"{path}.items[{k}]", out)
    elif isinstance(pred, Not):
        _check_pred(pred.item, f"{path}.item", out)


def _check_node(node: PatternNode, path: str, out: list[str]) -> None:
    if isinstance(node, EventNode):
        _check_pred(node.where, f"{path}.where", out)
    elif isinstance(node, SequenceNode):
        for k, step in enumerate(node.steps):
            sp = f"{path}.steps[{k}]"
            _check_pred(step.event.where, f"{sp}.event.where", out)
            if step.quantifier is not None:
                _check_pred(step.quantifier.until, f"{sp}.quantifier.until", out)
    elif isinstance(node, WindowNode):
        _check_pred(node.where, f"{path}.where", out)
        _check_regex_value(node.op, node.value, f"{path}.value", out)
    elif isinstance(node, (AllOf, AnyOf)):
        for k, item in enumerate(node.items):
            _check_node(item, f"{path}.items[{k}]", out)


def check_regex_safety(rule: Rule) -> list[str]:
    """Human-readable problems (``"<path>: <message>"``) for every unsafe regex in ``rule``."""
    out: list[str] = []
    _check_node(rule.pattern, "pattern", out)
    return out

"""Static regex safety check (ReDoS guard) for rule predicates.

Python's ``re`` cannot be interrupted, so a catastrophic pattern would hang a worker thread.
Before a rule is stored or evaluated every ``regex`` predicate must pass this check:

* the value must be a literal ``str`` (never a ``Ref`` or another type), at most
  ``MAX_PATTERN_LEN`` characters, and compile;
* the pattern is analysed on the PARSED form (``re._parser``), so verbose mode, comments, inline
  flags and escapes cannot desynchronise the analysis from what the engine runs;
* a repeated sub-pattern (any max > 1, including ``{n}``) must be fixed width: it may contain no
  variable repeat, no alternation and no back-reference (rejects ``(a+)+``, ``(a|aa){30}``,
  ``(aa?)+``, ``(a+){20}``, ``(\\w+\\s?)*``);
* at most ``MAX_VARIABLE_REPEATS`` variable-width repeats (min != max, so ``*``, ``+``, ``?``,
  ``{m,n}``) in one pattern, which bounds polynomial blow-up such as ``a*a*a*...b``.

Residual risk: this is a heuristic over a private stdlib API. If it is unavailable or the parse
fails, the rule is rejected (fail closed). It is conservative: some safe patterns such as
``(foo|bar)+`` are refused. Lookbehind-free overlapping alternations of single characters are
merged by the parser into sets and are allowed.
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
MAX_VARIABLE_REPEATS = 3

try:  # private stdlib modules: fail closed when they are missing or changed
    _parser: Any = importlib.import_module("re._parser")
    _c: Any = importlib.import_module("re._constants")
    _REPEATS = frozenset({_c.MAX_REPEAT, _c.MIN_REPEAT, _c.POSSESSIVE_REPEAT})
    _SUBPATTERN, _BRANCH, _ATOMIC = _c.SUBPATTERN, _c.BRANCH, _c.ATOMIC_GROUP
    _ASSERTS = frozenset({_c.ASSERT, _c.ASSERT_NOT})
    _GROUPREF, _GROUPREF_EXISTS = _c.GROUPREF, _c.GROUPREF_EXISTS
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


class _Scan:
    def __init__(self) -> None:
        self.variable = 0
        self.reason: str | None = None

    def walk(self, sub: Any) -> None:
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
                self.walk(inner)
            elif op == _SUBPATTERN:
                self.walk(av[-1])
            elif op == _BRANCH:
                for branch in av[1]:
                    self.walk(branch)
            elif op in _ASSERTS:
                self.walk(av[1])
            elif op == _ATOMIC:
                self.walk(av)
            elif op == _GROUPREF_EXISTS:
                self.walk(av[1])
                if av[2] is not None:
                    self.walk(av[2])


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
    if scan.variable > MAX_VARIABLE_REPEATS:
        return (
            "unsafe regex (possible catastrophic backtracking): more than "
            f"{MAX_VARIABLE_REPEATS} variable-width repeats"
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

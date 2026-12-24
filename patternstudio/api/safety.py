"""Static regex safety check (ReDoS guard) for rule predicates.

Python's ``re`` cannot be interrupted, so a catastrophic pattern would hang a worker thread.
Before a rule is stored or evaluated every ``regex`` predicate must pass this check:

* the value must be a literal ``str`` (never a ``Ref`` or another type), at most
  ``MAX_PATTERN_LEN`` characters, and compile;
* the classes of all patterns of the rule cover at most ``MAX_CLASS_CHARS`` characters: the
  compiler visits them one by one, so this is checked on the parsed form, before compiling;
* the pattern is analysed on the PARSED form (``re._parser``), so verbose mode, comments, inline
  flags and escapes cannot desynchronise the analysis from what the engine runs;
* a repeated sub-pattern (any max > 1, including ``{n}``) must be fixed width: it may contain no
  variable repeat, alternation or back-reference (rejects ``(a+)+``, ``(a|aa){30}``, ``(aa?)+``,
  ``(a+){20}``, ``(\\w+\\s?)*``);
* a repeat whose body is empty or zero width (``(?:){9999}``, ``(?=a){5}``, ``(?:a{0}){3}``) is
  rejected, and the product of nested repeat maxima is capped at ``MAX_REPEAT_PRODUCT``;
* a repeat (max > 1) contains no lookaround at any depth: it would run again at every step, which
  multiplies the cost; elsewhere lookarounds are allowed;
* at most ``MAX_VARIABLE_ELEMENTS`` variable-width elements (variable repeats, i.e. min != max,
  plus every alternation and conditional group, repeated or not) in one pattern;
* at most ``MAX_REGEX_PER_RULE`` ``regex`` conditions in one rule (predicates, ``until`` and the
  comparison of a window);
* the estimated worst case of all of them for ONE event is at most ``MAX_REGEX_SECONDS``.

The last check is the one that bounds the time. :mod:`patternstudio.api.regexcost` computes, from
the parsed pattern, an upper bound of the work of one ``re.search`` on any text of the maximum
length, which is why callers pass the length limit they enforce on events. The other checks keep
the pattern inside what that estimate covers (a repeated body has one way to match). The engine
searches a condition once per event, with one exception: a condition on the field of an earlier
step (``alias.field``) reads another text for every open run, so it counts ``MAX_RUNS + 1`` times.

What is not bounded: the sum over rules, texts longer than the limit (events that reach a worker
without passing through this API), and rules that are already running (see ``docs/api.md``). The
analysis uses a private stdlib API; when it is unavailable or the parse fails the rule is rejected
(fail closed). It is conservative: ``(foo|bar)+`` is refused.
"""

from __future__ import annotations

import importlib
import math
import re
from typing import Any

from patternstudio.api import regexcost
from patternstudio.api.limits import MAX_STRING_LEN
from patternstudio.engine.sequence import MAX_RUNS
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
MAX_REGEX_PER_RULE = 20
MAX_CLASS_CHARS = 500_000  # in the classes of all conditions of a rule: 7 x every character
MAX_REGEX_SECONDS = 1.0  # estimated worst case of all regex conditions of a rule for one event
_WIDTH_CAP = 1_000_000

try:  # private stdlib modules: fail closed when they are missing or changed
    _parser: Any = importlib.import_module("re._parser")
    _c: Any = importlib.import_module("re._constants")
    _REPEATS = frozenset({_c.MAX_REPEAT, _c.MIN_REPEAT, _c.POSSESSIVE_REPEAT})
    _SUBPATTERN, _BRANCH, _ATOMIC = _c.SUBPATTERN, _c.BRANCH, _c.ATOMIC_GROUP
    _ASSERTS = frozenset({_c.ASSERT, _c.ASSERT_NOT})
    _GROUPREF, _GROUPREF_EXISTS, _AT = _c.GROUPREF, _c.GROUPREF_EXISTS, _c.AT
    _AVAILABLE = regexcost.AVAILABLE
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

    def walk(self, sub: Any, mult: int = 1, repeated: bool = False) -> None:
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
                self.walk(inner, mult * max(factor, 1), repeated or hi > 1)
            elif op == _SUBPATTERN:
                self.walk(av[-1], mult, repeated)
            elif op == _BRANCH:
                self.variable += 1
                for branch in av[1]:
                    self.walk(branch, mult, repeated)
            elif op in _ASSERTS:
                if repeated:
                    self.reason = "lookaround inside a repeat"
                    return
                self.walk(av[1], mult)
            elif op == _ATOMIC:
                self.walk(av, mult, repeated)
            elif op == _GROUPREF_EXISTS:
                self.variable += 1
                self.walk(av[1], mult, repeated)
                if av[2] is not None:
                    self.walk(av[2], mult, repeated)


# what parsing, compiling and walking a pattern can raise; RuntimeError includes RecursionError
_ERRORS = (re.error, RuntimeError, OverflowError, MemoryError, ValueError, IndexError, TypeError)


def _analyse(
    pattern: str, length: int, class_chars: int = MAX_CLASS_CHARS
) -> tuple[str | None, float, int]:
    """The problem of ``pattern``, or None; the estimated seconds of its slowest search; and the
    part of ``class_chars``, the characters its classes may cover, that it used."""
    if len(pattern) > MAX_PATTERN_LEN:
        return f"regex longer than {MAX_PATTERN_LEN} characters", 0.0, 0
    if not _AVAILABLE:  # pragma: no cover
        return "regex safety analysis unavailable", 0.0, 0
    try:
        parsed = _parser.parse(pattern, 0)
    except _ERRORS:
        return "invalid regex", 0.0, 0
    try:
        used = regexcost.compile_work(parsed)
    except _ERRORS:
        return "regex could not be analysed", 0.0, 0
    if used > class_chars:  # before compiling, which is what takes long
        return (
            (
                f"character classes too large: those of one rule may cover {MAX_CLASS_CHARS} "
                "characters in total"
            ),
            0.0,
            0,
        )
    try:
        re.compile(pattern)
    except _ERRORS:
        return "invalid regex", 0.0, 0
    try:
        scan = _Scan()
        scan.walk(parsed)
        reason = scan.reason
        if reason is None and scan.variable > MAX_VARIABLE_ELEMENTS:
            reason = f"more than {MAX_VARIABLE_ELEMENTS} variable-width elements"
        if reason is not None:
            return f"unsafe regex (possible catastrophic backtracking): {reason}", 0.0, used
        return None, regexcost.worst_case_seconds(parsed, pattern, length), used
    except _ERRORS:
        return "regex could not be analysed", 0.0, used


# The walk collects (path, value, texts) of every regex condition before any pattern is analysed;
# ``texts`` is the number of different texts the engine may search for one event.
_Found = list[tuple[str, object, int]]


def _find_in_pred(
    pred: Predicate | None, path: str, out: _Found, aliases: frozenset[str] = frozenset()
) -> None:
    if pred is None:
        return
    if isinstance(pred, Cmp):
        if pred.op == "regex":
            alias, dot, _ = pred.field.partition(".")
            out.append((path, pred.value, MAX_RUNS + 1 if dot and alias in aliases else 1))
    elif isinstance(pred, (And, Or)):
        for k, item in enumerate(pred.items):
            _find_in_pred(item, f"{path}.items[{k}]", out, aliases)
    elif isinstance(pred, Not):
        _find_in_pred(pred.item, f"{path}.item", out, aliases)


def _find_in_node(node: PatternNode, path: str, out: _Found) -> None:
    if isinstance(node, EventNode):
        _find_in_pred(node.where, f"{path}.where", out)
    elif isinstance(node, SequenceNode):
        # the names the engine binds the steps to (``step_<n>`` when a step has no alias)
        aliases = frozenset(s.event.alias or f"step_{k}" for k, s in enumerate(node.steps))
        for k, step in enumerate(node.steps):
            sp = f"{path}.steps[{k}]"
            _find_in_pred(step.event.where, f"{sp}.event.where", out, aliases)
            if step.quantifier is not None:
                _find_in_pred(step.quantifier.until, f"{sp}.quantifier.until", out, aliases)
    elif isinstance(node, WindowNode):
        _find_in_pred(node.where, f"{path}.where", out)
        if node.op == "regex":
            out.append((f"{path}.value", node.value, 1))
    elif isinstance(node, (AllOf, AnyOf)):
        for k, item in enumerate(node.items):
            _find_in_node(item, f"{path}.items[{k}]", out)


def check_regex_safety(rule: Rule, max_text_len: int = MAX_STRING_LEN) -> list[str]:
    """Human-readable problems (``"<path>: <message>"``) for every unsafe regex in ``rule``.

    ``max_text_len`` is the longest text the caller lets a regex read. Above
    ``MAX_REGEX_PER_RULE`` conditions that is the only problem reported.
    """
    found: _Found = []
    _find_in_node(rule.pattern, "pattern", found)
    if len(found) > MAX_REGEX_PER_RULE:
        return [f"pattern: more than {MAX_REGEX_PER_RULE} regex conditions in one rule"]
    problems: list[str] = []
    total = 0.0
    class_chars = MAX_CLASS_CHARS
    for path, value, texts in found:
        if not isinstance(value, str):
            problems.append(f"{path}: regex value must be a literal string")
            continue
        problem, seconds, used = _analyse(value, max_text_len, class_chars)
        class_chars -= used
        if problem is None and seconds * texts > MAX_REGEX_SECONDS:
            problem = (
                f"regex too slow: worst case estimated at {_seconds(seconds * texts)} s per "
                f"event, limit {MAX_REGEX_SECONDS:g} s"
            )
        if problem is not None:
            problems.append(f"{path}: {problem}")
        else:
            total += seconds * texts
    if total > MAX_REGEX_SECONDS:
        problems.append(
            f"pattern: regex conditions too slow together: worst case estimated at "
            f"{_seconds(total)} s per event, limit {MAX_REGEX_SECONDS:g} s for one rule"
        )
    return problems


def _seconds(value: float) -> str:
    """Two significant digits, rounded up, so that a refused value never reads as the limit."""
    digits = max(0, 1 - math.floor(math.log10(value)))
    scale = 10**digits
    return f"{math.ceil(value * scale) / scale:g}" if value < 1e6 else "over 1000000"

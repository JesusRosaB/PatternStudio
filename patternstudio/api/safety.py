"""Static regex safety check (ReDoS heuristic) for rule predicates.

Python's ``re`` cannot be interrupted, so a catastrophic pattern would hang a worker thread. This
module rejects, before a rule is stored or evaluated, patterns that fail a conservative scan:

* invalid regex, or longer than ``MAX_PATTERN_LEN`` characters;
* a group that is itself repeated (``*``, ``+``, ``{m,}``, ``{m,n}`` with n > m) and contains an
  alternation or another repeat (``(a+)+``, ``(a|aa)+``, ``(.*)*``, ``(?:a+){2,}``);
* a back-reference (``\\1``, ``(?P=name)``, ``\\k<name>``) followed by a repeat.

This is a heuristic with residual risk: it does not detect polynomial blow-up such as
``.*.*.*x`` or adjacent overlapping repeats, and the scan is intentionally conservative, so
some safe patterns (e.g. ``(a|b)+``) are rejected.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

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
_BRACE = re.compile(r"\{(\d*)(,?)(\d*)\}")
_BACKREF = re.compile(r"\\[1-9]|\(\?P=\w+\)|\\k<\w+>|\\g<\w+>")


@dataclass
class _Frame:
    repeat: bool = False  # contains a repeat (quantified atom or quantified group)
    alt: bool = False  # contains an alternation


def _repeat_at(p: str, i: int) -> tuple[bool, int]:
    """Quantifier at ``p[i]``: (is it an unbounded/multi repeat, index after it incl. lazy ?/+)."""
    if i >= len(p):
        return False, i
    c = p[i]
    repeat = False
    j = i
    if c in "*+":
        repeat, j = True, i + 1
    elif c == "?":
        j = i + 1
    elif c == "{":
        m = _BRACE.match(p, i)
        if m is None or (not m.group(1) and not m.group(3)):
            return False, i  # a literal '{'
        lo, comma, hi = m.group(1), m.group(2), m.group(3)
        j = m.end()
        repeat = bool(comma) and (not hi or int(hi) > int(lo or 0))
    else:
        return False, i
    if j < len(p) and p[j] in "?+" and j > i:
        j += 1
    return repeat, j


def _skip_class(p: str, i: int) -> int:
    """``p[i] == '['``; return the index after the closing ``]``."""
    j = i + 1
    if j < len(p) and p[j] == "^":
        j += 1
    if j < len(p) and p[j] == "]":
        j += 1
    while j < len(p) and p[j] != "]":
        j += 2 if p[j] == "\\" else 1
    return j + 1


def _scan(p: str) -> str | None:
    """Return a problem description, or None when the pattern passes."""
    stack: list[_Frame] = [_Frame()]
    i = 0
    n = len(p)
    while i < n:
        c = p[i]
        if c == "\\":
            m = _BACKREF.match(p, i)
            atom_end = m.end() if m else min(i + 2, n)
            repeat, j = _repeat_at(p, atom_end)
            if repeat:
                if m:
                    return "back-reference followed by a repeat"
                stack[-1].repeat = True
            i = j
        elif c == "[":
            repeat, i = _repeat_at(p, _skip_class(p, i))
            stack[-1].repeat |= repeat
        elif c == "(":
            m2 = _BACKREF.match(p, i)
            if m2:  # (?P=name)
                repeat, j = _repeat_at(p, m2.end())
                if repeat:
                    return "back-reference followed by a repeat"
                i = j
                continue
            stack.append(_Frame())
            i += 1
            if p.startswith("(?#", i - 1):  # comment group: skip to its end
                end = p.find(")", i)
                stack.pop()
                i = n if end < 0 else end + 1
            elif p.startswith("?", i):
                i += 1
                if p.startswith(("<=", "<!"), i):
                    i += 2
                elif p.startswith("P<", i) or p.startswith("<", i):
                    i = p.find(">", i) + 1 or n
                elif p.startswith(("=", "!", ":"), i):
                    i += 1
                else:  # inline flags: (?i) or (?i:...)
                    while i < n and p[i] in "aiLmsux-":
                        i += 1
                    if i < n and p[i] == ":":
                        i += 1
        elif c == ")":
            if len(stack) == 1:
                return "unbalanced parenthesis"
            frame = stack.pop()
            repeat, i = _repeat_at(p, i + 1)
            if repeat and (frame.repeat or frame.alt):
                return "quantified group containing a repeat or an alternation"
            parent = stack[-1]
            parent.repeat |= frame.repeat or repeat
            parent.alt |= frame.alt
        elif c == "|":
            stack[-1].alt = True
            i += 1
        else:
            repeat, j = _repeat_at(p, i + 1)
            stack[-1].repeat |= repeat
            i = max(i + 1, j)
    return None


def _pattern_problem(pattern: str) -> str | None:
    if len(pattern) > MAX_PATTERN_LEN:
        return f"regex longer than {MAX_PATTERN_LEN} characters"
    try:
        re.compile(pattern)
    except (re.error, RecursionError, OverflowError) as exc:
        return f"invalid regex ({type(exc).__name__}: {getattr(exc, 'msg', 'rejected')})"
    reason = _scan(pattern)
    return (
        None if reason is None else f"unsafe regex (possible catastrophic backtracking): {reason}"
    )


def _check_pred(pred: Predicate | None, path: str, out: list[str]) -> None:
    if pred is None:
        return
    if isinstance(pred, Cmp):
        if pred.op == "regex" and isinstance(pred.value, str):
            problem = _pattern_problem(pred.value)
            if problem:
                out.append(f"{path}: {problem}")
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
        if node.op == "regex" and isinstance(node.value, str):
            problem = _pattern_problem(node.value)
            if problem:
                out.append(f"{path}.value: {problem}")
    elif isinstance(node, (AllOf, AnyOf)):
        for k, item in enumerate(node.items):
            _check_node(item, f"{path}.items[{k}]", out)


def check_regex_safety(rule: Rule) -> list[str]:
    """Human-readable problems (``"<path>: <message>"``) for every unsafe regex in ``rule``."""
    out: list[str] = []
    _check_node(rule.pattern, "pattern", out)
    return out

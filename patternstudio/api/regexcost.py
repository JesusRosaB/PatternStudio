"""Upper bound of the time one ``re.search`` can take, computed from the parsed pattern.

A backtracking matcher is slow when many paths reach the same element. This module counts them.
``paths[p]`` bounds the number of times the matcher can arrive at the current element at position
``p`` of the text, over all start positions of the search. Walking the pattern once transforms the
vector and adds, for every element, *arrivals x weight of that element*:

* a character moves every path one position on;
* a repeat adds up the vectors of each number of iterations, a fixed repeat charges all its
  iterations, and an alternation adds up its branches;
* a lookaround, an atomic group and a possessive repeat charge their body, but leave at most one
  path per arrival;
* ``^`` keeps only the paths at position 0 (without the ``m`` flag);
* ``X*`` followed by a character that ``X`` cannot match (``\\d+\\.``) keeps one path per arrival,
  because only the end of the run can be followed by it.

The counts assume that every element matches everywhere, so they hold for any text of at most
``length`` characters. Where the exact position of a path is unknown it is put at the lowest
possible one, which can only raise the cost of what follows.

The weights are nanoseconds on the machine described in ``docs/api.md`` ("Regex safety"), chosen so
that no measured search exceeds its estimate (``scripts/regex_worst_case.py`` checks this against
random patterns). On another machine the counts hold and the time scales with its speed.
"""

from __future__ import annotations

import importlib
import re
from collections.abc import Iterator
from itertools import accumulate
from typing import Any

try:  # private stdlib modules: the caller refuses every pattern when they are missing or changed
    _c: Any = importlib.import_module("re._constants")
    _REPEATS = frozenset({_c.MAX_REPEAT, _c.MIN_REPEAT, _c.POSSESSIVE_REPEAT})
    _CHARS = frozenset({_c.LITERAL, _c.NOT_LITERAL, _c.ANY, _c.IN})
    _ASSERTS = frozenset({_c.ASSERT, _c.ASSERT_NOT})
    _STARTS = frozenset({_c.AT_BEGINNING, _c.AT_BEGINNING_STRING})
    _BOUNDARIES = frozenset({_c.AT_BOUNDARY, _c.AT_NON_BOUNDARY})
    _DISJOINT = (
        {_c.CATEGORY_DIGIT, _c.CATEGORY_SPACE},
        {_c.CATEGORY_WORD, _c.CATEGORY_SPACE},
    )
    _OPPOSITE = (  # disjoint unless the ``a`` flag applies to only one of the two
        {_c.CATEGORY_DIGIT, _c.CATEGORY_NOT_DIGIT},
        {_c.CATEGORY_SPACE, _c.CATEGORY_NOT_SPACE},
        {_c.CATEGORY_WORD, _c.CATEGORY_NOT_WORD},
    )
    AVAILABLE = True
except (ImportError, AttributeError):  # pragma: no cover
    AVAILABLE = False

# Weights in nanoseconds per arrival.
ARRIVE = 6.0  # resume at the element after a repeat or an alternation, or start a search
CHAR = 2.0  # test one literal, or any character
CLASS = 4.5  # look up a table of literals and ranges
CATEGORY = 10.0  # test one category (``\w`` is up to four table lookups), or fold the case
STEP = 4.5  # an anchor, a group boundary, a lookaround
BOUNDARY = 30.0  # ``\b`` and ``\B``: test the characters on both sides
LOOP = 25.0  # one iteration of a repeated group
LEAVE = 10.0  # leave a group repeated at most once, which every path through its body does
MARK = 0.4  # saved and restored per capturing group of the pattern, by loops and alternations,
# and inside a repeated group (``{1}`` included) also at every exit of a repeat
MARGIN = 1.15  # on the whole estimate: builds of Python differ from pattern to pattern

_MAX_ENUMERATED = 256  # characters of a class that are compared one by one
_BMP = 0xFFFF  # characters above it are never expanded by the compiler
_WIDE_TABLE = 1200  # characters visited in the time it takes to compress a table of 65 536
_FLAGS = re.compile(r"\(\?([aiLmsux-]+)[:)]")

Paths = list[int]


def _shift(paths: Paths, n: int) -> Paths:
    if n <= 0:
        return paths
    size = len(paths)
    return [0] * size if n >= size else [0] * n + paths[: size - n]


def _add(a: Paths, b: Paths) -> Paths:
    return [x + y for x, y in zip(a, b, strict=True)]


def _runs(paths: Paths, width: int, count: int) -> Paths:
    """Sum of ``paths`` shifted by ``0, width, ..., (count - 1) * width``."""
    if count <= 0:
        return [0] * len(paths)
    if count == 1:
        return paths
    total = [0] * len(paths)
    for r in range(min(width, len(paths))):
        total[r::width] = accumulate(paths[r::width])
    if count * width >= len(paths):
        return total
    return [x - y for x, y in zip(total, _shift(total, count * width), strict=True)]


# ------------------------------------------------------------------ character sets
def _in_category(category: Any, char: str) -> bool:
    """Whether ``char`` is in ``category`` with or without the ``a`` flag."""
    name = str(category)
    kind = name.rsplit("_", 1)[-1]
    if kind == "DIGIT":
        inside = char.isdecimal()
    elif kind == "SPACE":
        inside = char.isspace()
    elif kind == "WORD":
        inside = char.isalnum() or char == "_"
    else:  # pragma: no cover - unknown category: assume it matches
        return True
    if "NOT_" in name:
        return not inside or not char.isascii()
    return inside


def _matches(item: Any, code: int) -> bool:
    """Whether a one-character element can match ``chr(code)`` (True when in doubt)."""
    op, av = item
    if op == _c.LITERAL:
        return bool(av == code)
    if op == _c.NOT_LITERAL:
        return bool(av != code)
    if op == _c.RANGE:
        return bool(av[0] <= code <= av[1])
    if op == _c.CATEGORY:
        return _in_category(av, chr(code))
    if op == _c.IN:
        if av[0][0] == _c.NEGATE:
            # a negated category must be decided with certainty: in doubt, the class matches
            return not any(m[0] != _c.CATEGORY and _matches(m, code) for m in av[1:])
        return any(_matches(m, code) for m in av)
    return True


def _members(item: Any) -> list[Any] | None:
    """The literals, ranges and categories of a positive class; None for a negated one."""
    op, av = item
    if op == _c.LITERAL:
        return [item]
    if op == _c.IN and av[0][0] != _c.NEGATE:
        return list(av)
    return None


def _codes(members: list[Any]) -> Iterator[int] | None:
    """The characters of a class, when they are few."""
    size = 0
    for op, av in members:
        if op == _c.CATEGORY:
            return None
        size += av[1] - av[0] + 1 if op == _c.RANGE else 1
    if size > _MAX_ENUMERATED:
        return None
    return (
        code
        for op, av in members
        for code in (range(av[0], av[1] + 1) if op == _c.RANGE else (av,))
    )


def _disjoint(a: Any, b: Any, ascii_flag: bool) -> bool:
    """True only when no character can match both elements."""
    ma, mb = _members(a), _members(b)
    for members, other in ((ma, b), (mb, a)):
        codes = None if members is None else _codes(members)
        if codes is not None:
            return not any(_matches(other, code) for code in codes)
    if ma is None or mb is None:
        return False
    pairs = _DISJOINT if ascii_flag else _DISJOINT + _OPPOSITE
    return all(
        x[0] == _c.CATEGORY and y[0] == _c.CATEGORY and {x[1], y[1]} in pairs
        for x in ma
        for y in mb
    )


# ------------------------------------------------------------------ the walk
class _State:
    """Arrivals at the next element. When ``run`` is set the last element was a repeat of that
    one-character element, and ``ends`` bounds the paths whose next character is not in it."""

    __slots__ = ("ends", "paths", "run")

    def __init__(self, paths: Paths, run: Any = None, ends: Paths | None = None) -> None:
        self.paths = paths
        self.run = run
        self.ends = paths if ends is None else ends


class _Walk:
    def __init__(self, parsed: Any, pattern: str, length: int) -> None:
        letters = "".join(_FLAGS.findall(pattern))
        flags = parsed.state.flags
        self.ignore_case = bool(flags & re.IGNORECASE) or "i" in letters
        self.ascii = bool(flags & re.ASCII) or "a" in letters
        self.multiline = bool(flags & re.MULTILINE) or "m" in letters
        self.marks = MARK * parsed.state.groups
        self.inside = False  # of a repeated group
        self.cost = 0.0
        start = _State([1] * (length + 1))
        self.charge(start.paths, ARRIVE)
        self.walk(parsed, start)

    def resume_weight(self) -> float:
        return ARRIVE + (self.marks if self.inside else 0.0)

    def walk_repeated(self, body: Any, state: _State) -> _State:
        outer, self.inside = self.inside, True
        end = self.walk(body, state)
        self.inside = outer
        return end

    def charge(self, paths: Paths, weight: float) -> None:
        self.cost += sum(paths) * weight

    def char_weight(self, item: Any) -> float:
        op, av = item
        weight = CATEGORY if self.ignore_case else 0.0
        if op != _c.IN:
            return weight + CHAR
        # literals and ranges share one table, unless one is outside the first 65 536 characters
        separate = sum(
            1
            for o, v in av
            if (o == _c.LITERAL and v > 0xFFFF) or (o == _c.RANGE and v[1] > 0xFFFF)
        )
        categories = sum(1 for o, _ in av if o == _c.CATEGORY)
        return weight + CLASS * (1 + separate) + CATEGORY * categories

    def passing(self, state: _State, item: Any) -> Paths:
        """The arrivals at which ``item`` can match."""
        if (
            state.run is not None
            and not self.ignore_case
            and _disjoint(state.run, item, self.ascii)
        ):
            return state.ends
        return state.paths

    def walk(self, sub: Any, state: _State) -> _State:
        for item in sub.data:
            state = self.element(item, state)
        return state

    def element(self, item: Any, state: _State) -> _State:
        op, av = item
        paths = state.paths
        if op in _CHARS:
            self.charge(paths, self.char_weight(item))
            return _State(_shift(self.passing(state, item), 1))
        if op in _REPEATS:
            return self.repeat(op, av, state)
        if op == _c.SUBPATTERN:
            if av[0] is None:
                self.charge(paths, 2 * STEP)
                return self.walk(av[-1], state)
            self.charge(paths, STEP)
            end = self.walk(av[-1], state)
            self.charge(end.paths, 2 * STEP)  # more paths can end the group than start it
            return end
        if op == _c.BRANCH:
            return self.branch(av[1], state)
        if op == _c.AT:
            self.charge(paths, BOUNDARY if av in _BOUNDARIES else STEP)
            if av in _STARTS and not (self.multiline and av == _c.AT_BEGINNING):
                return _State([paths[0]] + [0] * (len(paths) - 1))
            return state
        if op in _ASSERTS:
            self.charge(paths, self.resume_weight() + STEP)
            back = av[1].getwidth()[0] if av[0] < 0 else 0
            if back:
                moved = paths[back:] + [0] * min(back, len(paths))
                moved[0] += sum(paths[:back])
                self.walk(av[1], _State(moved))
            else:
                self.walk(av[1], state)
            return state
        if op == _c.ATOMIC_GROUP:
            self.charge(paths, ARRIVE + STEP)
            self.walk(av, state)
            return _State(_shift(paths, av.getwidth()[0]))
        if op == _c.GROUPREF:
            # its width is unknown: no progress, but the comparison may read the rest of the text
            left = range(len(paths), 0, -1)
            chars = sum(n * k for n, k in zip(paths, left, strict=True))
            self.cost += chars * (2 * CATEGORY if self.ignore_case else CHAR)
            return _State(paths)
        if op == _c.GROUPREF_EXISTS:
            self.charge(paths, STEP)
            yes = self.walk(av[1], state).paths
            no = state.paths if av[2] is None else self.walk(av[2], state).paths
            return _State(_add(yes, no))
        raise ValueError(f"unknown regex element {op}")

    def branch(self, branches: list[Any], state: _State) -> _State:
        self.charge(state.paths, len(branches) * (ARRIVE + self.marks))
        ends = [self.walk(b, state).paths for b in branches]
        first = {b.data[0][1] for b in branches if len(b.data) and b.data[0][0] == _c.LITERAL}
        if (
            not self.ignore_case
            and len(first) == len(branches)  # each one starts with a literal, all different
            and all(_single_path(b) for b in branches)
        ):  # GET|POST|PUT: at most one of them matches at a position
            return _State(_shift(state.paths, min(b.getwidth()[0] for b in branches)))
        total = ends[0]
        for other in ends[1:]:
            total = _add(total, other)
        return _State(total)

    def repeat(self, op: Any, av: Any, state: _State) -> _State:
        lo, hi, body = av
        size = len(state.paths)
        lo, hi = min(int(lo), size), min(int(hi), size)
        paths = state.paths
        self.charge(paths, ARRIVE + STEP)
        if hi == 0:
            return state
        if len(body.data) == 1 and body.data[0][0] in _CHARS:
            item = body.data[0]
            able = self.passing(state, item)
            weight = self.char_weight(item)
            if op == _c.MIN_REPEAT:
                weight += STEP
            self.charge(paths, weight)
            self.charge(_shift(_runs(able, 1, hi - 1), 1), weight)
            ends = _shift(able if lo else paths, lo)
            if op == _c.POSSESSIVE_REPEAT:
                return _State(ends)
            out = _shift(_runs(able, 1, hi - max(lo, 1) + 1), max(lo, 1))
            if not lo:
                out = _add(out, paths)
            self.charge(out, self.resume_weight())
            return _State(out, item, ends)
        if hi == 1:
            out = self.walk_repeated(body, state).paths
            self.charge(paths, LOOP + self.marks)
            self.charge(out, LEAVE)
        else:  # the body has a fixed width and one way to match (checked by the caller)
            width = body.getwidth()[0]
            starts = _runs(paths, width, hi)
            self.charge(starts, LOOP + self.marks)
            self.walk_repeated(body, _State(starts))
            out = _shift(_runs(paths, width, hi - max(lo, 1) + 1), max(lo, 1) * width)
        if op == _c.POSSESSIVE_REPEAT:
            return _State(_shift(paths, lo * body.getwidth()[0]))
        if not lo:
            out = _add(out, paths)
        self.charge(out, self.resume_weight())
        return _State(out)


def _compiled_class(members: list[Any]) -> int:
    """Characters that the compiler visits one by one for a class, plus the cost of its table."""
    work, wide = 0, False
    for op, av in members:
        if op == _c.RANGE:
            work += max(0, min(av[1], _BMP) - av[0] + 1)
            wide = wide or av[1] > 0xFF
        elif op == _c.LITERAL:
            wide = wide or av > 0xFF
    return work + (_WIDE_TABLE if wide else 0)


def compile_work(parsed: Any) -> int:
    """How many characters ``re.compile`` has to visit for the classes of a parsed pattern.

    The compiler expands every range below 65 536 character by character, so a class of many wide
    ranges takes it far longer than any other pattern of the same length.
    """
    work = 0
    stack: list[Any] = [parsed.data]
    while stack:
        for item in stack.pop():
            # by identity: opcodes are integers, and a repeat count or group number may equal one
            if isinstance(item, tuple) and item and item[0] is _c.IN:
                work += _compiled_class(item[1])
            elif isinstance(item, (tuple, list)):
                stack.append(item)
            elif hasattr(item, "data"):
                stack.append(item.data)
    return work


def _single_path(sub: Any) -> bool:
    return all(op in _CHARS or op == _c.AT for op, _ in sub.data)


def worst_case_seconds(parsed: Any, pattern: str, length: int) -> float:
    """Estimated upper bound of one ``re.search`` of ``pattern`` (``parsed`` is its parse tree)
    on any text of at most ``length`` characters.

    Every repeat with a maximum above 1 must have a body of fixed width without alternatives.
    """
    return _Walk(parsed, pattern, length).cost * MARGIN / 1e9

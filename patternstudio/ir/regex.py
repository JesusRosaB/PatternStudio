"""The regular expressions of rules: RE2 (design R29).

A ``regex`` condition is searched with RE2 (``google-re2``), which never backtracks: the time of a
search grows with the length of the text times the size of the pattern, whatever the pattern. RE2
reads the syntax of Python ``re`` with these differences:

* backreferences (``\\1``, ``(?P=name)``), lookahead (``(?=``, ``(?!``), lookbehind (``(?<=``,
  ``(?<!``), possessive repeats (``a*+``) and atomic groups (``(?>``) are refused with
  :class:`RegexUnsupported`, which names the construct and its position in the pattern;
* ``\\d``, ``\\w``, ``\\s`` and ``\\b`` are ASCII: ``\\d`` does not match ``"\u0663"``.
  ``\\pN``, ``\\pL`` and the other Unicode classes match beyond ASCII;
* ``$`` without ``(?m)`` matches only at the end (``re``: also before a final newline); ``\\Z``,
  ``(?x)`` and ``(?#...)`` do not exist.

A pattern may take at most :data:`MAX_MEMORY` bytes of RE2 (``too_large`` otherwise). Anything else
RE2 cannot read is refused with its reason (``invalid regex: missing ): (``).
"""

from __future__ import annotations

from collections.abc import Callable
from functools import lru_cache
from typing import Any, Literal

import re2
from re2 import _re2  # the binding under the wrapper: one call per search, no match object

Construct = Literal["backreference", "lookahead", "lookbehind", "possessive", "atomic", "too_large"]

MAX_MEMORY = 8 << 20
"""Bytes of memory RE2 may take for one pattern (its program and its caches)."""

_NAMES: dict[Construct, str] = {
    "backreference": "a backreference",
    "lookahead": "a lookahead",
    "lookbehind": "a lookbehind",
    "possessive": "a possessive repeat",
    "atomic": "an atomic group",
}
_MAX_SHOWN = 80  # characters of the reason of RE2 in a refusal


class RegexUnsupported(ValueError):
    """A pattern with a construct that RE2 does not have, at ``position`` (0 is the first
    character of the pattern); ``too_large`` (position 0) when it needs more than
    :data:`MAX_MEMORY`."""

    def __init__(self, construct: Construct, position: int) -> None:
        if construct == "too_large":
            message = f"pattern too large: RE2 needs more than {MAX_MEMORY >> 20} MiB for it"
        else:
            message = f"{_NAMES[construct]} at position {position}"
        super().__init__(message)
        self.construct: Construct = construct
        self.position = position


def _options() -> Any:
    options = re2.Options()
    options.max_mem = MAX_MEMORY
    options.log_errors = False
    options.never_capture = True  # a condition asks only "found or not"
    return options


_OPTIONS = _options()


@lru_cache(maxsize=512)
def compile_pattern(pattern: str) -> Any:
    """``pattern`` compiled by RE2 (a ``re2._Regexp``, with ``search`` as in ``re``).

    Raises :class:`RegexUnsupported` for a construct that RE2 lacks and ``ValueError`` for
    anything else it refuses. Never falls back to ``re``."""
    try:
        return re2.compile(pattern, _OPTIONS)
    except re2.error as exc:
        reason = exc.args[0] if exc.args else ""
        if isinstance(reason, bytes):
            reason = reason.decode("utf-8", "replace")
        if "pattern too large" in reason:
            raise RegexUnsupported("too_large", 0) from None
        found = _unsupported(pattern)
        if found is not None:
            raise found from None
        raise ValueError(f"invalid regex: {reason[:_MAX_SHOWN]}") from None


def check_pattern(pattern: str) -> None:
    """:func:`compile_pattern`, for :data:`patternstudio.ir.validate.REGEX_CHECK`."""
    compile_pattern(pattern)


def searcher(pattern: str) -> Callable[[str], bool]:
    """Whether RE2 finds ``pattern`` in a text: one call into the binding per search, 2.5 times
    faster than ``search`` of the wrapper, which builds a match object in Python. Raises as
    :func:`compile_pattern`."""
    match = compile_pattern(pattern)._regexp.Match
    unanchored = _re2.RE2.Anchor.UNANCHORED

    def found(text: str) -> bool:
        data = text.encode("utf-8", "surrogatepass")  # a lone surrogate matches nothing
        return bool(match(unanchored, data, 0, len(data))[0][0] != -1)

    return found


# --------------------------------------------------------------------------- what RE2 lacks
_OPENINGS: tuple[tuple[str, Construct], ...] = (
    ("(?=", "lookahead"),
    ("(?!", "lookahead"),
    ("(?<=", "lookbehind"),
    ("(?<!", "lookbehind"),
    ("(?>", "atomic"),
    ("(?P=", "backreference"),
)


def _class_end(pattern: str, start: int) -> int:
    """The index after the character class that opens at ``start`` (``[``)."""
    i = start + 1
    if pattern.startswith("^", i):
        i += 1
    if pattern.startswith("]", i):  # a ``]`` first is a character
        i += 1
    while i < len(pattern):
        c = pattern[i]
        if c == "\\":
            i += 2
        elif pattern.startswith("[:", i):
            end = pattern.find(":]", i + 2)
            i = i + 1 if end < 0 else end + 2
        elif c == "]":
            return i + 1
        else:
            i += 1
    return len(pattern)


def _counted_repeat(pattern: str, start: int) -> int:
    """The index after ``{n}``, ``{n,}``, ``{,m}`` or ``{n,m}`` at ``start``; ``start`` when the
    ``{`` there is a character."""
    end = pattern.find("}", start)
    if end < 0:
        return start
    low, comma, high = pattern[start + 1 : end].partition(",")
    if not (low.isdigit() or (comma and high.isdigit() and not low)) or not (
        high.isdigit() or not high
    ):
        return start
    return end + 1


def _unsupported(pattern: str) -> RegexUnsupported | None:
    """The first construct of ``pattern`` that RE2 lacks, read with the syntax of ``re``."""
    i = 0
    repeat: int | None = None  # where the repeat that ends just before ``i`` starts
    while i < len(pattern):
        c = pattern[i]
        if c == "\\":
            if pattern[i + 1 : i + 2] in tuple("123456789"):
                return RegexUnsupported("backreference", i)
            i, repeat = i + 2, None
        elif c == "[":
            i, repeat = _class_end(pattern, i), None
        elif c == "(":
            for opening, construct in _OPENINGS:
                if pattern.startswith(opening, i):
                    return RegexUnsupported(construct, i)
            i, repeat = i + (2 if pattern.startswith("(?", i) else 1), None
        elif c in "*+?" or (c == "{" and _counted_repeat(pattern, i) > i):
            end = _counted_repeat(pattern, i) if c == "{" else i + 1
            if repeat is not None and c == "+":
                return RegexUnsupported("possessive", repeat)
            repeat = None if repeat is not None else i  # ``a*?``: lazy, not a new repeat
            i = end
        else:
            i, repeat = i + 1, None
    return None

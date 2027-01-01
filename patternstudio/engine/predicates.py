"""Predicate evaluation.

No operator converts a type (R9 of 3.0):

- ``>``, ``>=``, ``<``, ``<=`` and ``between`` hold only between JSON numbers, ``int`` or
  ``float`` (a ``bool`` is not a number, ``"75"`` is text). Both sides are compared as
  ``float`` (a number that ``float()`` cannot hold, such as ``10**400``, matches nothing).
- ``==`` and ``!=`` never cross types: ``true != 1``, ``"75" != 75``, ``null == null``. Two
  integers are equal if they are the same number; other numbers within 1e-9 (``1 == 1.0``).
  Lists and objects are equal element by element under the same rule. ``!=`` is ``not ==``.
- ``contains``, ``starts_with``, ``ends_with``, ``regex`` and ``in`` with a text read only
  texts: a number is not searched as its digits.
- ``in`` with a list holds when the value ``==`` a member.

``regex`` searches with RE2 (:mod:`patternstudio.ir.regex`, design R29): no backtracking, ASCII
``\\d``, ``\\w``, ``\\s`` and ``\\b``; backreferences, lookarounds, possessive repeats and
atomic groups are refused with :class:`RegexUnsupported`. Nothing falls back to ``re``.
"""

from __future__ import annotations

import itertools
from collections.abc import Callable
from functools import lru_cache
from typing import Any

from pydantic import BaseModel

from patternstudio.ir.models import And, Cmp, Not, Or, Predicate, Ref
from patternstudio.ir.regex import (  # the first two are names of the engine too
    CACHE_SIZE,
    RegexUnsupported,  # noqa: F401
    compile_pattern,  # noqa: F401
    searcher,
)
from patternstudio.ir.validate import RuleValidationError

_EPS = 1e-9
_MAX_SHOWN = 80  # characters of a refused pattern in the error
REGEX_MEMO = 64
"""Texts whose result one regex condition keeps (a few KB at most): see ``_compile_test``."""
REGEX_MEMO_CHARS = 64
"""The longest text kept there; a longer one is remembered only until the next."""


def _found_nowhere(text: str) -> bool:
    return False


@lru_cache(maxsize=CACHE_SIZE)
def _searcher(pattern: str) -> tuple[Callable[[str], bool], str | None]:
    """Whether a text holds ``pattern``, and why RE2 refuses it (``None`` if it does not). A refused
    pattern finds nothing, and is remembered like the others: a pattern that a ``ref`` takes from
    the events is compiled once, not at every event."""
    try:
        return searcher(pattern), None
    except ValueError as exc:
        return _found_nowhere, str(exc)


def json_type(x: Any) -> str:
    """The JSON type of ``x``: ``null``, ``boolean``, ``number``, ``string``, ``array``,
    ``object``; ``other`` for anything else (never compared with anything)."""
    if x is None:
        return "null"
    if isinstance(x, bool):
        return "boolean"
    if isinstance(x, (int, float)):
        return "number"
    if isinstance(x, str):
        return "string"
    if isinstance(x, list):
        return "array"
    return "object" if isinstance(x, dict) else "other"


def _is_number(x: Any) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool)


def _number_equal(a: Any, b: Any) -> bool:
    """``a == b`` for two numbers: exact for two integers, else within 1e-9 as ``float``."""
    if isinstance(a, int) and isinstance(b, int):
        return a == b
    try:
        return abs(float(a) - float(b)) < _EPS
    except OverflowError:  # an integer beyond ``float``: equal to no float
        return False


def json_equal(a: Any, b: Any) -> bool:
    """``==`` of two JSON values: never across types (``true != 1``, ``"75" != 75``)."""
    kind = json_type(a)
    if kind != json_type(b) or kind == "other":
        return False
    if kind == "number":
        return _number_equal(a, b)
    if kind == "array":
        return len(a) == len(b) and all(map(json_equal, a, b))
    if kind == "object":
        return a.keys() == b.keys() and all(json_equal(v, b[k]) for k, v in a.items())
    return bool(a == b)  # null, boolean, string


def _ordered(a: Any, op: str, b: Any) -> bool:
    if not (_is_number(a) and _is_number(b)):
        return False
    try:
        return _FLOAT_TESTS[op](float(a), float(b))
    except OverflowError:
        return False


def _between(value: Any, target: Any) -> bool:
    if not (isinstance(target, list) and len(target) == 2 and _is_number(value)):
        return False
    lo, hi = target
    if not (_is_number(lo) and _is_number(hi)):
        return False
    try:
        return bool(lo <= float(value) <= hi)
    except OverflowError:
        return False


def compare(value: Any, op: str, target: Any) -> bool:
    """Compare ``value`` with ``target`` using ``op``. Never raises."""
    try:
        return _compare(value, op, target)
    except (ValueError, TypeError, OverflowError):  # a refused regex is a ValueError
        return False


def _compare(value: Any, op: str, target: Any) -> bool:
    if op == "exists":
        return value is not None
    if op in _ORDER_OPS:
        return _ordered(value, op, target)
    if op == "==":
        return json_equal(value, target)
    if op == "!=":
        return not json_equal(value, target)
    if op == "between":
        return _between(value, target)
    if op == "in" and isinstance(target, list):
        return any(json_equal(value, m) for m in target)
    if not (isinstance(value, str) and isinstance(target, str)):
        return False
    if op == "regex":
        return _searcher(target)[0](value)
    if op == "in":
        return value in target
    if op == "contains":
        return target in value
    if op == "starts_with":
        return value.startswith(target)
    if op == "ends_with":
        return value.endswith(target)
    return False


_MISSING = object()


def _last_bound(alias: str, bindings: dict[str, list[dict[str, Any]]]) -> dict[str, Any] | None:
    events = bindings.get(alias)
    return events[-1] if events else None


def _resolve_ref(ref: str, bindings: dict[str, list[dict[str, Any]]]) -> Any:
    alias, sep, name = ref.partition(".")
    if not sep:
        return _MISSING
    ev = _last_bound(alias, bindings)
    if ev is None:
        return _MISSING
    val = ev.get(name)
    return _MISSING if val is None else val


def _resolve_field(
    field: str, event: dict[str, Any], bindings: dict[str, list[dict[str, Any]]]
) -> Any:
    alias, sep, name = field.partition(".")
    if sep and alias in bindings:
        ev = _last_bound(alias, bindings)
        if ev is None:
            return _MISSING
        val = ev.get(name)
    else:
        val = event.get(field)
    return _MISSING if val is None else val


def evaluate(
    pred: Predicate | None,
    event: dict[str, Any],
    bindings: dict[str, list[dict[str, Any]]] | None = None,
) -> bool:
    """Evaluate ``pred`` against ``event``; ``None`` predicate is True."""
    if pred is None:
        return True
    b = bindings or {}
    if isinstance(pred, And):
        return all(evaluate(p, event, b) for p in pred.items)
    if isinstance(pred, Or):
        return any(evaluate(p, event, b) for p in pred.items)
    if isinstance(pred, Not):
        return not evaluate(pred.item, event, b)
    if isinstance(pred, Cmp):
        value = _resolve_field(pred.field, event, b)
        if pred.op == "exists":
            return value is not _MISSING
        if value is _MISSING:
            return False
        target = pred.value
        if isinstance(target, Ref):
            target = _resolve_ref(target.ref, b)
            if target is _MISSING:
                return False
        return compare(value, pred.op, target)
    return False


# ---------------------------------------------------------------- canonical key
_unique = itertools.count()


def predicate_key(pred: Predicate | None) -> str:
    """Canonical text of ``pred``: equal keys guarantee identical compiled behaviour.

    Model fields are taken in sorted name order; every value is tagged with its exact type
    (``1``, ``1.0``, ``True`` and ``"1"`` differ, as do a list and a tuple). Dict items keep
    their insertion order, so two objects with the same items in another order get two keys:
    they behave the same (no comparison reads the order of an object since 3.0), and the only
    cost is that their predicates are compiled twice. Anything else (an arbitrary object, a
    self-referencing container) gets a key of its own, so it is never merged with another
    predicate.
    """
    try:
        return repr(_canon(pred))
    except RecursionError:
        return f"#unique-{next(_unique)}"


def _canon(x: Any) -> Any:
    if x is None:
        return None
    t = type(x)
    if t in (str, int, float, bool):
        return (t.__name__, x)  # repr(): ``nan``/``inf``/``-0.0`` stay distinct
    if isinstance(x, BaseModel):
        fields = sorted(t.model_fields)
        return (t.__qualname__, tuple((name, _canon(getattr(x, name))) for name in fields))
    if t is list or t is tuple:
        return (t.__name__, tuple(_canon(v) for v in x))
    if t is dict:
        return ("dict", tuple((_canon(k), _canon(v)) for k, v in x.items()))
    return ("unique", next(_unique))


# ---------------------------------------------------------------- compiled predicates
Bindings = dict[str, list[dict[str, Any]]]
Compiled = Callable[[dict[str, Any], Bindings | None], bool]
Resolver = Callable[[dict[str, Any], Bindings], Any]
Test = Callable[[Any], bool]

_ORDER_OPS = frozenset({">", "<", ">=", "<="})


def _always_true(event: dict[str, Any], bindings: Bindings | None) -> bool:
    return True


def _always_false(event: dict[str, Any], bindings: Bindings | None) -> bool:
    return False


def compile_predicate(pred: Predicate | None) -> Compiled:
    """Compile ``pred`` once into a closure equivalent to ``evaluate(pred, ...)``.

    Operator dispatch, the checks and conversion of the target and regex compilation happen
    here, not per event. ``None`` compiles to an always-True closure.
    """
    if pred is None:
        return _always_true
    if isinstance(pred, And):
        children = tuple(compile_predicate(p) for p in pred.items)

        def and_(event: dict[str, Any], bindings: Bindings | None) -> bool:
            b = bindings or {}
            for child in children:
                if not child(event, b):
                    return False
            return True

        return and_
    if isinstance(pred, Or):
        children = tuple(compile_predicate(p) for p in pred.items)

        def or_(event: dict[str, Any], bindings: Bindings | None) -> bool:
            b = bindings or {}
            for child in children:
                if child(event, b):
                    return True
            return False

        return or_
    if isinstance(pred, Not):
        inner = compile_predicate(pred.item)

        def not_(event: dict[str, Any], bindings: Bindings | None) -> bool:
            return not inner(event, bindings or {})

        return not_
    if isinstance(pred, Cmp):
        return _compile_cmp(pred)
    return _always_false


def _field_resolver(field: str) -> Resolver:
    """Same lookup as ``_resolve_field`` with the ``alias.name`` split done once."""
    alias, sep, name = field.partition(".")
    if not sep:

        def plain(event: dict[str, Any], b: Bindings) -> Any:
            val = event.get(field)
            return _MISSING if val is None else val

        return plain

    def dotted(event: dict[str, Any], b: Bindings) -> Any:
        if alias in b:
            ev = _last_bound(alias, b)
            if ev is None:
                return _MISSING
            val = ev.get(name)
        else:
            val = event.get(field)
        return _MISSING if val is None else val

    return dotted


def _compile_cmp(pred: Cmp) -> Compiled:
    resolve = _field_resolver(pred.field)
    op = pred.op
    if op == "exists":

        def exists(event: dict[str, Any], bindings: Bindings | None) -> bool:
            return resolve(event, bindings or {}) is not _MISSING

        return exists

    target = pred.value
    if isinstance(target, Ref):
        ref = target.ref

        def with_ref(event: dict[str, Any], bindings: Bindings | None) -> bool:
            b = bindings or {}
            value = resolve(event, b)
            if value is _MISSING:
                return False
            tgt = _resolve_ref(ref, b)
            if tgt is _MISSING:
                return False
            return compare(value, op, tgt)

        return with_ref

    test = _compile_test(op, target)

    def cmp(event: dict[str, Any], bindings: Bindings | None) -> bool:
        value = resolve(event, bindings or {})
        if value is _MISSING:
            return False
        return test(value)

    return cmp


def check_regex(pattern: str) -> Callable[[str], bool]:
    """The search of ``pattern`` (:func:`_searcher`); :class:`RuleValidationError` with the code
    ``regex_unsupported`` if RE2 refuses it.

    Rule validation refuses such a pattern first (``REGEX_CHECK``); this holds for predicates built
    without it. As a condition that is always false it would hold for every event under ``not``.
    (A pattern that a ``ref`` takes from an event is only known later; :func:`compare` treats a
    refused one as no match.)
    """
    found, refused = _searcher(pattern)
    if refused is not None:
        raise RuleValidationError(
            f"invalid regex {pattern[:_MAX_SHOWN]!r}: {refused}", "regex_unsupported"
        )
    return found


def _generic(op: str, target: Any) -> Test:
    def test(value: Any) -> bool:
        return compare(value, op, target)

    return test


def _never(value: Any) -> bool:
    return False


def _compile_test(op: str, target: Any) -> Test:
    """``value -> compare(value, op, target)`` with the target-side work done once.

    A target that its operator cannot compare gives a test that never holds (``!=``: one that
    always does, unless the value is equal). Unknown operators fall back to calling ``compare``
    itself. An invalid regex raises.
    """
    if op in _ORDER_OPS:
        return _compile_order(op, target)
    if op in ("==", "!="):
        return _compile_equality(op == "==", target)
    if op == "between":
        return _compile_between(target)
    if op == "in" and isinstance(target, list):
        return _compile_in_list(target)
    if op not in _TEXT_OPS:
        return _generic(op, target)
    if not isinstance(target, str):
        return _never  # text operators read only texts
    if op == "regex":
        search = check_regex(target)

        # A sequence evaluates a step once per open run, with the same event each time, and most
        # fields that a regex reads take few values (names, kinds, states), while a call into RE2
        # costs ten times a lookup (some 0.8 us on a PC): the results of up to REGEX_MEMO texts of
        # at most REGEX_MEMO_CHARS are kept, emptied when full (each get and set of the dict is
        # atomic), and a longer text is remembered until the next one (one tuple, replaced as a
        # whole). Both are safe if two threads share the predicate.
        last: tuple[str, bool] | None = None
        memo: dict[str, bool] = {}

        def regex(value: Any) -> bool:
            nonlocal last
            if not isinstance(value, str):
                return False
            if len(value) <= REGEX_MEMO_CHARS:
                known = memo.get(value)
                if known is None:
                    known = search(value)
                    if len(memo) >= REGEX_MEMO:
                        memo.clear()
                    memo[value] = known
                return known
            remembered = last
            if remembered is not None and remembered[0] == value:
                return remembered[1]
            found = search(value)
            last = (value, found)
            return found

        return regex
    if op == "in":

        def in_str(value: Any) -> bool:
            return isinstance(value, str) and value in target

        return in_str
    if op == "contains":

        def contains(value: Any) -> bool:
            return isinstance(value, str) and target in value

        return contains
    if op == "starts_with":

        def starts_with(value: Any) -> bool:
            return isinstance(value, str) and value.startswith(target)

        return starts_with

    def ends_with(value: Any) -> bool:
        return isinstance(value, str) and value.endswith(target)

    return ends_with


_TEXT_OPS = frozenset({"regex", "in", "contains", "starts_with", "ends_with"})


def _compile_order(op: str, target: Any) -> Test:
    if not _is_number(target):
        return _never
    try:
        b = float(target)
    except OverflowError:
        return _never
    test = _FLOAT_TESTS[op]

    def order(value: Any) -> bool:
        if not _is_number(value):
            return False
        try:
            a = float(value)
        except OverflowError:
            return False
        return test(a, b)

    return order


def _compile_equality(equal: bool, target: Any) -> Test:
    if isinstance(target, str):

        def text_eq(value: Any) -> bool:
            return (isinstance(value, str) and value == target) is equal

        return text_eq
    if isinstance(target, bool):

        def bool_eq(value: Any) -> bool:
            return (isinstance(value, bool) and value is target) is equal

        return bool_eq
    if _is_number(target):
        try:
            target_float: float | None = float(target)
        except OverflowError:  # an integer beyond ``float``: only the general path
            target_float = None
        target_int = isinstance(target, int)

        def number_eq(value: Any) -> bool:
            # as ``_is_number(value) and _number_equal(value, target)``, without their calls for
            # the ``int`` and ``float`` of a JSON event (most rules of ``==`` are not indexed)
            kind = type(value)
            if kind is int and target_int:
                return (value == target) is equal
            if (kind is float or kind is int) and target_float is not None:
                try:
                    return (abs(float(value) - target_float) < _EPS) is equal
                except OverflowError:
                    return not equal
            return (_is_number(value) and _number_equal(value, target)) is equal

        return number_eq

    def json_eq(value: Any) -> bool:
        return json_equal(value, target) is equal

    return json_eq


def _compile_in_list(target: list[Any]) -> Test:
    texts = frozenset(m for m in target if isinstance(m, str))
    integers = frozenset(m for m in target if isinstance(m, int) and not isinstance(m, bool))
    floats = tuple(m for m in target if isinstance(m, float))
    others = tuple(m for m in target if json_type(m) not in ("string", "number"))

    def in_list(value: Any) -> bool:
        if isinstance(value, str):
            return value in texts
        if _is_number(value):
            if isinstance(value, int) and value in integers:
                return True
            if isinstance(value, float) and any(_number_equal(value, m) for m in integers):
                return True
            return any(_number_equal(value, m) for m in floats)
        return any(json_equal(value, m) for m in others)

    return in_list


def _compile_between(target: Any) -> Test:
    if not (isinstance(target, list) and len(target) == 2):
        return _never
    lo, hi = target
    if not (_is_number(lo) and _is_number(hi)):
        return _never

    def between(value: Any) -> bool:
        if not _is_number(value):
            return False
        try:
            return bool(lo <= float(value) <= hi)
        except OverflowError:
            return False

    return between


_FLOAT_TESTS: dict[str, Callable[[float, float], bool]] = {
    ">": lambda a, b: a > b,
    "<": lambda a, b: a < b,
    ">=": lambda a, b: a >= b,
    "<=": lambda a, b: a <= b,
}

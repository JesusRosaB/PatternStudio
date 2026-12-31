"""Predicate evaluation (port of v1 ``EnhancedPatternEngine._compare`` semantics).

Numeric operators convert both sides with ``float()``, so booleans compare as numbers
(``True == 1``, ``False < 0.5``), consistent with partition keys, where ``True``, ``1`` and
``1.0`` share one partition (``patternstudio.engine.engine.normalize_key_part``).

``==`` and ``!=`` compare two texts, or two integers, exactly: through ``float()`` ids above
2**53 would lose their last digits, and ``"1e5"`` would equal ``"100000"``. Values of different
types are compared as numbers if both are, with a tolerance of 1e-9, else as text. ``in`` always
compares the text of both sides. This differs from v1 (``docs/v1-compat-notes.md``, D11).
"""

from __future__ import annotations

import itertools
import re
from collections.abc import Callable
from functools import lru_cache
from typing import Any

from pydantic import BaseModel

from patternstudio.ir.models import And, Cmp, Not, Or, Predicate, Ref
from patternstudio.ir.validate import RuleValidationError

_EPS = 1e-9
_MAX_SHOWN = 80  # characters of a refused pattern in the error


@lru_cache(maxsize=512)
def _regex(pattern: str) -> re.Pattern[str]:
    return re.compile(pattern)


def _bound(x: Any) -> Any:
    """A bound of ``between``: numeric text is read as a number, as the other operators do."""
    return float(x) if isinstance(x, str) else x


def compare(value: Any, op: str, target: Any) -> bool:
    """Compare ``value`` with ``target`` using ``op``. Never raises."""
    try:
        return _compare(value, op, target)
    except (ValueError, TypeError, OverflowError, re.error):
        return False


def _same_kind(value: Any, target: Any) -> bool:
    """Both texts or both integers: ``==`` and ``!=`` are exact."""
    return (isinstance(value, str) and isinstance(target, str)) or (
        isinstance(value, int) and isinstance(target, int)
    )


def _compare(value: Any, op: str, target: Any) -> bool:
    if op == "exists":
        return value is not None
    if op in ("==", "!=") and _same_kind(value, target):
        return (value == target) is (op == "==")
    try:
        if op in (">", "<", ">=", "<=", "==", "!="):
            a = float(value)
            b = float(target)
            if op == ">":
                return a > b
            if op == "<":
                return a < b
            if op == ">=":
                return a >= b
            if op == "<=":
                return a <= b
            if op == "==":
                return abs(a - b) < _EPS
            return abs(a - b) >= _EPS
        if op == "between":
            if isinstance(target, list) and len(target) == 2:
                return bool(_bound(target[0]) <= float(value) <= _bound(target[1]))
            return False
        value_s = str(value)
        target_s = str(target)
        if op == "regex":
            return _regex(target_s).search(value_s) is not None
        if op == "in":
            if isinstance(target, list):
                return value_s in [str(x) for x in target]
            return value_s in target_s
        if op == "contains":
            return target_s in value_s
        if op == "starts_with":
            return value_s.startswith(target_s)
        if op == "ends_with":
            return value_s.endswith(target_s)
    except (ValueError, TypeError):
        if op == "==":
            return str(value) == str(target)
        if op == "!=":
            return str(value) != str(target)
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
    (``1``, ``1.0``, ``True`` and ``"1"`` differ, as do a list and a tuple). Dict values keep
    their insertion order, because ``str(target)`` (used by ``in``/``contains``/...) depends on
    it. Anything else (an arbitrary object, a self-referencing container) gets a key of its own,
    so it is never merged with another predicate.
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

_NUMERIC_OPS = frozenset({">", "<", ">=", "<=", "==", "!="})
_CAUGHT = (ValueError, TypeError, OverflowError, re.error)  # what ``compare`` swallows


def _always_true(event: dict[str, Any], bindings: Bindings | None) -> bool:
    return True


def _always_false(event: dict[str, Any], bindings: Bindings | None) -> bool:
    return False


def compile_predicate(pred: Predicate | None) -> Compiled:
    """Compile ``pred`` once into a closure equivalent to ``evaluate(pred, ...)``.

    Operator dispatch, numeric conversion of the target, its ``str()`` form and regex
    compilation happen here, not per event. ``None`` compiles to an always-True closure.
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


def check_regex(pattern: str) -> re.Pattern[str]:
    """``pattern`` compiled; :class:`RuleValidationError` if it is not a valid regex.

    An invalid one is refused when the rule is added: as a condition that is always false it
    would hold for every event under ``not``. (A pattern that a ``ref`` takes from an event is
    only known later; :func:`compare` treats an invalid one as no match.)
    """
    try:
        return _regex(pattern)
    except (re.error, OverflowError, RecursionError) as exc:
        reason = str(exc) if isinstance(exc, re.error) else "too large"
        raise RuleValidationError(f"invalid regex {pattern[:_MAX_SHOWN]!r}: {reason}") from None


def _generic(op: str, target: Any) -> Test:
    def test(value: Any) -> bool:
        return compare(value, op, target)

    return test


def _compile_test(op: str, target: Any) -> Test:
    """``value -> compare(value, op, target)`` with the target-side work done once.

    Any case whose exact semantics would be awkward to specialise (unconvertible targets,
    unknown operators) falls back to calling ``compare`` itself. An invalid regex raises.
    """
    if op in _NUMERIC_OPS:
        return _compile_numeric(op, target)
    if op == "between":
        return _compile_between(target)
    try:
        target_s = str(target)
    except _CAUGHT:
        return _generic(op, target)
    if op == "regex":
        search = check_regex(target_s).search

        # A sequence evaluates a step once per open run, with the same event each time: the last
        # result is remembered, so that a slow search runs once per event and not once per run.
        # One tuple, replaced as a whole: safe if two threads share the predicate.
        last: tuple[str, bool] | None = None

        def regex(value: Any) -> bool:
            nonlocal last
            try:
                text = str(value)
                known = last
                if known is not None and known[0] == text:
                    return known[1]
                found = search(text) is not None
            except _CAUGHT:
                return False
            last = (text, found)
            return found

        return regex
    if op == "in":
        if isinstance(target, list):
            try:
                members = frozenset(str(x) for x in target)
            except _CAUGHT:
                return _generic(op, target)

            def in_list(value: Any) -> bool:
                try:
                    return str(value) in members
                except _CAUGHT:
                    return False

            return in_list

        def in_str(value: Any) -> bool:
            try:
                return str(value) in target_s
            except _CAUGHT:
                return False

        return in_str
    if op == "contains":

        def contains(value: Any) -> bool:
            try:
                return target_s in str(value)
            except _CAUGHT:
                return False

        return contains
    if op == "starts_with":

        def starts_with(value: Any) -> bool:
            try:
                return str(value).startswith(target_s)
            except _CAUGHT:
                return False

        return starts_with
    if op == "ends_with":

        def ends_with(value: Any) -> bool:
            try:
                return str(value).endswith(target_s)
            except _CAUGHT:
                return False

        return ends_with
    return _generic(op, target)


def _compile_between(target: Any) -> Test:
    if not (isinstance(target, list) and len(target) == 2):
        return _generic("between", target)  # always False, kept exact via ``compare``
    try:
        lo, hi = _bound(target[0]), _bound(target[1])
    except _CAUGHT:
        return _generic("between", target)  # always False

    def between(value: Any) -> bool:
        try:
            return bool(lo <= float(value) <= hi)
        except _CAUGHT:
            return False

    return between


_FLOAT_TESTS: dict[str, Callable[[float, float], bool]] = {
    ">": lambda a, b: a > b,
    "<": lambda a, b: a < b,
    ">=": lambda a, b: a >= b,
    "<=": lambda a, b: a <= b,
    "==": lambda a, b: abs(a - b) < _EPS,
    "!=": lambda a, b: abs(a - b) >= _EPS,
}


def _compile_numeric(op: str, target: Any) -> Test:
    equality = op in ("==", "!=")
    try:
        b = float(target)
        target_s = str(target) if equality else ""
    except (ValueError, TypeError):
        if equality:
            return _compile_string_equality(op, target)
        return _generic(op, target)  # always False, kept exact via ``compare``
    except Exception:  # noqa: BLE001 - e.g. OverflowError: keep ``compare``'s exact path
        return _generic(op, target)
    test = _FLOAT_TESTS[op]
    if equality:
        equal = op == "=="
        exact = str if isinstance(target, str) else int if isinstance(target, int) else ()

        def numeric_eq(value: Any) -> bool:
            if isinstance(value, exact):  # as ``_same_kind``
                return (value == target) is equal
            try:
                a = float(value)
            except (ValueError, TypeError):  # non-numeric value: string (in)equality
                try:
                    return (str(value) == target_s) is equal
                except _CAUGHT:
                    return False
            except OverflowError:
                return False
            return test(a, b)

        return numeric_eq

    def numeric(value: Any) -> bool:
        try:
            a = float(value)
        except _CAUGHT:
            return False
        return test(a, b)

    return numeric


def _compile_string_equality(op: str, target: Any) -> Test:
    """``==``/``!=`` against a target ``float()`` rejects: ``_compare`` ends up comparing
    ``str()`` forms unless ``float(value)`` overflows first."""
    try:
        target_s = str(target)
    except _CAUGHT:
        return _generic(op, target)
    equal = op == "=="

    def string_eq(value: Any) -> bool:
        try:
            float(value)
        except (ValueError, TypeError):
            pass
        except OverflowError:
            return False
        try:
            return (str(value) == target_s) is equal
        except _CAUGHT:
            return False

    return string_eq

"""Hypothesis strategies: rules in the format of 2.1 (``ir_version: 2``) and events for them.

:func:`rules_2_1` draws documents that 2.1 could have stored: most are valid 2.1 rules, some carry
literals that 2.1 accepted and 3.0 refuses (text or booleans on numeric operators), so a test sees
both outcomes of :func:`patternstudio.ir.upgrade`. :func:`events_for` draws events that touch the
fields and streams the rule reads.
"""

from __future__ import annotations

from typing import Any

from hypothesis import strategies as st

Json = dict[str, Any]

FIELDS = ("value", "status", "count")
STREAMS = ("default", "other")
AGGS = ("avg", "sum", "max", "min", "count", "rate", "delta", "first", "last", "distinct_count")
NUMERIC_OPS = (">", ">=", "<", "<=")

numbers = st.one_of(st.integers(-100, 100), st.floats(-100, 100, allow_nan=False))
texts = st.sampled_from(["warn", "error", "ok", "75", ""])
# Mostly numbers; now and then a literal that 2.1 accepted on a numeric operator and 3.0 refuses.
numeric_literals = st.one_of(numbers, numbers, numbers, texts, st.booleans(), st.none())


@st.composite
def _cmp(draw: st.DrawFn, aliases: tuple[str, ...] = ()) -> Json:
    field = draw(st.sampled_from(FIELDS))
    op = draw(st.sampled_from([*NUMERIC_OPS, "==", "!=", "between", "in", "contains", "exists"]))
    value: Any
    if op in NUMERIC_OPS:
        if aliases and draw(st.booleans()):
            value = {"ref": f"{draw(st.sampled_from(aliases))}.{field}"}
        else:
            value = draw(numeric_literals)
    elif op == "between":
        low, high = sorted([draw(numbers), draw(numbers)])
        value = draw(st.sampled_from([[low, high], [str(low), high]]))
    elif op == "in":
        value = draw(st.lists(st.one_of(numbers, texts), max_size=3))
    elif op in ("==", "!="):
        value = draw(st.one_of(numbers, texts, st.booleans()))
    elif op == "contains":
        value = draw(texts)
    else:
        value = None
    return {"kind": "cmp", "field": field, "op": op, "value": value}


def _predicate(aliases: tuple[str, ...] = ()) -> st.SearchStrategy[Json]:
    leaf = _cmp(aliases)
    return st.recursive(
        leaf,
        lambda inner: st.one_of(
            st.builds(
                lambda items: {"kind": "and", "items": items},
                st.lists(inner, min_size=1, max_size=2),
            ),
            st.builds(
                lambda items: {"kind": "or", "items": items},
                st.lists(inner, min_size=1, max_size=2),
            ),
            st.builds(lambda item: {"kind": "not", "item": item}, inner),
        ),
        max_leaves=3,
    )


@st.composite
def _event(draw: st.DrawFn) -> Json:
    node: Json = {"kind": "event", "stream": draw(st.sampled_from(STREAMS))}
    if draw(st.booleans()):
        node["where"] = draw(_predicate())
    return node


@st.composite
def _window(draw: st.DrawFn) -> Json:
    kind = draw(st.sampled_from(["tumbling", "sliding", "session"]))
    size = draw(st.sampled_from([1000, 5000, 60000]))
    spec = {"type": kind, "gap_ms" if kind == "session" else "size_ms": size}
    op = draw(st.sampled_from([*NUMERIC_OPS, "==", "between"]))
    if op == "between":
        low, high = sorted([draw(numbers), draw(numbers)])
        value: Any = [low, high]
    elif op == "==":
        value = draw(numbers)
    else:
        value = draw(numeric_literals)
    node: Json = {
        "kind": "window",
        "stream": draw(st.sampled_from(STREAMS)),
        "window": spec,
        "field": draw(st.sampled_from(FIELDS)),
        "agg": draw(st.sampled_from(AGGS)),
        "op": op,
        "value": value,
    }
    if draw(st.booleans()):
        node["where"] = draw(_predicate())
    return node


@st.composite
def _quantifier(draw: st.DrawFn) -> Json | None:
    shape = draw(st.sampled_from(["none", "one", "range", "unbounded", "optional"]))
    if shape == "none":
        return None
    if shape == "one":
        return {}
    if shape == "optional":
        return {"min": 0, "max": 1}
    low = draw(st.integers(0, 3))
    if shape == "unbounded":
        q: Json = {"min": low, "max": None, "greedy": draw(st.booleans())}
        if draw(st.booleans()):
            q["until"] = draw(_cmp())
        return q
    return {"min": low, "max": low + draw(st.integers(1, 3))}


@st.composite
def _sequence(draw: st.DrawFn) -> Json:
    count = draw(st.integers(1, 3))
    steps: list[Json] = []
    aliases: list[str] = []
    for i in range(count):
        forbidden = i > 0 and draw(st.integers(0, 4)) == 0
        event: Json = {"kind": "event", "stream": draw(st.sampled_from(STREAMS))}
        event["where"] = draw(_predicate(tuple(aliases)))
        step: Json = {"event": event}
        if forbidden:
            step["mode"] = "not"
        else:
            alias = f"s{i}"
            event["alias"] = alias
            aliases.append(alias)
            quantifier = draw(_quantifier())
            if quantifier is not None:
                step["quantifier"] = quantifier
            step["contiguity"] = draw(st.sampled_from(["strict", "relaxed", "any"]))
        steps.append(step)
    within = draw(st.sampled_from([None, 1000, 60000]))
    if steps[-1].get("mode") == "not" and within is None:
        within = 10000
    return {"kind": "sequence", "steps": steps, "within_ms": within}


def _pattern() -> st.SearchStrategy[Json]:
    single = st.one_of(_event(), _window(), _sequence())

    @st.composite
    def group(draw: st.DrawFn) -> Json:
        kind = draw(st.sampled_from(["all_of", "any_of"]))
        items = [draw(_event()), draw(_window())]
        node: Json = {"kind": kind, "items": items}
        if kind == "all_of":
            node["within_ms"] = draw(st.sampled_from([None, 30000]))
        return node

    return st.one_of(single, single, group())


@st.composite
def rules_2_1(draw: st.DrawFn) -> Json:
    """A rule document as 2.1 wrote it: ``ir_version: 2``, ``output`` absent, ``None`` or ``{}``."""
    doc: Json = {
        "ir_version": 2,
        "id": draw(st.sampled_from(["r1", "hot", "fraud-2"])),
        "name": "generated",
        "pattern": draw(_pattern()),
    }
    if draw(st.booleans()):
        doc["severity"] = draw(st.sampled_from(["info", "warning", "critical"]))
    if draw(st.booleans()):
        doc["partition_by"] = ["sensor_id"]
    if draw(st.booleans()):
        doc["time_semantics"] = "event"
        doc["allowed_lateness_ms"] = draw(st.sampled_from([0, 500]))
    if draw(st.booleans()):
        doc["skip"] = draw(st.sampled_from(["no_skip", "skip_past_last", "skip_to_next"]))
    if draw(st.booleans()):
        doc["cooldown_ms"] = draw(st.sampled_from([0, 1000]))
    output = draw(st.sampled_from(["absent", "none", "empty"]))
    if output != "absent":
        doc["output"] = None if output == "none" else {}
    return doc


def _streams(node: Any) -> set[str]:
    if not isinstance(node, dict):
        return set()
    found = {node["stream"]} if isinstance(node.get("stream"), str) else set()
    for key in ("items", "steps"):
        for item in node.get(key) or []:
            found |= _streams(item)
    if isinstance(node.get("event"), dict):
        found |= _streams(node["event"])
    return found


@st.composite
def events_for(draw: st.DrawFn, rule: Json) -> list[Json]:
    """Events for ``rule``, in time order: ``{"stream", "ts_ms", "event"}``, where ``event`` holds
    ``sensor_id`` and some of :data:`FIELDS` with numbers, texts, booleans or nothing."""
    streams = sorted(_streams(rule.get("pattern"))) or ["default"]
    count = draw(st.integers(0, 12))
    ts = 0
    out: list[Json] = []
    for _ in range(count):
        ts += draw(st.sampled_from([0, 1, 250, 999, 1000, 5000, 61000]))
        event: Json = {"sensor_id": draw(st.sampled_from(["s1", "s2"]))}
        for field in FIELDS:
            if draw(st.integers(0, 3)):
                event[field] = draw(st.one_of(numbers, numbers, texts, st.booleans()))
        out.append({"stream": draw(st.sampled_from(streams)), "ts_ms": ts, "event": event})
    return out

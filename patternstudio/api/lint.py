"""Non-fatal checks: for ``/v2/rules/validate`` backend warnings and fields absent from streams,
for ``/v2/dry-run`` what the sample events suggest (:func:`sample_lint`)."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from patternstudio.api.backend import Backend
from patternstudio.api.streams import StreamRegistry, StreamSchema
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
    Ref,
    Rule,
    SequenceNode,
    WindowNode,
)
from patternstudio.runtime.decode import TIMESTAMP_FIELD, DecodeError, event_timestamp

MAX_WARNINGS = 50
MAX_WARNING_LEN = 160
EVENT_TIME_SUGGESTED = (
    "the sample events carry a timestamp, but the rule runs in processing time: with "
    'time_semantics "event" it follows the time written in the events, not the time they arrive'
)


def _aliases(node: PatternNode, out: dict[str, str]) -> None:
    if isinstance(node, EventNode):
        if node.alias:
            out[node.alias] = node.stream
    elif isinstance(node, SequenceNode):
        for step in node.steps:
            _aliases(step.event, out)
    elif isinstance(node, (AllOf, AnyOf)):
        for item in node.items:
            _aliases(item, out)


def rule_streams(rule: Rule) -> frozenset[str]:
    """The streams whose events ``rule`` looks at."""
    out: set[str] = set()
    nodes: list[PatternNode] = [rule.pattern]
    while nodes:
        node = nodes.pop()
        if isinstance(node, (EventNode, WindowNode)):
            out.add(node.stream)
        elif isinstance(node, SequenceNode):
            out.update(step.event.stream for step in node.steps)
        elif isinstance(node, (AllOf, AnyOf)):
            nodes.extend(node.items)
    return frozenset(out)


def shortest_within_ms(rule: Rule) -> int | None:
    """The shortest ``within_ms`` in ``rule``; ``None`` if it has none."""
    found: list[int] = []
    nodes: list[PatternNode] = [rule.pattern]
    while nodes:
        node = nodes.pop()
        if isinstance(node, (SequenceNode, AllOf)) and node.within_ms is not None:
            found.append(node.within_ms)
        if isinstance(node, (AllOf, AnyOf)):
            nodes.extend(node.items)
    return min(found, default=None)


class _Linter:
    def __init__(self, streams: StreamRegistry, aliases: dict[str, str]) -> None:
        self.streams = streams
        self.aliases = aliases
        self.cache: dict[str, StreamSchema | None] = {}
        self.warnings: list[str] = []
        self._seen: set[str] = set()

    def check(self, stream: str, name: str) -> None:
        if stream not in self.cache:
            self.cache[stream] = self.streams.get(stream)
        schema = self.cache[stream]
        if schema is not None and name not in schema.fields:
            msg = f"field {name!r} is not declared in registered stream {stream!r}"
            if len(msg) > MAX_WARNING_LEN:
                msg = msg[: MAX_WARNING_LEN - 3] + "..."
            if msg not in self._seen and len(self.warnings) < MAX_WARNINGS:
                self._seen.add(msg)
                self.warnings.append(msg)

    def pred(self, p: Predicate | None, stream: str) -> None:
        if p is None:
            return
        if isinstance(p, Cmp):
            self.check(stream, p.field)
            if isinstance(p.value, Ref):
                alias, _, fld = p.value.ref.partition(".")
                if alias in self.aliases and fld:
                    self.check(self.aliases[alias], fld)
        elif isinstance(p, (And, Or)):
            for item in p.items:
                self.pred(item, stream)
        elif isinstance(p, Not):
            self.pred(p.item, stream)

    def node(self, n: PatternNode) -> None:
        if isinstance(n, EventNode):
            self.pred(n.where, n.stream)
        elif isinstance(n, SequenceNode):
            for step in n.steps:
                self.pred(step.event.where, step.event.stream)
                if step.quantifier is not None:
                    self.pred(step.quantifier.until, step.event.stream)
        elif isinstance(n, WindowNode):
            self.pred(n.where, n.stream)
            if n.agg != "count":
                self.check(n.stream, n.field)
        elif isinstance(n, (AllOf, AnyOf)):
            for item in n.items:
                self.node(item)


def rule_warnings(rule: Rule, streams: StreamRegistry, backend: Backend) -> list[str]:
    """Every warning of ``rule``, those of ``backend`` first, at most :data:`MAX_WARNINGS`."""
    return (backend.rule_warnings(rule) + stream_warnings(rule, streams))[:MAX_WARNINGS]


def sample_lint(rule: Rule, events: Sequence[Any]) -> list[dict[str, str]]:
    """What the sample events of a dry-run suggest for ``rule``, as ``{"code", "message"}``.

    ``event_time_suggested``: the rule keeps state in processing time (the default), so it follows
    the time at which each event arrives, while an event carries a valid ``timestamp``. A rule of
    one event without cooldown keeps no state: time does not change what it matches."""
    if rule.time_semantics == "event" or (
        isinstance(rule.pattern, EventNode) and rule.cooldown_ms == 0
    ):
        return []
    for event in events:
        if isinstance(event, dict) and TIMESTAMP_FIELD in event:
            try:
                event_timestamp(event, 0)
            except DecodeError:
                continue
            return [{"code": "event_time_suggested", "message": EVENT_TIME_SUGGESTED}]
    return []


def stream_warnings(rule: Rule, streams: StreamRegistry) -> list[str]:
    aliases: dict[str, str] = {}
    _aliases(rule.pattern, aliases)
    linter = _Linter(streams, aliases)
    linter.node(rule.pattern)
    return linter.warnings

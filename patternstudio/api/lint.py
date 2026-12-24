"""Non-fatal checks for ``/v2/rules/validate``: event-time rules, fields absent from streams."""

from __future__ import annotations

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

MAX_WARNINGS = 50
MAX_WARNING_LEN = 160
EVENT_TIME_WARNING = (
    "event-time rule: the embedded API uses a processing-time watermark and drops late events; "
    "dry-run does not show this. Use a worker with event-time watermarks"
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


def rule_warnings(rule: Rule, streams: StreamRegistry) -> list[str]:
    """Every warning of ``rule``, at most :data:`MAX_WARNINGS`."""
    out = [EVENT_TIME_WARNING] if rule.time_semantics == "event" else []
    return (out + stream_warnings(rule, streams))[:MAX_WARNINGS]


def stream_warnings(rule: Rule, streams: StreamRegistry) -> list[str]:
    aliases: dict[str, str] = {}
    _aliases(rule.pattern, aliases)
    linter = _Linter(streams, aliases)
    linter.node(rule.pattern)
    return linter.warnings

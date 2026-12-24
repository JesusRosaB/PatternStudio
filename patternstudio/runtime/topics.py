"""Which rules a worker can answer, given the topics it consumes.

A worker keeps one engine per ``(topic, partition)``, so events of different topics never meet in
the state of a rule. A pattern part that needs them together (a sequence, a window, an ``all_of``,
the cooldown of a rule) would silently miss its matches, and an absence would fire although the
cancelling event arrived. :func:`split_reason` finds such rules, and the worker rejects them.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping

from patternstudio.ir.models import AllOf, AnyOf, PatternNode, Rule, SequenceNode


def _streams(node: PatternNode) -> frozenset[str]:
    if isinstance(node, SequenceNode):
        return frozenset(step.event.stream for step in node.steps)
    if isinstance(node, (AllOf, AnyOf)):
        return frozenset[str]().union(*map(_streams, node.items))
    return frozenset({node.stream})


def _joined(node: PatternNode) -> Iterator[frozenset[str]]:
    """The sets of streams whose events must share one state."""
    if isinstance(node, AnyOf):  # its branches are independent
        for item in node.items:
            yield from _joined(item)
    elif node.kind != "event":
        yield _streams(node)


def split_streams(rule: Rule) -> list[str]:
    """The streams of the first part of ``rule`` that needs several of them together, or ``[]``.

    A topic feeds exactly one stream, so no worker, whatever it consumes, can run such a rule.
    """
    return next((sorted(s) for s in _joined(rule.pattern) if len(s) > 1), [])


def split_reason(rule: Rule, topics: Mapping[str, str]) -> str | None:
    """Why ``rule`` cannot work with ``topics`` (``topic -> stream``), or ``None``.

    Refused: a stateful part whose streams come from more than one topic (one stream fed by two
    topics included), or only some of whose streams are fed. A part none of whose streams is fed is
    left alone: it never sees an event here, and the rules topic may serve other workers.
    """
    fed: dict[str, list[str]] = {}
    for topic, stream in sorted(topics.items()):
        fed.setdefault(stream, []).append(topic)

    def sources(streams: frozenset[str]) -> list[str]:
        return [topic for stream in sorted(streams) for topic in fed.get(stream, [])]

    groups = list(_joined(rule.pattern))
    if rule.cooldown_ms > 0:
        groups.append(frozenset(s for s in _streams(rule.pattern) if s in fed))
    for streams in groups:
        found = sources(streams)
        if len(found) > 1:
            return (
                f"the rule needs the events of topics {', '.join(map(repr, found))} together, but "
                "a worker matches each topic separately: publish them to one topic (one stream) "
                "and tell them apart by a field"
            )
        missing = sorted(streams - fed.keys())
        if found and missing:
            return (
                f"the rule needs stream {', '.join(map(repr, missing))} next to topic "
                f"{found[0]!r}, but no topic of this worker feeds it: publish both kinds of "
                "events to one topic (one stream) and tell them apart by a field"
            )
    return None

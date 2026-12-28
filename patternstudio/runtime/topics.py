"""Which rules a worker can answer, given the topics it consumes.

A worker keeps one engine per ``(topic, partition)``, so events of different topics never meet in
the state of a rule. A pattern part that needs them together (a sequence, a window, an ``all_of``,
the cooldown of a rule) would silently miss its matches, and an absence would fire although the
cancelling event arrived. :func:`split_reason` finds such rules, and the worker rejects them.

A topic of ``topics`` feeds exactly one stream. A shared topic holds many streams, each named by
its records (:mod:`patternstudio.runtime.streams`), so all of them meet in one engine. A stream
that ``topics`` names comes from there, and also from a shared topic whose default stream it is
(records without a name); every other stream may be in any shared topic, unless no record can
name it (:func:`unnamable_streams`): its events never come, and their absence would always alert.
"""

from __future__ import annotations

from collections.abc import Collection, Iterator, Mapping

from patternstudio.ir.models import AllOf, AnyOf, PatternNode, Rule, SequenceNode
from patternstudio.runtime.streams import STREAM_NAME_RE, SharedTopic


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


def split_streams(rule: Rule, *, shared: bool = False) -> list[str]:
    """The streams of the first part of ``rule`` that needs several of them together, or ``[]``.

    A topic feeds exactly one stream, so no worker, whatever it consumes, can run such a rule.
    ``shared``: all the streams are in one shared topic, so no part is split.
    """
    if shared:
        return []
    return next((sorted(s) for s in _joined(rule.pattern) if len(s) > 1), [])


def unnamable_streams(rule: Rule, fed: Collection[str] = ()) -> list[str]:
    """The streams of ``rule`` that no record of a shared topic can name, because the name is not
    valid (``STREAM_NAME_RE``). ``fed``: streams with a topic of their own, whose names are free."""
    return sorted(
        s for s in _streams(rule.pattern) if s not in fed and STREAM_NAME_RE.fullmatch(s) is None
    )


def split_reason(
    rule: Rule,
    topics: Mapping[str, str],
    shared: Mapping[str, SharedTopic] | None = None,
) -> str | None:
    """Why ``rule`` cannot work with ``topics`` (``topic -> stream``) and the ``shared`` topics,
    or ``None``.

    Refused: a stateful part whose streams come from more than one topic (one stream fed by two
    topics, or by two shared topics, included), or only some of whose streams are fed. A part
    none of whose streams is fed is left alone: it never sees an event here, and the rules topic may
    serve other workers. With a shared topic, also refused: a rule with a stream that no record can
    name (:func:`unnamable_streams`).
    """
    shared = shared or {}
    if shared:
        unnamable = unnamable_streams(rule, set(topics.values()))
        if unnamable:
            return (
                f"no record can name stream {', '.join(map(repr, unnamable))}, so its events never "
                f"come: a stream name must match {STREAM_NAME_RE.pattern}"
            )
    fed: dict[str, list[str]] = {}
    for topic, stream in sorted(topics.items()):
        fed.setdefault(stream, []).append(topic)

    def sources(streams: frozenset[str]) -> list[str]:
        found = [topic for stream in sorted(streams) for topic in fed.get(stream, [])]
        unnamed = bool(streams - fed.keys())  # such a stream may be in any shared topic
        found += [t for t in sorted(shared) if unnamed or shared[t].default in streams]
        return list(dict.fromkeys(found))

    groups = list(_joined(rule.pattern))
    if rule.cooldown_ms > 0:
        groups.append(frozenset(s for s in _streams(rule.pattern) if shared or s in fed))
    for streams in groups:
        found = sources(streams)
        if len(found) > 1:
            if len(shared.keys() & set(found)) > 1:
                advice = (
                    "this worker may consume only one shared topic for this rule, because each "
                    "of them may hold these streams"
                )
            elif shared:
                advice = (
                    "publish them to one shared topic, each record with the name of its stream, "
                    "and feed none of these streams from another topic"
                )
            else:
                advice = "publish them to one topic (one stream) and tell them apart by a field"
            return (
                f"the rule needs the events of topics {', '.join(map(repr, found))} together, but "
                f"a worker matches each topic separately: {advice}"
            )
        missing = [] if shared else sorted(streams - fed.keys())
        if found and missing:
            return (
                f"the rule needs stream {', '.join(map(repr, missing))} next to topic "
                f"{found[0]!r}, but no topic of this worker feeds it: publish both kinds of "
                "events to one topic (one stream) and tell them apart by a field"
            )
    return None

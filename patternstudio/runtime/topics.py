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

A rule that needs the events of several topics, or another key, can get a route instead (R28): the
routers copy its events into a routed topic, a shared topic keyed by its ``partition_by``, and a
worker with ``--routed-events`` runs it there and nowhere else (:class:`RoutedTopics`).
"""

from __future__ import annotations

from collections.abc import Collection, Iterator, Mapping
from typing import TYPE_CHECKING, Protocol

from patternstudio.ir.models import AllOf, AnyOf, PatternNode, Rule, SequenceNode
from patternstudio.runtime.streams import STREAM_NAME_RE, SharedTopic

if TYPE_CHECKING:
    from patternstudio.api.config_records import Meta, Route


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


class RouteSource(Protocol):
    """What :class:`RoutedTopics` follows: a
    :class:`~patternstudio.runtime.router.RouteTable` kept up to date by its follower."""

    def active(self) -> tuple[Mapping[str, Route], Mapping[tuple[str, str], int], Meta | None]: ...


class RoutedTopics:
    """What a worker with ``--routed-events`` reads (R28): the routed topics of the routes of the
    config topic, and where each rule runs.

    **Where a rule runs** follows from the rule and ``["meta"]`` alone, as the API decides whether a
    rule needs a route (:func:`~patternstudio.api.config_records.meta_route_need`): a rule that
    needs one runs on the partitions of its routed topic and on no other partition, so it never sees
    an event twice, once in its source and once as a copy; every other rule runs on the events
    topics and never on a routed topic, which holds copies. The route records are not asked: the
    rules topic and the config topic are read apart, and the one may be ahead of the other, but a
    version of a rule and ``["meta"]`` give the same answer in every worker. Without ``["meta"]``
    no rule is routed.

    **The routed topics** to read are those of the routes (:attr:`topics`): a topic is joined when
    its first route is written and left when its route is removed. Each is a shared topic whose
    records name their stream (the router writes ``patternstudio-stream`` into every copy).

    :meth:`refresh` on the thread of the worker; the source is read by the follower's thread."""

    def __init__(self, source: RouteSource) -> None:
        self._source = source
        self._meta: Meta | None = None
        self._topics: frozenset[str] = frozenset()
        self._sources: dict[str, tuple[str, ...]] = {}

    @property
    def topics(self) -> frozenset[str]:
        """The routed topics of the routes, as of the last :meth:`refresh`."""
        return self._topics

    @property
    def meta(self) -> Meta | None:
        return self._meta

    def refresh(self) -> tuple[bool, bool]:
        """Take the routes and ``["meta"]`` of now; whether the topics changed, and whether
        ``["meta"]`` did (then a rule may run elsewhere)."""
        routes, _, meta = self._source.active()
        topics = frozenset(routes) if meta is not None else frozenset()
        changed = (topics != self._topics, meta != self._meta)
        self._topics, self._meta = topics, meta
        self._sources = {t: tuple(sorted(r.sources)) for t, r in routes.items()}
        return changed

    def sources(self, topic: str) -> tuple[str, ...]:
        """The source topics of the route of a routed topic, as of the last :meth:`refresh`; none
        once its route is gone."""
        return self._sources.get(topic, ())

    def home(self, rule: Rule) -> str | None:
        """The routed topic on whose partitions ``rule`` runs, or ``None``: the events topics."""
        if self._meta is None:
            return None
        from patternstudio.api.config_records import meta_route_need  # imports this module

        need = meta_route_need(rule, self._meta)
        return None if need is None else need[0]

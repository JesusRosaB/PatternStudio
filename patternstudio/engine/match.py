"""Match results produced by the engine."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass, field
from functools import cached_property
from typing import Any

Bindings = dict[str, list[dict[str, Any]]]
"""Alias -> events bound under that alias (in arrival order)."""

EventTs = dict[str, list[int]]
"""Alias -> timestamps (ms) of the events bound under that alias, parallel to ``Bindings``."""

EventId = str | int | None
"""Caller-given identity of one event (``Engine.on_event(..., event_id=...)``), e.g. a Kafka
``topic:partition:offset``; ``None`` when the caller gave none."""

EventIds = dict[str, list[EventId]]
"""Alias -> ids of the events bound under that alias, parallel to ``EventTs``. A list may be
shorter than its ``EventTs`` list (or the alias missing): the missing positions are ``None``."""


@dataclass(frozen=True)
class RawMatch:
    """What a :class:`~patternstudio.engine.matcher.Matcher` emits.

    It carries no rule/partition identity; the engine turns it into a :class:`Match`
    (adding rule metadata, partition key, cooldown filtering and ``match_id``). Matchers read
    the id of the event being offered from ``MatchContext.event_id`` and record it in
    ``event_ids``; a matcher that leaves ``event_ids`` empty yields ``None`` ids.
    """

    ts_ms: int
    events: Bindings
    event_ts: EventTs
    details: dict[str, Any] = field(default_factory=dict)
    event_ids: EventIds = field(default_factory=dict)


@dataclass(frozen=True)
class Match:
    """One match of a rule. Immutable; ``match_id`` is computed on first read and cached.

    ``event_ids`` holds the caller-given ``event_id`` of every bound event (``None`` where the
    caller gave none), flattened in ``event_ts`` order: alias by alias, then arrival order.
    """

    rule_id: str
    rule_name: str
    severity: str
    ts_ms: int
    partition_key: tuple[Any, ...]
    events: Bindings
    details: dict[str, Any]
    event_ts: EventTs = field(default_factory=dict)
    event_ids: tuple[EventId, ...] = ()

    @cached_property
    def match_id(self) -> str:
        """Deterministic id (see :func:`make_match_id`); computed lazily, then cached.

        ``cached_property`` stores the value in the instance ``__dict__`` without going
        through the frozen ``__setattr__``; assigning ``match_id`` still raises. It is not a
        dataclass field, so equality and ``repr`` are those of the fields it derives from.
        """
        return make_match_id(self.rule_id, self.partition_key, self.event_ts, self.event_ids)


def flat_event_ids(event_ts: EventTs, event_ids: EventIds) -> tuple[EventId, ...]:
    """``event_ids`` flattened in ``event_ts`` order, ``None`` where an id is missing."""
    if not event_ids:
        return (None,) * sum(len(ts) for ts in event_ts.values())
    out: list[EventId] = []
    for alias, ts in event_ts.items():
        ids: Sequence[EventId] = event_ids.get(alias, ())
        n = len(ids)
        out.extend(ids[i] if i < n else None for i in range(len(ts)))
    return tuple(out)


def _canonical_part(value: Any) -> Any:
    # 1 and 1.0 (and -0.0 / 0) share a partition (Python equality): hash them equally
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return value


def _id_sort_key(event_id: EventId) -> str:
    return json.dumps(event_id)


def make_match_id(
    rule_id: str,
    partition_key: tuple[Any, ...],
    event_ts: EventTs,
    event_ids: tuple[EventId, ...] = (),
) -> str:
    """Deterministic id: sha1 of ``rule_id|canonical partition key|ids``.

    * The partition key is ``repr`` of the key with integral floats as ints (``1.0`` -> ``1``),
      so ``1`` and ``1.0`` (one partition) give one id; other values keep their ``repr``.
    * ``ids`` are the bound events' ``event_ids`` when **every** one is given (not ``None``):
      ``"ids=" + JSON list`` sorted by each id's JSON text (``1`` and ``"1"`` differ).
      Otherwise they are the sorted timestamps of the bound events, so two matches of the
      same rule and partition binding events of the same milliseconds collide: callers that
      need dedup must pass ``event_id`` (e.g. a Kafka ``topic:partition:offset``).

    Without ``event_ids`` (and for keys without integral floats) the value is the Plan 1 one.
    Deterministic across processes (no ``hash()``/``id()``).
    """
    key = partition_key
    if any(isinstance(p, float) for p in key):
        key = tuple(_canonical_part(p) for p in key)
    if event_ids and all(i is not None for i in event_ids):
        ids = "ids=" + json.dumps(sorted(event_ids, key=_id_sort_key))
    else:
        ids = str(sorted(t for values in event_ts.values() for t in values))
    raw = f"{rule_id}|{key!r}|{ids}"
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()

"""Match results produced by the engine."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass, field
from functools import cached_property
from typing import Any, cast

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

    ``branch`` names the ``any_of`` branches that produced the match (``""`` for none), so two
    branches satisfied by the same events give two ``match_id`` values. The close of a window
    names its end there (``close@<end>``), so each close has an id of its own.
    """

    ts_ms: int
    events: Bindings
    event_ts: EventTs
    details: dict[str, Any] = field(default_factory=dict)
    event_ids: EventIds = field(default_factory=dict)
    branch: str = ""


@dataclass(frozen=True)
class Match:
    """One match of a rule; ``match_id`` is computed on first read and cached.

    ``event_ids`` holds the caller-given ``event_id`` of every bound event (``None`` where the
    caller gave none), flattened in ``event_ts`` order: alias by alias, then arrival order.

    **Shallow immutability only.** The dataclass is frozen (fields cannot be reassigned), but
    ``events``, ``details`` and ``event_ts`` are ordinary mutable dicts/lists shared with
    the engine's output. Do not mutate them: in particular, changing ``event_ts`` before the
    first read of ``match_id`` changes the id that is then computed (and cached). Freezing
    ``event_ts`` is a deferred item (spec section 9.1).

    **``match_id`` is not a dataclass field** (since Plan 2 Task 6 it is a cached property):
    ``dataclasses.fields()``/``asdict()``/``astuple()`` omit it, it is not part of ``==`` or
    ``repr``, and it is no longer a ``Match(...)`` constructor argument. Serializers that
    need it must add it explicitly, e.g. ``{**dataclasses.asdict(m), "match_id": m.match_id}``.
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
    branch: str = ""  # path of the any_of branches that matched, part of ``match_id``

    @cached_property
    def match_id(self) -> str:
        """Deterministic id (see :func:`make_match_id`); computed lazily, then cached.

        ``cached_property`` stores the value in the instance ``__dict__`` without going
        through the frozen ``__setattr__``; assigning ``match_id`` still raises. It is not a
        dataclass field, so equality and ``repr`` are those of the fields it derives from.
        """
        return make_match_id(
            self.rule_id, self.partition_key, self.event_ts, self.event_ids, self.branch
        )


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


_json_str = json.encoder.encode_basestring_ascii  # what ``json.dumps`` uses for a str


def _ids_json(event_ids: tuple[EventId, ...]) -> str:
    """``json.dumps(sorted(event_ids, key=json.dumps))`` with a fast path for exact str/int.

    For an exact ``str`` the JSON text is ``encode_basestring_ascii`` (what ``json.dumps``
    calls, ``ensure_ascii=True``); for an exact ``int`` it is ``int.__repr__``. Sorting the
    texts equals sorting the ids by their text (equal texts are identical strings, so the
    stable order of ties does not matter), and ``json.dumps`` of a list joins the element
    texts with ``", "``. Any other type takes the general expression.
    """
    texts: list[str] = []
    for i in event_ids:
        t = type(i)
        if t is str:
            texts.append(_json_str(cast(str, i)))
        elif t is int:
            texts.append(repr(i))
        else:
            return json.dumps(sorted(event_ids, key=_id_sort_key))
    texts.sort()
    return "[" + ", ".join(texts) + "]"


def make_match_id(
    rule_id: str,
    partition_key: tuple[Any, ...],
    event_ts: EventTs,
    event_ids: tuple[EventId, ...] = (),
    branch: str = "",
) -> str:
    """Deterministic id: sha1 of ``rule_id|canonical partition key|ids[|branch=path]``.

    * The partition key is ``repr`` of the key with integral floats as ints (``1.0`` -> ``1``),
      so ``1`` and ``1.0`` (one partition) give one id; other values keep their ``repr``.
    * ``ids`` are the bound events' ``event_ids`` when **every** one is given (not ``None``):
      ``"ids=" + JSON list`` sorted by each id's JSON text (``1`` and ``"1"`` differ).
      Otherwise they are the sorted timestamps of the bound events, so two matches of the
      same rule and partition binding events of the same milliseconds collide: callers that
      need dedup must pass ``event_id`` (e.g. a Kafka ``topic:partition:offset``).
    * ``branch`` is hashed only when not empty (matches of ``any_of``): branches satisfied by
      the same event are different matches. Ids of other patterns do not depend on it.

    Without ``event_ids`` (and for keys without integral floats) the value is the Plan 1 one.
    Deterministic across processes (no ``hash()``/``id()``).

    Written for the hot path (it runs once per emitted match that is read): plain loops
    instead of generator expressions and a JSON fast path for exact ``str``/``int`` ids
    (``_ids_json``). The output is exactly that of the plain formulation, pinned by a
    differential test against it (``tests/unit/engine/test_match_id_fast.py``).
    """
    key = partition_key
    for part in key:
        if isinstance(part, float):
            key = tuple(_canonical_part(p) for p in key)
            break
    given = bool(event_ids)
    for i in event_ids:
        if i is None:
            given = False
            break
    if given:
        ids = "ids=" + _ids_json(event_ids)
    elif len(event_ts) == 1:
        values = next(iter(event_ts.values()))
        if type(values) is list and len(values) == 1:
            ids = f"[{values[0]!r}]"  # str() of a one-element list
        else:
            ids = str(sorted(values))
    else:
        flat: list[Any] = []
        for values in event_ts.values():
            flat.extend(values)
        ids = str(sorted(flat))
    raw = f"{rule_id}|{key!r}|{ids}"
    if branch:
        raw += f"|branch={branch}"
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()

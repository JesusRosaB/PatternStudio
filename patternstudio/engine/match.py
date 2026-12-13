"""Match results produced by the engine."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Any

Bindings = dict[str, list[dict[str, Any]]]
"""Alias -> events bound under that alias (in arrival order)."""

EventTs = dict[str, list[int]]
"""Alias -> timestamps (ms) of the events bound under that alias, parallel to ``Bindings``."""


@dataclass(frozen=True)
class RawMatch:
    """What a :class:`~patternstudio.engine.matcher.Matcher` emits.

    It carries no rule/partition identity; the engine turns it into a :class:`Match`
    (adding rule metadata, partition key, cooldown filtering and ``match_id``).
    """

    ts_ms: int
    events: Bindings
    event_ts: EventTs
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Match:
    rule_id: str
    rule_name: str
    severity: str
    ts_ms: int
    partition_key: tuple[Any, ...]
    events: Bindings
    details: dict[str, Any]
    match_id: str
    event_ts: EventTs = field(default_factory=dict)


def make_match_id(rule_id: str, partition_key: tuple[Any, ...], event_ts: EventTs) -> str:
    """Deterministic id: sha1 of ``rule_id|partition_key|sorted ts of bound events``."""
    ts = sorted(t for values in event_ts.values() for t in values)
    raw = f"{rule_id}|{partition_key!r}|{ts}"
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()

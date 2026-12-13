"""PatternStudio v2 matching engine (embedded, single-process core)."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from patternstudio.engine import sequence, window  # noqa: F401  (register their matchers)
from patternstudio.engine.match import Match, RawMatch, make_match_id
from patternstudio.engine.matcher import MatchContext, Matcher, build_matcher
from patternstudio.ir.models import Rule

PartitionKey = tuple[Any, ...]

SNAPSHOT_VERSION = 1

_SCALARS = (str, int, float, bool)


def normalize_key_part(value: Any) -> Any:
    """Canonical, hashable, JSON-stable form of one partition-field value.

    ``None``/str/int/float/bool are kept as-is. Anything else (list, dict, ...) becomes its
    canonical JSON text (``sort_keys``, compact separators, ``default=str``), so equal values
    share a partition regardless of dict order, and the key, ``Match.partition_key`` and
    ``match_id`` are identical before and after a JSON snapshot round trip (idempotent).
    """
    if value is None or isinstance(value, _SCALARS):
        return value
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
    except (TypeError, ValueError):  # e.g. dict with mixed-type keys, circular data
        return repr(value)


def partition_key(event: dict[str, Any], fields: list[str]) -> PartitionKey:
    return tuple(normalize_key_part(event.get(f)) for f in fields)


@dataclass
class PartitionSlot:
    """Engine-owned bookkeeping around one matcher state (one rule x one partition)."""

    state: Any
    last_seen_ts: int
    last_match_ts: int | None = None


class Engine:
    """Evaluates IR v2 rules over a stream of events.

    State layout: ``_partitions[rule_id][partition_key] -> PartitionSlot``. A rule's inner
    dict is created lazily on its first event and dropped by ``add_rule`` (upsert) and
    ``remove_rule``.
    """

    def __init__(self, state_ttl_ms: int | None = None) -> None:
        self.state_ttl_ms = state_ttl_ms
        self._rules: dict[str, Rule] = {}
        self._matchers: dict[str, Matcher[Any]] = {}
        self._partitions: dict[str, dict[PartitionKey, PartitionSlot]] = {}
        self._watermark: int | None = None
        self.stats: dict[str, int] = {
            "events": 0,
            "matches": 0,
            "late_dropped": 0,
            "evicted_partitions": 0,
        }
        # shares the ``stats`` dict object: never rebind ``self.stats`` (restore updates it)
        self._ctx = MatchContext(self.stats)

    # ------------------------------------------------------------------ rules
    def add_rule(self, rule: Rule) -> None:
        """Insert or replace ``rule``; any state of a previous version is discarded."""
        matcher = build_matcher(rule)  # raises before any mutation
        self._rules[rule.id] = rule
        self._matchers[rule.id] = matcher
        self._partitions.pop(rule.id, None)

    def remove_rule(self, rule_id: str) -> None:
        """Remove ``rule_id`` and free all its state (no-op if unknown)."""
        self._rules.pop(rule_id, None)
        self._matchers.pop(rule_id, None)
        self._partitions.pop(rule_id, None)

    def state_size(self) -> int:
        """Total number of live partition states across all rules."""
        return sum(len(parts) for parts in self._partitions.values())

    # ------------------------------------------------------------------ input
    def on_event(self, event: dict[str, Any], ts_ms: int, stream: str = "default") -> list[Match]:
        self.stats["events"] += 1
        out: list[Match] = []
        for rule_id, rule in self._rules.items():
            if not rule.enabled:
                continue
            matcher = self._matchers[rule_id]
            if stream not in matcher.streams:
                continue
            key = partition_key(event, rule.partition_by)
            parts = self._partitions.setdefault(rule_id, {})
            slot = parts.get(key)
            if slot is None:
                slot = parts[key] = PartitionSlot(matcher.new_state(), ts_ms)
            else:
                slot.last_seen_ts = max(slot.last_seen_ts, ts_ms)
            raw = matcher.on_event(slot.state, event, ts_ms, stream, self._ctx)
            out.extend(self._emit(rule, key, slot, raw))
        return out

    def on_watermark(self, ts_ms: int) -> list[Match]:
        """Advance time to ``ts_ms``.

        ``matcher.on_watermark`` is called for a slot only when ``matcher.next_deadline``
        is not None and ``<= ts_ms``. Iterates over copies so eviction (or a matcher-driven
        change) may mutate ``_partitions`` safely.
        """
        self._watermark = ts_ms if self._watermark is None else max(self._watermark, ts_ms)
        out: list[Match] = []
        for rule_id, parts in list(self._partitions.items()):
            rule = self._rules[rule_id]
            if not rule.enabled:
                continue
            matcher = self._matchers[rule_id]
            for key, slot in list(parts.items()):
                deadline = matcher.next_deadline(slot.state)
                if deadline is None or deadline > ts_ms:
                    continue
                raw = matcher.on_watermark(slot.state, ts_ms, self._ctx)
                out.extend(self._emit(rule, key, slot, raw))
        return out

    def _emit(
        self, rule: Rule, key: PartitionKey, slot: PartitionSlot, raw: list[RawMatch]
    ) -> list[Match]:
        out: list[Match] = []
        for r in raw:
            if (
                rule.cooldown_ms > 0
                and slot.last_match_ts is not None
                and r.ts_ms < slot.last_match_ts + rule.cooldown_ms
            ):
                continue
            slot.last_match_ts = r.ts_ms
            out.append(
                Match(
                    rule_id=rule.id,
                    rule_name=rule.name,
                    severity=rule.severity,
                    ts_ms=r.ts_ms,
                    partition_key=key,
                    events=r.events,
                    details=r.details,
                    match_id=make_match_id(rule.id, key, r.event_ts),
                    event_ts=r.event_ts,
                )
            )
        self.stats["matches"] += len(out)
        return out

    # --------------------------------------------------------------- snapshot
    def snapshot(self) -> dict[str, Any]:
        """JSON-serializable snapshot of rules, partition states, watermark and stats."""
        partitions: dict[str, list[dict[str, Any]]] = {}
        for rule_id, parts in self._partitions.items():
            matcher = self._matchers[rule_id]
            partitions[rule_id] = [
                {
                    "key": list(key),
                    "state": matcher.snapshot_state(slot.state),
                    "last_seen_ts": slot.last_seen_ts,
                    "last_match_ts": slot.last_match_ts,
                }
                for key, slot in parts.items()
            ]
        return {
            "version": SNAPSHOT_VERSION,
            "watermark": self._watermark,
            "stats": dict(self.stats),
            "rules": [rule.model_dump(mode="json") for rule in self._rules.values()],
            "partitions": partitions,
        }

    def restore(self, snap: dict[str, Any]) -> None:
        """Replace this engine's rules and state with those of ``snap``."""
        if snap.get("version") != SNAPSHOT_VERSION:
            raise ValueError(f"unsupported snapshot version: {snap.get('version')!r}")
        rules = [Rule.model_validate(r) for r in snap["rules"]]
        matchers = {rule.id: build_matcher(rule) for rule in rules}
        partitions: dict[str, dict[PartitionKey, PartitionSlot]] = {}
        for rule_id, entries in snap["partitions"].items():
            matcher = matchers.get(rule_id)
            if matcher is None:
                raise ValueError(f"snapshot has partitions for unknown rule {rule_id!r}")
            partitions[rule_id] = {
                tuple(normalize_key_part(p) for p in e["key"]): PartitionSlot(
                    state=matcher.restore_state(e["state"]),
                    last_seen_ts=e["last_seen_ts"],
                    last_match_ts=e["last_match_ts"],
                )
                for e in entries
            }
        self._rules = {rule.id: rule for rule in rules}
        self._matchers = matchers
        self._partitions = partitions
        self._watermark = snap["watermark"]
        self.stats.clear()  # in place: self._ctx shares this dict
        self.stats.update({k: int(v) for k, v in snap["stats"].items()})

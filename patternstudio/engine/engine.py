"""PatternStudio v2 matching engine (embedded, single-process core)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from patternstudio.engine.match import Match, RawMatch, make_match_id
from patternstudio.engine.matcher import Matcher, build_matcher
from patternstudio.ir.models import Rule

PartitionKey = tuple[Any, ...]

SNAPSHOT_VERSION = 1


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
            key: PartitionKey = tuple(event.get(f) for f in rule.partition_by)
            parts = self._partitions.setdefault(rule_id, {})
            slot = parts.get(key)
            if slot is None:
                slot = parts[key] = PartitionSlot(matcher.new_state(), ts_ms)
            else:
                slot.last_seen_ts = max(slot.last_seen_ts, ts_ms)
            raw = matcher.on_event(slot.state, event, ts_ms, stream)
            out.extend(self._emit(rule, key, slot, raw))
        return out

    def on_watermark(self, ts_ms: int) -> list[Match]:
        self._watermark = ts_ms if self._watermark is None else max(self._watermark, ts_ms)
        out: list[Match] = []
        for rule_id, parts in self._partitions.items():
            rule = self._rules[rule_id]
            if not rule.enabled:
                continue
            matcher = self._matchers[rule_id]
            for key, slot in parts.items():
                raw = matcher.on_watermark(slot.state, ts_ms)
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
            matcher = matchers[rule_id]
            partitions[rule_id] = {
                tuple(e["key"]): PartitionSlot(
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
        self.stats = {k: int(v) for k, v in snap["stats"].items()}

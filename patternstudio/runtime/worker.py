"""The worker: runs one engine per assigned log partition with hot-deployed rules.

Each :meth:`Worker.step`:

1. polls the rule feed and applies every update, in feed order, to the worker's rule set
   **and** to every partition runtime, so an upsert/delete takes effect for the next event on
   all partitions (Plan 3 review focus 3);
2. polls the source (rebalance callbacks run inside the poll: an assigned partition gets a
   fresh :class:`PartitionRuntime` built from the full current rule set and versions, a revoked
   one is dropped);
3. routes every record: ``record.topic`` maps to a stream name through
   :attr:`WorkerConfig.topics` (records of other topics are counted in
   ``metrics["unknown_topic"]`` and skipped), the value is decoded by :func:`decode_record`
   (a :class:`DecodeError` is counted in ``metrics["dead_lettered"]`` and handed to the
   optional dead-letter sink), and the event goes to the partition's engine with
   ``event_id = "<topic>:<partition>:<offset>"``; matches go to the sink in engine order.
   Every record, skipped or poisonous ones included, is consumed: the partition's
   ``next_offset`` moves past it.

**Rule versions.** The worker mirrors :meth:`PartitionRuntime.apply_rule`: an update older
than the remembered version of its ``rule_id`` is ignored, and so is a same-version tombstone
or a same-version upsert after a tombstone. A same-version upsert replaces the rule (partition
runtimes keep the state when the rule is unchanged). Replaying a compacted feed from the
beginning therefore converges to the same rule set. An update with an invalid version (not an
int ``>= 0``) or a rule the engine cannot compile is rejected (``metrics["rule_rejected"]``)
and changes nothing.

Not yet: snapshots, offset commits and recovery (Task 4), watermarks (Task 5), the complete
dead-letter path and metrics export (Task 6).
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

from patternstudio.engine.engine import Engine
from patternstudio.ir.models import Rule
from patternstudio.runtime.clock import Clock
from patternstudio.runtime.contracts import (
    Record,
    RuleFeed,
    RuleUpdate,
    Sink,
    Source,
    TopicPartition,
)
from patternstudio.runtime.decode import DecodeError, decode_record
from patternstudio.runtime.partition import PartitionRuntime
from patternstudio.runtime.sinks import DeadLetterSink
from patternstudio.runtime.snapshot import SnapshotStore
from patternstudio.runtime.watermark import WatermarkPolicy

METRIC_NAMES = (
    "records",
    "events",
    "matches",
    "rule_updates",
    "rule_rejected",
    "rule_errors",
    "dead_lettered",
    "unknown_topic",
    "partitions_assigned",
    "partitions_revoked",
)
"""Counters every worker's ``metrics`` holds (starting at 0)."""


def _positive_int(name: str, value: Any) -> None:
    if type(value) is not int or value <= 0:
        raise ValueError(f"{name} must be a positive int, got {value!r}")


@dataclass(frozen=True, eq=False)  # identity eq/hash: ``topics`` is an unhashable mapping
class WorkerConfig:
    """Static configuration of a :class:`Worker`.

    ``topics`` maps each consumed topic to the engine stream its events belong to.
    ``state_ttl_ms`` is passed to every partition engine. ``snapshot_every_events`` /
    ``snapshot_every_ms`` (checkpoint cadence, Task 4) and ``poll_max`` (records per poll) are
    positive ints. ``watermark`` is ``None`` (no watermark calls) until Task 5 adds policies.
    """

    topics: Mapping[str, str]
    state_ttl_ms: int | None = None
    snapshot_every_events: int = 1000
    snapshot_every_ms: int = 5000
    poll_max: int = 500
    watermark: WatermarkPolicy | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.topics, Mapping):
            raise TypeError(f"topics must be a mapping, got {type(self.topics).__name__}")
        topics = dict(self.topics)
        for topic, stream in topics.items():
            if not isinstance(topic, str) or not topic:
                raise ValueError(f"topic names must be non-empty str, got {topic!r}")
            if not isinstance(stream, str) or not stream:
                raise ValueError(f"stream of topic {topic!r} must be a non-empty str")
        if self.state_ttl_ms is not None:
            _positive_int("state_ttl_ms", self.state_ttl_ms)
        _positive_int("snapshot_every_events", self.snapshot_every_events)
        _positive_int("snapshot_every_ms", self.snapshot_every_ms)
        _positive_int("poll_max", self.poll_max)
        # a private copy: mutating the caller's mapping later does not reroute topics
        object.__setattr__(self, "topics", MappingProxyType(topics))


class Worker:
    """Consumes ``source``, runs one engine per assigned partition, emits matches to ``sink``.

    ``store`` and ``clock`` are kept for checkpointing and timers (Tasks 4 and 5). Rebalance
    callbacks are registered on ``source`` here; partitions already assigned get a runtime now.
    """

    def __init__(
        self,
        source: Source,
        rule_feed: RuleFeed,
        sink: Sink,
        store: SnapshotStore,
        clock: Clock,
        config: WorkerConfig,
        dead_letter: DeadLetterSink | None = None,
    ) -> None:
        self.source = source
        self.rule_feed = rule_feed
        self.sink = sink
        self.store = store
        self.clock = clock
        self.config = config
        self.dead_letter = dead_letter
        self.metrics: dict[str, int] = dict.fromkeys(METRIC_NAMES, 0)
        self._rules: dict[str, Rule] = {}
        self._versions: dict[str, int] = {}
        self._runtimes: dict[TopicPartition, PartitionRuntime] = {}
        self._rule_errors_seen: dict[TopicPartition, int] = {}
        source.on_rebalance(self._on_revoked, self._on_assigned)
        self._on_assigned(source.assign())

    # -- state views ------------------------------------------------------------------------

    @property
    def rules(self) -> dict[str, Rule]:
        """Copy of the current rule set (``rule_id -> Rule``), tombstoned ids excluded."""
        return dict(self._rules)

    @property
    def rules_version(self) -> dict[str, int]:
        """Copy of ``rule_id -> version of the last accepted update`` (tombstones included)."""
        return dict(self._versions)

    @property
    def partition_runtimes(self) -> Mapping[TopicPartition, PartitionRuntime]:
        """Read-only view of the runtimes of the currently owned partitions."""
        return MappingProxyType(self._runtimes)

    # -- rebalance --------------------------------------------------------------------------

    def _on_assigned(self, tps: set[TopicPartition]) -> None:
        for tp in sorted(tps):
            self._assign(tp)

    def _on_revoked(self, tps: set[TopicPartition]) -> None:
        for tp in sorted(tps):
            self._revoke(tp)

    def _assign(self, tp: TopicPartition) -> PartitionRuntime:
        """Create the runtime of a newly owned partition from the current rule set.

        It starts at the source's committed offset (or 0), which is where the source resumes
        reading, so no seek is needed yet; Task 4 restores snapshots here and seeks.
        """
        topic, partition = tp
        committed = self.source.committed(topic, partition)
        rt = PartitionRuntime(
            topic,
            partition,
            self._rules,
            self.config.state_ttl_ms,
            versions=self._versions,
            next_offset=0 if committed is None else committed,
        )
        self._runtimes[tp] = rt
        self._rule_errors_seen[tp] = rt.engine.stats["rule_errors"]
        self.metrics["partitions_assigned"] += 1
        return rt

    def _revoke(self, tp: TopicPartition) -> None:
        """Drop the runtime of a partition no longer owned (Task 4 checkpoints it first)."""
        if self._runtimes.pop(tp, None) is not None:
            self.metrics["partitions_revoked"] += 1
        self._rule_errors_seen.pop(tp, None)

    # -- rules ------------------------------------------------------------------------------

    def _apply_rule_update(self, update: RuleUpdate) -> None:
        rule_id, rule, version = update.rule_id, update.rule, update.version
        if isinstance(version, bool) or not isinstance(version, int) or version < 0:
            self.metrics["rule_rejected"] += 1
            return
        known = self._versions.get(rule_id)
        if known is not None and (
            version < known or (version == known and (rule is None or rule_id not in self._rules))
        ):
            return  # stale, replayed, or same-version tombstone semantics
        if rule is not None:
            try:
                Engine().add_rule(rule)  # compile check before touching any runtime
            except (ValueError, TypeError, NotImplementedError):
                self.metrics["rule_rejected"] += 1
                return
            self._rules[rule_id] = rule
        else:
            self._rules.pop(rule_id, None)
        self._versions[rule_id] = version
        for rt in self._runtimes.values():
            rt.apply_rule(update)
        self.metrics["rule_updates"] += 1

    # -- processing -------------------------------------------------------------------------

    def step(self) -> int:
        """Apply pending rule updates, poll once and process; returns records consumed."""
        for update in self.rule_feed.poll():
            self._apply_rule_update(update)
        records = self.source.poll(self.config.poll_max)
        if records:
            self._process(records)
        return len(records)

    def _process(self, records: list[Record]) -> None:
        topics = self.config.topics
        runtimes = self._runtimes
        emit = self.sink.emit
        n_records = n_events = n_matches = n_unknown = 0
        touched: set[TopicPartition] = set()
        try:
            for rec in records:
                tp = (rec.topic, rec.partition)
                rt = runtimes.get(tp)
                if rt is None:  # defensive: the source delivers assignments before records
                    rt = self._assign(tp)
                stream = topics.get(rec.topic)
                if stream is None:
                    n_unknown += 1
                else:
                    try:
                        event, ts_ms = decode_record(rec)
                    except DecodeError as exc:
                        self._dead_letter(rec, exc.reason)
                    else:
                        event_id = f"{rec.topic}:{rec.partition}:{rec.offset}"
                        touched.add(tp)
                        matches = rt.engine.on_event(event, ts_ms, stream, event_id=event_id)
                        n_events += 1
                        for m in matches:
                            emit(m)
                            n_matches += 1
                rt.next_offset = rec.offset + 1
                n_records += 1
        finally:  # counters stay exact if the sink raises mid-batch
            metrics = self.metrics
            metrics["records"] += n_records
            metrics["events"] += n_events
            metrics["matches"] += n_matches
            metrics["unknown_topic"] += n_unknown
            self._collect_rule_errors(touched)

    def _collect_rule_errors(self, tps: set[TopicPartition]) -> None:
        for tp in tps:
            rt = self._runtimes.get(tp)
            if rt is None:
                continue
            now = rt.engine.stats["rule_errors"]
            self.metrics["rule_errors"] += now - self._rule_errors_seen.get(tp, 0)
            self._rule_errors_seen[tp] = now

    def _dead_letter(self, rec: Record, reason: str) -> None:
        self.metrics["dead_lettered"] += 1
        if self.dead_letter is not None:
            self.dead_letter.put(rec, reason)

    def run(
        self,
        stop: Callable[[], bool],
        idle_sleep: Callable[[float], None] | None = None,
    ) -> None:
        """Call :meth:`step` until ``stop()`` is true; sleep ``0.01`` s after an empty step."""
        sleep = time.sleep if idle_sleep is None else idle_sleep
        while not stop():
            if self.step() == 0:
                sleep(0.01)

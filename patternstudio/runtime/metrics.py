"""Metrics export: counters and gauges, a flat snapshot and the Prometheus text format.

:class:`Metrics` is a small registry. Counters only go up (:meth:`Metrics.inc`, or
:meth:`Metrics.set_counter` to export a total kept elsewhere); gauges hold any number. Both may
carry labels. :meth:`Metrics.snapshot` returns ``{key: value}`` where the key is the bare
metric name (no prefix, no ``_total``) followed, for labelled metrics, by the labels in
Prometheus syntax (``partition_lag{topic="t",partition="0"}``).
:meth:`Metrics.render_prometheus` renders the text exposition format 0.0.4: one ``# HELP``
and one ``# TYPE`` line per family, counters named ``<prefix>_<name>_total``, gauges
``<prefix>_<name>`` (prefix ``patternstudio``). No HTTP server here: serving the text is the
job of the deployment layer (Plan 3 Task 7).

:meth:`Metrics.from_worker` builds the registry of a :class:`~patternstudio.runtime.worker.Worker`:

* every counter of ``worker.metrics`` (``records``, ``events``, ``matches``,
  ``rule_updates``, ``rule_rejected``, ``rule_errors``, ``dead_lettered``, ``future_timestamps``,
  ``dead_letter_failures``, ``records_quarantined``, ``unknown_topic``, ``partition_resets``,
  ``partition_backoffs``, ``checkpoints``, ``checkpoint_failures``, ``commit_failures``,
  ``snapshot_corrupt``, ``assign_failures``, ``watermarks``, ``watermark_errors``,
  ``semantics_mismatch``, ``append_time_steps_back``, ``time_markers_written``,
  ``time_marker_errors``, ``foreign_stream_events``, ``events_without_rule``, ...);
* ``stream_events`` with the label ``stream``: events of each stream, for 100 names at most and
  the rest under ``other``;
* ``rule_records_invalid`` with the label ``reason``: records of the rules topic that the rule feed
  skipped, every reason of the feed's ``invalid_reasons`` (0 included), when it has them
  (:class:`~patternstudio.runtime.kafka.KafkaRuleFeed`);
* gauges summed over the engines of the currently owned partitions (they follow the
  partitions: a revoke makes them drop): ``engine_late_dropped``, ``engine_rule_errors``,
  ``engine_evicted_partitions``, ``engine_quarantined_slots``, ``engine_runs_evicted`` and
  ``engine_runs_capped`` (sequence runs dropped by the caps on runs per partition and on
  events per run), ``engine_state_size``; and ``engine_rule_runs_capped`` with the label ``rule``
  for each rule that lost runs to the second cap since its partition was assigned;
* ``run_overflow`` with the label ``rule``: the overflows of each rule since the worker started
  (:attr:`~patternstudio.runtime.worker.Worker.run_overflows`, R26);
* the memory limit of the engine state (R30,
  :attr:`~patternstudio.runtime.worker.Worker.state_budget`): ``state_keys_shed`` with the label
  ``rule`` (keys whose state was dropped to stay within ``--max-state-bytes``, since the worker
  started), ``state_shed_records_omitted`` (sheds that were counted but not written to the
  dead-letter topic: more than 1 000 a minute), and, with a limit, the gauges
  ``state_bytes`` (the estimate of the state of the owned partitions) and ``state_bytes_limit``;
* ``source_<name>`` / ``sink_<name>`` / ``rule_feed_<name>`` / ``state_<name>`` gauges from the
  optional ``metrics()`` method of the worker's source / sink / rule feed / snapshot store (e.g.
  ``source_consumer_errors``, ``source_consumer_errors_transport``,
  ``source_lost_partitions``, ``source_reconnects``, ``sink_permanent_errors``, ``sink_fatal``,
  ``sink_dedup_suppressed``, ``rule_feed_topic_missing``);
* ``checkpoint_pause_ms`` (least time between two checkpoints of a partition: it grows when saving
  takes long), ``process_memory_bytes`` and ``process_memory_limit_bytes`` (Linux; the limit only
  if the container has one);
* ``partitions_owned``, ``partitions_pending`` (owned, runtime missing: failed assignment or
  backoff), ``partitions_backing_off``, ``rules``, ``rules_rejected``;
* ``routed_held``: copies of routed topics held back until every source partition is past them
  (:mod:`patternstudio.runtime.routed_order`; the counters ``routed_forced``, ``routed_late`` and
  ``routed_without_source`` say what was run out of that order or refused);
* ``partitions_broker_time`` (they take the time from the append times of their log) and
  ``partitions_create_time`` (their last record had no append time: the worker's clock is used, or,
  if the partition was in broker time, its time stands still). Both are 0 with an event-time policy;
* ``broker_clock_difference_ms``: the clock of the broker minus that of the worker, the largest over
  the partitions; left out while it is not known (:mod:`patternstudio.runtime.markers`);
* ``topics_not_durable``: topics that do not survive a lost broker, as the start of the worker found
  them (:func:`patternstudio.runtime.topic_checks.check_durability`); left out while not known;
* per partition (labels ``topic``, ``partition``): ``partition_next_offset`` (partitions with
  a runtime) and, when the source has an ``end_offset(topic, partition)`` method,
  ``partition_lag`` = log end offset (the source's optional ``cached_end_offset``, else
  ``end_offset``) minus ``next_offset`` (the committed offset for an owned
  partition without runtime: failed assignment or backoff); omitted otherwise, and for a
  partition whose ``end_offset`` fails or is negative (unknown).

:meth:`Metrics.from_router` builds the registry of a :class:`~patternstudio.runtime.router.Router`
(R28): the counters ``router_copied``, ``router_transactions``, ``router_aborts``,
``router_producers_replaced``, ``router_dead_lettered``, ``router_dead_letter_failures``,
``router_time_markers_skipped``, ``router_older_than_route``, ``router_consumer_errors``,
``router_progress_records``, ``router_not_append_time`` and
``router_route_records_invalid`` (label ``reason``), the gauges ``router_routes``,
``router_dead_letter_delivered`` and ``router_dead_letter_undelivered`` (of the dead-letter
producer) and ``router_lag`` (labels ``topic``,
``partition``: the end of a source partition minus the position of the router), and the memory of
the process.

:func:`certificate_text` renders, apart from the worker and at each scrape,
``certificate_days_left{file=...}`` for every certificate file of the connections and of
``--certificate``, and ``certificate_unreadable{file=...} 1`` for one that cannot be read
(:mod:`patternstudio.runtime.certificates`).

**Alerting.** Counters that should page someone when they grow: ``snapshot_corrupt`` (open
runs were lost), ``checkpoint_failures`` and ``commit_failures`` (offsets do not advance;
replay grows), ``partition_resets`` and ``partition_backoffs`` (a partition keeps failing),
``records_quarantined`` (poison records skipped to the dead letter), ``dead_letter_failures``
(skipped records were lost), ``rule_errors`` / ``engine_quarantined_slots`` (a rule is
faulty), ``assign_failures`` (snapshot store unreachable), ``rule_rejected`` (see
``Worker.rejected_rules()``). ``partition_lag`` growing means the worker falls behind,
``process_memory_bytes`` near its limit that the state no longer fits, ``state_keys_shed`` that
the state went over ``--max-state-bytes`` and open windows and sequences were lost, and
``certificate_days_left`` below 30 that a certificate must be renewed.
"""

from __future__ import annotations

import logging
import math
import re
from collections import Counter
from collections.abc import Mapping
from typing import TYPE_CHECKING

from patternstudio.runtime.process_memory import read_memory

if TYPE_CHECKING:
    from patternstudio.runtime.certificates import CertificateWatch
    from patternstudio.runtime.router import Router
    from patternstudio.runtime.worker import Worker

Number = int | float
Labels = tuple[tuple[str, str], ...]

logger = logging.getLogger(__name__)

PREFIX = "patternstudio"

_NAME = re.compile(r"[a-zA-Z_:][a-zA-Z0-9_:]*\Z")
_LABEL = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]*\Z")

_ENGINE_STATS = (
    "late_dropped",
    "rule_errors",
    "evicted_partitions",
    "quarantined_slots",
    "runs_evicted",
    "runs_capped",
)

_HELP: dict[str, str] = {
    "records": "Records consumed (processed, dead-lettered or skipped).",
    "events": "Decoded events offered to the engines.",
    "matches": "Matches emitted to the sink.",
    "rule_errors": "Rule errors isolated by the engines.",
    "dead_lettered": "Records handed to the dead-letter path.",
    "future_timestamps": "Records refused because their time is too far in the future.",
    "dead_letter_failures": "Dead-letter puts that raised (record consumed anyway).",
    "records_quarantined": "Poison records skipped after repeated failures.",
    "partition_resets": "Partitions rebuilt from their last good snapshot.",
    "partition_backoffs": "Partition rebuilds delayed by a backoff.",
    "snapshot_corrupt": "Corrupt snapshots (open runs lost).",
    "snapshot_rules_skipped": "Rules left out of a restored snapshot: validation refuses them.",
    "checkpoint_ms": "Milliseconds of processor time to make and write snapshots.",
    "checkpoint_pause_ms": "Least time between two checkpoints of a partition.",
    "process_memory_bytes": "Resident memory of the worker.",
    "process_memory_limit_bytes": "Memory limit of its container.",
    "append_time_steps_back": "Times that the clock of a broker went back by more than 10 s.",
    "time_markers_written": "Time markers stored in quiet partitions with an alert due.",
    "time_marker_errors": "Time markers that could not be written.",
    "rule_records_invalid": "Records of the rules topic skipped: they hold no valid rule.",
    "stream_events": "Events offered to the engines, by stream (100 names, the rest: other).",
    "events_without_rule": "Events of a stream that no enabled rule reads.",
    "foreign_stream_events": "Events of a topic of one stream whose header names another one.",
    "broker_clock_difference_ms": "Clock of the broker minus clock of the worker (the largest).",
    "partitions_broker_time": "Partitions that take the time from the append times of their log.",
    "partitions_create_time": "Partitions whose last record had no append time.",
    "topics_not_durable": "Topics that can stop or lose records if a broker is lost (at least).",
    "checkpoint_failures": "Checkpoints abandoned (flush or save failed).",
    "commit_failures": "Offset commits that failed.",
    "partition_lag": "Log end offset minus the next offset to process.",
    "partition_next_offset": "Next offset to process.",
    "engine_runs_evicted": "Sequence runs dropped: too many runs in one partition.",
    "engine_runs_capped": "Sequence runs dropped: too many events bound to one run.",
    "engine_rule_runs_capped": "Sequence runs of one rule dropped: too many events in one run.",
    "engine_state_size": "Live partition states over the owned partitions.",
    "run_overflow": "Sequences of a rule dropped because a step went over its max_run_events.",
    "state_keys_shed": "Keys of a rule whose state was dropped to stay within --max-state-bytes.",
    "state_shed_records_omitted": "Shed keys counted but not written to the dead-letter topic.",
    "state_bytes": "Estimated bytes of the engine state of the owned partitions.",
    "state_bytes_limit": "The memory limit of the engine state (--max-state-bytes).",
    "certificate_days_left": "Days until the first certificate in the file ends (<0: expired).",
    "certificate_unreadable": "1: the certificate file cannot be read; the log says why.",
    "router_copied": "Copies of events written into routed topics (committed transactions).",
    "router_transactions": "Transactions of copies committed.",
    "router_aborts": "Transactions of copies aborted; their records are read again.",
    "router_producers_replaced": "Producers replaced after an error; the records are read again.",
    "router_dead_lettered": "Source records refused: no key field, not JSON, too large.",
    "router_dead_letter_failures": "Refused records that could not be dead-lettered.",
    "router_time_markers_skipped": "Time markers of the route sources, not copied.",
    "router_consumer_errors": "Errors that the consumer of the route sources reported.",
    "router_route_records_invalid": "Route records skipped: no valid signature.",
    "router_routes": "Routes that the router copies for.",
    "router_older_than_route": "Source records older than a route of theirs: not copied for it.",
    "router_dead_letter_delivered": "Refused records that the dead-letter topic confirmed.",
    "router_dead_letter_undelivered": "Refused records that the dead-letter topic lost.",
    "router_lag": "Log end offset of a route source partition minus the position of the router.",
    "router_progress_records": "Progress records written into routed partitions.",
    "router_not_append_time": "Source records without an append time: dead-lettered, not copied.",
    "routed_forced": "Copies of routed topics run early: they waited too long.",
    "routed_late": "Copies of routed topics that came after a later copy ran: run at once.",
    "routed_without_source": "Records of routed topics without a source header: dead-lettered.",
    "routed_held": "Copies of routed topics held back until every source is past them.",
}


def _check_name(name: str) -> None:
    if not isinstance(name, str) or not _NAME.match(name):
        raise ValueError(f"invalid metric name {name!r}")


def _label_key(labels: Mapping[str, object] | None) -> Labels:
    if not labels:
        return ()
    for label in labels:
        if not isinstance(label, str) or not _LABEL.match(label):
            raise ValueError(f"invalid label name {label!r}")
    return tuple((k, str(v)) for k, v in labels.items())


def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _format_labels(labels: Labels) -> str:
    if not labels:
        return ""
    return "{" + ",".join(f'{k}="{_escape(v)}"' for k, v in labels) + "}"


def _format_value(value: Number) -> str:
    if isinstance(value, float):
        if math.isnan(value):
            return "NaN"
        if math.isinf(value):
            return "+Inf" if value > 0 else "-Inf"
        return repr(value)
    return str(int(value))


class Metrics:
    """Counters and gauges, optionally labelled; see the module doc."""

    def __init__(self, prefix: str = PREFIX) -> None:
        _check_name(prefix)
        self.prefix = prefix
        self._counters: dict[str, dict[Labels, Number]] = {}
        self._gauges: dict[str, dict[Labels, Number]] = {}

    # -- recording --------------------------------------------------------------------------

    def inc(self, name: str, n: Number = 1) -> None:
        """Add ``n`` (``>= 0``) to counter ``name`` (created at 0)."""
        _check_name(name)
        if n < 0:
            raise ValueError(f"counter {name!r} cannot decrease (inc by {n!r})")
        series = self._counters.setdefault(name, {})
        series[()] = series.get((), 0) + n

    def set_counter(
        self, name: str, value: Number, labels: Mapping[str, object] | None = None
    ) -> None:
        """Export a counter whose total is kept elsewhere (e.g. ``worker.metrics``)."""
        _check_name(name)
        if value < 0:
            raise ValueError(f"counter {name!r} cannot be negative: {value!r}")
        self._counters.setdefault(name, {})[_label_key(labels)] = value

    def set_gauge(
        self, name: str, value: Number, labels: Mapping[str, object] | None = None
    ) -> None:
        """Set gauge ``name`` (for these ``labels``, in the given order) to ``value``."""
        _check_name(name)
        self._gauges.setdefault(name, {})[_label_key(labels)] = value

    # -- export -----------------------------------------------------------------------------

    def snapshot(self) -> dict[str, Number]:
        """``{name: value}``, or ``{name{labels}: value}`` for labelled metrics (no prefix)."""
        out: dict[str, Number] = {}
        for family in (self._counters, self._gauges):
            for name, series in family.items():
                for labels, value in series.items():
                    out[name + _format_labels(labels)] = value
        return out

    def render_prometheus(self) -> str:
        """The Prometheus text exposition format (0.0.4), ending with a newline."""
        lines: list[str] = []
        prefix = self.prefix
        for name in sorted(self._counters):
            full = f"{prefix}_{name}_total"
            lines.append(f"# HELP {full} {_HELP.get(name, name.replace('_', ' '))}")
            lines.append(f"# TYPE {full} counter")
            for labels, value in self._counters[name].items():
                lines.append(f"{full}{_format_labels(labels)} {_format_value(value)}")
        for name in sorted(self._gauges):
            full = f"{prefix}_{name}"
            lines.append(f"# HELP {full} {_HELP.get(name, name.replace('_', ' '))}")
            lines.append(f"# TYPE {full} gauge")
            for labels, value in self._gauges[name].items():
                lines.append(f"{full}{_format_labels(labels)} {_format_value(value)}")
        return "\n".join(lines) + "\n"

    # -- worker -----------------------------------------------------------------------------

    @classmethod
    def from_worker(cls, worker: Worker, prefix: str = PREFIX) -> Metrics:
        """Registry with the counters, engine aggregates and partition gauges of ``worker``."""
        m = cls(prefix)
        for name, value in worker.metrics.items():
            m.set_counter(name, value)
        for rule_id, n in sorted(worker.run_overflows.items()):
            m.set_counter("run_overflow", n, {"rule": rule_id})
        budget = worker.state_budget
        for rule_id, n in sorted(budget.shed_by_rule.items()):
            m.set_counter("state_keys_shed", n, {"rule": rule_id})
        m.set_counter("state_shed_records_omitted", budget.records_omitted)
        if budget.limit is not None:  # without a limit the state is not measured
            m.set_gauge("state_bytes", budget.used)
            m.set_gauge("state_bytes_limit", budget.limit)
        for stream, n in worker.stream_events.items():
            m.set_counter("stream_events", n, {"stream": stream})
        reasons = getattr(worker.rule_feed, "invalid_reasons", None)
        if isinstance(reasons, Mapping):
            for reason, n in reasons.items():
                m.set_counter("rule_records_invalid", n, {"reason": reason})
        runtimes = worker.partition_runtimes
        totals = dict.fromkeys(_ENGINE_STATS, 0)
        state_size = 0
        capped: Counter[str] = Counter()
        for rt in runtimes.values():
            stats = rt.engine.stats
            for stat in _ENGINE_STATS:
                totals[stat] += stats.get(stat, 0)
            state_size += rt.engine.state_size()
            capped.update(rt.engine.runs_capped_by_rule)
        for stat, total in totals.items():
            m.set_gauge(f"engine_{stat}", total)
        for rule_id, n in sorted(capped.items()):
            m.set_gauge("engine_rule_runs_capped", n, {"rule": rule_id})
        m.set_gauge("engine_state_size", state_size)
        m.set_gauge("partitions_owned", len(runtimes))
        m.set_gauge("partitions_pending", len(worker.pending_partitions()))
        m.set_gauge("partitions_backing_off", len(worker.backing_off()))
        in_broker_time = sum(rt.clock is not None for rt in runtimes.values())
        m.set_gauge("partitions_broker_time", in_broker_time)
        m.set_gauge("partitions_create_time", len(worker.create_time_partitions()))
        difference = worker.broker_clock_difference_ms()
        if difference is not None:
            m.set_gauge("broker_clock_difference_ms", difference)
        if worker.topics_not_durable is not None:
            m.set_gauge("topics_not_durable", worker.topics_not_durable)
        m.set_gauge("checkpoint_pause_ms", worker.checkpoint_pause_ms())
        memory = read_memory()
        if memory is not None:
            m.set_gauge("process_memory_bytes", memory.used)
            if memory.limit is not None:
                m.set_gauge("process_memory_limit_bytes", memory.limit)
        m.set_gauge("rules", len(worker.rules))
        m.set_gauge("routed_held", worker.routed_held())
        m.set_gauge("rules_rejected", len(worker.rejected_rules()))
        for attr, prefix_ in (
            ("source", "source_"),
            ("sink", "sink_"),
            ("rule_feed", "rule_feed_"),
            ("dead_letter", "dead_letter_"),
            ("store", "state_"),
        ):
            component_metrics = getattr(getattr(worker, attr), "metrics", None)
            if not callable(component_metrics):
                continue
            try:
                values = component_metrics()
            except Exception:  # a component's metrics never break the export
                logger.debug("%s metrics unavailable", attr, exc_info=True)
                continue
            for key, value in sorted(values.items()):
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    m.set_gauge(prefix_ + key, value)
        lag = worker.partition_lag()
        for tp in sorted(runtimes):
            labels = {"topic": tp[0], "partition": tp[1]}
            m.set_gauge("partition_next_offset", runtimes[tp].next_offset, labels)
        for tp in sorted(lag):
            m.set_gauge("partition_lag", lag[tp], {"topic": tp[0], "partition": tp[1]})
        return m

    @classmethod
    def from_router(cls, router: Router, prefix: str = PREFIX) -> Metrics:
        """Registry of a :class:`~patternstudio.runtime.router.Router`: its counters
        (``router_copied``, ...), ``router_route_records_invalid`` with the label ``reason``, and
        the gauges ``router_routes`` and ``router_lag`` (labels ``topic``, ``partition``)."""
        m = cls(prefix)
        for name, value in dict(router.metrics).items():
            m.set_counter(name, value)
        for reason, n in dict(router.table.invalid_reasons).items():
            m.set_counter("router_route_records_invalid", n, {"reason": reason})
        m.set_gauge("router_routes", len(router.table.routes()) if router.table.meta() else 0)
        component = getattr(router.dead_letter, "metrics", None)
        if callable(component):
            try:
                values = component()
            except Exception:  # a component's metrics never break the export
                logger.debug("dead letter metrics unavailable", exc_info=True)
                values = {}
            for key, value in sorted(values.items()):
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    m.set_gauge(f"router_dead_letter_{key}", value)
        lag = router.lag
        for tp in sorted(lag):
            m.set_gauge("router_lag", lag[tp], {"topic": tp[0], "partition": tp[1]})
        memory = read_memory()
        if memory is not None:
            m.set_gauge("process_memory_bytes", memory.used)
            if memory.limit is not None:
                m.set_gauge("process_memory_limit_bytes", memory.limit)
        return m

    def add_certificates(self, watch: CertificateWatch) -> None:
        """``certificate_days_left`` and ``certificate_unreadable``, with the label ``file``."""
        for path, days in watch.gauges().items():
            self.set_gauge("certificate_days_left", days, {"file": path})
        for path in watch.unreadable():
            self.set_gauge("certificate_unreadable", 1, {"file": path})


def certificate_text(watch: CertificateWatch, prefix: str = PREFIX) -> str:
    """The certificate metrics alone, read now (any thread); empty without files."""
    if not watch.paths:
        return ""
    metrics = Metrics(prefix)
    metrics.add_certificates(watch)
    return metrics.render_prometheus()

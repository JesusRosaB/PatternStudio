"""What did a run lose? Compares the alerts with a replay of the events topic.

The events topic is read from its start, the engine library runs over it, and its matches are
compared by ``match_id`` with the alerts topic and, if given, with what a webhook receiver and a
stream client wrote down. Four numbers for each of them: **missing** (expected, never got),
**false** (got, not expected), **repeated** (extra copies) and **late** (``emitted_at_ms`` more
than ``--late-ms`` after ``ts_ms``; ``null`` if no alert carries that field, ``unmeasured`` counts
those without it). An expected alert that arrived with another ``ts_ms``, ``details.count`` or
``details.value`` **differs**. A deadline that had passed when the topic was read, and that no
record of the topic passed, is **overdue**: the worker should have written a time marker. The end
of the run is the newest append time or the clock of this machine, whichever is later, minus
``--settle-ms``; keep this clock and those of the brokers in step. With the journal of
``event_generator.py`` it also names the **lost events**: confirmed by the server, yet not in the
topic; and those **refused** by the server that are in the topic all the same
(``refused_in_topic``): a client that sends them again stores them twice.

**Exit codes.** 1: something is missing, false, different, overdue, lost or refused yet
stored. 2: no verdict, because the comparison could not be made, nothing was expected
(``--allow-empty``), the journal has no stored event, or a topic no longer holds its oldest
records (``--allow-trimmed``). 0 otherwise.

**Size.** Both topics and the journal are read as streams: memory grows with the number of alerts
and of engine keys, not of events (the journal takes one byte per event). Millions of alerts still
take gigabytes. ``--dedup`` also keeps the event ids (batch keys and positions) of one window.

    python scripts/compare_alerts.py --bootstrap 127.0.0.1:29092 --events-topic patternstudio.events
        --rules rules.json --alerts-topic patternstudio.alerts --journal journal.jsonl

Run it when the workers have caught up and nothing is being sent any more. The events topic needs
``message.timestamp.type=LogAppendTime``. The replay computes the time of each partition itself
(design 4.2) and does not use the code of the workers, so that it is a second opinion. Connections
with TLS or SASL take ``--kafka-config-file`` or ``PATTERNSTUDIO_KAFKA_*``, as the workers do.

**Rules file.** A JSON list. A rule document applies from the start. A change is
``{"rule_id": ..., "rule": {...} or null, "at_ms": ..., "version_only": false}``: it applies in
each partition from the first record appended at ``at_ms`` or later. The time of a change is only
known to about a second, so changes in a run should not change which alerts there are. A rule
that does change them is given ``"version_only": true``: its alerts are neither expected nor
missed, but each must carry the name of one of its versions.

**Logs of receivers.** One alert per line: the JSON of the alert, ``{"body": alert}``, or the
lines of a server-sent event stream.

**A topic that had no append times** for a while, as in an upgrade from 2.0: before the switch,
the workers time each event by their own clock when they read it, and that time is part of the
``match_id``, so no replay can know it. ``--by-event-ids`` then compares alerts by their rule and
the records that they bind (``event_ids``, ``topic:partition:offset``), takes the time of a
``CreateTime`` record from the record, and compares neither ``ts_ms`` nor lateness. It judges only
rules whose alerts do not depend on the exact time of an event: filters, and sequences, windows
and absences whose limits are far from the gaps between their events. Two matches of one rule over
the same records are one alert for it: a rule that can match the same records twice is not judged
right. Each alert keeps its own ``match_id`` as ``raw_match_id``, so that copies of one alert can be
told from two alerts of the same records.

**Repeats, as the consumers of 3.0 see them** (``--dedup``, R24 and R25 of 3.0). The raw topics may
hold copies: a batch that a client sent again with its ``Idempotency-Key`` is in the events topic
twice with the same ``patternstudio-event-id``, and a worker that crashed raises the alerts since
its last commit again. The workers drop such an event, and every consumer of the API drops such an
alert; so does the judge then. The replay drops an event whose id it saw in the same partition at
most ``--event-dedup-window-ms`` before (by append time; the ids of a router never count), which
still moves the time of its partition, and the alerts topic is read through
``patternstudio.runtime.dedup.AlertDedup`` (``--alert-dedup-window-ms``), as an own reader of it
does. ``repeated`` of each source is then what reached that consumer twice: the alerts topic
after that rule, and the logs of the receivers and stream clients as they are (``--webhook-log`` and
``--stream-log`` may be given several times: ``webhook``, ``webhook-2``, ...). The report adds
``dedup``: ``repeated_raw`` (the copies the rules dropped: ``repeated_alerts`` of the alerts topic
plus ``repeated_events`` of the events topic), ``repeated_at_consumers`` (their sum over the
sources, ``by_consumer``), which fails the run unless it is 0.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
import time
import uuid
from collections import Counter, OrderedDict
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Protocol, TextIO

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from patternstudio.engine.engine import Engine
from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule
from patternstudio.runtime.contracts import Record
from patternstudio.runtime.decode import (
    DEFAULT_MAX_FUTURE_SKEW_MS,
    DecodeError,
    check_future_skew,
    decode_record,
)
from patternstudio.runtime.dedup import DEFAULT_WINDOW_MS as ALERT_DEDUP_WINDOW_MS
from patternstudio.runtime.dedup import AlertDedup
from patternstudio.runtime.event_dedup import DEFAULT_WINDOW_MS as EVENT_DEDUP_WINDOW_MS
from patternstudio.runtime.event_dedup import EVENT_ID_HEADER, EventId, read_event_id
from patternstudio.runtime.kafka import parse_rule_document
from patternstudio.runtime.kafka_config import connection_config
from patternstudio.runtime.serialize import match_to_dict

STREAM_HEADER = "patternstudio-stream"
TIME_HEADER = "patternstudio-time"
LOG_APPEND_TIME = 2  # confluent_kafka.TIMESTAMP_LOG_APPEND_TIME
STALL_S = 30.0
SETTLE_MS = 60_000
COMPARED = ("count", "value")  # of ``details``
# librdkafka: the offset asked for is gone (_AUTO_OFFSET_RESET, OFFSET_OUT_OF_RANGE)
REMOVED_CODES = (-140, 1)


class CompareError(Exception):
    """The comparison cannot be made."""


class LogRecord(Protocol):
    """What the replay reads of a record."""

    @property
    def topic(self) -> str: ...
    @property
    def partition(self) -> int: ...
    @property
    def offset(self) -> int: ...
    @property
    def value(self) -> bytes: ...
    @property
    def ts_ms(self) -> int: ...
    @property
    def append_time(self) -> bool: ...
    @property
    def headers(self) -> tuple[tuple[str, bytes | None], ...]: ...


@dataclass(frozen=True, slots=True)
class DumpRecord:
    """One record as it was read from a topic."""

    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes
    ts_ms: int
    append_time: bool = False
    headers: tuple[tuple[str, bytes | None], ...] = ()


@dataclass(frozen=True)
class RuleChange:
    """``rule`` (``None``: removed) from event offset ``offsets`` on: one offset for every
    partition, or one per partition (a partition without one never sees the change). With
    ``at_ms``, from the first record of the partition appended at that time or later instead."""

    rule_id: str
    rule: Rule | None
    offsets: int | Mapping[int, int] = 0
    version_only: bool = False
    at_ms: int | None = None

    def applies(self, partition: int, offset: int, ts_ms: int) -> bool:
        if self.at_ms is not None:
            return ts_ms >= self.at_ms
        first = self.offsets if isinstance(self.offsets, int) else self.offsets.get(partition)
        return first is not None and offset >= first


@dataclass(frozen=True)
class Report:
    missing: list[str] = field(default_factory=list)
    false: list[str] = field(default_factory=list)
    repeated: int = 0
    late: int | None = None
    lost_events: list[int] = field(default_factory=list)
    unmeasured: int = 0
    differs: list[str] = field(default_factory=list)


# ------------------------------------------------------------------------------------ replay
def _stream(record: LogRecord, default: str) -> str | None:
    """The stream the record names; ``None`` if its header is not usable."""
    values = {value for name, value in record.headers if name == STREAM_HEADER}
    if not values:
        return default
    value = values.pop()
    if values or value is None:
        return None
    try:
        return value.decode("utf-8")
    except UnicodeDecodeError:
        return None


def _is_marker(record: LogRecord) -> bool:
    return not record.value and any(name == TIME_HEADER for name, _ in record.headers)


class ResentEvents:
    """The ids of the events of one partition, as a worker drops a resent one (module doc,
    ``--dedup``): an id whose key was last seen at most ``window_ms`` before, by append time, with
    this position, is a repeat, and the copy keeps the key in the window. Keys older than the window
    are forgotten. Unlike a worker, no bound on the number of keys."""

    def __init__(self, window_ms: int) -> None:
        self.window_ms = window_ms
        self.repeats = 0
        # key -> (last seen, positions), the key seen longest ago first
        self._keys: OrderedDict[str, tuple[int, set[int | None]]] = OrderedDict()

    def seen(self, record: LogRecord) -> bool:
        """Whether ``record`` is a repeat; its id is remembered either way."""
        value = next((v for name, v in record.headers if name == EVENT_ID_HEADER), None)
        ident: EventId | None = read_event_id(value)
        if ident is None:
            return False
        key, position = ident
        at = record.ts_ms
        while self._keys:
            oldest, (last, _) = next(iter(self._keys.items()))
            if at - last <= self.window_ms:
                break
            del self._keys[oldest]
        last, positions = self._keys.pop(key, (at, set()))
        if at - last > self.window_ms:  # out of the window, though not first in the order
            last, positions = at, set()
        repeat = position in positions
        positions.add(position)
        self._keys[key] = (max(at, last), positions)
        self.repeats += repeat
        return repeat


class _Partition:
    """One engine and the time of one partition (design 4.2)."""

    def __init__(
        self,
        partition: int,
        rules: Sequence[RuleChange],
        create_time: bool = False,
        resent: ResentEvents | None = None,
    ) -> None:
        self.partition = partition
        self.create_time = create_time
        self.engine = Engine()
        self.time: int | None = None
        self.last_offset = -1
        self.resent = resent
        self._waiting = list(rules)
        self._applied: dict[str, dict[str, Any]] = {}

    def _apply(self, change: RuleChange) -> None:
        if change.rule is None:
            self.engine.remove_rule(change.rule_id)
            self._applied.pop(change.rule_id, None)
            return
        dumped = change.rule.model_dump(mode="json")
        if self._applied.get(change.rule_id) != dumped:  # unchanged: state kept
            self.engine.add_rule(change.rule)
            self._applied[change.rule_id] = dumped

    def _apply_rules(self, offset: int, ts_ms: int) -> None:
        waiting = []
        for change in self._waiting:
            if change.applies(self.partition, offset, ts_ms):
                self._apply(change)
            else:
                waiting.append(change)
        self._waiting = waiting

    def finish(self, end_ms: int) -> list[Match]:
        """What is due up to ``end_ms`` although no record says so; changes of rules that no
        record reached are applied at their time."""
        matches: list[Match] = []
        timed = [(c.at_ms, c) for c in self._waiting if c.at_ms is not None and c.at_ms <= end_ms]
        for at_ms, change in sorted(timed, key=lambda item: item[0]):
            matches += self.engine.on_watermark(at_ms - 1)
            self._apply(change)
        return matches + self.engine.on_watermark(end_ms - 1)

    def feed(self, record: LogRecord, default_stream: str, max_skew_ms: int | None) -> list[Match]:
        if not record.append_time and not self.create_time:
            raise CompareError(
                f"offset {record.offset} of partition {record.partition} has no append time: "
                "set message.timestamp.type=LogAppendTime on the events topic, or compare "
                "--by-event-ids"
            )
        if record.offset <= self.last_offset:
            raise CompareError(f"partition {record.partition} was not read in order")
        self.last_offset = record.offset
        self._apply_rules(record.offset, record.ts_ms)
        self.time = record.ts_ms if self.time is None else max(self.time, record.ts_ms)
        matches = self.engine.on_watermark(self.time - 1)  # what was due before this record
        if _is_marker(record):
            return matches
        stream = _stream(record, default_stream)
        if stream is None:
            return matches
        try:
            event, ts_ms = decode_record(
                Record(record.topic, record.partition, record.offset, None, record.value,
                       record.ts_ms)
            )  # fmt: skip
            check_future_skew(ts_ms, self.time, max_skew_ms, "the append time")
        except DecodeError:
            return matches  # the worker sends it to the dead letter
        if self.resent is not None and self.resent.seen(record):
            return matches  # a resent event: the worker drops it after its time moved
        event_id = f"{record.topic}:{record.partition}:{record.offset}"
        return matches + self.engine.on_event(
            event, ts_ms, stream, event_id=event_id, now_ms=self.time
        )


def _whole(alert: dict[str, Any]) -> dict[str, Any]:
    return alert


def _slim(alert: dict[str, Any]) -> dict[str, Any]:
    """What ``compare`` reads of an alert: a long run has too many to keep them whole."""
    out = {
        name: alert[name]
        for name in ("match_id", "rule_id", "rule_name", "ts_ms", "emitted_at_ms", "truncated")
        if name in alert
    }
    details = alert.get("details")
    if isinstance(details, dict):
        out["details"] = {name: details[name] for name in COMPARED if name in details}
    return out


def by_event_ids(alert: dict[str, Any]) -> dict[str, Any]:
    """:func:`_slim` with the rule and the bound records in place of ``match_id``, and no times
    (module doc, ``--by-event-ids``), and the ``match_id`` of the alert as ``raw_match_id``. An
    alert without ``event_ids`` keeps its ``match_id``, which then matches nothing."""
    out = _slim(alert)
    out["raw_match_id"] = alert.get("match_id")
    ids = alert.get("event_ids")
    if isinstance(ids, list):
        out["match_id"] = json.dumps([alert.get("rule_id"), [str(i) for i in ids]])
    for name in ("ts_ms", "emitted_at_ms"):
        out.pop(name, None)
    return out


class Replay:
    """The engine over the records as they come, in offset order within each partition."""

    def __init__(
        self,
        rules: Sequence[RuleChange],
        *,
        default_stream: str = "default",
        max_future_skew_ms: int | None = DEFAULT_MAX_FUTURE_SKEW_MS,
        keep: Callable[[dict[str, Any]], dict[str, Any]] = _whole,
        create_time: bool = False,
        event_dedup_window_ms: int | None = None,
    ) -> None:
        """``create_time``: replay records without an append time at their own time.
        ``event_dedup_window_ms``: drop resent events (:class:`ResentEvents`)."""
        self._rules = rules
        self._create_time = create_time
        self._event_window = event_dedup_window_ms
        self._default_stream = default_stream
        self._max_skew_ms = max_future_skew_ms
        self._keep = keep
        self._version_only = {change.rule_id for change in rules if change.version_only}
        self._partitions: dict[tuple[str, int], _Partition] = {}
        self.expected: dict[str, dict[str, Any]] = {}
        self.newest_ms: int | None = None  # append time, over all partitions

    def _add(self, matches: list[Match], into: dict[str, dict[str, Any]]) -> None:
        for match in matches:
            if match.rule_id not in self._version_only:
                kept = self._keep(match_to_dict(match))
                into[str(kept["match_id"])] = kept

    def feed(self, record: LogRecord) -> None:
        key = (record.topic, record.partition)
        partition = self._partitions.get(key)
        if partition is None:
            window = self._event_window
            resent = None if window is None else ResentEvents(window)
            partition = _Partition(record.partition, self._rules, self._create_time, resent)
            self._partitions[key] = partition
        self._add(partition.feed(record, self._default_stream, self._max_skew_ms), self.expected)
        if self.newest_ms is None or record.ts_ms > self.newest_ms:
            self.newest_ms = record.ts_ms

    @property
    def repeated_events(self) -> int:
        """Events dropped as resent ones."""
        return sum(p.resent.repeats for p in self._partitions.values() if p.resent is not None)

    def finish(self, end_ms: int) -> dict[str, dict[str, Any]]:
        """The overdue alerts: due by ``end_ms``, and no record of the log made them."""
        overdue: dict[str, dict[str, Any]] = {}
        for partition in self._partitions.values():
            self._add(partition.finish(end_ms), overdue)
        return {k: v for k, v in overdue.items() if k not in self.expected}


def replay_to_end(
    rules: Sequence[RuleChange],
    records: Iterable[LogRecord],
    end_ms: int | None,
    *,
    default_stream: str = "default",
    max_future_skew_ms: int | None = DEFAULT_MAX_FUTURE_SKEW_MS,
    create_time: bool = False,
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """``(expected, overdue)`` of records given in any order (they are sorted, so all are held)."""
    replayer = Replay(
        rules,
        default_stream=default_stream,
        max_future_skew_ms=max_future_skew_ms,
        create_time=create_time,
    )
    for record in sorted(records, key=lambda r: (r.topic, r.partition, r.offset)):
        replayer.feed(record)
    return replayer.expected, {} if end_ms is None else replayer.finish(end_ms)


def replay(
    rules: Sequence[RuleChange],
    records: Iterable[LogRecord],
    *,
    default_stream: str = "default",
    max_future_skew_ms: int | None = DEFAULT_MAX_FUTURE_SKEW_MS,
    create_time: bool = False,
) -> dict[str, dict[str, Any]]:
    """``match_id -> alert`` of the engine over ``records``, one engine per partition."""
    return replay_to_end(
        rules,
        records,
        None,
        default_stream=default_stream,
        max_future_skew_ms=max_future_skew_ms,
        create_time=create_time,
    )[0]


# ------------------------------------------------------------------------------------ compare
def _same(a: Any, b: Any) -> bool:
    if isinstance(a, float) or isinstance(b, float):
        numbers = isinstance(a, int | float) and isinstance(b, int | float)
        return numbers and math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-9)
    return bool(a == b)


def _differs(expected: Mapping[str, Any], alert: Mapping[str, Any]) -> bool:
    if "ts_ms" in expected and alert.get("ts_ms") != expected["ts_ms"]:
        return True
    wanted = expected.get("details")
    if not wanted or alert.get("truncated"):
        return False
    details = alert.get("details")
    details = details if isinstance(details, dict) else {}
    return any(name in wanted and not _same(wanted[name], details.get(name)) for name in COMPARED)


def compare(
    expected: Mapping[str, dict[str, Any]],
    got: Iterable[dict[str, Any]],
    late_ms: int,
    *,
    version_only: Mapping[str, Collection[str]] | None = None,
    also_allowed: Collection[str] = (),
) -> Report:
    """The four numbers, and what differs. ``version_only``: ``rule_id -> names`` of rules whose
    alerts are only checked to carry one of these names. ``also_allowed``: ids that are neither
    missed nor false. An alert is late by its first arrival."""
    versions = version_only or {}
    copies: Counter[str] = Counter()
    delay: dict[str, int] = {}
    false: set[str] = set()
    differs: set[str] = set()
    for alert in got:
        match_id = str(alert["match_id"])
        copies[match_id] += 1
        names = versions.get(str(alert.get("rule_id")))
        if names is not None:
            if alert.get("rule_name") not in names:
                false.add(match_id)
        elif match_id in expected:
            if _differs(expected[match_id], alert):
                differs.add(match_id)
        elif match_id not in also_allowed:
            false.add(match_id)
        emitted, ts_ms = alert.get("emitted_at_ms"), alert.get("ts_ms")
        if isinstance(emitted, int) and isinstance(ts_ms, int):
            delay[match_id] = min(emitted - ts_ms, delay.get(match_id, emitted - ts_ms))
    return Report(
        missing=sorted(set(expected) - set(copies)),
        false=sorted(false),
        repeated=sum(copies.values()) - len(copies),
        late=sum(value > late_ms for value in delay.values()) if delay else None,
        unmeasured=len(copies) - len(delay),
        differs=sorted(differs),
    )


class _Stored:
    """What the journal says of each event, until it is seen in the topic: a byte for each.
    1: stored and not seen yet; 2: refused; 3: refused, and yet seen."""

    def __init__(self) -> None:
        self.outcomes: Counter[str] = Counter()
        self._runs: dict[str, bytearray] = {}

    def add(self, line: Mapping[str, Any]) -> None:
        outcome = line["outcome"]
        self.outcomes[outcome] += 1
        if outcome not in ("stored", "refused"):
            return
        number = line["number"]
        flags = self._runs.setdefault(line["run"], bytearray())
        if number >= len(flags):
            flags.extend(bytes(number + 1 - len(flags)))
        flags[number] = 1 if outcome == "stored" else 2

    def see(self, record: LogRecord) -> None:
        try:
            event = json.loads(record.value)
            flags, number = self._runs[event["run"]], event["number"]
            if 0 <= number < len(flags) and flags[number]:
                flags[number] = 0 if flags[number] == 1 else 3
        except (ValueError, TypeError, KeyError, RecursionError):
            return  # a marker, or not an event of the generator

    def lost(self) -> list[int]:
        return sorted(
            n for flags in self._runs.values() for n, flag in enumerate(flags) if flag == 1
        )

    def refused_present(self) -> list[int]:
        """Refused by the server, and in the topic all the same."""
        return sorted(
            n for flags in self._runs.values() for n, flag in enumerate(flags) if flag == 3
        )


def lost_events(journal: Iterable[Mapping[str, Any]], records: Iterable[LogRecord]) -> list[int]:
    """Numbers of the events that the journal says were stored and that are not in ``records``."""
    stored = _Stored()
    for line in journal:
        stored.add(line)
    for record in records:
        stored.see(record)
    return stored.lost()


# ------------------------------------------------------------------------------------ files
def _json_line(text: str, number: int, what: str) -> Any:
    try:
        return json.loads(text)
    except ValueError:
        raise CompareError(f"line {number} of the {what} is not JSON") from None


def read_alert_log(
    lines: Iterable[str], keep: Callable[[dict[str, Any]], dict[str, Any]] = _slim
) -> tuple[list[dict[str, Any]], int]:
    """The alerts of a receiver's log (module doc), and how many lines of data were not one."""
    out: list[dict[str, Any]] = []
    skipped = 0
    for number, line in enumerate(lines, 1):
        text = line.strip()
        if not text or text.startswith((":", "id:", "event:", "retry:")):
            continue
        doc = _json_line(text.removeprefix("data:"), number, "alert log")
        if isinstance(doc, dict) and "body" in doc:
            body = doc["body"]
            doc = _json_line(body, number, "alert log") if isinstance(body, str) else body
        if isinstance(doc, dict) and "match_id" in doc:
            out.append(keep(doc))
        else:
            skipped += 1
    return out, skipped


def read_alert_topic(
    records: Iterable[LogRecord], keep: Callable[[dict[str, Any]], dict[str, Any]] = _slim
) -> tuple[list[dict[str, Any]], list[str]]:
    """The alerts of the alerts topic, and where it holds something else."""
    out: list[dict[str, Any]] = []
    junk: list[str] = []
    for record in records:
        try:
            doc = json.loads(record.value.decode("utf-8"))
        except (ValueError, RecursionError):
            doc = None
        if isinstance(doc, dict) and isinstance(doc.get("match_id"), str):
            out.append(keep(doc))
        else:
            junk.append(f"no match_id at partition {record.partition} offset {record.offset}")
    return out, junk


class AlertRepeats:
    """The records of the alerts topic as an own reader of it keeps them: without the repeats that
    :class:`~patternstudio.runtime.dedup.AlertDedup` drops (R24; module doc, ``--dedup``). Give the
    records of each partition in offset order. ``dropped`` counts them."""

    def __init__(self, window_ms: int = ALERT_DEDUP_WINDOW_MS) -> None:
        self.dedup = AlertDedup(window_ms)
        self.dropped = 0

    def keep(self, records: Iterable[LogRecord]) -> Iterator[LogRecord]:
        for record in records:
            try:
                doc = json.loads(record.value.decode("utf-8"))
            except (ValueError, RecursionError):
                doc = None
            if self._repeat(record.partition, doc):
                self.dropped += 1
                continue
            yield record

    def _repeat(self, partition: int, doc: Any) -> bool:
        """An alert without a ``match_id`` or an int ``ts_ms`` is judged elsewhere: no repeat."""
        if not isinstance(doc, dict):
            return False
        match_id, ts_ms = doc.get("match_id"), doc.get("ts_ms")
        if not isinstance(match_id, str) or type(ts_ms) is not int:
            return False
        return self.dedup.seen(partition, match_id, ts_ms)


def read_rules(text: str) -> list[RuleChange]:
    """The changes of a rules file (module doc)."""
    out: list[RuleChange] = []
    for entry in json.loads(text):
        if "rule" not in entry and "at_ms" not in entry:
            rule = parse_rule_document(entry)
            out.append(RuleChange(rule.id, rule))
            continue
        doc = entry["rule"]
        rule_id = entry["rule_id"]
        parsed = None if doc is None else parse_rule_document(doc)
        if parsed is not None and parsed.id != rule_id:
            raise CompareError(f"the change of rule {rule_id!r} holds rule {parsed.id!r}")
        version_only = bool(entry.get("version_only", False))
        out.append(RuleChange(rule_id, parsed, 0, version_only, entry.get("at_ms")))
    return out


# ------------------------------------------------------------------------------------ Kafka
def dump_topic(
    consumer: Any,
    topic: str,
    *,
    tp: Callable[[str, int, int], Any],
    monotonic: Callable[[], float] = time.monotonic,
    stall_s: float = STALL_S,
    allow_trimmed: bool = False,
) -> Iterator[DumpRecord]:
    """Every record that ``topic`` holds now, up to the end it has when the reading starts."""
    meta = consumer.list_topics(topic, timeout=stall_s).topics.get(topic)
    if meta is None or meta.error is not None or not meta.partitions:
        raise CompareError(f"topic {topic!r} cannot be read")
    ends: dict[int, int] = {}
    starts: list[Any] = []
    for partition in sorted(meta.partitions):
        low, high = consumer.get_watermark_offsets(tp(topic, partition, 0), timeout=stall_s)
        if low > 0:
            if not allow_trimmed:
                raise CompareError(
                    f"{topic} [{partition}] starts at offset {low}: older records are gone "
                    "(--allow-trimmed compares what is left)"
                )
            print(
                f"warning: {topic} [{partition}] starts at offset {low}: older records are gone",
                file=sys.stderr,
            )
        if high > low:
            ends[partition] = high
            starts.append(tp(topic, partition, low))
    if not ends:
        return
    consumer.assign(starts)
    seen = monotonic()
    while ends:
        message = consumer.poll(1.0)
        error = None if message is None else message.error()
        if error is not None and error.code() in REMOVED_CODES:
            raise CompareError(f"records of {topic!r} were removed while it was read")
        if message is not None and error is None:
            seen = monotonic()
            if message.offset() < ends.get(message.partition(), 0):
                kind, ts_ms = message.timestamp()
                yield DumpRecord(
                    message.topic(),
                    message.partition(),
                    message.offset(),
                    None,  # the key is not needed
                    message.value() or b"",
                    ts_ms,
                    kind == LOG_APPEND_TIME,
                    tuple(message.headers() or ()),
                )
        elif monotonic() - seen > stall_s:
            raise CompareError(f"the end of {topic!r} could not be reached")
        for position in consumer.position([tp(topic, p, 0) for p in ends]):
            if position.offset >= ends.get(position.partition, position.offset + 1):
                del ends[position.partition]


def consumer_config(args: argparse.Namespace) -> dict[str, Any]:
    return {
        **connection_config(args.kafka_config_file),
        "bootstrap.servers": args.bootstrap,
        "group.id": f"patternstudio-compare-{uuid.uuid4().hex}",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
        "isolation.level": "read_committed",
        "auto.offset.reset": "error",  # never skip records without saying so
    }


def _dump(args: argparse.Namespace, topic: str) -> Iterator[DumpRecord]:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(consumer_config(args))
    try:
        yield from dump_topic(consumer, topic, tp=TopicPartition, allow_trimmed=args.allow_trimmed)
    finally:
        consumer.close()


# ------------------------------------------------------------------------------------ command
def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    p.add_argument("--bootstrap", required=True)
    p.add_argument("--events-topic", required=True)
    p.add_argument("--rules", required=True, type=Path, metavar="FILE")
    p.add_argument("--alerts-topic", required=True)
    p.add_argument("--journal", type=Path, metavar="FILE")
    p.add_argument("--webhook-log", type=Path, metavar="FILE", action="append", default=[])
    p.add_argument("--stream-log", type=Path, metavar="FILE", action="append", default=[])
    p.add_argument("--late-ms", type=int, default=60_000)
    p.add_argument("--default-stream", default="default", help="of events without the header")
    p.add_argument("--kafka-config-file", default=None, metavar="FILE")
    p.add_argument("--settle-ms", type=int, default=SETTLE_MS, help="time the workers had to write")
    p.add_argument("--allow-empty", action="store_true", help="expecting no alert is right")
    p.add_argument("--allow-trimmed", action="store_true", help="topics may have lost old records")
    p.add_argument(
        "--by-event-ids",
        action="store_true",
        help="compare by rule and bound records, for a topic that had CreateTime (module doc)",
    )
    p.add_argument(
        "--dedup",
        action="store_true",
        help="drop resent events and repeated alerts as the workers and consumers of 3.0 do, and "
        "count the repeats that reached a consumer (module doc)",
    )
    p.add_argument("--event-dedup-window-ms", type=int, default=EVENT_DEDUP_WINDOW_MS)
    p.add_argument("--alert-dedup-window-ms", type=int, default=ALERT_DEDUP_WINDOW_MS)
    return p


Dump = Callable[[argparse.Namespace, str], Iterable[LogRecord]]


def _run(args: argparse.Namespace, dump: Dump, out: TextIO, now_ms: int) -> int:
    rules = read_rules(args.rules.read_text(encoding="utf-8"))
    stored = _Stored()
    if args.journal is not None:
        with args.journal.open(encoding="utf-8") as journal:
            for number, line in enumerate(journal, 1):
                if line.strip():
                    stored.add(_json_line(line, number, "journal"))
    keep = by_event_ids if args.by_event_ids else _slim
    replayer = Replay(
        rules,
        default_stream=args.default_stream,
        keep=keep,
        create_time=args.by_event_ids,
        event_dedup_window_ms=args.event_dedup_window_ms if args.dedup else None,
    )
    events = 0
    # events first: an alert of an event that arrives meanwhile shows as false, never hides one
    for record in dump(args, args.events_topic):
        events += 1
        replayer.feed(record)
        stored.see(record)
    if replayer.newest_ms is None:
        raise CompareError("the events topic is empty: nothing to compare")
    end_ms = max(replayer.newest_ms, now_ms) - args.settle_ms
    overdue = replayer.finish(end_ms)
    expected = replayer.expected
    names: dict[str, set[str]] = {c.rule_id: set() for c in rules if c.version_only}
    for change in rules:
        if change.rule is not None and change.rule_id in names:
            names[change.rule_id].add(change.rule.name)

    repeats = AlertRepeats(args.alert_dedup_window_ms) if args.dedup else None
    records = dump(args, args.alerts_topic)
    alerts, junk = read_alert_topic(records if repeats is None else repeats.keep(records), keep)
    sources = {"alerts": (alerts, 0)}
    for kind, paths in (("webhook", args.webhook_log), ("stream", args.stream_log)):
        for n, path in enumerate(paths, 1):
            with path.open(encoding="utf-8") as lines:
                sources[kind if n == 1 else f"{kind}-{n}"] = read_alert_log(lines, keep)

    lost, refused = stored.lost(), stored.refused_present()
    failed = bool(lost or refused or overdue or junk)
    reports: dict[str, dict[str, Any]] = {}
    for name, (got, skipped) in sources.items():
        report = compare(
            expected, got, args.late_ms, version_only=names, also_allowed=overdue.keys()
        )
        failed = failed or bool(report.missing or report.false or report.differs)
        doc = asdict(report) | {"skipped_lines": skipped}
        del doc["lost_events"]
        if name == "alerts":
            doc["false"] += junk
        reports[name] = doc

    by_rule = {c.rule_id: 0 for c in rules if c.rule_id not in names}
    for alert in expected.values():
        by_rule[alert["rule_id"]] += 1
    inconclusive: list[str] = []
    if not expected and not args.allow_empty:
        inconclusive.append("no alert was expected, so nothing was compared (--allow-empty)")
    if args.journal is not None and not stored.outcomes["stored"]:
        inconclusive.append("the journal holds no stored event")
    for reason in inconclusive:
        print(f"inconclusive: {reason}", file=sys.stderr)
    summary = {
        "events": events,
        "end_ms": end_ms,
        "expected": len(expected),
        "expected_by_rule": by_rule,
        "sources": reports,
        "overdue": sorted(overdue),
        "lost_events": lost,
        "refused_in_topic": refused,
        "journal": None if args.journal is None else dict(stored.outcomes),
        "inconclusive": inconclusive,
    }
    if repeats is not None:
        by_consumer = {name: doc["repeated"] for name, doc in reports.items()}
        at_consumers = sum(by_consumer.values())
        failed = failed or at_consumers > 0
        summary["dedup"] = {
            "repeated_raw": repeats.dropped + replayer.repeated_events,
            "repeated_alerts": repeats.dropped,
            "repeated_events": replayer.repeated_events,
            "repeated_at_consumers": at_consumers,
            "by_consumer": by_consumer,
        }
    print(json.dumps(summary, indent=2), file=out)
    return 1 if failed else 2 if inconclusive else 0


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


def main(
    argv: Sequence[str] | None = None,
    *,
    dump: Dump = _dump,
    out: TextIO | None = None,
    now_ms: Callable[[], int] = _now_ms,
) -> int:
    args = _parser().parse_args(argv)
    try:
        return _run(args, dump, out or sys.stdout, now_ms())
    except CompareError as exc:
        print(f"error: {exc}", file=sys.stderr)
    except Exception as exc:  # noqa: BLE001 - never exit 1, which says something was lost
        print(f"error: the comparison failed ({type(exc).__name__})", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())

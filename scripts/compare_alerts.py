"""What did a run lose? Compares the alerts with a replay of the events topic.

The events topic is read from its start, the engine library runs over it, and its matches are
compared by ``match_id`` with the alerts topic and, if given, with what a webhook receiver and a
stream client wrote down. Four numbers for each of them: **missing** (expected, never got),
**false** (got, not expected), **repeated** (extra copies) and **late** (``emitted_at_ms`` more
than ``--late-ms`` after ``ts_ms``). With the journal of ``event_generator.py`` it also names the
**lost events**: confirmed by the server, yet not in the topic. Exit code 1 if anything is
missing, false or lost, 2 if the comparison could not be made.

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
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from collections import Counter
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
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
from patternstudio.runtime.kafka import parse_rule_document
from patternstudio.runtime.kafka_config import connection_config
from patternstudio.runtime.serialize import match_to_dict

STREAM_HEADER = "patternstudio-stream"
TIME_HEADER = "patternstudio-time"
LOG_APPEND_TIME = 2  # confluent_kafka.TIMESTAMP_LOG_APPEND_TIME
STALL_S = 30.0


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


@dataclass(frozen=True, slots=True)  # a soak run holds millions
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
    partition, or one per partition (a partition without one never sees the change)."""

    rule_id: str
    rule: Rule | None
    offsets: int | Mapping[int, int] = 0
    version_only: bool = False

    def applies(self, partition: int, offset: int) -> bool:
        first = self.offsets if isinstance(self.offsets, int) else self.offsets.get(partition)
        return first is not None and offset >= first


@dataclass(frozen=True)
class Report:
    missing: list[str] = field(default_factory=list)
    false: list[str] = field(default_factory=list)
    repeated: int = 0
    late: int = 0
    lost_events: list[int] = field(default_factory=list)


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


class _Partition:
    """One engine and the time of one partition (design 4.2)."""

    def __init__(self, partition: int, rules: Sequence[RuleChange]) -> None:
        self.partition = partition
        self.engine = Engine()
        self.time: int | None = None
        self._waiting = list(rules)
        self._applied: dict[str, dict[str, Any]] = {}

    def _apply_rules(self, offset: int) -> None:
        waiting = []
        for change in self._waiting:
            if not change.applies(self.partition, offset):
                waiting.append(change)
            elif change.rule is None:
                self.engine.remove_rule(change.rule_id)
                self._applied.pop(change.rule_id, None)
            else:
                dumped = change.rule.model_dump(mode="json")
                if self._applied.get(change.rule_id) != dumped:  # unchanged: state kept
                    self.engine.add_rule(change.rule)
                    self._applied[change.rule_id] = dumped
        self._waiting = waiting

    def feed(self, record: LogRecord, default_stream: str, max_skew_ms: int | None) -> list[Match]:
        if not record.append_time:
            raise CompareError(
                f"offset {record.offset} of partition {record.partition} has no append time: "
                "set message.timestamp.type=LogAppendTime on the events topic"
            )
        self._apply_rules(record.offset)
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
            check_future_skew(ts_ms, record.ts_ms, max_skew_ms)
        except DecodeError:
            return matches  # the worker sends it to the dead letter
        event_id = f"{record.topic}:{record.partition}:{record.offset}"
        return matches + self.engine.on_event(
            event, ts_ms, stream, event_id=event_id, now_ms=self.time
        )


def replay(
    rules: Sequence[RuleChange],
    records: Iterable[LogRecord],
    *,
    default_stream: str = "default",
    max_future_skew_ms: int | None = DEFAULT_MAX_FUTURE_SKEW_MS,
) -> dict[str, dict[str, Any]]:
    """``match_id -> alert`` of the engine over ``records``, one engine per partition."""
    version_only = {change.rule_id for change in rules if change.version_only}
    partitions: dict[tuple[str, int], _Partition] = {}
    out: dict[str, dict[str, Any]] = {}
    for record in sorted(records, key=lambda r: (r.topic, r.partition, r.offset)):
        key = (record.topic, record.partition)
        partition = partitions.get(key)
        if partition is None:
            partition = partitions[key] = _Partition(record.partition, rules)
        for match in partition.feed(record, default_stream, max_future_skew_ms):
            if match.rule_id not in version_only:
                out[match.match_id] = match_to_dict(match)
    return out


# ------------------------------------------------------------------------------------ compare
def compare(
    expected: Mapping[str, dict[str, Any]],
    got: Iterable[dict[str, Any]],
    late_ms: int,
    *,
    version_only: Mapping[str, Collection[str]] | None = None,
) -> Report:
    """The four numbers. ``version_only``: ``rule_id -> names`` of rules whose alerts are only
    checked to carry one of these names. An alert is late by its first arrival."""
    versions = version_only or {}
    copies: Counter[str] = Counter()
    delay: dict[str, int] = {}
    false: set[str] = set()
    for alert in got:
        match_id = str(alert["match_id"])
        copies[match_id] += 1
        names = versions.get(str(alert.get("rule_id")))
        if names is None:
            if match_id not in expected:
                false.add(match_id)
        elif alert.get("rule_name") not in names:
            false.add(match_id)
        emitted, ts_ms = alert.get("emitted_at_ms"), alert.get("ts_ms")
        if isinstance(emitted, int) and isinstance(ts_ms, int):
            delay[match_id] = min(emitted - ts_ms, delay.get(match_id, emitted - ts_ms))
    return Report(
        missing=sorted(set(expected) - set(copies)),
        false=sorted(false),
        repeated=sum(copies.values()) - len(copies),
        late=sum(value > late_ms for value in delay.values()),
    )


def lost_events(journal: Iterable[Mapping[str, Any]], records: Iterable[LogRecord]) -> list[int]:
    """Numbers of the events that the journal says were stored and that are not in ``records``."""
    stored = {(line["run"], line["number"]) for line in journal if line["outcome"] == "stored"}
    for record in records:
        try:
            event = json.loads(record.value)
            stored.discard((event["run"], event["number"]))
        except (ValueError, TypeError, KeyError, RecursionError):
            continue  # a marker, or not an event of the generator
    return sorted(number for _, number in stored)


# ------------------------------------------------------------------------------------ files
def _json_line(text: str, number: int, what: str) -> Any:
    try:
        return json.loads(text)
    except ValueError:
        raise CompareError(f"line {number} of the {what} is not JSON") from None


def read_alert_log(lines: Iterable[str]) -> list[dict[str, Any]]:
    """The alerts of a receiver's log (module doc); other stream events are left out."""
    out: list[dict[str, Any]] = []
    for number, line in enumerate(lines, 1):
        text = line.strip()
        if not text or text.startswith((":", "id:", "event:", "retry:")):
            continue
        doc = _json_line(text.removeprefix("data:"), number, "alert log")
        if isinstance(doc, dict) and "body" in doc:
            body = doc["body"]
            doc = _json_line(body, number, "alert log") if isinstance(body, str) else body
        if isinstance(doc, dict) and "match_id" in doc:
            out.append(doc)
    return out


def read_rules(text: str, records: Sequence[LogRecord]) -> list[RuleChange]:
    """The changes of a rules file (module doc), ``at_ms`` turned into offsets of ``records``."""
    out: list[RuleChange] = []
    for entry in json.loads(text):
        if "rule" not in entry and "at_ms" not in entry:
            rule = parse_rule_document(entry)
            out.append(RuleChange(rule.id, rule))
            continue
        doc = entry["rule"]
        rule_id = entry["rule_id"]
        offsets: int | dict[int, int] = 0
        if "at_ms" in entry:
            offsets = {}
            for record in records:
                if record.ts_ms >= entry["at_ms"]:
                    first = offsets.get(record.partition, record.offset)
                    offsets[record.partition] = min(first, record.offset)
        parsed = None if doc is None else parse_rule_document(doc)
        if parsed is not None and parsed.id != rule_id:
            raise CompareError(f"the change of rule {rule_id!r} holds rule {parsed.id!r}")
        out.append(RuleChange(rule_id, parsed, offsets, bool(entry.get("version_only", False))))
    return out


# ------------------------------------------------------------------------------------ Kafka
def dump_topic(
    consumer: Any,
    topic: str,
    *,
    tp: Callable[[str, int, int], Any],
    monotonic: Callable[[], float] = time.monotonic,
    stall_s: float = STALL_S,
) -> list[DumpRecord]:
    """Every record that ``topic`` holds now, up to the end it has when the call starts."""
    meta = consumer.list_topics(topic, timeout=stall_s).topics.get(topic)
    if meta is None or meta.error is not None or not meta.partitions:
        raise CompareError(f"topic {topic!r} cannot be read")
    ends: dict[int, int] = {}
    starts: list[Any] = []
    for partition in sorted(meta.partitions):
        low, high = consumer.get_watermark_offsets(tp(topic, partition, 0), timeout=stall_s)
        if low > 0:
            print(
                f"warning: {topic} [{partition}] starts at offset {low}: older records are gone",
                file=sys.stderr,
            )
        if high > low:
            ends[partition] = high
            starts.append(tp(topic, partition, low))
    out: list[DumpRecord] = []
    seen_headers: dict[tuple[Any, ...], tuple[Any, ...]] = {}  # one copy of equal ones
    if not ends:
        return out
    consumer.assign(starts)
    seen = monotonic()
    while ends:
        message = consumer.poll(1.0)
        if message is not None and message.error() is None:
            seen = monotonic()
            if message.offset() < ends.get(message.partition(), 0):
                kind, ts_ms = message.timestamp()
                headers = tuple(message.headers() or ())
                out.append(
                    DumpRecord(
                        message.topic(),
                        message.partition(),
                        message.offset(),
                        None,  # the key is not needed
                        message.value() or b"",
                        ts_ms,
                        kind == LOG_APPEND_TIME,
                        seen_headers.setdefault(headers, headers),
                    )
                )
        elif monotonic() - seen > stall_s:
            raise CompareError(f"the end of {topic!r} could not be reached")
        for position in consumer.position([tp(topic, p, 0) for p in ends]):
            if position.offset >= ends.get(position.partition, position.offset + 1):
                del ends[position.partition]
    return out


def _dump(args: argparse.Namespace, topic: str) -> list[DumpRecord]:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {
            **connection_config(args.kafka_config_file),
            "bootstrap.servers": args.bootstrap,
            "group.id": f"patternstudio-compare-{uuid.uuid4().hex}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": "read_committed",
        }
    )
    try:
        return dump_topic(consumer, topic, tp=TopicPartition)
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
    p.add_argument("--webhook-log", type=Path, metavar="FILE")
    p.add_argument("--stream-log", type=Path, metavar="FILE")
    p.add_argument("--late-ms", type=int, default=60_000)
    p.add_argument("--default-stream", default="default", help="of events without the header")
    p.add_argument("--kafka-config-file", default=None, metavar="FILE")
    return p


def _lines(path: Path) -> list[str]:
    return path.read_text(encoding="utf-8").splitlines()


def _run(args: argparse.Namespace, dump: Callable[..., list[DumpRecord]], out: TextIO) -> int:
    # events first: an alert of an event that arrives meanwhile shows as false, never hides one
    events = dump(args, args.events_topic)
    if not events:
        raise CompareError("the events topic is empty: nothing to compare")
    rules = read_rules(args.rules.read_text(encoding="utf-8"), events)
    expected = replay(rules, events, default_stream=args.default_stream)
    names: dict[str, set[str]] = {c.rule_id: set() for c in rules if c.version_only}
    for change in rules:
        if change.rule is not None and change.rule_id in names:
            names[change.rule_id].add(change.rule.name)
    alerts = dump(args, args.alerts_topic)
    sources = {"alerts": read_alert_log(r.value.decode("utf-8") for r in alerts)}
    for name, path in (("webhook", args.webhook_log), ("stream", args.stream_log)):
        if path is not None:
            sources[name] = read_alert_log(_lines(path))
    lost: list[int] = []
    if args.journal is not None:
        journal = [
            _json_line(line, number, "journal")
            for number, line in enumerate(_lines(args.journal), 1)
            if line.strip()
        ]
        lost = lost_events(journal, events)
    failed = bool(lost)
    reports: dict[str, dict[str, Any]] = {}
    for name, got in sources.items():
        report = compare(expected, got, args.late_ms, version_only=names)
        failed = failed or bool(report.missing or report.false)
        reports[name] = asdict(report)
        del reports[name]["lost_events"]
    summary = {
        "events": len(events),
        "expected": len(expected),
        "sources": reports,
        "lost_events": lost,
    }
    print(json.dumps(summary, indent=2), file=out)
    return 1 if failed else 0


def main(
    argv: Sequence[str] | None = None,
    *,
    dump: Callable[..., list[DumpRecord]] = _dump,
    out: TextIO | None = None,
) -> int:
    args = _parser().parse_args(argv)
    try:
        return _run(args, dump, out or sys.stdout)
    except CompareError as exc:
        print(f"error: {exc}", file=sys.stderr)
    except Exception as exc:  # noqa: BLE001 - never exit 1, which says something was lost
        print(f"error: the comparison failed ({type(exc).__name__})", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())

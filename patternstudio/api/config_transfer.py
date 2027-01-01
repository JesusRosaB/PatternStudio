"""The rules of a SQLite database of 2.0 into the config topic, and back (design 7).

**Import** (``serve --import-db FILE``). Runs at the start of an instance, after the config topic
and the rules topic were read and before ``["meta"]`` is compared and the rules topic repaired
(:mod:`patternstudio.api.config_repair`). It brings rules with their versions, numbers and times,
rules that are switched off, streams, and the deleted rules that the workers may still hold: these
get a tombstone in the rules topic. Every rule gets its record in the rules topic in the same
transaction, as the workers read it from 2.0, so a rule that did not change is published with equal
content and the workers keep its open runs. A rule that this release refuses is imported as it is
and listed as ``invalid``. A row in a format that this release does not know (a rule of 1.x,
which no API of 2.x stored) is not imported: :attr:`ImportReport.invalid` names it with
``unknown_rule_format``. A rule with an unsafe regex (:func:`check_regex_safety`, as the API
checks every rule it takes) is imported switched off, is not published, and is listed too:
enabling it answers ``unsafe_regex`` until it is changed. Webhooks were in the memory of 2.0 only.
Versions above ``max_rule_versions`` are kept as they are, until the next change of the rule.

**The file** is opened read-only and copied into memory at once (one snapshot), so going back means
starting the 2.0 API with it. Every error of reading it refuses the import, before anything is
written. Its content (not its name or time) gives the *content hash* that the marks carry.

**Live rules.** Before anything is written, the file is compared with the rules topic. A live rule
there that the file neither holds nor has deleted would be taken away from the workers: the import
is refused, naming such rules, unless ``allow_removals`` (``--import-allow-removals``) says that
they are to go. They get a tombstone then. A file without any rule beside live rules is refused in
the same way. So the checks of the start that come after the import (``settle_meta``) find nothing
to refuse, and a refused import can be done again with the right file.

**Transactions** hold at most :data:`BATCH_RECORDS` records, so a large file needs several. The
first one writes the mark of an import that has begun (``Meta.importing``), the last one the mark
of the end (``Meta.imported``), as its last record. Both are ``"<content hash> <unique id>"``. A
small file is one transaction with the mark of the end only. An import that was cut short is made
again from the beginning by the next start with ``--import-db`` and the same content, which gives
the same records. A file with another content is refused then: the rules of both would be mixed,
and a new config topic is the way out. While the mark of the beginning is there, the other
instances are not ready (:mod:`patternstudio.api.replica`), and none compares or repairs the rules
topic, which would take rules away that are not imported yet: ``settle_meta`` and the repair look
at the mark inside their own transactions. Once the mark of the end is there, ``--import-db``
writes nothing and says so; the file need not exist any more. An import only goes into a config
topic that holds nothing but ``["meta"]``, or that holds an import of the same content that was
cut short.

**Records too large** for a topic stop the import before anything is written, naming the rule.

**Export** (``export-db``): reads the config topic and writes a new file with the schema of the
SQLite store (2). Every rule is ``deployed`` there: the rules topic holds them. It never writes over
a file. Rules and versions are written in format 3, upgraded from what the topic holds (P9); one
that this release refuses is copied as it is stored and listed in :attr:`ExportReport.broken`. So
the API of 2.x cannot read the export: going back to 2.x imports an export made with 2.x.
"""

from __future__ import annotations

import dataclasses
import glob
import hashlib
import json
import logging
import os
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from patternstudio.api.config_reader import ConfigFollower
from patternstudio.api.config_records import (
    ConfigState,
    Key,
    Meta,
    RuleHead,
    VersionRecord,
    encode_key,
    encode_value,
    readable_rule,
    rebuilt_routes,
)
from patternstudio.api.config_repair import (
    BATCH_BYTES,
    StartRefused,
    _persist,
    _record_of,
    _some,
    check_settings,
)
from patternstudio.api.config_store import KafkaChanges
from patternstudio.api.config_writer import ConfigWriter, Draft
from patternstudio.api.limits import MAX_STRING_LEN
from patternstudio.api.safety import check_regex_safety
from patternstudio.api.store import (
    RULES_SCHEMA_VERSION,
    SCHEMA_VERSION,
    SqliteRuleStore,
    UnreadableRule,
)
from patternstudio.api.streams import SqliteStreamRegistry, StreamSchema
from patternstudio.ir.models import is_current_ir
from patternstudio.ir.upgrade import UpgradeError, upgrade

log = logging.getLogger("patternstudio.api")

__all__ = [
    "ExportRefused",
    "ExportReport",
    "ImportRefused",
    "ImportReport",
    "KeepingState",
    "export_db",
    "export_topic",
    "import_db",
]

BATCH_RECORDS = 200
"""Of one transaction, in both topics, the barrier included."""
TRANSACTION_S = 60.0
"""For each transaction, which is tried again for so long."""
TOPIC_MAX_RECORD_BYTES = 1_048_588  # the default of the brokers
RECORD_OVERHEAD = 128
"""Bytes that a record needs besides its key and value, with some room."""
_OPERATION = "0" * 32  # as long as an operation id, to measure records


class ImportRefused(StartRefused):
    """The file is not imported; nothing was written, or what an earlier attempt left. The text is
    for the log."""


class ExportRefused(Exception):
    """No file was written. The text is for the log."""


@dataclass(frozen=True)
class ImportReport:
    """Counts of what was written. ``refused``: ids of rules that this release refuses (imported
    as they are), that have an unsafe regex (imported switched off) or that are no rule at all
    (not imported). ``invalid``: ``(rule id, reason)`` of the rows that are not imported because of
    their format (``unknown_rule_format``). ``done_before``: the mark of a complete
    import was there, and nothing was written. ``removals`` counts the deleted rules of the file and
    the live rules that ``allow_removals`` takes away. ``content``: the content hash of the file."""

    rules: int
    versions: int
    streams: int
    removals: int
    refused: list[str]
    done_before: bool
    content: str = dataclasses.field(default="", compare=False)
    invalid: list[tuple[str, str]] = dataclasses.field(default_factory=list)


@dataclass(frozen=True)
class ExportReport:
    rules: int
    versions: int
    streams: int
    left_out: list[str]
    """Rules whose records in the config topic cannot be read."""
    webhooks: int
    """In the topic, but not in the file: a database of 2.0 keeps none."""
    broken: list[tuple[str, str]] = dataclasses.field(default_factory=list)
    """Rules (``id``) and versions (``id vN``) that this release refuses, copied as stored, with
    the reason of :class:`~patternstudio.ir.upgrade.UpgradeError`."""


class _AlreadyDone(Exception):
    def __init__(self, imported: str) -> None:
        super().__init__(imported)
        self.imported = imported


def content_of(mark: str) -> str:
    """The content hash in a mark of an import."""
    return mark.split(" ", 1)[0]


# -- the file -------------------------------------------------------------------------------------


@dataclass(frozen=True)
class _Stream:
    name: str
    schema: StreamSchema


@dataclass(frozen=True)
class _Version:
    record: VersionRecord


@dataclass(frozen=True)
class _Head:
    head: RuleHead
    value: bytes | None  # for the rules topic
    refused: bool


@dataclass(frozen=True)
class _Removal:
    rule_id: str


_Unit = _Stream | _Version | _Head | _Removal


@dataclass(frozen=True)
class _File:
    units: list[_Unit]
    content: str
    refused: list[str]  # by this release, imported as they are
    skipped: list[str]  # rows that are no rule, not imported
    skipped_versions: list[str]
    unsafe: list[str] = dataclasses.field(default_factory=list)  # imported switched off
    invalid: list[tuple[str, str]] = dataclasses.field(default_factory=list)  # (id, reason)

    @property
    def rule_ids(self) -> set[str]:
        return {u.head.rule_id for u in self.units if isinstance(u, _Head)}

    @property
    def removals(self) -> set[str]:
        return {u.rule_id for u in self.units if isinstance(u, _Removal)}


def _read(path: Path, max_text_len: int = MAX_STRING_LEN) -> _File:
    """All that the file holds, from one snapshot. Raises :class:`ImportRefused`. Rules with an
    unsafe regex for texts of ``max_text_len`` are switched off after the content hash, which
    depends on the file only."""
    snapshot = _snapshot(path)
    try:
        skipped: tuple[list[str], list[str]] = ([], [])
        invalid: list[tuple[str, str]] = []
        units = list(_units(snapshot, skipped, invalid))
    except (sqlite3.Error, ValueError, TypeError, KeyError, OverflowError, RecursionError) as exc:
        raise ImportRefused(f"{path.name} cannot be read: {type(exc).__name__}") from None
    finally:
        snapshot.close()
    digest = hashlib.sha256()
    for unit in units:
        digest.update(_canonical(unit))
    refused = sorted(u.head.rule_id for u in units if isinstance(u, _Head) and u.refused)
    unsafe: list[str] = []
    units = [_safe(unit, max_text_len, unsafe) for unit in units]
    content = f"sha256:{digest.hexdigest()[:16]}"
    return _File(units, content, refused, *skipped, unsafe=sorted(unsafe), invalid=sorted(invalid))


def _safe(unit: _Unit, max_text_len: int, unsafe: list[str]) -> _Unit:
    """``unit``, or a rule with an unsafe regex switched off, so that nothing publishes it."""
    if not isinstance(unit, _Head) or unit.refused or not unit.head.enabled:
        return unit  # refused: unreadable here and by the workers. Off: it stays so, unpublished
    try:
        rule = readable_rule(unit.head).rule
    except UnreadableRule:
        return unit
    if not check_regex_safety(rule, max_text_len):
        return unit
    unsafe.append(unit.head.rule_id)
    head = dataclasses.replace(unit.head, enabled=False)
    value, refused = _record_of(head)
    return _Head(head, value, refused)


def _canonical(unit: _Unit) -> bytes:
    if isinstance(unit, _Stream):
        data: Any = ["stream", unit.name, unit.schema.fields, unit.schema.description]
    elif isinstance(unit, _Version):
        data = ["version", dataclasses.asdict(unit.record)]
    elif isinstance(unit, _Head):
        data = ["rule", dataclasses.asdict(unit.head)]
    else:
        data = ["removal", unit.rule_id]
    return json.dumps(data, sort_keys=True, ensure_ascii=False).encode() + b"\n"


def _snapshot(path: Path) -> sqlite3.Connection:
    """The file, copied into memory. Raises :class:`ImportRefused` for a file that is no database
    of rules.

    A file of the store is in WAL mode, and SQLite reads one only if it may make the files ``-wal``
    and ``-shm`` beside it. In a directory that cannot be written, a file without changes in its
    ``-wal`` (closed by its last user) is read as one that never changes: nothing else may use it
    then. A link is followed first, as SQLite does."""
    real = path.resolve()
    if not real.is_file():
        raise ImportRefused(f"--import-db: there is no file {str(path)!r}")
    wal = real.with_name(real.name + "-wal")
    changes = wal.exists() and wal.stat().st_size > 0
    if changes:
        log.warning(
            "%s has changes in %s that were not written into it: is the API of 2.0 still running? "
            "Stop it before the import",
            *(path.name, wal.name),
        )
    try:
        source = _opened(real, "?mode=ro")
    except _NotOpened as exc:
        if not exc.readonly or changes:
            raise
        source = _opened(real, "?mode=ro&immutable=1")
    try:
        memory = sqlite3.connect(":memory:")
        source.backup(memory)
    except sqlite3.Error as exc:
        raise ImportRefused(f"{path.name} cannot be read: {type(exc).__name__}") from None
    finally:
        source.close()
    return memory


class _NotOpened(ImportRefused):
    def __init__(self, text: str, *, readonly: bool = False) -> None:
        super().__init__(text)
        self.readonly = readonly


def _opened(path: Path, options: str) -> sqlite3.Connection:
    try:
        conn = sqlite3.connect(path.as_uri() + options, uri=True)
    except sqlite3.Error as exc:
        raise ImportRefused(f"{path.name} cannot be opened: {type(exc).__name__}") from None
    try:
        tables = _tables(conn)
        found = None
        if {"schema_version", "rules", "rule_versions"} <= tables:
            found = conn.execute("SELECT MAX(version) FROM schema_version").fetchone()[0]
        if found is None:
            raise ImportRefused(f"{path.name} is no database of PatternStudio rules")
        if found > SCHEMA_VERSION:
            raise ImportRefused(
                f"{path.name} has schema {found}, this release knows up to {SCHEMA_VERSION}"
            )
    except sqlite3.Error as exc:
        conn.close()
        # "attempt to write a readonly database" on Linux, "unable to open" on Windows
        text = str(exc)
        readonly = isinstance(exc, sqlite3.OperationalError) and (
            "readonly" in text or "unable to open" in text
        )
        why = "SQLite may not write the directory of the file" if readonly else type(exc).__name__
        raise _NotOpened(f"{path.name} cannot be read: {why}", readonly=readonly) from None
    except BaseException:
        conn.close()
        raise
    return conn


def _tables(conn: sqlite3.Connection) -> set[str]:
    return {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}


def _document(text: str, rule_id: str) -> dict[str, Any] | None:
    """The stored rule as an object; ``None`` if it is not one with this id."""
    try:
        found = json.loads(text)
    except (ValueError, RecursionError):
        return None
    return found if isinstance(found, dict) and found.get("id") == rule_id else None


def _units(
    conn: sqlite3.Connection,
    skipped: tuple[list[str], list[str]],
    invalid: list[tuple[str, str]],
) -> Iterator[_Unit]:
    """All that the file holds, in the order in which it is written. Rows that are no rule are
    left out, and named in ``skipped``: rule ids, and versions. Rules in a format that this
    release does not know are left out too, and named in ``invalid`` with the reason."""
    tables = _tables(conn)
    if "streams" in tables:
        for name, fields, description in conn.execute(
            "SELECT name, fields_json, description FROM streams ORDER BY name"
        ):
            yield _Stream(str(name), StreamSchema(dict(json.loads(fields)), str(description)))
    # the first store of schema 1 had no generation
    columns = {str(r[1]) for r in conn.execute("PRAGMA table_info(rules)")}
    generation_of = "generation" if "generation" in columns else "1"
    ids: set[str] = set()
    rows = conn.execute(
        "SELECT id, name, rule_json, enabled, version, created_at_ms, updated_at_ms, "
        f"{generation_of} FROM rules ORDER BY id"
    ).fetchall()
    for rule_id, name, text, enabled, version, created, updated, generation in rows:
        rule_id = str(rule_id)
        ids.add(rule_id)
        document = _document(str(text), rule_id)
        if document is None:
            skipped[0].append(rule_id)
            continue
        if not is_current_ir(document):
            skipped[0].append(rule_id)
            invalid.append((rule_id, "unknown_rule_format"))
            continue
        versions = conn.execute(
            "SELECT version, rule_json, created_at_ms, note FROM rule_versions"
            " WHERE rule_id = ? ORDER BY version",
            (rule_id,),
        )
        for number, old_text, old_created, note in versions.fetchall():
            old = _document(str(old_text), rule_id)
            if old is None:
                skipped[1].append(f"{rule_id} v{number}")
                continue
            record = VersionRecord(rule_id, int(number), int(old_created), str(note), old, "")
            yield _Version(record)
        head = RuleHead(
            *(rule_id, str(name), bool(enabled), int(version), int(created), int(updated)),
            generation=int(generation),
            rules_offset=None,
            document=document,
            operation="",
        )
        value, refused = _record_of(head)
        yield _Head(head, value, refused)
    if "pending_removals" in tables:
        for (rule_id,) in conn.execute("SELECT rule_id FROM pending_removals ORDER BY rule_id"):
            if str(rule_id) not in ids:
                yield _Removal(str(rule_id))


def _records(unit: _Unit) -> int:
    return 2 if isinstance(unit, _Head) else 1


def _sizes(unit: _Unit) -> list[tuple[str, int]]:
    """Of the records of ``unit``: to which topic, and how large."""
    if isinstance(unit, _Stream):
        return [("config", _size(("stream", unit.name), unit.schema))]
    if isinstance(unit, _Version):
        record = dataclasses.replace(unit.record, operation=_OPERATION)
        return [("config", _size(("version", record.rule_id, record.version), record))]
    if isinstance(unit, _Head):
        head = dataclasses.replace(unit.head, rules_offset=2**62, operation=_OPERATION)
        rules = len(head.rule_id.encode()) + len(unit.value or b"")
        return [("rules", rules), ("config", _size(("rule", head.rule_id), head))]
    return [("rules", len(unit.rule_id.encode()))]


def _size(key: Key, value: Any) -> int:
    return len(encode_key(key)) + len(encode_value(value) or b"")


def _what(unit: _Unit) -> str:
    if isinstance(unit, _Stream):
        return f"stream {unit.name!r}"
    if isinstance(unit, _Version):
        return f"rule {unit.record.rule_id!r}: its version {unit.record.version}"
    if isinstance(unit, _Head):
        return f"rule {unit.head.rule_id!r}"
    return f"the removal of rule {unit.rule_id!r}"


# -- the import -----------------------------------------------------------------------------------


def import_db(
    path: Path,
    changes: KafkaChanges,
    *,
    expected: Meta,
    live_rules: Collection[str] = (),
    allow_removals: bool = False,
    timeout_s: float = TRANSACTION_S,
    max_text_len: int = MAX_STRING_LEN,
) -> ImportReport:
    """Import ``path`` into the config topic of ``changes``, whose reader has loaded it.
    ``expected`` are the settings of this instance, written into an empty topic. ``live_rules``:
    the ids of the rules that the rules topic holds, newly confirmed; see "Live rules" in the
    module doc. ``max_text_len``: the longest text that a regex reads (``MAX_EVENT_STRING_LEN``).

    Raises :class:`ImportRefused`, and what :meth:`ConfigWriter.run` raises if a transaction does
    not succeed for ``timeout_s``."""
    writer, reader = changes.writer, changes.reader
    topic = writer.config_topic
    meta = reader.state.meta
    if meta is not None and meta.imported is not None:
        return _done_before(path, topic, meta.imported)
    found = _read(path, max_text_len)
    _check_sizes(found.units, _limits(writer, reader), path)
    units = found.units + _taken_away(found, topic, writer.rules_topic, live_rules, allow_removals)
    _log_file(found, path)
    mark = f"{found.content} {uuid.uuid4().hex[:8]}"
    try:
        for i, (batch, last) in enumerate(_last(_batches(units))):
            work = _work(batch, topic, expected, first=i == 0, last=last, mark=mark)
            _persist(writer, work, time.monotonic() + timeout_s)
    except _AlreadyDone as exc:
        if exc.imported != mark:  # else it is the own commit, whose answer was lost
            if content_of(exc.imported) != found.content:
                there = content_of(exc.imported)
                raise ImportRefused(_mixed(topic, there, found.content)) from None
            log.info("another instance has imported %s meanwhile", path.name)
            return _report(units, found, done_before=True)
    report = _report(units, found, done_before=False)
    log.info(
        "%s was imported into config topic %r (content %s): %d rules, %d versions, %d streams, "
        "%d removals",
        *(path.name, topic, found.content, report.rules, report.versions, report.streams),
        report.removals,
    )
    return report


def _report(units: Iterable[_Unit], found: _File, *, done_before: bool) -> ImportReport:
    counts = {_Head: 0, _Version: 0, _Stream: 0, _Removal: 0}
    for unit in units:
        counts[type(unit)] += 1
    return ImportReport(
        *(counts[_Head], counts[_Version], counts[_Stream], counts[_Removal]),
        refused=sorted(found.refused + found.skipped + found.unsafe),
        done_before=done_before,
        content=found.content,
        invalid=found.invalid,
    )


def _done_before(path: Path, topic: str, imported: str) -> ImportReport:
    """Also when the file is not there any more: it is not needed."""
    log.warning(
        "config topic %r was already imported (content %s): --import-db %s imports nothing. Leave "
        "the option out",
        *(topic, content_of(imported), path.name),
    )
    if path.exists():
        try:
            content = _read(path).content
        except ImportRefused:
            content = None
        if content is not None and content != content_of(imported):
            log.warning(
                "%s is another file than the one that was imported (content %s, imported %s). To "
                "import it instead, use a new config topic",
                *(path.name, content, content_of(imported)),
            )
    return ImportReport(0, 0, 0, 0, [], done_before=True, content=content_of(imported))


def _mixed(topic: str, there: str, here: str) -> str:
    return (
        f"config topic {topic!r} holds an import of another file (content {there}); this one has "
        f"content {here}. The rules of both would be mixed. Import the file with content {there} "
        "again, or start over with a new config topic"
    )


def _taken_away(
    found: _File, topic: str, rules_topic: str, live: Collection[str], allowed: bool
) -> list[_Unit]:
    """Removals of the live rules that the file does not have. Raises :class:`ImportRefused`."""
    missing = sorted(set(live) - found.rule_ids - found.removals)
    if not missing:
        return []
    named = f"{len(missing)} ({_some(missing)})"
    if not allowed:
        if not found.rule_ids:
            why = f"holds no rule, but rules topic {rules_topic!r} holds {named} live ones"
        else:
            why = (
                f"does not hold {named} live rules of rules topic {rules_topic!r}, nor has it "
                "deleted them"
            )
        raise ImportRefused(
            f"the file {why}. The import would take them away from the workers. Is it the right "
            "file? If they are to go, start with --import-allow-removals. Nothing was imported "
            f"into config topic {topic!r}"
        )
    log.warning(
        "live rules of rules topic %r that the file does not hold are taken away from the workers "
        "(--import-allow-removals): %s",
        *(rules_topic, named),
    )
    return [_Removal(rule_id) for rule_id in missing]


def _log_file(found: _File, path: Path) -> None:
    if found.refused:
        log.warning(
            "rules of %s that this release refuses are imported as they are, listed as invalid; "
            "each worker decides whether it can run them (%d): %s",
            *(path.name, len(found.refused), _some(found.refused)),
        )
    if found.unsafe:
        log.warning(
            "rules of %s with an unsafe regex are imported switched off and not published; change "
            "them before you enable them (%d): %s",
            *(path.name, len(found.unsafe), _some(found.unsafe)),
        )
    if found.invalid:
        log.error(
            "rows of %s in a format that this release does not know are not imported (%d): %s",
            *(path.name, len(found.invalid), _some([rule_id for rule_id, _ in found.invalid])),
        )
    unknown = {rule_id for rule_id, _ in found.invalid}
    rows = [r for r in found.skipped if r not in unknown] + found.skipped_versions
    if rows:
        log.error(
            "rows of %s that hold no rule are not imported (%d): %s",
            *(path.name, len(rows), _some(rows)),
        )


def _limits(writer: ConfigWriter, reader: ConfigFollower) -> dict[str, int]:
    """The largest record of each topic."""
    limits: dict[str, int] = {}
    for name, topic in (("config", writer.config_topic), ("rules", writer.rules_topic)):
        found = reader.topic_settings(topic)
        if found is None:
            log.warning(
                "the settings of topic %r cannot be read: the import takes records of up to %d "
                "bytes for granted",
                *(topic, TOPIC_MAX_RECORD_BYTES),
            )
            found = {}
        try:
            topic_max = int(found.get("max.message.bytes", TOPIC_MAX_RECORD_BYTES))
        except ValueError:
            topic_max = TOPIC_MAX_RECORD_BYTES
        limits[name] = min(topic_max, writer.max_record_bytes)
    return limits


def _check_sizes(units: Iterable[_Unit], limits: Mapping[str, int], path: Path) -> None:
    """Raises :class:`ImportRefused` for a record that is too large."""
    for unit in units:
        for topic, size in _sizes(unit):
            if size + RECORD_OVERHEAD > limits[topic]:
                raise ImportRefused(
                    f"{_what(unit)} has {size} bytes, more than the {topic} topic takes in one "
                    f"record ({limits[topic]} bytes). Nothing was imported from {path.name}"
                )


def _batches(units: Iterable[_Unit]) -> Iterator[list[_Unit]]:
    """One record of each transaction is the barrier, and one is kept for ``["meta"]``."""
    batch: list[_Unit] = []
    count, size = 2, 0
    for unit in units:
        records, length = _records(unit), sum(s for _, s in _sizes(unit))
        if batch and (count + records > BATCH_RECORDS or size + length > BATCH_BYTES):
            yield batch
            batch, count, size = [], 2, 0
        batch.append(unit)
        count, size = count + records, size + length
    yield batch


def _last[T](items: Iterator[T]) -> Iterator[tuple[T, bool]]:
    """Each item, and whether it is the last one."""
    previous = next(items)
    for item in items:
        yield previous, False
        previous = item
    yield previous, True


def _work(
    batch: list[_Unit], topic: str, expected: Meta, *, first: bool, last: bool, mark: str
) -> Callable[[ConfigState, str], tuple[None, Draft | None]]:
    """One transaction. ``_check`` runs inside each, so the last one writes the mark of the end
    only after the settings were compared once more."""

    def work(state: ConfigState, operation: str) -> tuple[None, Draft | None]:
        base = _check(state, topic, expected, first, mark)
        meta: Meta | None = None
        if last:
            meta = dataclasses.replace(base, importing=None, imported=mark)
        elif first:
            meta = dataclasses.replace(base, importing=mark, imported=None)
        heads_of_batch = [unit for unit in batch if isinstance(unit, _Head)]
        removals = [unit.rule_id for unit in batch if isinstance(unit, _Removal)]
        rules = [(unit.head.rule_id, unit.value) for unit in heads_of_batch]
        rules += [(rule_id, None) for rule_id in removals]

        def config(offsets: Mapping[str, int]) -> list[tuple[Key, Any]]:
            records: list[tuple[Key, Any]] = []
            for unit in batch:
                if isinstance(unit, _Stream):
                    records.append((("stream", unit.name), unit.schema))
                elif isinstance(unit, _Version):
                    found = dataclasses.replace(unit.record, operation=operation)
                    records.append((("version", found.rule_id, found.version), found))
                elif isinstance(unit, _Head):
                    rule_id = unit.head.rule_id
                    head = dataclasses.replace(
                        unit.head, rules_offset=offsets[rule_id], operation=operation
                    )
                    records.append((("rule", rule_id), head))
            if last:  # the routes of every rule, the imported ones with those of before
                heads = {head.rule_id: head for head in state.rules()}
                heads |= {unit.head.rule_id: unit.head for unit in heads_of_batch}
                for rule_id in removals:
                    heads.pop(rule_id, None)
                broken = [str(key[1]) for key in state.broken if key[0] == "route"]
                routed = rebuilt_routes(heads.values(), meta or base, state.routes, broken)
                records += [(("route", topic), route) for topic, route in routed.items()]
            if meta is not None:
                records.append((("meta",), meta))  # the last record
            return records

        return None, Draft(rules, config)

    return work


def _check(state: ConfigState, topic: str, expected: Meta, first: bool, mark: str) -> Meta:
    """What ``["meta"]`` is to be built from: the record that is there, so that a setting that
    another instance changed is not changed back."""
    check_settings(topic, state, expected)
    found = state.meta
    if found is not None and found.imported is not None:
        raise _AlreadyDone(found.imported)
    begun = None if found is None else found.importing
    if begun is not None:
        # a cut-short import of the same content is done again: the same records
        if content_of(begun) != content_of(mark):
            raise ImportRefused(_mixed(topic, content_of(begun), content_of(mark)))
    elif not first:
        raise ImportRefused(
            f"the mark of the import into config topic {topic!r} is gone; this import stops. "
            "Start one instance with --import-db"
        )
    elif not state.empty:
        raise ImportRefused(
            f"config topic {topic!r} holds rules, streams or webhooks already, and no import "
            "has begun there: a database is imported into an empty config topic only. Nothing "
            "was imported"
        )
    return expected if found is None else found


# -- the export -----------------------------------------------------------------------------------


class KeepingState(ConfigState):
    """A :class:`ConfigState` that keeps the old versions whole, for the export."""

    def __init__(self) -> None:
        super().__init__()
        self._kept: dict[tuple[str, int], VersionRecord] = {}
        self._kept_lock = threading.Lock()

    def _put(self, offset: int, key: Key, value: Any) -> None:
        super()._put(offset, key, value)
        if key[0] == "version":
            with self._kept_lock:
                where = (str(key[1]), int(key[2]))
                if isinstance(value, VersionRecord):
                    self._kept[where] = value
                else:
                    self._kept.pop(where, None)

    def version(self, rule_id: str, number: int) -> VersionRecord | None:
        with self._kept_lock:
            return self._kept.get((rule_id, number))


def export_topic(
    bootstrap: str,
    topic: str,
    path: Path,
    *,
    config: Mapping[str, Any] | None = None,
    timeout_s: float = 60.0,
) -> ExportReport:
    """Read config topic ``topic`` and write it into the new file ``path``. Raises
    :class:`ExportRefused`, :class:`FileExistsError`, and ``SourceError`` if the topic cannot be
    read."""
    if path.exists():
        raise FileExistsError(f"{path} exists; the export writes a new file only")
    reader = ConfigFollower(bootstrap, topic, KeepingState(), config=config)
    reader.start()
    try:
        if not reader.wait_loaded(timeout_s):
            raise ExportRefused(
                reader.problem() or f"config topic {topic!r} was not read in {timeout_s:.0f} s"
            )
        return export_db(path, reader)
    finally:
        reader.stop()


def export_db(path: Path, reader: ConfigFollower) -> ExportReport:
    """Write what ``reader`` has loaded (with a :class:`KeepingState`) into the new ``path``."""
    state = reader.state
    if not isinstance(state, KeepingState):
        raise TypeError("the export needs a reader with a KeepingState")
    if path.exists():
        raise FileExistsError(f"{path} exists; the export writes a new file only")
    meta = state.meta
    if meta is not None and meta.importing is not None:
        raise ExportRefused(
            f"config topic {reader.topic!r} holds an import that is not complete "
            f"({meta.importing}): start an instance with --import-db first"
        )
    _remove_parts(path)
    part = path.with_name(f".{path.name}.{uuid.uuid4().hex[:8]}{PART}")
    try:
        report = _write(part, state)
        _place(part, path)
    finally:
        for left in _part_files(part):
            left.unlink(missing_ok=True)
    if report.left_out:
        log.warning(
            "rules whose records in config topic %r cannot be read are not exported (%d): %s",
            *(reader.topic, len(report.left_out), _some(report.left_out)),
        )
    if report.broken:
        log.warning(
            "rules and versions that this release refuses are exported as they are stored (%d): %s",
            *(len(report.broken), _some([f"{name} ({why})" for name, why in report.broken])),
        )
    if report.webhooks:
        log.warning(
            "%d webhooks are not exported: a database keeps none. Register them again",
            report.webhooks,
        )
    log.info(
        "config topic %r was exported into %s: %d rules, %d versions, %d streams",
        *(reader.topic, path.name, report.rules, report.versions, report.streams),
    )
    return report


PART = ".part"
"""The end of the name of a file that an export writes, before it gets its name."""


def _part_files(part: Path) -> list[Path]:
    return [part, part.with_name(part.name + "-wal"), part.with_name(part.name + "-shm")]


def _remove_parts(path: Path) -> None:
    """What an export into ``path`` that was cut short left behind."""
    for part in sorted(path.parent.glob(f".{glob.escape(path.name)}.*{PART}")):
        log.warning("%s was left behind by an export that was cut short; it is removed", part.name)
        for left in _part_files(part):
            left.unlink(missing_ok=True)


def _place(part: Path, path: Path) -> None:
    """Give ``part`` the name ``path``, never over a file. Raises :class:`FileExistsError`."""
    try:
        os.link(part, path)
        return
    except FileExistsError:
        raise FileExistsError(f"{path} exists; the export writes a new file only") from None
    except OSError:  # a file system without links: the name is taken first
        pass
    try:
        os.close(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY))
    except FileExistsError:
        raise FileExistsError(f"{path} exists; the export writes a new file only") from None
    try:
        os.replace(part, path)
    except BaseException:
        path.unlink(missing_ok=True)
        raise


def _write(path: Path, state: KeepingState) -> ExportReport:
    # the schema of the rules, as the store makes it: 2.x opens the file
    SqliteRuleStore(str(path), schema=RULES_SCHEMA_VERSION).close()
    SqliteStreamRegistry(str(path)).close()
    left_out = sorted(str(key[1]) for key in state.broken if key[0] == "rule")
    broken: list[tuple[str, str]] = []
    rules = versions = 0
    conn = sqlite3.connect(path)
    try:
        with conn:
            for head in state.rules():
                document = _upgraded(head.document, head.rule_id, broken)
                tags = document.get("tags")
                conn.execute(
                    "INSERT INTO rules (id, name, rule_json, enabled, tags_json, version,"
                    " created_at_ms, updated_at_ms, deploy_status, deploy_error, generation)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'deployed', NULL, ?)",
                    (
                        *(head.rule_id, head.name, _text(document), int(head.enabled)),
                        json.dumps(tags if isinstance(tags, list) else []),
                        *(head.version, head.created_at_ms, head.updated_at_ms, head.generation),
                    ),
                )
                rules += 1
                for number in sorted(state.version_offsets(head.rule_id)):
                    found = state.version(head.rule_id, number)
                    if found is None:
                        continue
                    name = f"{head.rule_id} v{number}"
                    conn.execute(
                        "INSERT INTO rule_versions (rule_id, version, rule_json, created_at_ms,"
                        " note) VALUES (?, ?, ?, ?, ?)",
                        (
                            head.rule_id,
                            number,
                            _text(_upgraded(found.document, name, broken)),
                            found.created_at_ms,
                            found.note,
                        ),
                    )
                    versions += 1
            streams = state.streams()
            for name, schema in streams.items():
                conn.execute(
                    "INSERT INTO streams (name, fields_json, description) VALUES (?, ?, ?)",
                    (name, json.dumps(schema.fields, ensure_ascii=False), schema.description),
                )
        conn.execute("PRAGMA journal_mode=DELETE")  # one file, without -wal and -shm
    except sqlite3.IntegrityError as exc:
        raise ExportRefused(f"the rules do not fit into a database: {exc}") from None
    finally:
        conn.close()
    # without the secret key the webhooks of format 2 cannot be read: they count all the same
    webhooks = len(state.webhooks()) + sum(key[0] == "webhook" for key in state.broken)
    return ExportReport(rules, versions, len(streams), left_out, webhooks, broken)


def _upgraded(document: dict[str, Any], name: str, broken: list[tuple[str, str]]) -> dict[str, Any]:
    """``document`` in format 3 (P9); as it is, and named in ``broken``, if this release refuses
    it."""
    try:
        return upgrade(document).model_dump(mode="json")
    except UpgradeError as exc:
        broken.append((name, exc.reason))
        return document


def _text(document: dict[str, Any]) -> str:
    """As the SQLite store writes a rule."""
    return json.dumps(document, ensure_ascii=False, separators=(",", ":"))

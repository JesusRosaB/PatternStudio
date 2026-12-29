"""The rules of a SQLite database of 2.0 into the config topic, and back (design 7).

**Import** (``serve --import-db FILE``). Runs at the start of an instance, after the config topic
and the rules topic were read and before ``["meta"]`` is compared and the rules topic repaired
(:mod:`patternstudio.api.config_repair`). It brings rules with their versions, numbers and times,
rules that are switched off, streams, and the deleted rules that the workers may still hold: these
get a tombstone in the rules topic. Every rule gets its record in the rules topic in the same
transaction, as the workers read it from 2.0, so a rule that did not change is published with equal
content and the workers keep its open runs. A rule that this release refuses is imported as it is
and listed as ``invalid``; webhooks were in the memory of 2.0 only.

The file is opened read-only, so going back means starting the 2.0 API with it.

**Transactions** hold at most :data:`BATCH_RECORDS` records, so a large file needs several. The
first one writes the mark of an import that has begun (``Meta.importing``), the last one the mark
of the end (``Meta.imported``), as its last record. A small file is one transaction with the mark of
the end only. An import that was cut short is made again from the beginning by the next start with
``--import-db``, which gives the same records. While the mark of the beginning is there, the other
instances are not ready (:mod:`patternstudio.api.replica`), and none repairs the rules topic, which
would take rules away that are not imported yet. Once the mark of the end is there, ``--import-db``
writes nothing and says so. An import only goes into a config topic that holds nothing but
``["meta"]``, or that holds an import that was cut short.

**Records too large** for a topic stop the import before anything is written, naming the rule.

**Export** (``export-db``): reads the config topic and writes a new file with the schema of the
SQLite store (2), which the API of 2.0.0 opens. Every rule is ``deployed`` there: the rules topic
holds them. It never writes over a file.
"""

from __future__ import annotations

import dataclasses
import json
import logging
import os
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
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
from patternstudio.api.store import SCHEMA_VERSION, SqliteRuleStore
from patternstudio.api.streams import SqliteStreamRegistry, StreamSchema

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
    as they are) or that are no rule at all (not imported). ``done_before``: the mark of a complete
    import was there, and nothing was written."""

    rules: int
    versions: int
    streams: int
    removals: int
    refused: list[str]
    done_before: bool


@dataclass(frozen=True)
class ExportReport:
    rules: int
    versions: int
    streams: int
    left_out: list[str]
    """Rules whose records in the config topic cannot be read."""
    webhooks: int
    """In the topic, but not in the file: a database of 2.0 keeps none."""


class _AlreadyDone(Exception):
    def __init__(self, imported: str) -> None:
        super().__init__(imported)
        self.imported = imported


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


def _open(path: Path) -> sqlite3.Connection:
    """Read-only. Raises :class:`ImportRefused` for a file that is no database of rules.

    A file of the store is in WAL mode, and SQLite reads one only if it may make the files ``-wal``
    and ``-shm`` beside it. In a directory that cannot be written, a file without ``-wal`` (closed
    by its last user) is read as one that never changes: nothing else may use it then."""
    if not path.is_file():
        raise ImportRefused(f"--import-db: there is no file {str(path)!r}")
    try:
        return _opened(path, "?mode=ro")
    except _NotOpened as exc:
        wal = path.with_name(path.name + "-wal")
        if not exc.readonly or (wal.exists() and wal.stat().st_size):
            raise
        return _opened(path, "?mode=ro&immutable=1")


class _NotOpened(ImportRefused):
    def __init__(self, text: str, *, readonly: bool = False) -> None:
        super().__init__(text)
        self.readonly = readonly


def _opened(path: Path, options: str) -> sqlite3.Connection:
    try:
        conn = sqlite3.connect(path.resolve().as_uri() + options, uri=True)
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
        readonly = isinstance(exc, sqlite3.OperationalError) and "readonly" in str(exc)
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
    conn: sqlite3.Connection, skipped: tuple[list[str], list[str]] | None = None
) -> Iterator[_Unit]:
    """All that the file holds, in the order in which it is written. Rows that are no rule are
    left out, and named in ``skipped``: rule ids, and versions."""
    tables = _tables(conn)
    if "streams" in tables:
        for name, fields, description in conn.execute(
            "SELECT name, fields_json, description FROM streams ORDER BY name"
        ):
            yield _Stream(str(name), StreamSchema(dict(json.loads(fields)), str(description)))
    ids: set[str] = set()
    rows = conn.execute(
        "SELECT id, name, rule_json, enabled, version, created_at_ms, updated_at_ms, generation"
        " FROM rules ORDER BY id"
    )
    for rule_id, name, text, enabled, version, created, updated, generation in rows:
        rule_id = str(rule_id)
        ids.add(rule_id)
        document = _document(str(text), rule_id)
        if document is None:
            if skipped is not None:
                skipped[0].append(rule_id)
            continue
        versions = conn.execute(
            "SELECT version, rule_json, created_at_ms, note FROM rule_versions"
            " WHERE rule_id = ? ORDER BY version",
            (rule_id,),
        )
        for number, old_text, old_created, note in versions.fetchall():
            old = _document(str(old_text), rule_id)
            if old is None:
                if skipped is not None:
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
    path: Path, changes: KafkaChanges, *, expected: Meta, timeout_s: float = TRANSACTION_S
) -> ImportReport:
    """Import ``path`` into the config topic of ``changes``, whose reader has loaded it.
    ``expected`` are the settings of this instance, written into an empty topic.

    Raises :class:`ImportRefused`, and what :meth:`ConfigWriter.run` raises if a transaction does
    not succeed for ``timeout_s``."""
    writer, reader = changes.writer, changes.reader
    meta = reader.state.meta
    if meta is not None and meta.imported is not None:
        return _done_before(path, writer.config_topic, meta.imported)
    conn = _open(path)
    try:
        report = _survey(conn, path, _limits(writer, reader))
        mark = f"{_now()} from {path.name} ({uuid.uuid4().hex[:8]})"
        done = ""
        for i, (batch, last) in enumerate(_last(_batches(_units(conn)))):
            if last:
                done = f"{_now()} from {path.name}"
            work = _work(batch, writer.config_topic, expected, i == 0, mark, done if last else "")
            _persist(writer, work, time.monotonic() + timeout_s)
    except _AlreadyDone as exc:
        if exc.imported != done:  # else it is the own commit, whose answer was lost
            return _done_before(path, writer.config_topic, exc.imported)
    finally:
        conn.close()
    log.info(
        "%s was imported into config topic %r: %d rules, %d versions, %d streams, %d removals of "
        "deleted rules",
        *(path.name, writer.config_topic, report.rules, report.versions, report.streams),
        report.removals,
    )
    return report


def _done_before(path: Path, topic: str, imported: str) -> ImportReport:
    log.warning(
        "config topic %r was already imported on %s: --import-db %s imports nothing. Leave the "
        "option out",
        *(topic, imported, path.name),
    )
    return ImportReport(0, 0, 0, 0, [], done_before=True)


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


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


def _survey(conn: sqlite3.Connection, path: Path, limits: Mapping[str, int]) -> ImportReport:
    """What will be written. Raises :class:`ImportRefused` for a record that is too large."""
    counts = {"rules": 0, "versions": 0, "streams": 0, "removals": 0}
    refused: list[str] = []
    skipped: tuple[list[str], list[str]] = ([], [])
    topics = {"config": "config", "rules": "rules"}
    try:
        for unit in _units(conn, skipped):
            for topic, size in _sizes(unit):
                if size + RECORD_OVERHEAD > limits[topic]:
                    raise ImportRefused(
                        f"{_what(unit)} has {size} bytes, more than the {topics[topic]} topic "
                        f"takes in one record ({limits[topic]} bytes). Nothing was imported from "
                        f"{path.name}"
                    )
            if isinstance(unit, _Head):
                counts["rules"] += 1
                if unit.refused:
                    refused.append(unit.head.rule_id)
            elif isinstance(unit, _Version):
                counts["versions"] += 1
            elif isinstance(unit, _Stream):
                counts["streams"] += 1
            else:
                counts["removals"] += 1
    except (sqlite3.Error, ValueError, TypeError) as exc:
        raise ImportRefused(f"{path.name} cannot be read: {type(exc).__name__}") from None
    if refused:
        log.warning(
            "rules of %s that this release refuses are imported as they are, listed as invalid; "
            "each worker decides whether it can run them (%d): %s",
            *(path.name, len(refused), _some(refused)),
        )
    rows = skipped[0] + skipped[1]
    if rows:
        log.error(
            "rows of %s that hold no rule are not imported (%d): %s",
            *(path.name, len(rows), _some(rows)),
        )
    return ImportReport(**counts, refused=sorted(refused + skipped[0]), done_before=False)


def _batches(units: Iterator[_Unit]) -> Iterator[list[_Unit]]:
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
    batch: list[_Unit], topic: str, expected: Meta, first: bool, mark: str, done: str
) -> Callable[[ConfigState, str], tuple[None, Draft | None]]:
    """One transaction; the last one has ``done``, the mark of the end."""

    def work(state: ConfigState, operation: str) -> tuple[None, Draft | None]:
        base = _check(state, topic, expected, first, mark)
        meta: Meta | None = None
        if done:
            meta = dataclasses.replace(base, importing=None, imported=done)
        elif first:
            meta = dataclasses.replace(base, importing=mark, imported=None)
        heads = [unit for unit in batch if isinstance(unit, _Head)]
        removals = [unit.rule_id for unit in batch if isinstance(unit, _Removal)]
        rules = [(unit.head.rule_id, unit.value) for unit in heads]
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
    if first:
        if (found is None or found.importing is None) and not state.empty:
            raise ImportRefused(
                f"config topic {topic!r} holds rules, streams or webhooks already, and no import "
                "has begun there: a database is imported into an empty config topic only. Nothing "
                "was imported"
            )
    elif found is None or found.importing != mark:
        raise ImportRefused(
            f"another import into config topic {topic!r} began meanwhile "
            f"({None if found is None else found.importing}); this one stops. Start one instance "
            "with --import-db"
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
    part = path.with_name(f".{path.name}.{uuid.uuid4().hex[:8]}.part")
    try:
        report = _write(part, state)
        try:
            os.link(part, path)  # never over a file that came meanwhile
        except FileExistsError:
            raise
        except OSError:  # a file system without links
            if path.exists():
                raise FileExistsError(f"{path} exists; the export writes a new file only") from None
            part.rename(path)
    finally:
        for left in (part, part.with_name(part.name + "-wal"), part.with_name(part.name + "-shm")):
            left.unlink(missing_ok=True)
    if report.left_out:
        log.warning(
            "rules whose records in config topic %r cannot be read are not exported (%d): %s",
            *(reader.topic, len(report.left_out), _some(report.left_out)),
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


def _write(path: Path, state: KeepingState) -> ExportReport:
    SqliteRuleStore(str(path)).close()  # the schema of the store, as it makes it
    SqliteStreamRegistry(str(path)).close()
    left_out = sorted(str(key[1]) for key in state.broken if key[0] == "rule")
    rules = versions = 0
    conn = sqlite3.connect(path)
    try:
        with conn:
            for head in state.rules():
                tags = head.document.get("tags")
                conn.execute(
                    "INSERT INTO rules (id, name, rule_json, enabled, tags_json, version,"
                    " created_at_ms, updated_at_ms, deploy_status, deploy_error, generation)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'deployed', NULL, ?)",
                    (
                        *(head.rule_id, head.name, _text(head.document), int(head.enabled)),
                        json.dumps(tags if isinstance(tags, list) else []),
                        *(head.version, head.created_at_ms, head.updated_at_ms, head.generation),
                    ),
                )
                rules += 1
                for number in sorted(state.version_offsets(head.rule_id)):
                    found = state.version(head.rule_id, number)
                    if found is None:
                        continue
                    conn.execute(
                        "INSERT INTO rule_versions (rule_id, version, rule_json, created_at_ms,"
                        " note) VALUES (?, ?, ?, ?, ?)",
                        (
                            head.rule_id,
                            number,
                            _text(found.document),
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
    return ExportReport(rules, versions, len(streams), left_out, len(state.webhooks()))


def _text(document: dict[str, Any]) -> str:
    """As the SQLite store writes a rule."""
    return json.dumps(document, ensure_ascii=False, separators=(",", ":"))

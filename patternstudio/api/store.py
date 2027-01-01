"""Rule persistence: the source of truth that is re-published to the backend.

Two implementations of :class:`RuleStore`: :class:`MemoryRuleStore` (tests, embedding) and
:class:`SqliteRuleStore` (stdlib ``sqlite3``). Rules are stored as
``rule.model_dump(mode="json")`` text (format 3) and upgraded on read
(:func:`~patternstudio.ir.upgrade`): a row of 2.x holds format 2 and is never rewritten. The checks
of a newer release can refuse a stored rule: reading it alone raises :class:`UnreadableRule`, and
the lists hold an :class:`InvalidRule` or :class:`InvalidVersion` in its place. Of each rule the
newest ``max_versions`` versions are kept, the current one included; a write drops the older ones.

**Schema 3** adds the state that one server keeps (R23): ``webhooks`` and
``webhook_progress`` (:mod:`.sqlite_webhooks`), ``alert_log`` (:mod:`.sqlite_alert_log`),
``engine_snapshot`` (:class:`SqliteEngineSnapshot`) and ``meta`` (the id of the key that seals
the secrets of the webhooks). A file of an older schema is copied first, byte for byte, to
``<db>.2.1-backup`` (schema 2) or
``<db>.2.0-backup`` (schema 1); a backup that exists is never written over
(:func:`back_up_before_migration`). Then the new tables are added in place: the rows of the rules
are not rewritten. 2.0.0 and 2.1 both write schema 2, so the file of either gets
``<db>.2.1-backup``.
"""

from __future__ import annotations

import builtins
import dataclasses
import json
import logging
import shutil
import sqlite3
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, Protocol

from pydantic import ValidationError

from patternstudio.ir.models import Rule
from patternstudio.ir.upgrade import Reason, UpgradeError, upgrade
from patternstudio.ir.validate import RuleValidationError, refusal

DeployStatus = Literal["pending", "deployed", "failed"]
_DEPLOY_STATUSES: tuple[str, ...] = ("pending", "deployed", "failed")
log = logging.getLogger("patternstudio.api")

# 2: pending_removals (created on open, so 1 upgrades in place); 3: the state of one server
SCHEMA_VERSION = 3
RULES_SCHEMA_VERSION = 2
"""The schema of a file with rules only, as ``export-db`` writes it: 2.x opens it."""
BACKUP_NAMES = {1: "2.0", 2: "2.1"}
"""The release in the name of the backup of a file of each older schema."""
MAX_LIST_LIMIT = 1000
DEFAULT_MAX_VERSIONS = 100


class StoreError(Exception):
    """Base class for store failures (including unreadable or newer-schema data)."""


class UnreadableRule(StoreError):
    """The stored text is no valid rule. ``refused``: it is well formed, but ``validate_rule``
    refuses it (it was stored by a release with fewer checks); ``reason`` then says why, for
    people. ``code`` is the reason of :class:`~patternstudio.ir.upgrade.UpgradeError`
    (``invalid_literal``, ``regex_unsupported``, ``invalid_rule``, ``unknown_rule_format``)."""

    def __init__(
        self, rule_id: str, reason: str, *, refused: bool, code: Reason = "invalid_rule"
    ) -> None:
        super().__init__(f"stored rule {rule_id!r} is unreadable ({reason})")
        self.reason = reason
        self.refused = refused
        self.code: Reason = code


class RuleExists(StoreError):
    """Rule id or name already taken."""


class RuleNotFound(StoreError):
    """No rule with that id."""


class VersionNotFound(StoreError):
    """The rule exists but not that version."""


@dataclass(frozen=True)
class StoredRule:
    rule: Rule
    version: int
    created_at_ms: int
    updated_at_ms: int
    deploy_status: DeployStatus
    deploy_error: str | None
    generation: int = 1  # bumped on every write except mark_deploy

    @property
    def rule_id(self) -> str:
        return self.rule.id


@dataclass(frozen=True)
class RuleVersion:
    version: int
    rule: Rule
    created_at_ms: int
    note: str


@dataclass(frozen=True)
class InvalidRule:
    """A stored rule that cannot be read; ``document`` is its text, or only its id if that is not
    even a well-formed rule."""

    rule_id: str
    document: dict[str, Any]
    reason: str
    version: int
    created_at_ms: int
    updated_at_ms: int
    deploy_status: DeployStatus
    deploy_error: str | None
    code: Reason = "invalid_rule"
    """As :attr:`UnreadableRule.code`."""


@dataclass(frozen=True)
class InvalidVersion:
    version: int
    document: dict[str, Any]
    reason: str
    created_at_ms: int
    note: str
    code: Reason = "invalid_rule"
    """As :attr:`UnreadableRule.code`."""


class RuleStore(Protocol):
    def create(self, rule: Rule, note: str = "") -> StoredRule: ...
    def replace(self, rule: Rule, note: str = "") -> StoredRule:
        """Store ``rule`` as a new version. If it equals the stored rule, only its deploy state
        starts again (``pending``, next generation): no new version, same ``updated_at_ms``."""
        ...

    def get(self, rule_id: str) -> StoredRule: ...
    def stamp(self, rule_id: str) -> tuple[int, int]:
        """``version`` and ``updated_at_ms``, to see if the rule has changed: switching it on or off
        changes only the second. Works for unreadable rules too."""
        ...

    def list(
        self,
        *,
        enabled: bool | None = None,
        tag: str | None = None,
        limit: int = 100,
        after: str | None = None,
    ) -> builtins.list[StoredRule | InvalidRule]: ...
    def ids(self, *, after: str | None = None, limit: int = 100) -> builtins.list[str]:
        """Rule ids greater than ``after``, ascending; works for unreadable rules too."""
        ...

    def versions(
        self, rule_id: str, *, limit: int | None = None, before: int | None = None
    ) -> builtins.list[RuleVersion | InvalidVersion]:
        """The versions that are kept, ascending; with ``limit`` only the newest ones, and with
        ``before`` only those with a lower number."""
        ...

    def get_version(self, rule_id: str, version: int) -> RuleVersion: ...
    def is_enabled(self, rule_id: str) -> bool:
        """Whether the rule is enabled; works for unreadable rules too."""
        ...

    def set_enabled(self, rule_id: str, enabled: bool) -> StoredRule: ...
    def delete(self, rule_id: str) -> None:
        """Forget the rule and, atomically, remember that the runtime must still drop it."""
        ...

    def pending_removals(self) -> builtins.list[str]:
        """Ids of deleted rules not yet confirmed as removed from the runtime, ascending.

        Creating a rule with the same id supersedes its pending removal."""
        ...

    def clear_removal(self, rule_id: str) -> None:
        """The runtime dropped ``rule_id`` (no-op when nothing is pending)."""
        ...

    def mark_deploy(
        self,
        rule_id: str,
        status: str,
        error: str | None = None,
        *,
        expected_generation: int | None = None,
    ) -> bool: ...
    def count(self) -> int: ...
    def deploy_status_counts(self) -> dict[str, int]:
        """Number of rules per deploy status (all three keys present)."""
        ...


def _now_ms() -> int:
    return int(time.time() * 1000)


def _clamp(limit: int) -> int:
    return max(1, min(MAX_LIST_LIMIT, limit))


def _check_max_versions(value: int) -> int:
    if value < 1:
        raise ValueError("max_versions must be >= 1")
    return value


def _check_status(status: str) -> DeployStatus:
    if status == "pending":
        return "pending"
    if status == "deployed":
        return "deployed"
    if status == "failed":
        return "failed"
    raise StoreError(f"invalid deploy status: expected one of {_DEPLOY_STATUSES}")


def _copy(rule: Rule) -> Rule:
    return rule.model_copy(deep=True)


class MemoryRuleStore:
    def __init__(
        self,
        *,
        clock: Callable[[], int] = _now_ms,
        max_versions: int = DEFAULT_MAX_VERSIONS,
    ) -> None:
        self._max_versions = _check_max_versions(max_versions)
        self._clock = clock
        self._lock = threading.RLock()
        self._rules: dict[str, StoredRule] = {}
        self._history: dict[str, list[RuleVersion]] = {}
        self._removals: set[str] = set()

    def _out(self, s: StoredRule) -> StoredRule:
        return StoredRule(
            _copy(s.rule),
            s.version,
            s.created_at_ms,
            s.updated_at_ms,
            s.deploy_status,
            s.deploy_error,
            s.generation,
        )

    def create(self, rule: Rule, note: str = "") -> StoredRule:
        with self._lock:
            if rule.id in self._rules or any(
                s.rule.name == rule.name for s in self._rules.values()
            ):
                raise RuleExists("rule id or name already exists")
            now = self._clock()
            stored = StoredRule(_copy(rule), 1, now, now, "pending", None)
            self._rules[rule.id] = stored
            self._history[rule.id] = [RuleVersion(1, _copy(rule), now, note)]
            self._removals.discard(rule.id)
            return self._out(stored)

    def replace(self, rule: Rule, note: str = "") -> StoredRule:
        with self._lock:
            cur = self._rules.get(rule.id)
            if cur is None:
                raise RuleNotFound(rule.id)
            if any(s.rule.name == rule.name and s.rule.id != rule.id for s in self._rules.values()):
                raise RuleExists("rule name already exists")
            if _dump(cur.rule) == _dump(rule):
                same = dataclasses.replace(
                    cur, deploy_status="pending", deploy_error=None, generation=cur.generation + 1
                )
                self._rules[rule.id] = same
                return self._out(same)
            now = self._clock()
            version = cur.version + 1
            stored = StoredRule(
                _copy(rule), version, cur.created_at_ms, now, "pending", None, cur.generation + 1
            )
            self._rules[rule.id] = stored
            history = self._history[rule.id]
            history.append(RuleVersion(version, _copy(rule), now, note))
            del history[: -self._max_versions]
            return self._out(stored)

    def get(self, rule_id: str) -> StoredRule:
        with self._lock:
            cur = self._rules.get(rule_id)
            if cur is None:
                raise RuleNotFound(rule_id)
            return self._out(cur)

    def list(
        self,
        *,
        enabled: bool | None = None,
        tag: str | None = None,
        limit: int = 100,
        after: str | None = None,
    ) -> builtins.list[StoredRule | InvalidRule]:
        limit = _clamp(limit)
        with self._lock:
            out: list[StoredRule | InvalidRule] = []
            for rid in sorted(self._rules):
                if after is not None and rid <= after:
                    continue
                s = self._rules[rid]
                if enabled is not None and s.rule.enabled != enabled:
                    continue
                if tag is not None and tag not in s.rule.tags:
                    continue
                out.append(self._out(s))
                if len(out) >= limit:
                    break
            return out

    def ids(self, *, after: str | None = None, limit: int = 100) -> builtins.list[str]:
        with self._lock:
            found = sorted(r for r in self._rules if after is None or r > after)
        return found[: _clamp(limit)]

    def versions(
        self, rule_id: str, *, limit: int | None = None, before: int | None = None
    ) -> builtins.list[RuleVersion | InvalidVersion]:
        with self._lock:
            return list(self._versions(rule_id, limit, before))

    def _versions(
        self, rule_id: str, limit: int | None = None, before: int | None = None
    ) -> builtins.list[RuleVersion]:
        with self._lock:
            if rule_id not in self._rules:
                raise RuleNotFound(rule_id)
            found = [v for v in self._history[rule_id] if before is None or v.version < before]
            if limit is not None:
                found = found[-_clamp(limit) :]
            return [RuleVersion(v.version, _copy(v.rule), v.created_at_ms, v.note) for v in found]

    def get_version(self, rule_id: str, version: int) -> RuleVersion:
        for v in self._versions(rule_id):
            if v.version == version:
                return v
        raise VersionNotFound(f"{rule_id} v{version}")

    def stamp(self, rule_id: str) -> tuple[int, int]:
        stored = self.get(rule_id)
        return stored.version, stored.updated_at_ms

    def is_enabled(self, rule_id: str) -> bool:
        return self.get(rule_id).rule.enabled

    def set_enabled(self, rule_id: str, enabled: bool) -> StoredRule:
        with self._lock:
            cur = self._rules.get(rule_id)
            if cur is None:
                raise RuleNotFound(rule_id)
            stored = StoredRule(
                cur.rule.model_copy(update={"enabled": enabled}, deep=True),
                cur.version,
                cur.created_at_ms,
                self._clock(),
                "pending",
                None,
                cur.generation + 1,
            )
            self._rules[rule_id] = stored
            return self._out(stored)

    def delete(self, rule_id: str) -> None:
        with self._lock:
            if rule_id not in self._rules:
                raise RuleNotFound(rule_id)
            del self._rules[rule_id]
            del self._history[rule_id]
            self._removals.add(rule_id)

    def pending_removals(self) -> builtins.list[str]:
        with self._lock:
            return sorted(self._removals)

    def clear_removal(self, rule_id: str) -> None:
        with self._lock:
            self._removals.discard(rule_id)

    def mark_deploy(
        self,
        rule_id: str,
        status: str,
        error: str | None = None,
        *,
        expected_generation: int | None = None,
    ) -> bool:
        checked = _check_status(status)
        with self._lock:
            cur = self._rules.get(rule_id)
            if cur is None:
                raise RuleNotFound(rule_id)
            if expected_generation is not None and cur.generation != expected_generation:
                return False
            self._rules[rule_id] = StoredRule(
                cur.rule,
                cur.version,
                cur.created_at_ms,
                cur.updated_at_ms,
                checked,
                error,
                cur.generation,
            )
            return True

    def count(self) -> int:
        with self._lock:
            return len(self._rules)

    def deploy_status_counts(self) -> dict[str, int]:
        counts = dict.fromkeys(_DEPLOY_STATUSES, 0)
        with self._lock:
            for s in self._rules.values():
                counts[s.deploy_status] += 1
        return counts


_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL)",
    """CREATE TABLE IF NOT EXISTS rules (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        rule_json TEXT NOT NULL,
        enabled INTEGER NOT NULL,
        tags_json TEXT NOT NULL,
        version INTEGER NOT NULL,
        created_at_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL,
        deploy_status TEXT NOT NULL
            CHECK (deploy_status IN ('pending', 'deployed', 'failed')),
        deploy_error TEXT,
        generation INTEGER NOT NULL DEFAULT 1
    )""",
    "CREATE UNIQUE INDEX IF NOT EXISTS rules_name_uq ON rules (name)",
    """CREATE TABLE IF NOT EXISTS rule_versions (
        rule_id TEXT NOT NULL REFERENCES rules (id) ON DELETE CASCADE,
        version INTEGER NOT NULL,
        rule_json TEXT NOT NULL,
        created_at_ms INTEGER NOT NULL,
        note TEXT NOT NULL,
        PRIMARY KEY (rule_id, version)
    )""",
    "CREATE TABLE IF NOT EXISTS pending_removals (rule_id TEXT PRIMARY KEY)",
)

WEBHOOK_TABLES = (
    # ``record``: the value of a webhook record of the config topic, its secrets sealed
    "CREATE TABLE IF NOT EXISTS webhooks (id TEXT PRIMARY KEY, record TEXT NOT NULL)",
    # the ``seq`` of the alert log up to which the webhook is settled
    """CREATE TABLE IF NOT EXISTS webhook_progress (
        webhook_id TEXT PRIMARY KEY,
        seq INTEGER NOT NULL
    )""",
    # one row: the id of the key that seals the secrets (``secret_box.key_id``)
    """CREATE TABLE IF NOT EXISTS meta (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        secret_key_id TEXT NOT NULL
    )""",
)
ALERT_LOG_TABLES = (
    # AUTOINCREMENT: a ``seq`` is never given twice, even after the oldest rows were deleted
    """CREATE TABLE IF NOT EXISTS alert_log (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        match_id TEXT UNIQUE,
        alert_json TEXT NOT NULL
    )""",
    # the incidents of the rules (an 'overflow', R26): apart, so that they take no ``seq``
    """CREATE TABLE IF NOT EXISTS incident_log (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        kind TEXT NOT NULL,
        rule_id TEXT NOT NULL,
        ts_ms INTEGER NOT NULL,
        record_json TEXT NOT NULL
    )""",
    "CREATE INDEX IF NOT EXISTS incident_log_rule ON incident_log (kind, rule_id)",
    "CREATE INDEX IF NOT EXISTS incident_log_kind ON incident_log (kind, id)",
)
SNAPSHOT_TABLES = (
    # one row: the newest snapshot of the embedded engine (:class:`SqliteEngineSnapshot`)
    """CREATE TABLE IF NOT EXISTS engine_snapshot (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        rule_versions TEXT NOT NULL,
        data BLOB NOT NULL,
        written_ms INTEGER NOT NULL
    )""",
)
_STATE_SCHEMA = (*WEBHOOK_TABLES, *ALERT_LOG_TABLES, *SNAPSHOT_TABLES)


@dataclass(frozen=True)
class EngineSnapshot:
    """What :class:`SqliteEngineSnapshot` keeps: the version of each rule whose state ``data``
    holds, the snapshot itself (bytes, as the engine wrote them) and the clock when it was taken."""

    rule_versions: dict[str, str]
    data: bytes
    written_ms: int


class SqliteEngineSnapshot:
    """The engine snapshot of one server (R23): one row of ``engine_snapshot``, replaced in one
    transaction, so a reader finds the old snapshot or the new one, never a part. Thread-safe;
    ``conn`` is used by this object only."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn
        self._lock = threading.Lock()
        with self._lock, self._conn:
            for stmt in SNAPSHOT_TABLES:
                self._conn.execute(stmt)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def write(self, snapshot: EngineSnapshot) -> None:
        versions = json.dumps(snapshot.rule_versions, sort_keys=True, separators=(",", ":"))
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO engine_snapshot (id, rule_versions, data, written_ms)"
                " VALUES (1, ?, ?, ?) ON CONFLICT (id) DO UPDATE SET"
                " rule_versions = excluded.rule_versions, data = excluded.data,"
                " written_ms = excluded.written_ms",
                (versions, sqlite3.Binary(snapshot.data), snapshot.written_ms),
            )

    def read(self) -> EngineSnapshot | None:
        """The snapshot, or ``None`` when none was written. Raises ``ValueError`` when the row is
        not one that :meth:`write` wrote, and ``sqlite3.Error`` when it cannot be read."""
        with self._lock:
            row = self._conn.execute(
                "SELECT rule_versions, data, written_ms FROM engine_snapshot WHERE id = 1"
            ).fetchone()
        if row is None:
            return None
        text, data, written_ms = row
        versions = json.loads(text) if isinstance(text, str) else None
        if not (
            isinstance(versions, dict)
            and all(isinstance(v, str) for v in versions.values())
            and isinstance(data, bytes)
            and type(written_ms) is int
        ):
            raise ValueError("the engine snapshot row is malformed")
        return EngineSnapshot(versions, data, written_ms)


def _in_memory(path: str) -> bool:
    return path in ("", ":memory:") or path.startswith("file::memory:")


def schema_of(path: Path) -> int | None:
    """The schema of the database file ``path``, read without writing; ``None`` if it is no
    file of PatternStudio rules or cannot be read."""
    try:
        conn = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
    except sqlite3.Error:
        return None
    try:
        row = conn.execute("SELECT MAX(version) FROM schema_version").fetchone()
    except sqlite3.Error:
        return None
    finally:
        conn.close()
    return row[0] if row and isinstance(row[0], int) else None


def back_up_before_migration(path: str) -> Path | None:
    """Copy the file of an older schema byte for byte to ``<path>.2.1-backup`` (schema 2) or
    ``<path>.2.0-backup`` (schema 1), and its ``-wal`` file if it has one, before it is migrated.
    A backup that exists is kept as it is. The backup, or ``None`` when none is needed."""
    if _in_memory(path) or path.startswith("file:"):
        return None
    source = Path(path)
    if not source.is_file() or source.stat().st_size == 0:
        return None
    found = schema_of(source)
    if found is None or found >= SCHEMA_VERSION:
        return None
    backup = Path(f"{path}.{BACKUP_NAMES.get(found, '2.0')}-backup")
    if backup.exists():
        log.info("the backup %s exists and is kept as it is", backup)
        return backup
    part = Path(f"{backup}.part")
    shutil.copyfile(source, part)
    wal = Path(f"{path}-wal")
    if wal.is_file() and wal.stat().st_size:
        shutil.copyfile(wal, Path(f"{backup}-wal"))
    part.replace(backup)
    log.warning(
        "the database %s has schema %d: it was copied to %s, and is now moved to schema %d. "
        "PatternStudio 2.x opens the copy, not the file",
        *(path, found, backup, SCHEMA_VERSION),
    )
    return backup


_RULE_COLS = (
    "id, rule_json, version, created_at_ms, updated_at_ms, deploy_status, deploy_error, generation"
)


def _parse_rule(text: str, rule_id: str) -> Rule:
    """The stored ``text`` (format 2 or 3) as a rule of format 3; raises :class:`UnreadableRule`."""
    try:
        document = json.loads(text)
    except (ValueError, RecursionError):
        raise UnreadableRule(rule_id, "not JSON", refused=False) from None
    try:
        return upgrade(document)
    except UpgradeError as exc:
        # Do not chain or echo the pydantic text: it embeds snippets of the stored input.
        reason, refused = _why(exc)
        raise UnreadableRule(rule_id, reason, refused=refused, code=exc.reason) from None


def _why(exc: UpgradeError) -> tuple[str, bool]:
    """Why ``upgrade`` refused a stored rule, for people, and whether it is well formed (only the
    checks refuse it)."""
    cause = exc.__cause__
    if isinstance(cause, RuleValidationError):
        return str(cause), True
    if isinstance(cause, ValidationError):
        why = refusal(cause)
        if why is not None:
            return why, True
        kinds = sorted({str(e["type"]) for e in cause.errors(include_input=False)})
        return f"{cause.error_count()} errors: {kinds}", False
    return exc.detail, exc.reason != "unknown_rule_format"


def _document(text: str, rule_id: str, exc: UnreadableRule) -> dict[str, Any]:
    document = json.loads(text) if exc.refused else None
    return document if isinstance(document, dict) else {"id": rule_id}


def _dump(rule: Rule) -> str:
    return json.dumps(rule.model_dump(mode="json"), ensure_ascii=False, separators=(",", ":"))


def _map_integrity(exc: sqlite3.IntegrityError, what: str) -> StoreError:
    msg = str(exc)
    if msg.startswith("UNIQUE constraint failed: rules.") and (
        "rules.name" in msg or "rules.id" in msg
    ):
        return RuleExists(what)
    return StoreError("integrity constraint violated")


class SqliteRuleStore:
    def __init__(
        self,
        path: str,
        *,
        clock: Callable[[], int] = _now_ms,
        max_versions: int = DEFAULT_MAX_VERSIONS,
        schema: int = SCHEMA_VERSION,
    ) -> None:
        """``schema``: :data:`RULES_SCHEMA_VERSION` makes a new file of rules only (an export);
        it does not migrate a file of an older schema."""
        if schema not in (RULES_SCHEMA_VERSION, SCHEMA_VERSION):
            raise ValueError(f"schema must be {RULES_SCHEMA_VERSION} or {SCHEMA_VERSION}")
        self._max_versions = _check_max_versions(max_versions)
        self._clock = clock
        self._lock = threading.RLock()
        if schema == SCHEMA_VERSION:
            back_up_before_migration(path)
        self._conn = sqlite3.connect(path, check_same_thread=False)
        try:
            self._conn.execute("PRAGMA foreign_keys=ON")
            if not _in_memory(path):
                self._conn.execute("PRAGMA journal_mode=WAL")
                self._conn.execute("PRAGMA synchronous=NORMAL")
            self._init_schema(schema)
        except BaseException:
            self._conn.close()
            raise

    def _init_schema(self, schema: int) -> None:
        with self._lock, self._conn:
            row = None
            if self._conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_version'"
            ).fetchone():
                row = self._conn.execute("SELECT MAX(version) FROM schema_version").fetchone()
            current = row[0] if row else None
            if current is not None and current > SCHEMA_VERSION:
                raise StoreError(
                    f"database schema version {current} is newer than supported {SCHEMA_VERSION}"
                )
            for stmt in _SCHEMA if schema < SCHEMA_VERSION else (*_SCHEMA, *_STATE_SCHEMA):
                self._conn.execute(stmt)
            if current is None or current < schema:
                self._conn.execute("INSERT INTO schema_version (version) VALUES (?)", (schema,))

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @staticmethod
    def _stored(row: tuple[object, ...]) -> StoredRule:
        rule_id, rule_json, version, created, updated, status, error, generation = row
        return StoredRule(
            _parse_rule(str(rule_json), str(rule_id)),
            int(version),  # type: ignore[call-overload]
            int(created),  # type: ignore[call-overload]
            int(updated),  # type: ignore[call-overload]
            _check_status(str(status)),
            None if error is None else str(error),
            int(generation),  # type: ignore[call-overload]
        )

    @classmethod
    def _listed(cls, row: tuple[object, ...]) -> StoredRule | InvalidRule:
        try:
            return cls._stored(row)
        except UnreadableRule as exc:
            rule_id, rule_json, version, created, updated, status, error, _ = row
            return InvalidRule(
                str(rule_id),
                _document(str(rule_json), str(rule_id), exc),
                exc.reason,
                int(version),  # type: ignore[call-overload]
                int(created),  # type: ignore[call-overload]
                int(updated),  # type: ignore[call-overload]
                _check_status(str(status)),
                None if error is None else str(error),
                exc.code,
            )

    @staticmethod
    def _listed_version(row: tuple[Any, ...], rule_id: str) -> RuleVersion | InvalidVersion:
        version, text, created, note = row
        try:
            return RuleVersion(version, _parse_rule(text, rule_id), created, note)
        except UnreadableRule as exc:
            document = _document(text, rule_id, exc)
            return InvalidVersion(version, document, exc.reason, created, note, exc.code)

    def _get_unlocked(self, rule_id: str) -> StoredRule:
        row = self._conn.execute(
            f"SELECT {_RULE_COLS} FROM rules WHERE id = ?", (rule_id,)
        ).fetchone()
        if row is None:
            raise RuleNotFound(rule_id)
        return self._stored(row)

    def create(self, rule: Rule, note: str = "") -> StoredRule:
        text = _dump(rule)
        with self._lock:
            now = self._clock()
            try:
                with self._conn:
                    self._conn.execute(
                        "INSERT INTO rules (id, name, rule_json, enabled, tags_json, version,"
                        " created_at_ms, updated_at_ms, deploy_status, deploy_error)"
                        " VALUES (?, ?, ?, ?, ?, 1, ?, ?, 'pending', NULL)",
                        (
                            rule.id,
                            rule.name,
                            text,
                            int(rule.enabled),
                            json.dumps(rule.tags),
                            now,
                            now,
                        ),
                    )
                    self._conn.execute(
                        "INSERT INTO rule_versions (rule_id, version, rule_json, created_at_ms,"
                        " note) VALUES (?, 1, ?, ?, ?)",
                        (rule.id, text, now, note),
                    )
                    self._conn.execute("DELETE FROM pending_removals WHERE rule_id = ?", (rule.id,))
            except sqlite3.IntegrityError as exc:
                raise _map_integrity(exc, "rule id or name already exists") from None
            return self._get_unlocked(rule.id)

    def replace(self, rule: Rule, note: str = "") -> StoredRule:
        text = _dump(rule)
        with self._lock:
            now = self._clock()
            try:
                with self._conn:
                    same = self._conn.execute(
                        "UPDATE rules SET deploy_status = 'pending', deploy_error = NULL,"
                        " generation = generation + 1 WHERE id = ? AND rule_json = ?",
                        (rule.id, text),
                    )
                    if same.rowcount:
                        return self._get_unlocked(rule.id)
                    cur = self._conn.execute(
                        "UPDATE rules SET name = ?, rule_json = ?, enabled = ?, tags_json = ?,"
                        " version = version + 1, updated_at_ms = ?, deploy_status = 'pending',"
                        " deploy_error = NULL, generation = generation + 1 WHERE id = ?",
                        (rule.name, text, int(rule.enabled), json.dumps(rule.tags), now, rule.id),
                    )
                    if cur.rowcount == 0:
                        raise RuleNotFound(rule.id)
                    self._conn.execute(
                        "INSERT INTO rule_versions (rule_id, version, rule_json, created_at_ms,"
                        " note) SELECT id, version, ?, ?, ? FROM rules WHERE id = ?",
                        (text, now, note, rule.id),
                    )
                    self._conn.execute(
                        "DELETE FROM rule_versions WHERE rule_id = ? AND version <="
                        " (SELECT version FROM rules WHERE id = ?) - ?",
                        (rule.id, rule.id, self._max_versions),
                    )
            except sqlite3.IntegrityError as exc:
                raise _map_integrity(exc, "rule name already exists") from None
            return self._get_unlocked(rule.id)

    def get(self, rule_id: str) -> StoredRule:
        with self._lock:
            return self._get_unlocked(rule_id)

    def list(
        self,
        *,
        enabled: bool | None = None,
        tag: str | None = None,
        limit: int = 100,
        after: str | None = None,
    ) -> builtins.list[StoredRule | InvalidRule]:
        clauses: list[str] = []
        params: list[object] = []
        if after is not None:
            clauses.append("id > ?")
            params.append(after)
        if enabled is not None:
            clauses.append("enabled = ?")
            params.append(int(enabled))
        if tag is not None:
            clauses.append("EXISTS (SELECT 1 FROM json_each(rules.tags_json) WHERE value = ?)")
            params.append(tag)
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        params.append(_clamp(limit))
        # ``where`` is assembled from fixed fragments only; every value is a bound parameter.
        sql = f"SELECT {_RULE_COLS} FROM rules{where} ORDER BY id LIMIT ?"
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        return [self._listed(r) for r in rows]

    def ids(self, *, after: str | None = None, limit: int = 100) -> builtins.list[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT id FROM rules WHERE ? IS NULL OR id > ? ORDER BY id LIMIT ?",
                (after, after, _clamp(limit)),
            ).fetchall()
        return [str(r[0]) for r in rows]

    def versions(
        self, rule_id: str, *, limit: int | None = None, before: int | None = None
    ) -> builtins.list[RuleVersion | InvalidVersion]:
        with self._lock:
            exists = self._conn.execute("SELECT 1 FROM rules WHERE id = ?", (rule_id,)).fetchone()
            if exists is None:
                raise RuleNotFound(rule_id)
            rows = self._conn.execute(
                "SELECT version, rule_json, created_at_ms, note FROM rule_versions"
                " WHERE rule_id = ? AND (? IS NULL OR version < ?) ORDER BY version DESC LIMIT ?",
                (rule_id, before, before, -1 if limit is None else _clamp(limit)),
            ).fetchall()
        return [self._listed_version(r, rule_id) for r in reversed(rows)]

    def get_version(self, rule_id: str, version: int) -> RuleVersion:
        with self._lock:
            exists = self._conn.execute("SELECT 1 FROM rules WHERE id = ?", (rule_id,)).fetchone()
            if exists is None:
                raise RuleNotFound(rule_id)
            r = self._conn.execute(
                "SELECT version, rule_json, created_at_ms, note FROM rule_versions"
                " WHERE rule_id = ? AND version = ?",
                (rule_id, version),
            ).fetchone()
        if r is None:
            raise VersionNotFound(f"{rule_id} v{version}")
        return RuleVersion(r[0], _parse_rule(r[1], rule_id), r[2], r[3])

    def stamp(self, rule_id: str) -> tuple[int, int]:
        with self._lock:
            row = self._conn.execute(
                "SELECT version, updated_at_ms FROM rules WHERE id = ?", (rule_id,)
            ).fetchone()
        if row is None:
            raise RuleNotFound(rule_id)
        return int(row[0]), int(row[1])

    def is_enabled(self, rule_id: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT enabled FROM rules WHERE id = ?", (rule_id,)
            ).fetchone()
        if row is None:
            raise RuleNotFound(rule_id)
        return bool(row[0])

    def set_enabled(self, rule_id: str, enabled: bool) -> StoredRule:
        # One UPDATE: the stored JSON is patched in place, so a concurrent writer in another
        # process cannot be overwritten by a stale read-modify-write.
        with self._lock:
            try:
                with self._conn:
                    cur = self._conn.execute(
                        "UPDATE rules SET rule_json = json_set(rule_json, '$.enabled', json(?)),"
                        " enabled = ?, updated_at_ms = ?, deploy_status = 'pending',"
                        " deploy_error = NULL, generation = generation + 1 WHERE id = ?",
                        ("true" if enabled else "false", int(enabled), self._clock(), rule_id),
                    )
            except sqlite3.OperationalError:
                raise StoreError(f"stored rule {rule_id!r} is unreadable") from None
            if cur.rowcount == 0:
                raise RuleNotFound(rule_id)
            return self._get_unlocked(rule_id)

    def delete(self, rule_id: str) -> None:
        with self._lock, self._conn:
            cur = self._conn.execute("DELETE FROM rules WHERE id = ?", (rule_id,))
            if cur.rowcount == 0:
                raise RuleNotFound(rule_id)
            self._conn.execute("INSERT OR IGNORE INTO pending_removals VALUES (?)", (rule_id,))

    def pending_removals(self) -> builtins.list[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT rule_id FROM pending_removals ORDER BY rule_id"
            ).fetchall()
        return [str(r[0]) for r in rows]

    def clear_removal(self, rule_id: str) -> None:
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM pending_removals WHERE rule_id = ?", (rule_id,))

    def mark_deploy(
        self,
        rule_id: str,
        status: str,
        error: str | None = None,
        *,
        expected_generation: int | None = None,
    ) -> bool:
        checked = _check_status(status)
        with self._lock:
            with self._conn:
                cur = self._conn.execute(
                    "UPDATE rules SET deploy_status = ?, deploy_error = ?"
                    " WHERE id = ? AND (? IS NULL OR generation = ?)",
                    (checked, error, rule_id, expected_generation, expected_generation),
                )
            if cur.rowcount > 0:
                return True
            exists = self._conn.execute("SELECT 1 FROM rules WHERE id = ?", (rule_id,)).fetchone()
        if exists is None:
            raise RuleNotFound(rule_id)
        return False

    def count(self) -> int:
        with self._lock:
            row = self._conn.execute("SELECT COUNT(*) FROM rules").fetchone()
        return int(row[0])

    def deploy_status_counts(self) -> dict[str, int]:
        counts = dict.fromkeys(_DEPLOY_STATUSES, 0)
        with self._lock:
            rows = self._conn.execute(
                "SELECT deploy_status, COUNT(*) FROM rules GROUP BY deploy_status"
            ).fetchall()
        for status, n in rows:
            counts[_check_status(str(status))] = int(n)
        return counts

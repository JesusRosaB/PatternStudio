"""The webhooks of one server in the SQLite file of ``--db`` (R23, R18).

A webhook is kept as the value of its record in the config topic (:mod:`.config_records`): its URL,
headers and signing secrets are sealed with AES-256-GCM (:mod:`.secret_box`), and the associated
data is its record key, so a sealed value copied to another row cannot be read there. The table
``meta`` holds the id of the key that sealed them; a start with a key that is not that one is
refused (:class:`~.secret_box.SecretKeyMismatch`), as with a config topic.

The key comes from ``PATTERNSTUDIO_API_SECRET_KEY_FILE``. Without it the server keeps one next to
the database, ``<db>.key`` (mode 600), made at the first start (:func:`secret_box_for`): whoever
holds the file and the database holds the secrets, so keep the key out of backups of the
database. ``rotate-secret-key --new FILE --db FILE`` seals every secret again with a new key, in
one transaction (:func:`rotate_secret_key`).

``webhook_progress`` holds, for each webhook, the ``seq`` of the alert log up to which its alerts
are settled (sent, or dropped and counted). After a restart its delivery goes on from there.
"""

from __future__ import annotations

import logging
import sqlite3
import threading
from dataclasses import dataclass
from pathlib import Path

from patternstudio.api.config_records import (
    ConfigRecordError,
    WebhookDefinition,
    decode,
    encode_key,
    encode_value,
)
from patternstudio.api.secret_box import (
    KeyFileError,
    SecretBox,
    SecretKeyMismatch,
    create_key_file,
    key_id,
    load_key_file,
)
from patternstudio.api.store import SCHEMA_VERSION, WEBHOOK_TABLES, schema_of

__all__ = [
    "RotationDone",
    "RotationRefused",
    "SqliteWebhookStore",
    "key_file_of",
    "rotate_secret_key",
    "secret_box_for",
]

log = logging.getLogger("patternstudio.api")

IN_USE_TIMEOUT_S = 0.5

KEY_VARIABLE = "PATTERNSTUDIO_API_SECRET_KEY_FILE"
PREVIOUS_KEY_VARIABLE = "PATTERNSTUDIO_API_PREVIOUS_SECRET_KEY_FILE"


def key_file_of(db_path: str) -> Path:
    """The key file that the server makes next to the database when no key file is given."""
    return Path(f"{db_path}.key")


def _read(path: Path, what: str) -> bytes:
    try:
        return load_key_file(path)
    except KeyFileError as exc:
        raise ValueError(f"{what}: {exc}") from None
    except OSError as exc:
        raise ValueError(
            f"{what} {path} cannot be read: {exc.strerror or type(exc).__name__}"
        ) from None


def secret_box_for(db_path: str, key_file: str = "", previous_key_file: str = "") -> SecretBox:
    """The keys of the secrets in the database ``db_path``: ``key_file``, else ``<db>.key``, which
    is made (mode 600) if it does not exist, and its path logged. Raises ``ValueError`` naming the
    file, never a byte of it."""
    if key_file:
        current = _read(Path(key_file), KEY_VARIABLE)
    else:
        path = key_file_of(db_path)
        try:
            current = create_key_file(path)
        except FileExistsError:
            current = _read(path, "the secret key file")
        except OSError as exc:
            raise ValueError(
                f"the secret key file {path} cannot be made: {exc.strerror or type(exc).__name__}"
            ) from None
        else:
            log.warning(
                "the secrets of the webhooks are encrypted with a new key in %s (mode 600). Keep "
                "it with the database, but not in the same backup: without it the webhooks "
                "cannot be read. %s names another key file",
                *(path, KEY_VARIABLE),
            )
    previous = None
    if previous_key_file:
        what = f"{PREVIOUS_KEY_VARIABLE} (or --previous-secret-key-file)"
        previous = _read(Path(previous_key_file), what)
    return SecretBox(current, previous)


def _aad(webhook_id: str) -> bytes:
    return encode_key(("webhook", webhook_id))


def _record(definition: WebhookDefinition, box: SecretBox) -> str:
    value = encode_value(definition, box)
    assert value is not None
    return value.decode("utf-8")


def _definition(webhook_id: str, record: str, box: SecretBox) -> WebhookDefinition:
    """Raises :class:`ConfigRecordError` (naming keys and ids, never a value)."""
    _, found = decode(_aad(webhook_id), record.encode("utf-8"), box)
    if not isinstance(found, WebhookDefinition):
        raise ConfigRecordError("not a webhook record")
    return found


class SqliteWebhookStore:
    """Thread-safe. ``conn`` is used by this store only. Raises
    :class:`~.secret_box.SecretKeyMismatch` when the database names a key that ``box`` does not
    hold (and closes ``conn``); with both keys of a rotation it seals with the one that the
    database names."""

    def __init__(self, conn: sqlite3.Connection, box: SecretBox) -> None:
        self._conn = conn
        self._lock = threading.Lock()
        try:
            with self._lock, self._conn:
                for stmt in WEBHOOK_TABLES:
                    self._conn.execute(stmt)
                row = self._conn.execute("SELECT secret_key_id FROM meta WHERE id = 1").fetchone()
                if row is None:
                    self._conn.execute(
                        "INSERT INTO meta (id, secret_key_id) VALUES (1, ?)",
                        (key_id(box.current),),
                    )
                else:
                    box = box.sealing_with(str(row[0]))
        except BaseException:
            conn.close()  # it is of this store only
            raise
        self._box = box

    @property
    def secret_key_id(self) -> str:
        return key_id(self._box.current)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def load(self) -> list[WebhookDefinition]:
        """The webhooks, in the order they were made. One that cannot be read is left out, and
        the log says so."""
        with self._lock:
            rows = self._conn.execute("SELECT id, record FROM webhooks ORDER BY rowid").fetchall()
        found: list[WebhookDefinition] = []
        for webhook_id, record in rows:
            try:
                found.append(_definition(str(webhook_id), str(record), self._box))
            except ConfigRecordError as exc:
                log.error("webhook %s cannot be read, it is not delivered: %s", webhook_id, exc)
        return found

    def save(self, definition: WebhookDefinition, progress: int | None = None) -> None:
        """Keep a new webhook or a new definition of one; ``progress`` is where a new one begins
        (``None``: no alert log, so it begins when a server with one starts: :meth:`begin`)."""
        record = _record(definition, self._box)
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO webhooks (id, record) VALUES (?, ?)"
                " ON CONFLICT (id) DO UPDATE SET record = excluded.record",
                (definition.id, record),
            )
            if progress is not None:
                self._conn.execute(
                    "INSERT OR IGNORE INTO webhook_progress (webhook_id, seq) VALUES (?, ?)",
                    (definition.id, progress),
                )

    def begin(self, webhook_id: str, seq: int) -> None:
        """Give a webhook without progress the progress ``seq``; one with progress keeps it."""
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT OR IGNORE INTO webhook_progress (webhook_id, seq)"
                " SELECT id, ? FROM webhooks WHERE id = ?",
                (seq, webhook_id),
            )

    def delete(self, webhook_id: str) -> None:
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM webhooks WHERE id = ?", (webhook_id,))
            self._conn.execute("DELETE FROM webhook_progress WHERE webhook_id = ?", (webhook_id,))

    def progress(self, webhook_id: str) -> int:
        """The ``seq`` up to which the alerts of the webhook are settled (0: none yet)."""
        with self._lock:
            row = self._conn.execute(
                "SELECT seq FROM webhook_progress WHERE webhook_id = ?", (webhook_id,)
            ).fetchone()
        return 0 if row is None else int(row[0])

    def set_progress(self, webhook_id: str, seq: int) -> None:
        """Never goes back; a webhook that was deleted stays deleted."""
        with self._lock, self._conn:
            self._conn.execute(
                "UPDATE webhook_progress SET seq = MAX(seq, ?) WHERE webhook_id = ?",
                (seq, webhook_id),
            )


class RotationRefused(Exception):
    """Nothing was changed; the message says why (ids and paths, never a secret)."""


@dataclass(frozen=True)
class RotationDone:
    secret_key_id: str
    webhooks: int


def rotate_secret_key(db_path: str, new: bytes, old: list[bytes]) -> RotationDone:
    """Seal every secret of the database again with ``new``, and name it in ``meta``, in one
    transaction. ``old`` holds the key that the database names. Stop the server first: it holds
    the old key only."""
    path = Path(db_path)
    if not path.is_file():
        raise RotationRefused(f"{db_path} is no database file")
    found = schema_of(path)
    if found != SCHEMA_VERSION:
        raise RotationRefused(
            f"{db_path} has schema {found}, not {SCHEMA_VERSION}: start the server of this "
            "release with it once, which moves it to the new schema"
        )
    sealing = SecretBox(new)
    conn = sqlite3.connect(db_path, timeout=IN_USE_TIMEOUT_S, isolation_level=None)
    try:
        # an exclusive lock, which SQLite refuses while any other connection has the file open
        conn.execute("PRAGMA locking_mode=EXCLUSIVE")
        try:
            conn.execute("BEGIN EXCLUSIVE")
            conn.execute("SELECT COUNT(*) FROM webhooks").fetchone()  # takes the lock in WAL mode
        except sqlite3.OperationalError:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise RotationRefused(
                f"{db_path} is in use, by a server or another program: stop it first, the server "
                "holds the old key only"
            ) from None
        try:
            done = _reseal(conn, new, old, sealing)
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        conn.execute("COMMIT")
    finally:
        conn.close()
    return done


def _reseal(
    conn: sqlite3.Connection, new: bytes, old: list[bytes], sealing: SecretBox
) -> RotationDone:
    """Seal every webhook again with ``new`` and name it in ``meta``; in the caller's
    transaction."""
    row = conn.execute("SELECT secret_key_id FROM meta WHERE id = 1").fetchone()
    keys = {key_id(key): key for key in old}
    if row is not None and str(row[0]) not in keys and str(row[0]) != key_id(new):
        raise RotationRefused(str(SecretKeyMismatch(str(row[0]), tuple(keys))))
    named = None if row is None else keys.get(str(row[0]))
    opening = SecretBox(new, named)
    rows = conn.execute("SELECT id, record FROM webhooks ORDER BY rowid").fetchall()
    for webhook_id, record in rows:
        try:
            definition = _definition(str(webhook_id), str(record), opening)
        except ConfigRecordError as exc:
            raise RotationRefused(
                f"webhook {webhook_id} cannot be read, so nothing was changed: {exc}"
            ) from None
        conn.execute(
            "UPDATE webhooks SET record = ? WHERE id = ?",
            (_record(definition, sealing), webhook_id),
        )
    conn.execute(
        "INSERT INTO meta (id, secret_key_id) VALUES (1, ?)"
        " ON CONFLICT (id) DO UPDATE SET secret_key_id = excluded.secret_key_id",
        (key_id(new),),
    )
    return RotationDone(key_id(new), len(rows))

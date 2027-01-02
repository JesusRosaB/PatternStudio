"""The alert log of one server (R23): the newest alerts, kept in the SQLite file of ``--db``.

Each alert gets the next ``seq`` (1, 2, 3, ...), which is never given twice: it goes on after a
restart, and it is the ``seq`` that ``GET /v2/alerts``, the stream and the webhooks show. Of the
alerts only the newest ``max_rows`` are kept (``PATTERNSTUDIO_API_ALERT_LOG_MAX``, 10 000 by
default); a write deletes the older ones.

``match_id`` is unique in the log (R24, one server): an alert whose ``match_id`` is in the log
already is not written again, and :meth:`SqliteAlertLog.append_many` gives it the ``seq`` of the
first one. A caller that sees a ``seq`` it has seen before knows that the alert is a repeat.

**Incidents** (P13) are kept in the same file, in a table of their own (``incident_log``): an
``overflow`` records a run of a rule dropped at its bound (R26), a ``state_shed`` the state of a key
dropped to stay within the memory limit (R30), each ``{"kind", "rule_id", "key", "ts_ms"}``. They
never take a ``seq``, so the ``seq`` of the alerts has no holes, which the stream and the webhooks
read as lost alerts. The newest ``max_rows`` of each kind are kept, apart from the alerts, so a
flood of them does not push alerts out. :meth:`SqliteAlertLog.incident_counts` counts them by rule.

The embedded backend writes the alerts in batches, and only then hands them to the stream and the
webhooks (:mod:`patternstudio.api.embedded`), so whoever got an alert finds it in the log after a
crash.
"""

from __future__ import annotations

import json
import sqlite3
import threading
from collections.abc import Mapping, Sequence
from typing import Any

from patternstudio.api.store import ALERT_LOG_TABLES

__all__ = ["DEFAULT_MAX_ROWS", "WAL_CHECKPOINT_PAGES", "SqliteAlertLog", "connect"]

DEFAULT_MAX_ROWS = 10_000
WAL_CHECKPOINT_PAGES = 10_000
"""Pages of the write-ahead log (4 KiB each, about 40 MB) after which a commit of these connections
copies them into the file, which waits for the disk. SQLite checkpoints every 1000 by default: on an
SD card a busy alert log then spends most of its time there. The ``-wal`` file keeps the size it
reached. A crash of the process loses no commit either way; a power loss or a crash of the
operating system can roll back the commits that the disk did not have yet (``docs/api.md``)."""
_TRIM_INCIDENTS = (
    "DELETE FROM incident_log WHERE kind = :kind AND id < (SELECT MIN(id) FROM "
    "(SELECT id FROM incident_log WHERE kind = :kind ORDER BY id DESC LIMIT :rows))"
)
_NOT_STORED = ("seq", "cursor")  # what the buffer and the API add to an alert
_COMPACT = (",", ":")
_INSERT_ALERT = "INSERT INTO alert_log (match_id, alert_json) VALUES (?, ?)"
_LOOKUP = 500
"""``match_id`` looked up in the log per query, below the limit of parameters of old SQLite."""


def _size(alert: Mapping[str, Any]) -> int:
    """As :class:`~patternstudio.api.alerts.AlertBuffer` measures an alert."""
    return len(json.dumps(alert, separators=_COMPACT))


def connect(path: str) -> sqlite3.Connection:
    """A connection to the database file ``path`` for a component of its own, usable from any
    thread (each component serialises its own calls)."""
    conn = sqlite3.connect(path, check_same_thread=False)
    try:
        conn.execute("PRAGMA synchronous=NORMAL")  # with WAL, which the rule store sets
        conn.execute(f"PRAGMA wal_autocheckpoint={WAL_CHECKPOINT_PAGES}")
    except BaseException:
        conn.close()
        raise
    return conn


class SqliteAlertLog:
    """Thread-safe. ``conn`` is used by this log only."""

    def __init__(self, conn: sqlite3.Connection, max_rows: int = DEFAULT_MAX_ROWS) -> None:
        if max_rows < 1:
            raise ValueError("max_rows must be >= 1")
        self._conn = conn
        self.max_rows = max_rows
        self._lock = threading.Lock()
        with self._lock, self._conn:
            for stmt in ALERT_LOG_TABLES:
                self._conn.execute(stmt)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def append_many(
        self,
        alerts: Sequence[Mapping[str, Any]],
        incidents: Sequence[Mapping[str, Any]] = (),
        *,
        sizes: list[int] | None = None,
    ) -> list[int]:
        """Write ``alerts`` and ``incidents`` (each with its ``kind``) in one transaction; the
        ``seq`` of the alerts, in order. An alert whose ``match_id`` is in the log already keeps
        the ``seq`` it has there and is not written.

        ``sizes``: a list to which the length of the compact JSON text of each alert is added, in
        order, as :class:`~patternstudio.api.alerts.AlertBuffer` measures it. So an alert is
        encoded once for the log and the buffer."""
        seqs: list[int] = []
        measured: list[int] = []
        with self._lock, self._conn:
            kinds = set()
            for incident in incidents:
                kind = str(incident["kind"])
                kinds.add(kind)
                self._conn.execute(
                    "INSERT INTO incident_log (kind, rule_id, ts_ms, record_json) "
                    "VALUES (?, ?, ?, ?)",
                    (
                        kind,
                        str(incident["rule_id"]),
                        int(incident["ts_ms"]),
                        json.dumps(dict(incident), separators=(",", ":")),
                    ),
                )
            for kind in kinds:
                self._conn.execute(_TRIM_INCIDENTS, {"kind": kind, "rows": self.max_rows})
            known = self._known_seqs(alerts)  # match_id: seq, or -(1 + row) of a new one
            rows: list[tuple[str | None, str]] = []
            for alert in alerts:
                match_id = alert.get("match_id")
                if not isinstance(match_id, str):
                    match_id = None
                elif match_id in known:
                    seqs.append(known[match_id])
                    measured.append(_size(alert))
                    continue
                if any(name in alert for name in _NOT_STORED):
                    stored = {k: v for k, v in alert.items() if k not in _NOT_STORED}
                    text = json.dumps(stored, separators=_COMPACT)
                    measured.append(_size(alert))
                else:
                    text = json.dumps(alert, separators=_COMPACT)
                    measured.append(len(text))
                seqs.append(-1 - len(rows))
                if match_id is not None:
                    known[match_id] = seqs[-1]
                rows.append((match_id, text))
            if rows:
                # in one transaction the new rows take the next seqs, one after the other
                self._conn.executemany(_INSERT_ALERT, rows)
                first = self._newest() - len(rows) + 1
                seqs = [first - 1 - seq if seq < 0 else seq for seq in seqs]
            if sizes is not None:
                sizes.extend(measured)
            if seqs:
                self._conn.execute(
                    "DELETE FROM alert_log WHERE seq <= (SELECT MAX(seq) FROM alert_log) - ?",
                    (self.max_rows,),
                )
        return seqs

    def _known_seqs(self, alerts: Sequence[Mapping[str, Any]]) -> dict[str, int]:
        """The ``seq`` in the log of each ``match_id`` of ``alerts`` that is there; a few queries
        for a batch instead of one per alert. The lock is held."""
        ids = list({a["match_id"] for a in alerts if isinstance(a.get("match_id"), str)})
        known: dict[str, int] = {}
        for at in range(0, len(ids), _LOOKUP):
            part = ids[at : at + _LOOKUP]
            marks = ",".join("?" * len(part))
            query = f"SELECT match_id, seq FROM alert_log WHERE match_id IN ({marks})"
            known.update((match_id, int(seq)) for match_id, seq in self._conn.execute(query, part))
        return known

    def incident_counts(self, kind: str, rule_id: str) -> tuple[int, int | None]:
        """How many incidents of ``kind`` of the rule the log keeps, and the newest ``ts_ms``."""
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*), MAX(ts_ms) FROM incident_log WHERE kind = ? AND rule_id = ?",
                (kind, rule_id),
            ).fetchone()
        count, last = row if row is not None else (0, None)
        return int(count), None if last is None else int(last)

    def read(self, after: int, limit: int) -> list[dict[str, Any]]:
        """At most ``limit`` alerts with a greater ``seq`` than ``after``, ascending, each with
        its ``seq``."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT seq, alert_json FROM alert_log WHERE seq > ? ORDER BY seq LIMIT ?",
                (after, max(0, limit)),
            ).fetchall()
        return [_alert(seq, text) for seq, text in rows]

    def newest_alerts(self, limit: int) -> list[dict[str, Any]]:
        """The newest ``limit`` alerts, ascending."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT seq, alert_json FROM alert_log ORDER BY seq DESC LIMIT ?",
                (max(0, limit),),
            ).fetchall()
        return [_alert(seq, text) for seq, text in reversed(rows)]

    def newest(self) -> int:
        """The last ``seq`` given (0 before the first alert)."""
        with self._lock:
            return self._newest()

    def _newest(self) -> int:
        row = self._conn.execute(
            "SELECT seq FROM sqlite_sequence WHERE name = 'alert_log'"
        ).fetchone()
        return 0 if row is None else int(row[0])


def _alert(seq: int, text: str) -> dict[str, Any]:
    alert: dict[str, Any] = json.loads(text)
    alert["seq"] = int(seq)
    return alert

"""Stream schema registry (declared event fields per stream), memory and sqlite."""

from __future__ import annotations

import builtins
import json
import sqlite3
import threading
from dataclasses import dataclass, field
from typing import Literal, Protocol

from patternstudio.runtime import streams as runtime_streams

FieldType = Literal["number", "string", "boolean", "any"]
FIELD_TYPES: tuple[str, ...] = ("number", "string", "boolean", "any")
STREAM_NAME_RE = runtime_streams.STREAM_NAME_RE
MAX_STREAMS = 200
MAX_FIELDS = 500


class StreamLimitError(Exception):
    """The registry already holds ``MAX_STREAMS`` streams."""


@dataclass(frozen=True)
class StreamSchema:
    fields: dict[str, str] = field(default_factory=dict)
    description: str = ""


class StreamRegistry(Protocol):
    def put(self, name: str, schema: StreamSchema) -> bool:
        """Create or replace; returns True when newly created. Raises StreamLimitError."""
        ...

    def get(self, name: str) -> StreamSchema | None: ...
    def list(self) -> builtins.list[tuple[str, StreamSchema]]: ...
    def names(self) -> frozenset[str]:
        """Of all streams, without reading their fields: for every ingestion request."""
        ...

    def delete(self, name: str) -> bool: ...


class MemoryStreamRegistry:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._items: dict[str, StreamSchema] = {}

    def put(self, name: str, schema: StreamSchema) -> bool:
        with self._lock:
            created = name not in self._items
            if created and len(self._items) >= MAX_STREAMS:
                raise StreamLimitError
            self._items[name] = StreamSchema(dict(schema.fields), schema.description)
            return created

    def get(self, name: str) -> StreamSchema | None:
        with self._lock:
            s = self._items.get(name)
            return None if s is None else StreamSchema(dict(s.fields), s.description)

    def list(self) -> builtins.list[tuple[str, StreamSchema]]:
        with self._lock:
            return [
                (n, StreamSchema(dict(s.fields), s.description))
                for n, s in sorted(self._items.items())
            ]

    def names(self) -> frozenset[str]:
        with self._lock:
            return frozenset(self._items)

    def delete(self, name: str) -> bool:
        with self._lock:
            return self._items.pop(name, None) is not None


class SqliteStreamRegistry:
    """Table ``streams`` in the same database file as the rule store (own connection)."""

    def __init__(self, path: str) -> None:
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(path, check_same_thread=False, timeout=10)
        try:
            with self._conn:
                self._conn.execute(
                    "CREATE TABLE IF NOT EXISTS streams (name TEXT PRIMARY KEY,"
                    " fields_json TEXT NOT NULL, description TEXT NOT NULL)"
                )
        except BaseException:
            self._conn.close()
            raise

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @staticmethod
    def _schema(fields_json: str, description: str) -> StreamSchema:
        return StreamSchema(dict(json.loads(fields_json)), description)

    def put(self, name: str, schema: StreamSchema) -> bool:
        text = json.dumps(schema.fields, ensure_ascii=False)
        with self._lock, self._conn:
            exists = self._conn.execute("SELECT 1 FROM streams WHERE name = ?", (name,)).fetchone()
            if exists is None:
                n = self._conn.execute("SELECT COUNT(*) FROM streams").fetchone()[0]
                if n >= MAX_STREAMS:
                    raise StreamLimitError
            self._conn.execute(
                "INSERT INTO streams (name, fields_json, description) VALUES (?, ?, ?)"
                " ON CONFLICT(name) DO UPDATE SET fields_json = excluded.fields_json,"
                " description = excluded.description",
                (name, text, schema.description),
            )
        return exists is None

    def get(self, name: str) -> StreamSchema | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT fields_json, description FROM streams WHERE name = ?", (name,)
            ).fetchone()
        return None if row is None else self._schema(row[0], row[1])

    def list(self) -> builtins.list[tuple[str, StreamSchema]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT name, fields_json, description FROM streams ORDER BY name"
            ).fetchall()
        return [(r[0], self._schema(r[1], r[2])) for r in rows]

    def names(self) -> frozenset[str]:
        with self._lock:
            return frozenset(r[0] for r in self._conn.execute("SELECT name FROM streams"))

    def delete(self, name: str) -> bool:
        with self._lock, self._conn:
            cur = self._conn.execute("DELETE FROM streams WHERE name = ?", (name,))
        return cur.rowcount > 0

"""Snapshot stores: where partition snapshots live between checkpoints and restarts.

A store keeps one JSON document per ``(topic, partition)``. Both implementations serialise
with ``json.dumps(allow_nan=False)`` on :meth:`SnapshotStore.save`, so a snapshot that is not
strict JSON is rejected there and the previously saved snapshot stays in place: ``NaN``/
``Infinity`` and object keys that are not ``str`` raise ``ValueError`` (``json.dumps`` would
silently turn ``int``/``float``/``bool``/``None`` keys into strings, so they are rejected
explicitly before dumping), other non-JSON values raise ``TypeError``. :meth:`load`
returns a fresh, independent ``dict`` (never the saved object, never shared between loads).

The stores do not interpret the document: validating it as a partition snapshot is
:meth:`patternstudio.runtime.partition.PartitionRuntime.restore`'s job.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import tempfile
from collections.abc import Mapping
from pathlib import Path
from typing import Any, NoReturn, Protocol, runtime_checkable

FORMAT = "patternstudio.snapshot"
"""``format`` tag of the envelope written by :class:`FileSnapshotStore`."""

_SAFE = frozenset("abcdefghijklmnopqrstuvwxyz0123456789._-")
_MAX_ENCODED = 180  # keep file names well under the usual 255-byte limit


def _reject_constant(name: str) -> NoReturn:
    raise ValueError(f"non-finite number {name} in snapshot")


def _check_keys(data: Any) -> None:
    """Raise ``ValueError`` if any dict inside ``data`` has a key that is not a ``str``.

    Each container is visited once (by ``id``), so a cycle does not loop here and shared
    sub-objects are not re-walked; ``json.dumps`` then reports a cycle as ``ValueError``.
    """
    containers = (dict, list, tuple)
    stack = [data] if isinstance(data, containers) else []
    seen: set[int] = set()
    while stack:
        node = stack.pop()
        if id(node) in seen:
            continue
        seen.add(id(node))
        if isinstance(node, dict):
            for key, value in node.items():
                if not isinstance(key, str):
                    msg = f"snapshot object key must be a str, got {key!r}"
                    raise ValueError(msg)  # noqa: TRY004  (stores report bad data as ValueError)
                if isinstance(value, containers):
                    stack.append(value)
        else:
            stack.extend([value for value in node if isinstance(value, containers)])


def _dumps(data: Any) -> str:
    """Strict JSON text of ``data``: ``ValueError`` on NaN/inf, a non-``str`` key or a
    reference cycle, ``TypeError`` on other non-JSON values."""
    _check_keys(data)
    return json.dumps(data, allow_nan=False, separators=(",", ":"))


def _loads(text: str) -> Any:
    """Strict JSON parse: ``NaN``/``Infinity`` literals are rejected with ``ValueError``."""
    return json.loads(text, parse_constant=_reject_constant)


def _check_tp(topic: str, partition: int) -> None:
    if not isinstance(topic, str):
        raise TypeError(f"topic must be a str, got {type(topic).__name__}")
    if isinstance(partition, bool) or not isinstance(partition, int) or partition < 0:
        raise ValueError(f"partition must be an int >= 0, got {partition!r}")


@runtime_checkable
class SnapshotStore(Protocol):
    """Durable home of the latest snapshot of each ``(topic, partition)``.

    Optional, looked up with ``getattr``: a true ``commits_offsets`` says that :meth:`save` also
    commits the ``next_offset`` of the snapshot for the consumer group. The worker then does not
    commit it, and tells the source instead (``note_commit(offsets)``). An error of :meth:`load`
    can have ``retry_ms``: when to try again.
    """

    def save(self, topic: str, partition: int, data: Mapping[str, Any]) -> None:
        """Replace the snapshot of ``(topic, partition)`` by ``data`` (all or nothing)."""
        ...

    def load(self, topic: str, partition: int) -> dict[str, Any] | None:
        """The latest saved snapshot, or ``None`` if there is none (or it is unusable)."""
        ...

    def delete(self, topic: str, partition: int) -> None:
        """Forget the snapshot of ``(topic, partition)`` (no-op if there is none)."""
        ...


class MemorySnapshotStore:
    """In-process store; keeps the strict JSON text, so it behaves like the file store
    (same rejection of non-JSON data, independent copies on every load)."""

    def __init__(self) -> None:
        self._docs: dict[tuple[str, int], str] = {}

    def save(self, topic: str, partition: int, data: Mapping[str, Any]) -> None:
        _check_tp(topic, partition)
        self._docs[(topic, partition)] = _dumps(dict(data))

    def load(self, topic: str, partition: int) -> dict[str, Any] | None:
        _check_tp(topic, partition)
        text = self._docs.get((topic, partition))
        if text is None:
            return None
        loaded: dict[str, Any] = _loads(text)
        return loaded

    def delete(self, topic: str, partition: int) -> None:
        _check_tp(topic, partition)
        self._docs.pop((topic, partition), None)


class FileSnapshotStore:
    """One JSON file per ``(topic, partition)`` directly under ``root``.

    **File name** (:meth:`file_name`): ``s-<encoded topic>-<partition>.json``. The fixed
    ``s-`` prefix keeps every stem clear of legacy Windows device names (``CON``, ``NUL``,
    ``COM1``, ...) and of a leading dot (temp files start with ``.``). The topic is
    percent-encoded byte by byte (UTF-8) except ``a-z 0-9 . _ -``, so upper-case letters are
    encoded too (distinct topics stay distinct on case-insensitive file systems such as
    Windows'), and no path separator or reserved character reaches the file system. The
    partition is the digits after the last ``-``, so the mapping is injective. An encoded topic
    longer than 180 characters is shortened to a prefix plus ``~`` and a SHA-256 of the topic.

    **Atomic save:** the envelope ``{"format", "topic", "partition", "data"}`` is serialised
    first (so a non-JSON snapshot fails before touching the disk), written to a temp file
    ``.<file name>.<random>.tmp`` in ``root``, flushed and ``fsync``-ed, then moved over the
    final name with ``os.replace`` (atomic on POSIX and on Windows/NTFS), and the directory is
    ``fsync``-ed where the platform allows it. A crash at any point leaves either the previous
    snapshot or the new one; a leftover temp file is never read (only ``*.json`` names are
    loaded) and the failed save removes its own temp file when it can.

    **Load:** a missing file gives ``None``. A corrupt file (empty, truncated, not UTF-8, not
    strict JSON, too deeply nested, not an envelope of this store, or an envelope for another
    ``(topic, partition)``) also gives ``None``, never raises, and increments
    :attr:`corrupt_count`. Other I/O errors (e.g. permission denied) are raised: they are not
    evidence that the snapshot is gone, and treating them as "no snapshot" would silently
    restart the partition without its state.
    """

    def __init__(self, root: Path | str) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.corrupt_count = 0

    @staticmethod
    def file_name(topic: str, partition: int) -> str:
        """Base name of the snapshot file of ``(topic, partition)`` (see the class doc)."""
        _check_tp(topic, partition)
        encoded = "".join(chr(b) if chr(b) in _SAFE else f"%{b:02X}" for b in topic.encode("utf-8"))
        if len(encoded) > _MAX_ENCODED:
            digest = hashlib.sha256(topic.encode("utf-8")).hexdigest()
            encoded = f"{encoded[:100]}~{digest}"
        return f"s-{encoded}-{partition}.json"

    def _path(self, topic: str, partition: int) -> Path:
        return self.root / self.file_name(topic, partition)

    def save(self, topic: str, partition: int, data: Mapping[str, Any]) -> None:
        path = self._path(topic, partition)
        envelope = {"format": FORMAT, "topic": topic, "partition": partition, "data": dict(data)}
        payload = _dumps(envelope).encode("utf-8")
        fd, tmp_name = tempfile.mkstemp(dir=self.root, prefix=f".{path.name}.", suffix=".tmp")
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(payload)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_name, path)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(tmp_name)
            raise
        self._fsync_dir()

    def _fsync_dir(self) -> None:
        """Make the rename durable; directories cannot be opened this way on Windows."""
        try:
            dir_fd = os.open(self.root, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(dir_fd)
        except OSError:
            pass
        finally:
            os.close(dir_fd)

    def load(self, topic: str, partition: int) -> dict[str, Any] | None:
        path = self._path(topic, partition)
        try:
            raw = path.read_bytes()
        except FileNotFoundError:
            return None
        try:
            envelope = _loads(raw.decode("utf-8"))
        except (ValueError, RecursionError):  # UnicodeDecodeError is a ValueError
            self.corrupt_count += 1
            return None
        if not (
            isinstance(envelope, dict)
            and envelope.get("format") == FORMAT
            and envelope.get("topic") == topic
            and type(envelope.get("partition")) is int
            and envelope["partition"] == partition
            and isinstance(envelope.get("data"), dict)
        ):
            self.corrupt_count += 1
            return None
        data: dict[str, Any] = envelope["data"]
        return data

    def delete(self, topic: str, partition: int) -> None:
        with contextlib.suppress(FileNotFoundError):
            self._path(topic, partition).unlink()

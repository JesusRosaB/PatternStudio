"""The events of a routed partition in the order of their sources (R28).

A router copies the events of the sources of a route into the partitions of its routed topic
(:mod:`patternstudio.runtime.router`). Several source partitions feed one routed partition, and
several routers may copy them, so the order of the copies is not that of the sources: a router that
catches up after a pause copies one source partition after the other. A routed rule must see the
events as if it read the sources: in the order of their time in the source, on that time.

**The time of a copy** is the timestamp of its source record (the append time of the source topic),
which the router writes in the header ``patternstudio-source``, with where the record is:
``<topic>:<partition>:<offset>:<time>``. The **order** is that of the key ``(time, topic, partition,
offset)``: the same for every worker and for a replay of the sources.

**Progress.** Within one source partition the append times do not go back, as a rule: once the
copy of offset ``o`` at time ``t`` of a source partition ``s`` is read, a copy of ``s`` that comes
later is taken to have a key of at least ``(t, s, o + 1)``: that is the **bound** of ``s``. The rule
has an exception, the same as in broker time (:mod:`patternstudio.runtime.broker_time`): when the
leader of a source partition changes, the clock of the new leader may be a little behind, and a
record appended then has an older time. No margin is taken for it (every copy would wait that
long): such a copy comes late (below). A router also writes **progress records** into every
partition of a routed topic (no value, header ``patternstudio-progress``), in a transaction of its
own, after its copies are committed, with the bound of each source partition that it copies: after
the last record that it copied, or, for one that it has read to its end, the wall time of the
router less a margin (the clocks of the router and of the brokers are trusted to agree that far).
The bound of the sources is the least of the bounds of their partitions (their number comes with
the progress records too); every held copy below it is released, in key order, and the time of the
partition moves to the time of that bound. A source partition without a bound holds everything
back.

**Held back too long.** A copy that waited ``max_wait_s`` (the clock of the worker) or more, or the
oldest ones while more than ``max_held`` copies wait, are released anyway (``forced``): a source
partition that no router copies must not stop the routed rules for good. A copy that comes after
one with a larger key was released is **late**: it is released at once, at the time the partition
already has (``late``). Both are counted and logged. Late copies come after a forced release, from
an append time that stepped back (above), or from a router clock more than its margin ahead of the
brokers; forced ones when a source partition has no router for ``max_wait_s``, or when more copies
wait than ``max_held``.

**Saved with the partition** (:meth:`RoutedOrder.snapshot`): the largest key released, the bounds,
the numbers of partitions, and ``seen``, the offset up to which the partition was read. The held
copies are not saved: the offset of the partition that is saved (and committed) is that of the
oldest held copy (:meth:`RoutedOrder.low`), so they are read again, and a copy read again with a
key not above the largest released one is passed over, because it was released before.
"""

from __future__ import annotations

import heapq
import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from patternstudio.runtime.contracts import Headers, Record

__all__ = [
    "DEFAULT_MAX_HELD",
    "DEFAULT_MAX_WAIT_S",
    "PROGRESS_HEADER",
    "SOURCE_HEADER",
    "Key",
    "RoutedOrder",
    "encode_progress",
    "encode_source",
    "read_progress",
    "source_key",
]

SOURCE_HEADER = "patternstudio-source"
PROGRESS_HEADER = "patternstudio-progress"
DEFAULT_MAX_WAIT_S = 300.0
DEFAULT_MAX_HELD = 20_000  # about 30 MB of copies of 1 KB in one partition (docs/runtime.md)

Key = tuple[int, str, int, int]
"""``(time, source topic, source partition, source offset)``."""

_MAX_INT64 = 2**63 - 1


def _int(value: Any, low: int = 0) -> bool:
    return type(value) is int and low <= value <= _MAX_INT64


def encode_source(topic: str, partition: int, offset: int, ts_ms: int) -> bytes:
    """The value of the header ``patternstudio-source`` (a topic name holds no ``:``)."""
    return f"{topic}:{partition}:{offset}:{ts_ms}".encode()


def source_key(headers: Headers) -> Key | None:
    """The key of a copy, from its header ``patternstudio-source``; ``None`` without a valid one."""
    for name, value in headers:
        if name != SOURCE_HEADER or value is None:
            continue
        try:
            topic, partition, offset, ts = value.decode("utf-8").rsplit(":", 3)
            key = (int(ts), topic, int(partition), int(offset))
        except (UnicodeDecodeError, ValueError):
            return None
        if not topic or key[2] < 0 or key[3] < 0:
            return None
        return key
    return None


def encode_progress(
    bounds: Mapping[tuple[str, int], tuple[int, int]], counts: Mapping[str, int]
) -> bytes:
    """``bounds``: ``(topic, partition) -> (time, next offset)``; ``counts``: partitions of each
    source topic."""
    doc = {
        "s": {f"{t}:{p}": [ts, nxt] for (t, p), (ts, nxt) in sorted(bounds.items())},
        "n": dict(sorted(counts.items())),
    }
    return json.dumps(doc, separators=(",", ":")).encode()


def read_progress(
    headers: Headers,
) -> tuple[dict[tuple[str, int], Key], dict[str, int]] | None:
    """The bounds (as keys) and the numbers of partitions of a progress record; ``None`` if it is
    not one, or cannot be read."""
    raw = next((v for k, v in headers if k == PROGRESS_HEADER), None)
    if raw is None:
        return None
    try:
        doc = json.loads(raw)
        bounds: dict[tuple[str, int], Key] = {}
        for where, (ts, nxt) in doc["s"].items():
            topic, _, partition = str(where).rpartition(":")
            p = int(partition)
            if not topic or not _int(p) or not _int(nxt) or not _int(ts, -_MAX_INT64):
                return None
            bounds[(topic, p)] = (ts, topic, p, nxt)
        counts = {str(t): n for t, n in doc["n"].items()}
        if not all(_int(n, 1) for n in counts.values()):
            return None
    except (ValueError, TypeError, KeyError, AttributeError, RecursionError):
        return None
    return bounds, counts


@dataclass(order=True)
class _Held:
    key: Key
    offset: int
    since: float
    record: Record


class RoutedOrder:
    """The order of one routed partition (module doc). The worker gives it every record of the
    partition in offset order (:meth:`take`) and the sources of the route (:attr:`sources`), and
    runs what :meth:`release` gives."""

    def __init__(
        self,
        read_offset: int = 0,
        *,
        max_wait_s: float = DEFAULT_MAX_WAIT_S,
        max_held: int = DEFAULT_MAX_HELD,
        last: Key | None = None,
        seen: int = 0,
        bounds: Mapping[tuple[str, int], Key] | None = None,
        counts: Mapping[str, int] | None = None,
    ) -> None:
        self.read_offset = read_offset
        self.max_wait_s = max_wait_s
        self.max_held = max_held
        self.sources: tuple[str, ...] = ()
        self.last = last
        self._seen = seen  # below it, a copy not above ``last`` was released before
        self._bounds: dict[tuple[str, int], Key] = dict(bounds or {})
        self._counts: dict[str, int] = dict(counts or {})
        self._held: list[_Held] = []
        self._keys: set[Key] = set()
        self.forced = 0
        self.late = 0
        self.passed = 0  # copies read again that were released before, and repeated copies

    # -- reading ---------------------------------------------------------------------------------

    def take(self, rec: Record, now_s: float) -> str:
        """Note a record of the partition: ``copy``, ``progress``, ``passed`` (read before, or
        read twice) or ``other`` (neither a copy nor a progress record: a time marker, or
        something that no router wrote)."""
        if rec.offset < self.read_offset:
            return "passed"
        self.read_offset = rec.offset + 1
        progress = read_progress(rec.headers) if not rec.value else None
        if progress is not None:
            bounds, counts = progress
            for where, bound in bounds.items():
                self._raise(where, bound)
            for topic, n in counts.items():
                self._counts[topic] = max(n, self._counts.get(topic, 0))
            return "progress"
        key = source_key(rec.headers)
        if key is None:
            return "other"
        self._raise((key[1], key[2]), (key[0], key[1], key[2], key[3] + 1))
        last = self.last
        if key in self._keys or (
            last is not None and (key == last or (key < last and rec.offset < self._seen))
        ):
            self.passed += 1
            return "passed"
        heapq.heappush(self._held, _Held(key, rec.offset, now_s, rec))
        self._keys.add(key)
        return "copy"

    def _raise(self, where: tuple[str, int], bound: Key) -> None:
        old = self._bounds.get(where)
        if old is None or bound > old:
            self._bounds[where] = bound

    # -- releasing -------------------------------------------------------------------------------

    def limit(self) -> Key | None:
        """The least bound of the partitions of the sources; ``None`` while one has none."""
        if not self.sources:
            return None
        least: Key | None = None
        for topic in self.sources:
            n = self._counts.get(topic)
            if n is None:
                return None
            for p in range(n):
                bound = self._bounds.get((topic, p))
                if bound is None:
                    return None
                if least is None or bound < least:
                    least = bound
        return least

    def release(self, now_s: float) -> list[tuple[Record, Key, str]]:
        """The copies to run now, in this order: ``(copy, key, how)``, ``how`` being ``""``, or
        ``late`` or ``forced`` (module doc)."""
        out: list[tuple[Record, Key, str]] = []
        held = self._held
        limit = self.limit()
        while held:
            first = held[0]
            if self.last is not None and first.key < self.last:
                how = "late"
                self.late += 1
            elif limit is not None and first.key < limit:
                how = ""
            elif now_s - first.since >= self.max_wait_s or len(held) > self.max_held:
                how = "forced"
                self.forced += 1
            else:
                break
            heapq.heappop(held)
            self._keys.discard(first.key)
            if self.last is None or first.key > self.last:
                self.last = first.key
            out.append((first.record, first.key, how))
        return out

    def time_ms(self) -> int | None:
        """The time up to which every copy of the sources has been read (that of the least
        bound): the partition may move to it. ``None`` while a partition of a source has none."""
        limit = self.limit()
        return None if limit is None else limit[0]

    # -- what it holds ---------------------------------------------------------------------------

    def held(self) -> int:
        return len(self._held)

    def waited_s(self, now_s: float) -> float:
        """How long the oldest held copy has waited."""
        return max((now_s - h.since for h in self._held), default=0.0)

    def low(self) -> int:
        """The offset from which to read again after a restart: that of the oldest held copy, or
        the next one to read."""
        return min((h.offset for h in self._held), default=self.read_offset)

    def snapshot(self) -> dict[str, Any]:
        return {
            "last": None if self.last is None else list(self.last),
            "seen": self.read_offset,
            "bounds": [[t, p, b[0], b[3]] for (t, p), b in sorted(self._bounds.items())],
            "counts": dict(sorted(self._counts.items())),
        }

    @classmethod
    def restore(cls, data: Any, read_offset: int) -> RoutedOrder:
        """From :meth:`snapshot`; ``read_offset`` is the offset saved with the partition
        (:meth:`low` when it was saved). ``ValueError`` for anything else."""
        if not isinstance(data, Mapping) or set(data) != {"last", "seen", "bounds", "counts"}:
            raise ValueError(f"routed must be a snapshot of the order of the copies: {data!r}")
        last = data["last"]
        if last is not None:
            if not (
                isinstance(last, list)
                and len(last) == 4
                and _int(last[0], -_MAX_INT64)
                and isinstance(last[1], str)
                and _int(last[2])
                and _int(last[3])
            ):
                raise ValueError(f"routed.last must be [time, topic, partition, offset]: {last!r}")
            last = (last[0], last[1], last[2], last[3])
        seen = data["seen"]
        if not _int(seen):
            raise ValueError(f"routed.seen must be an offset: {seen!r}")
        bounds: dict[tuple[str, int], Key] = {}
        for item in _list(data["bounds"]):
            if not (
                isinstance(item, list)
                and len(item) == 4
                and isinstance(item[0], str)
                and _int(item[1])
                and _int(item[2], -_MAX_INT64)
                and _int(item[3])
            ):
                raise ValueError(f"routed.bounds holds {item!r}")
            bounds[(item[0], item[1])] = (item[2], item[0], item[1], item[3])
        counts = data["counts"]
        if not isinstance(counts, Mapping) or not all(
            isinstance(t, str) and _int(n, 1) for t, n in counts.items()
        ):
            raise ValueError(f"routed.counts must map topics to partitions: {counts!r}")
        return cls(read_offset, last=last, seen=seen, bounds=bounds, counts=dict(counts))


def _list(value: Any) -> Iterable[Any]:
    if not isinstance(value, list):
        raise ValueError(f"routed.bounds must be a list: {value!r}")  # noqa: TRY004
    return value

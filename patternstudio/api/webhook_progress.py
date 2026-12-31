"""How far each webhook was delivered (design 6.5).

The compacted webhooks topic has one record per webhook: key webhook id, value :class:`Progress`,
the next offset of each partition of the alerts topic. The record is in the partition
:func:`partition_of`, and who owns that partition delivers the webhook.

An instance that was replaced can write its progress late, so the last record is not always the
highest one. Readers :meth:`~Progress.merge` all records that they see. Everything before the offset
of any record was settled by some instance, so the highest offset of each partition is right.

Offsets go back only if the alerts topic lost its end or was created again. Then ``resets`` counts
up, and a record with a higher count wins, whatever its offsets.
"""

from __future__ import annotations

import json
import zlib
from collections.abc import Mapping
from dataclasses import dataclass

from patternstudio.api.cursor import Cursor

__all__ = ["Progress", "partition_of"]

_MAX_PARTITION = 100_000  # more than a topic has; a wrong number must not fill the memory


def partition_of(webhook_id: str, partitions: int) -> int:
    return zlib.crc32(webhook_id.encode()) % partitions


@dataclass(frozen=True)
class Progress:
    """``offsets``: the next one by partition; one that is missing was not begun."""

    offsets: Mapping[int, int]
    topic_id: str = ""
    resets: int = 0

    @classmethod
    def at(cls, place: Cursor, resets: int = 0) -> Progress:
        return cls(dict(enumerate(place.offsets)), place.topic_id, resets)

    def cursor(self) -> Cursor:
        count = max(self.offsets, default=0) + 1
        return Cursor(self.topic_id, tuple(self.offsets.get(p, 0) for p in range(count)))

    def merge(self, other: Progress) -> Progress:
        """The maximum per partition; see the module doc."""
        if self.resets != other.resets:
            return self if self.resets > other.resets else other
        if self.topic_id != other.topic_id:
            return other
        both = {
            p: max(self.offsets.get(p, 0), other.offsets.get(p, 0))
            for p in sorted({*self.offsets, *other.offsets})
        }
        return Progress(both, self.topic_id, self.resets)

    def encode(self) -> bytes:
        offsets = {str(p): offset for p, offset in sorted(self.offsets.items())}
        data = {"topic_id": self.topic_id, "resets": self.resets, "offsets": offsets}
        return json.dumps(data, separators=(",", ":")).encode()

    @classmethod
    def decode(cls, value: bytes) -> Progress:
        """Fields that are not known are ignored. Raises ``ValueError``."""
        try:
            data = json.loads(value)
            topic_id, resets = data["topic_id"], data["resets"]
            offsets = {int(p): offset for p, offset in data["offsets"].items()}
        except (ValueError, TypeError, KeyError, AttributeError, RecursionError):
            raise ValueError("not a progress record") from None
        if (
            type(topic_id) is not str
            or type(resets) is not int
            or any(type(o) is not int or o < 0 for o in offsets.values())
            or any(not 0 <= p < _MAX_PARTITION for p in offsets)
        ):
            raise ValueError("not a progress record")
        return cls(offsets, topic_id, resets)

"""Where a client of the alert stream is, as a text that every instance understands (design 6.6).

A cursor names the next offset of each partition of the alerts topic, and the topic by the id that
Kafka gave it, because a topic that is created again counts from 0. Clients must treat the text as
opaque.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

MAX_LENGTH = 1000
SAFE_PARTITIONS = 48
"""With so many partitions a cursor never gets longer than ``MAX_LENGTH``, whatever the offsets."""

_MAX_OFFSET = 2**63 - 1
_OFFSET = r"(?:0|[1-9][0-9]{0,18})"
_CURSOR = re.compile(rf"v1\.([A-Za-z0-9_-]{{1,64}})\.({_OFFSET}(?:-{_OFFSET})*)")


@dataclass(frozen=True)
class Cursor:
    topic_id: str
    offsets: tuple[int, ...]

    def encode(self) -> str:
        return f"v1.{self.topic_id}.{'-'.join(map(str, self.offsets))}"

    @classmethod
    def parse(cls, text: str) -> Cursor:
        """Raises ``ValueError`` for anything that :meth:`encode` does not write."""
        found = _CURSOR.fullmatch(text) if len(text) <= MAX_LENGTH else None
        if found is None:
            raise ValueError("not a cursor")
        offsets = tuple(map(int, found[2].split("-")))
        if max(offsets) > _MAX_OFFSET:
            raise ValueError("not a cursor: an offset is too large")
        return cls(found[1], offsets)

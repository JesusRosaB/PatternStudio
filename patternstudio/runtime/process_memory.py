"""How much memory this process uses, and how much it may use (the limit of its container)."""

from __future__ import annotations

import os
from pathlib import Path
from typing import NamedTuple

_NO_LIMIT = 2**60  # version 1 of cgroups writes a huge number instead of "max"


class MemoryUse(NamedTuple):
    used: int
    """Resident bytes of the process, without the files that the system can drop."""
    limit: int | None
    """Bytes that its container may use; ``None``: no limit, or unknown."""


def read_memory(root: str = "/") -> MemoryUse | None:
    """``None`` where the system does not say (anything but Linux)."""
    try:
        _, resident, shared, *_ = (Path(root) / "proc/self/statm").read_text().split()
        used = (int(resident) - int(shared)) * os.sysconf("SC_PAGE_SIZE")  # type: ignore[attr-defined,unused-ignore]
    except (OSError, ValueError, IndexError, AttributeError):
        return None
    for name in ("memory.max", "memory/memory.limit_in_bytes"):  # cgroups version 2, version 1
        try:
            limit = int((Path(root) / "sys/fs/cgroup" / name).read_text())
        except (OSError, ValueError):  # "max"
            continue
        if 0 < limit < _NO_LIMIT:
            return MemoryUse(used, limit)
    return MemoryUse(used, None)

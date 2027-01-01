"""How much memory this process uses, and how much it may use (the limit of its container).

:func:`default_state_limit` is the memory limit of the engine state (R30) when none is given
(``--max-state-bytes`` of a worker, ``PATTERNSTUDIO_API_MAX_STATE_BYTES`` of one server): 60 % of
the limit of the container, which leaves the rest to Python, the client libraries and the
buffers."""

from __future__ import annotations

import os
from pathlib import Path
from typing import NamedTuple

_NO_LIMIT = 2**60  # version 1 of cgroups writes a huge number instead of "max"
_LIMIT_FILES = ("memory.max", "memory/memory.limit_in_bytes")  # cgroups version 2, version 1

STATE_SHARE_PERCENT = 60
"""The share of the limit of the container that the engine state may take by default."""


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
    return MemoryUse(used, container_limit(Path(root) / "sys/fs/cgroup"))


def container_limit(cgroup_root: Path = Path("/sys/fs/cgroup")) -> int | None:
    """The memory limit of the container in bytes: ``memory.max`` of cgroups version 2, else
    ``memory/memory.limit_in_bytes`` of version 1; ``None`` for ``max``, the huge number of version
    1 without a limit, a file that cannot be read, or no file (not Linux)."""
    for name in _LIMIT_FILES:
        try:
            limit = int((cgroup_root / name).read_text())
        except (OSError, ValueError):  # "max"
            continue
        if 0 < limit < _NO_LIMIT:
            return limit
    return None


def default_state_limit(cgroup_root: Path = Path("/sys/fs/cgroup")) -> int | None:
    """The default memory limit of the engine state: :data:`STATE_SHARE_PERCENT` of
    :func:`container_limit`, or ``None`` (unbounded) when the container has no limit."""
    limit = container_limit(cgroup_root)
    return None if limit is None else limit * STATE_SHARE_PERCENT // 100

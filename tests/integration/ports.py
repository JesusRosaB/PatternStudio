"""Ports of 127.0.0.1 for the integration tests.

Never one that the system chooses (port 0): those are above 32767, where Linux and Docker Desktop take ports
for outgoing connections, and on Windows ranges there are reserved for Hyper-V, so a port can be taken
between the check and the use. ``PATTERNSTUDIO_TEST_PORT_FROM=N``: the free ones from N on, else random
ones from 20000 to 32000. A port is never given twice in one run.
"""

from __future__ import annotations

import os
import random
import socket
from collections.abc import Callable, Iterable

PORT_FROM = int(os.environ.get("PATTERNSTUDIO_TEST_PORT_FROM", "0"))
LOW, HIGH = 20000, 32000
_given: set[int] = set()


def _candidates() -> Iterable[int]:
    if PORT_FROM:
        return range(PORT_FROM, PORT_FROM + 1000)
    return (random.randint(LOW, HIGH) for _ in range(1000))


def free_port() -> int:
    """A port of 127.0.0.1 that is free now."""
    for port in _candidates():
        if port in _given:
            continue
        try:
            with socket.create_server(("127.0.0.1", port)):
                pass
        except OSError:
            continue
        _given.add(port)
        return port
    raise AssertionError(f"no free port ({PORT_FROM or f'{LOW} to {HIGH}'})")


def bound[T](make: Callable[[tuple[str, int]], T]) -> T:
    """What ``make`` binds to a free port, such as an HTTP server; another port if it was taken meanwhile."""
    for _ in range(100):
        try:
            return make(("127.0.0.1", free_port()))
        except OSError:
            continue
    raise AssertionError("no free port to bind")

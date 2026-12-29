"""Picklable child-process targets injected by the sandbox tests (module-level for spawn)."""

from __future__ import annotations

import os
import time
from typing import Any


def sleep_forever(conn: Any, payload: bytes) -> None:
    time.sleep(600)


def crash(conn: Any, payload: bytes) -> None:
    os._exit(1)


def sleep_then_empty(conn: Any, payload: bytes) -> None:
    time.sleep(2)
    conn.send({"matches": [], "event_errors": [], "stats": {}})
    conn.close()


def send_then_linger(conn: Any, payload: bytes) -> None:
    """A good result from a child that is still ending when the parent cleans up."""
    conn.send({"matches": [], "event_errors": [], "stats": {}})
    conn.close()
    time.sleep(0.2)

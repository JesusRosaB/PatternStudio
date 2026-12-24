"""Picklable child-process targets injected by the sandbox tests (module-level for spawn)."""

from __future__ import annotations

import os
import time
from typing import Any


def sleep_forever(conn: Any, payload: dict[str, Any]) -> None:
    time.sleep(600)


def crash(conn: Any, payload: dict[str, Any]) -> None:
    os._exit(1)


def sleep_then_empty(conn: Any, payload: dict[str, Any]) -> None:
    time.sleep(2)
    conn.send({"matches": [], "event_errors": [], "stats": {}})
    conn.close()

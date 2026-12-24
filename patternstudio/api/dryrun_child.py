"""Entry point of the dry-run child process.

Imports only ``patternstudio.ir/engine/runtime`` and ``patternstudio.api.dryrun/limits``
(never fastapi or the app), so spawning it is cheap.
"""

from __future__ import annotations

from typing import Any

from patternstudio.api.dryrun import run_dry
from patternstudio.ir.models import Rule


def child_main(conn: Any, payload: dict[str, Any]) -> None:
    """Run the dry-run described by ``payload`` and send one plain dict through ``conn``."""
    try:
        rule = Rule.model_validate(payload["rule"])
        res = run_dry(
            rule,
            payload["events"],
            final_watermark_ms=payload["final_watermark_ms"],
            stream=payload["stream"],
            max_event_bytes=payload["max_event_bytes"],
            max_string_len=payload["max_string_len"],
        )
        out: dict[str, Any] = {
            "matches": res.matches,
            "event_errors": res.event_errors,
            "stats": res.stats,
        }
    except Exception as exc:  # noqa: BLE001 - reported generically by the parent
        out = {"error": type(exc).__name__}
    try:
        conn.send(out)
    finally:
        conn.close()

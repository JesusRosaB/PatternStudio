"""Entry point of the dry-run child process.

Imports only ``patternstudio.ir/engine/runtime`` and ``patternstudio.api.dryrun/limits``
(never fastapi or the app), so spawning it is cheap.
"""

from __future__ import annotations

import json
from typing import Any

from patternstudio.api.dryrun import run_dry
from patternstudio.ir.models import Rule


def child_main(conn: Any, data: bytes) -> None:
    """Run the dry-run described by the JSON ``data`` and send one plain dict through ``conn``."""
    try:
        payload = json.loads(data)
        rule = Rule.model_validate(payload["rule"])
        res = run_dry(
            rule,
            json.loads(payload["events_json"]),
            final_watermark_ms=payload["final_watermark_ms"],
            stream=payload["stream"],
            streams=payload["streams"],
            max_event_bytes=payload["max_event_bytes"],
            max_string_len=payload["max_string_len"],
            max_run_events_cap=payload["max_run_events_cap"],
            rejected_by_index={int(k): v for k, v in payload["rejected"].items()},
        )
        out: dict[str, Any] = {
            "matches": res.matches,
            "event_errors": res.event_errors,
            "stats": res.stats,
            "type_mismatches": res.type_mismatches,
        }
    except Exception as exc:  # noqa: BLE001 - reported generically by the parent
        out = {"error": type(exc).__name__}
    try:
        conn.send(out)
    finally:
        conn.close()

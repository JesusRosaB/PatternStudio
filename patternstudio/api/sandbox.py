"""Runs a dry-run in a spawned child process with a wall-clock timeout and a concurrency cap.

Regex backtracking and unbounded pattern loops cannot be interrupted in-process (and hold the
GIL), so the work happens in a child that is terminated on timeout. ``spawn`` (not fork) keeps
this Windows-safe and the child clean. The child is always reaped, also when ``start()`` fails.
The deadline is taken before ``start()``, so the timeout covers process start-up.

Only flat ``bytes`` cross the process boundary (never nested Python objects through pickle): the
parent serialises the rule, the events and the parameters to JSON text. Events that cannot be
sent (not an object, nested deeper than the decoder allows, not serialisable) are rejected by
index in the parent and never reach the child.

NOTE: ``spawn`` re-imports the main module in the child. Any launcher that serves this API
(e.g. a future ``patternstudio/api/__main__.py``) MUST guard its entry point with
``if __name__ == "__main__":``.
"""

from __future__ import annotations

import json
import multiprocessing
import threading
import time
from collections.abc import Callable
from contextlib import suppress
from multiprocessing.process import BaseProcess
from typing import Any

from patternstudio.api.dryrun_child import child_main
from patternstudio.api.errors import ApiError
from patternstudio.api.limits import exceeds_depth
from patternstudio.engine.matcher import DEFAULT_MAX_RUN_EVENTS_CAP
from patternstudio.runtime.decode import MAX_DEPTH


def encode_payload(
    rule: dict[str, Any],
    events: list[Any],
    *,
    final_watermark_ms: int | None,
    stream: str,
    max_event_bytes: int,
    max_string_len: int,
    max_run_events_cap: int = DEFAULT_MAX_RUN_EVENTS_CAP,
    streams: list[str] | None = None,
) -> bytes:
    """JSON ``bytes`` for the child; events unsuitable for it are rejected by index."""
    parts: list[str] = []
    rejected: dict[str, str] = {}
    for index, item in enumerate(events):
        reason: str | None = None
        if not isinstance(item, dict):
            reason = "event must be a JSON object"
        elif exceeds_depth(item, MAX_DEPTH):
            reason = "value is nested too deeply"
        else:
            try:
                parts.append(json.dumps(item, ensure_ascii=True, allow_nan=False))
            except (ValueError, TypeError, RecursionError):
                reason = "event is not serialisable"
        if reason is not None:
            rejected[str(index)] = reason
            parts.append("null")
    doc = {
        "rule": rule,
        "events_json": "[" + ",".join(parts) + "]",
        "rejected": rejected,
        "final_watermark_ms": final_watermark_ms,
        "stream": stream,
        "streams": streams,
        "max_event_bytes": max_event_bytes,
        "max_string_len": max_string_len,
        "max_run_events_cap": max_run_events_cap,
    }
    return json.dumps(doc, ensure_ascii=True, allow_nan=False).encode("ascii")


def _reap(proc: BaseProcess, conn: Any) -> None:
    """Ends the child and frees its handles. Never raises: a good result must survive this."""
    try:
        if getattr(proc, "_popen", None) is not None:  # started (or half-started)
            proc.join(0.5)  # a child that has sent its result is usually ending by itself
            if proc.is_alive():
                # Windows refuses (PermissionError) to end a process that is already ending
                with suppress(OSError):
                    proc.terminate()
                proc.join(2)
                if proc.is_alive():
                    with suppress(OSError):
                        proc.kill()
                    proc.join(5)
    finally:
        with suppress(OSError):
            conn.close()
        with suppress(ValueError):  # still running after kill: nothing more we can do
            proc.close()


class DryRunSandbox:
    def __init__(
        self,
        timeout_s: float,
        max_concurrent: int,
        target: Callable[[Any, bytes], None] | None = None,
    ) -> None:
        self.timeout_s = timeout_s
        self._sem = threading.BoundedSemaphore(max(1, max_concurrent))
        self._target = target or child_main
        self._ctx = multiprocessing.get_context("spawn")

    def run(
        self,
        *,
        rule: dict[str, Any],
        events: list[Any],
        final_watermark_ms: int | None,
        stream: str,
        max_event_bytes: int,
        max_string_len: int,
        max_run_events_cap: int = DEFAULT_MAX_RUN_EVENTS_CAP,
        streams: list[str] | None = None,
    ) -> dict[str, Any]:
        if not self._sem.acquire(blocking=False):
            raise ApiError(
                429,
                "busy",
                "too many dry-runs in progress; retry shortly",
                None,
                {"Retry-After": "1"},
            )
        try:
            try:
                data = encode_payload(
                    rule,
                    events,
                    final_watermark_ms=final_watermark_ms,
                    stream=stream,
                    max_event_bytes=max_event_bytes,
                    max_string_len=max_string_len,
                    max_run_events_cap=max_run_events_cap,
                    streams=streams,
                )
            except (ValueError, TypeError, RecursionError):
                raise ApiError(502, "dryrun_failed", "the dry-run could not be executed") from None
            return self._run(data)
        finally:
            self._sem.release()

    def _run(self, data: bytes) -> dict[str, Any]:
        deadline = time.monotonic() + self.timeout_s  # covers process start-up too
        parent, child = self._ctx.Pipe(duplex=False)
        proc = self._ctx.Process(target=self._target, args=(child, data), daemon=True)
        try:
            try:
                proc.start()
            except Exception:  # noqa: BLE001 - OSError/RuntimeError from spawn: generic 502
                raise ApiError(502, "dryrun_failed", "the dry-run could not be executed") from None
            child.close()
            try:
                ready = parent.poll(max(0.0, deadline - time.monotonic()))
            except (OSError, EOFError):
                ready = True
            if not ready:
                raise ApiError(
                    422, "dryrun_timeout", f"dry-run exceeded {self.timeout_s:g} seconds"
                )
            try:
                result = parent.recv()
            except Exception:  # noqa: BLE001 - EOF on crash, unpicklable data
                result = None
            if not isinstance(result, dict) or "error" in result or "matches" not in result:
                raise ApiError(502, "dryrun_failed", "the dry-run failed")
            return result
        finally:
            child.close()
            _reap(proc, parent)

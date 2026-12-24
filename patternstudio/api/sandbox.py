"""Runs a dry-run in a spawned child process with a wall-clock timeout and a concurrency cap.

Regex backtracking and unbounded pattern loops cannot be interrupted in-process (and hold the
GIL), so the work happens in a child that is terminated on timeout. ``spawn`` (not fork) keeps
this Windows-safe and the child clean. The child is always reaped.
"""

from __future__ import annotations

import multiprocessing
import threading
import time
from collections.abc import Callable
from multiprocessing.process import BaseProcess
from typing import Any

from patternstudio.api.dryrun_child import child_main
from patternstudio.api.errors import ApiError


def _reap(proc: BaseProcess, conn: Any) -> None:
    try:
        if proc.is_alive():
            proc.terminate()
            proc.join(2)
            if proc.is_alive():
                proc.kill()
                proc.join(5)
        else:
            proc.join(2)
    finally:
        conn.close()
        try:
            proc.close()
        except ValueError:  # still running after kill: nothing more we can do
            pass


class DryRunSandbox:
    def __init__(
        self,
        timeout_s: float,
        max_concurrent: int,
        target: Callable[[Any, dict[str, Any]], None] | None = None,
    ) -> None:
        self.timeout_s = timeout_s
        self._sem = threading.BoundedSemaphore(max(1, max_concurrent))
        self._target = target or child_main
        self._ctx = multiprocessing.get_context("spawn")

    def run(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not self._sem.acquire(blocking=False):
            raise ApiError(
                429,
                "busy",
                "too many dry-runs in progress; retry shortly",
                None,
                {"Retry-After": "1"},
            )
        try:
            return self._run(payload)
        finally:
            self._sem.release()

    def _run(self, payload: dict[str, Any]) -> dict[str, Any]:
        parent, child = self._ctx.Pipe(duplex=False)
        proc = self._ctx.Process(target=self._target, args=(child, payload), daemon=True)
        try:
            proc.start()
        except Exception:  # noqa: BLE001 - OSError/RuntimeError from spawn: generic 502
            parent.close()
            child.close()
            raise ApiError(502, "dryrun_failed", "the dry-run could not be executed") from None
        child.close()
        try:
            deadline = time.monotonic() + self.timeout_s
            try:
                ready = parent.poll(max(0.0, deadline - time.monotonic()))
            except (OSError, EOFError):
                ready = True
            if not ready:
                raise ApiError(
                    422,
                    "dryrun_timeout",
                    f"dry-run exceeded {self.timeout_s:g} seconds",
                )
            try:
                result = parent.recv()
            except Exception:  # noqa: BLE001 - EOF on crash, unpicklable data
                result = None
            if not isinstance(result, dict) or "error" in result or "matches" not in result:
                raise ApiError(502, "dryrun_failed", "the dry-run failed")
            return result
        finally:
            _reap(proc, parent)

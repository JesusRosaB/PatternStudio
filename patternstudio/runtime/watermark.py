"""Watermark policies of the worker.

Only the protocol exists so far: the processing- and event-time policies and the worker's
``engine.on_watermark`` calls come with Plan 3 Task 5. Until then ``WorkerConfig.watermark``
is ``None`` and the worker never advances watermarks.
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable


@runtime_checkable
class WatermarkPolicy(Protocol):
    """Decides the watermark of a partition after each worker step."""

    def advance(self, partition: int, event_ts: int | None, now_ms: int) -> int | None:
        """New watermark for ``partition`` or ``None`` (no change)."""
        ...

"""The time of a partition, from the append times of its records (``LogAppendTime``).

The clocks of the brokers differ a little, so the append time may step back when the leader changes.
Partition time does not follow: it is the largest append time read so far, or the log would hold two
times for one deadline. After a large step back it stands still until the clock of the broker has
caught up. That is a wrong clock: it is counted, and :meth:`BrokerClock.stuck_for` says how long it
lasts.
"""

from __future__ import annotations

STEP_BACK_MS = 10_000  # a larger step back is a wrong broker clock
STEP_BACK_LASTS_S = 60.0  # one that lasts longer is reported


class BrokerClock:
    """``start_ms`` is the saved partition time. Records from before it are no step back: the
    worker was behind when the partition switched to broker time. Only a record behind another one
    that this object has read is.

    One thread calls :meth:`read`; :meth:`stuck_for` may be called from one other thread."""

    def __init__(self, start_ms: int | None = None) -> None:
        self.time_ms = start_ms
        self.steps_back = 0  # large ones; one lasts until an append time reaches the old maximum
        self.behind_ms = 0  # how far the last record was behind, during a large step back
        self._newest: int | None = None  # largest append time read
        self._reads_behind = 0
        # (steps_back, _reads_behind) when ``stuck_for`` last looked, since when, until when
        self._noticed: tuple[int, int, float, float] | None = None

    def read(self, append_ms: int) -> int:
        """Partition time at a record that was appended at ``append_ms``."""
        if self._newest is None or append_ms >= self._newest:
            self._newest = append_ms
            self.behind_ms = 0
        else:
            behind = self._newest - append_ms
            if self.behind_ms or behind > STEP_BACK_MS:
                if not self.behind_ms:
                    self.steps_back += 1
                self._reads_behind += 1
                self.behind_ms = behind
        if self.time_ms is None or append_ms > self.time_ms:
            self.time_ms = append_ms
        return self.time_ms

    def stuck_for(self, now_s: float) -> float:
        """For how many seconds the clock of the broker has been known to be behind; 0.0 if it is
        not. ``now_s`` is monotonic.

        Counted between calls of this method, from the first that sees the step to the last that
        sees a new record behind: a quiet partition does not say whether the clock was corrected."""
        if not self.behind_ms:
            return 0.0
        step, reads, noticed = self.steps_back, self._reads_behind, self._noticed
        if noticed is None or noticed[0] != step:
            noticed = (step, reads, now_s, now_s)
        elif noticed[1] != reads:
            noticed = (step, reads, noticed[2], now_s)
        self._noticed = noticed
        return noticed[3] - noticed[2]

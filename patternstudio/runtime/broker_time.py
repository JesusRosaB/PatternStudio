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
    """``start_ms`` is the time to go on from and ``newest_ms`` the largest append time read so far,
    both saved with the partition. Only a record behind ``newest_ms`` is a step back. One that is
    only behind ``start_ms`` is not: the worker was behind when the partition switched to broker
    time, or its clock was ahead (:attr:`ahead_ms`).

    One thread calls :meth:`read`; :meth:`stuck_for` may be called from one other thread."""

    def __init__(self, start_ms: int | None = None, newest_ms: int | None = None) -> None:
        self.time_ms = start_ms
        self.steps_back = 0  # large ones; one lasts until an append time reaches the old maximum
        self.behind_ms = 0  # how far the last record was behind, during a large step back
        self.newest_ms = newest_ms
        self.last_ms = newest_ms  # of the last record read; after a restart the largest stands in
        self._reads_behind = 0
        # what ``stuck_for`` last saw: steps_back, _reads_behind, since when, until when, behind_ms
        self._noticed: tuple[int, int, float, float, int] | None = None

    @property
    def ahead_ms(self) -> int:
        """How far partition time is ahead of every record read: until they reach it, it stands
        still. 0 before the first record, and during a step back (:attr:`behind_ms`)."""
        if self.time_ms is None or self.newest_ms is None:
            return 0
        return self.time_ms - self.newest_ms

    def read(self, append_ms: int) -> int:
        """Partition time at a record that was appended at ``append_ms``."""
        self.last_ms = append_ms
        if self.newest_ms is None or append_ms >= self.newest_ms:
            self.newest_ms = append_ms
            self.behind_ms = 0
        else:
            behind = self.newest_ms - append_ms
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
        sees a new record behind: a quiet partition does not say whether the clock was corrected.
        Once the clock must have caught up since then, the answer is 0.0, and a new record behind
        starts another count."""
        behind = self.behind_ms
        if not behind:
            return 0.0
        step, reads = self.steps_back, self._reads_behind
        since, over = now_s, True
        if self._noticed is not None and self._noticed[0] == step:
            _, seen, since, until, was_behind = self._noticed
            over = (now_s - until) * 1000 > was_behind
            if seen == reads:
                return 0.0 if over else until - since
        if over:
            since = now_s
        self._noticed = (step, reads, since, now_s, behind)
        return now_s - since

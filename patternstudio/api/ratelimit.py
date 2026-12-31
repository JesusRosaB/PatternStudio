"""Per-key token bucket (thread safe, monotonic clock, bounded memory)."""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from collections.abc import Callable

MAX_KEYS = 10_000


class TokenBucket:
    """``rate_per_min`` tokens refill per minute up to ``burst``; each ``allow`` takes one.

    Keys are kept in least-recently-used order and at most ``max_keys`` are held: when a new key
    arrives at the limit the most idle one is dropped (an idle bucket would have refilled anyway,
    so dropping it only matters under key flooding, where it gives that key a fresh bucket).
    """

    def __init__(
        self,
        rate_per_min: int,
        burst: int,
        clock: Callable[[], float] = time.monotonic,
        max_keys: int = MAX_KEYS,
    ) -> None:
        if rate_per_min < 1 or burst < 1 or max_keys < 1:
            raise ValueError("rate_per_min, burst and max_keys must be >= 1")
        self._rate = rate_per_min / 60.0  # tokens per second
        self._burst = float(burst)
        self._clock = clock
        self._max_keys = max_keys
        self._lock = threading.Lock()
        self._buckets: OrderedDict[str, tuple[float, float]] = OrderedDict()  # tokens, stamp

    def allow(self, key: str) -> tuple[bool, float]:
        """``(True, 0.0)`` and one token spent, or ``(False, seconds until a token is free)``."""
        with self._lock:
            now = self._clock()
            entry = self._buckets.get(key)
            if entry is None:
                tokens = self._burst
                while len(self._buckets) >= self._max_keys:
                    self._buckets.popitem(last=False)
            else:
                tokens = min(self._burst, entry[0] + max(0.0, now - entry[1]) * self._rate)
            self._buckets[key] = (tokens, now)
            self._buckets.move_to_end(key)
            if tokens >= 1.0:
                self._buckets[key] = (tokens - 1.0, now)
                return True, 0.0
            return False, (1.0 - tokens) / self._rate

    def size(self) -> int:
        with self._lock:
            return len(self._buckets)

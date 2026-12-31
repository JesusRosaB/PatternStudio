"""Aggregation functions for window patterns."""

from __future__ import annotations

import math
import statistics


def _percentile(values: list[float], p: float) -> float:
    """Linear-interpolation percentile."""
    if not values:
        return 0.0
    ordered = sorted(values)
    k = (len(ordered) - 1) * (p / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return ordered[int(k)]
    return ordered[int(f)] * (c - k) + ordered[int(c)] * (k - f)


_PERCENTILES = {"p90": 90.0, "p95": 95.0, "p99": 99.0}


def aggregate(name: str, values: list[float], ts_ms: list[int]) -> float:
    """Aggregate ``values``; ``ts_ms`` are their timestamps, used by ``rate``.

    ``rate`` is the number of values divided by the time from the first to the last of them, in
    seconds (0.0 below two values or for a span of 0). Since 3.0 the window history holds numbers
    only, so ``ts_ms`` has one timestamp per value.
    """
    if name == "avg":
        return statistics.fmean(values)
    if name == "sum":
        return float(sum(values))
    if name == "max":
        return max(values)
    if name == "min":
        return min(values)
    if name == "count":
        return float(len(values))
    if name == "stddev":
        return statistics.stdev(values) if len(values) > 1 else 0.0
    if name == "variance":
        return statistics.variance(values) if len(values) > 1 else 0.0
    if name == "p50":
        return float(statistics.median(values))
    if name in _PERCENTILES:
        return _percentile(values, _PERCENTILES[name])
    if name == "rate":
        if len(ts_ms) > 1:
            span = (ts_ms[-1] - ts_ms[0]) / 1000.0
            if span > 0:
                return len(values) / span
        return 0.0
    if name == "delta":
        return values[-1] - values[0] if len(values) >= 2 else 0.0
    if name == "first":
        return values[0]
    if name == "last":
        return values[-1]
    if name == "distinct_count":
        return float(len(set(values)))
    raise ValueError(f"unknown aggregator: {name!r}")

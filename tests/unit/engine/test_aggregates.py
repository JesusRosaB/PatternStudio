import pytest

from patternstudio.engine.aggregates import aggregate

VALS = [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]
TS = [0, 1000, 2000, 3000, 4000, 5000, 6000, 8000]


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("avg", 5.0),
        ("sum", 40.0),
        ("max", 9.0),
        ("min", 2.0),
        ("count", 8.0),
        ("p50", 4.5),
        ("delta", 7.0),
        ("first", 2.0),
        ("last", 9.0),
        ("distinct_count", 5.0),
        ("rate", 1.0),  # 8 events over 8 seconds
    ],
)
def test_simple_aggregators(name: str, expected: float) -> None:
    assert aggregate(name, VALS, TS) == pytest.approx(expected)


def test_variance_and_stddev_are_sample_statistics() -> None:
    assert aggregate("variance", VALS, TS) == pytest.approx(32 / 7)
    assert aggregate("stddev", VALS, TS) == pytest.approx((32 / 7) ** 0.5)


@pytest.mark.parametrize("name", ["stddev", "variance", "delta"])
def test_zero_with_fewer_than_two_values(name: str) -> None:
    assert aggregate(name, [3.0], [0]) == 0


def test_percentiles_linear_interpolation() -> None:
    values = [float(i) for i in range(1, 101)]
    ts = list(range(100))
    assert aggregate("p95", values, ts) == pytest.approx(95.05, abs=1e-9)
    assert aggregate("p90", values, ts) == pytest.approx(90.1, abs=1e-9)
    assert aggregate("p99", values, ts) == pytest.approx(99.01, abs=1e-9)
    assert aggregate("p95", [7.0], [0]) == 7.0


def test_percentile_sorts_input() -> None:
    assert aggregate("p90", [5.0, 1.0, 3.0], [0, 1, 2]) == pytest.approx(4.6)


def test_rate_zero_when_span_zero_or_single_event() -> None:
    assert aggregate("rate", [1.0, 2.0], [5, 5]) == 0
    assert aggregate("rate", [1.0], [5]) == 0


def test_rate_uses_timestamps_independent_of_values() -> None:
    # v1 parity: ts list may be longer than values (non-numeric entries still span time)
    assert aggregate("rate", [1.0, 2.0], [0, 500, 2000]) == pytest.approx(1.0)


def test_unknown_aggregator_raises() -> None:
    with pytest.raises(ValueError):
        aggregate("median", [1.0], [0])

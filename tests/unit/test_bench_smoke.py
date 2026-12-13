"""Smoke test for the embedded engine benchmark (tiny sizes; real run is in docs/decisions)."""

from __future__ import annotations

import csv
from pathlib import Path

from tests.benchmarks import engine_bench

EXPECTED_COLUMNS = [
    "scenario",
    "rules",
    "events",
    "repeat_median",
    "events_per_s",
    "p50_us",
    "p95_us",
    "p99_us",
    "peak_rss_mb",
    "state_size",
    "alerts",
    "engine",
]


def test_bench_smoke(tmp_path: Path) -> None:
    out = tmp_path / "o.csv"
    engine_bench.main(["--rules", "5", "--events", "200", "--repeat", "1", "--out", str(out)])
    with out.open(newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert rows, "CSV is empty"
    assert list(rows[0].keys()) == EXPECTED_COLUMNS
    assert {r["engine"] for r in rows} == {"v2", "v1_oracle", "v1_lean"}
    assert {r["scenario"] for r in rows} >= {"a_simple", "b_mixed"}
    for r in rows:
        assert float(r["events_per_s"]) > 0

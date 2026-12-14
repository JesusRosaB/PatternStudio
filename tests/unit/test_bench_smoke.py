"""Smoke test for the embedded engine benchmark (tiny sizes; real run is in docs/decisions)."""

from __future__ import annotations

import csv
from pathlib import Path

import pytest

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


def test_bench_a2_realistic_alert_rate(tmp_path: Path) -> None:
    out = tmp_path / "a2.csv"
    engine_bench.main(
        ["--scenarios", "a2", "--rules", "5", "--events", "200", "--repeat", "1", "--out", str(out)]
    )
    with out.open(newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert rows and {r["scenario"] for r in rows} == {"a2_real"}
    for r in rows:
        rate = int(r["alerts"]) / (int(r["events"]) * int(r["rules"]))
        assert rate < 0.10, rate


def test_bench_c_and_unknown_scenario(tmp_path: Path) -> None:
    out = tmp_path / "c.csv"
    engine_bench.main(
        ["--scenarios", "c", "--rules", "5", "--events", "50", "--repeat", "1", "--out", str(out)]
    )
    with out.open(newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert {(r["scenario"], r["rules"]) for r in rows} == {("c_1000", "1000")}
    with pytest.raises(SystemExit):
        engine_bench.main(["--scenarios", "zzz", "--out", str(out)])

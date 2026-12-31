"""Smoke test for the embedded engine benchmark (tiny sizes; real run is in docs/decisions)."""

from __future__ import annotations

import csv
import json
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
    assert {r["engine"] for r in rows} == {"v2"}
    assert {r["scenario"] for r in rows} >= {"a_simple", "b_mixed"}
    for r in rows:
        assert float(r["events_per_s"]) > 0


def _run_a2(out: Path, seed: int = 42) -> list[dict[str, str]]:
    engine_bench.main(
        [
            "--scenarios", "a2", "--rules", "5", "--events", "200", "--repeat", "1",
            "--seed", str(seed), "--out", str(out),
        ]
    )  # fmt: skip
    with out.open(newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def test_bench_a2_realistic_alert_rate(tmp_path: Path) -> None:
    rows = _run_a2(tmp_path / "a2.csv")
    assert rows and {r["scenario"] for r in rows} == {"a2_real"}
    n_events = 200
    # the engine sees n_events + WARMUP events; warm-up is min(WARMUP, total // 2) and not counted
    total = n_events + engine_bench.WARMUP
    measured = total - min(engine_bench.WARMUP, total // 2)
    for r in rows:
        rate = int(r["alerts"]) / (measured * int(r["rules"]))
        assert rate < 0.10, rate


def test_bench_a2_alerts_deterministic(tmp_path: Path) -> None:
    first = _run_a2(tmp_path / "x.csv")
    second = _run_a2(tmp_path / "y.csv")
    assert [(r["engine"], r["alerts"]) for r in first] == [
        (r["engine"], r["alerts"]) for r in second
    ]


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


def test_bench_d_distinct_thresholds(tmp_path: Path) -> None:
    out = tmp_path / "d.csv"
    engine_bench.main(
        ["--scenarios", "d", "--rules", "5", "--events", "100", "--repeat", "1", "--out", str(out)]
    )
    with out.open(newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert {(r["scenario"], r["rules"]) for r in rows} == {("d_distinct_1000", "1000")}
    (v2,) = rows
    # each rule fires on the value 59 only, which every 50th paper event has
    total = 100 + engine_bench.WARMUP
    events = engine_bench.build_events(total, 20, 42, "paper")[
        min(engine_bench.WARMUP, total // 2) :
    ]
    assert int(v2["alerts"]) == 1000 * sum(e["value"] == 59 for e in events) > 0
    assert len(engine_bench.distinct_threshold_rules(1000, "d")) == 1000


def test_bench_read_ids_same_alerts_and_recorded(tmp_path: Path) -> None:
    def run(name: str, *extra: str) -> tuple[list[dict[str, str]], dict[str, object]]:
        out = tmp_path / f"{name}.csv"
        engine_bench.main(
            ["--scenarios", "a,b", "--rules", "5", "--events", "100", "--repeat", "1",
             "--out", str(out), *extra]
        )  # fmt: skip
        with out.open(newline="", encoding="utf-8") as fh:
            rows = list(csv.DictReader(fh))
        return rows, json.loads(out.with_suffix(".env.json").read_text(encoding="utf-8"))

    plain, plain_env = run("plain")
    read, read_env = run("read", "--read-ids")
    assert plain_env["read_ids"] is False
    assert read_env["read_ids"] is True
    key = [(r["scenario"], r["engine"], r["alerts"]) for r in plain]
    assert key == [(r["scenario"], r["engine"], r["alerts"]) for r in read]

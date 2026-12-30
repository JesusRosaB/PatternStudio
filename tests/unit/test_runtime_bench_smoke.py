"""Smoke test for the runtime (worker) benchmark (tiny sizes; real run is in docs/decisions)."""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest

from tests.benchmarks import runtime_bench

EXPECTED_COLUMNS = [
    "scenario",
    "rules",
    "events",
    "partitions",
    "variant",
    "snapshot_every_events",
    "repeat_median",
    "events_per_s",
    "events_per_s_min",
    "events_per_s_max",
    "matches",
    "checkpoints",
]


def test_runtime_bench_smoke(tmp_path: Path) -> None:
    out = tmp_path / "r.csv"
    runtime_bench.main(
        ["--rules", "5", "--events", "200", "--repeat", "1", "--snapshot-every", "20",
         "--out", str(out)]
    )  # fmt: skip
    with out.open(newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert list(rows[0].keys()) == EXPECTED_COLUMNS
    assert {r["scenario"] for r in rows} == {"a2", "a"}
    assert {r["variant"] for r in rows} == set(runtime_bench.VARIANTS)
    for r in rows:
        assert float(r["events_per_s"]) > 0
    # same matches whatever the sink or store; snapshots happened in the periodic variants
    for scenario in ("a2", "a"):
        matches = {r["matches"] for r in rows if r["scenario"] == scenario}
        assert len(matches) == 1
    periodic = next(r for r in rows if r["variant"] == "dedup_file")
    final_only = next(r for r in rows if r["variant"] == "nodedup_nosnap")
    assert int(periodic["checkpoints"]) > int(final_only["checkpoints"])
    env = json.loads(out.with_suffix(".env.json").read_text(encoding="utf-8"))
    assert "no CPU pinning" in env["setup"]
    assert env["partitions"] == 4


def test_runtime_bench_rejects_unknown(tmp_path: Path) -> None:
    with pytest.raises(SystemExit):
        runtime_bench.main(["--scenarios", "zzz", "--out", str(tmp_path / "x.csv")])
    with pytest.raises(SystemExit):
        runtime_bench.main(["--variants", "zzz", "--out", str(tmp_path / "x.csv")])
    with pytest.raises(SystemExit, match="needs --time append"):
        runtime_bench.main(["--append-batch", "10", "--out", str(tmp_path / "x.csv")])
    with pytest.raises(SystemExit, match="at least 1"):
        runtime_bench.main(
            ["--time", "append", "--append-batch", "0", "--out", str(tmp_path / "x.csv")]
        )


@pytest.mark.parametrize(
    "extra",
    [["--time", "append"], ["--shared"], ["--time", "append", "--append-batch", "7", "--shared"]],
)
def test_runtime_bench_times_and_shared_topic(tmp_path: Path, extra: list[str]) -> None:
    """Records with append times, or in a shared topic, give the matches of the plain run."""
    rows = {}
    for name, options in (("plain", []), ("other", extra)):
        out = tmp_path / f"{name}.csv"
        runtime_bench.main(
            ["--rules", "5", "--events", "200", "--repeat", "1", "--variants", "dedup_mem",
             "--out", str(out), *options]
        )  # fmt: skip
        with out.open(newline="", encoding="utf-8") as fh:
            rows[name] = {r["scenario"]: r["matches"] for r in csv.DictReader(fh)}
    assert rows["other"] == rows["plain"]
    env = json.loads((tmp_path / "other.env.json").read_text(encoding="utf-8"))
    assert env["time"] == ("append" if "append" in extra else "create")
    assert env["shared"] == ("--shared" in extra)

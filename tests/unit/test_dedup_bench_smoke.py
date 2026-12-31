"""Smoke test of the benchmark of the event dedup state in snapshots (1 s of load; V8 has the real run)."""

from __future__ import annotations

import csv
import json
import zlib
from pathlib import Path
from typing import Any

import pytest

from tests.benchmarks import dedup_snapshot_bench as bench


def test_dedup_bench_smoke(tmp_path: Path) -> None:
    out = tmp_path / "d.csv"
    bench.main(["--seconds", "1", "--repeat", "1", "--dir", str(tmp_path), "--out", str(out)])
    with out.open(newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert list(rows[0].keys()) == bench.COLUMNS
    assert [(r["placement"], r["batch_events"]) for r in rows] == [
        (p, b) for p in bench.PLACEMENTS for b in ("1", "10", "60", "100", "500")
    ]
    for r in rows:
        batch, partitions = int(r["batch_events"]), int(r["partitions"])
        per_batch = 1 if r["placement"] == "batch" else min(batch, partitions)
        assert int(r["keys_offered"]) == 20_000 // batch * per_batch
        assert int(r["keys_held"]) + int(r["keys_shed"]) == int(r["keys_offered"])
        assert int(r["keys_shed"]) == 0  # 1 s of load stays far below the bound
        assert 0 < int(r["zlib_bytes_worker"]) < int(r["json_bytes_worker"])
        assert float(r["write_ms"]) > 0 and float(r["file_store_ms"]) > 0
    env = json.loads(out.with_suffix(".env.json").read_text(encoding="utf-8"))
    assert env["max_snapshot_bytes"] == 256 * 1024 * 1024


def test_bound_sheds_the_oldest_and_window_forgets() -> None:
    def run(window_s: int, max_keys: int) -> tuple[list[dict[str, Any]], int, int]:
        return bench.simulate(
            batch=1, rate=10, seconds=3, window_s=window_s, partitions=2, max_keys=max_keys,
            placement="batch",
        )  # fmt: skip

    datas, offered, shed = run(600, 25)
    assert (offered, shed, sum(len(d["event_seen"]) for d in datas)) == (30, 5, 25)
    oldest = min(entry[0] for d in datas for entry in d["event_seen"].values())
    assert oldest == 500  # the 5 keys of the first half second are gone
    datas, _, shed = run(1, 100)
    assert shed == 0
    assert min(e[0] for d in datas for e in d["event_seen"].values()) == 1900


def test_snapshot_is_the_kafka_store_envelope() -> None:
    datas, _, _ = bench.simulate(
        batch=3, rate=6, seconds=1, window_s=600, partitions=2, max_keys=10, placement="spread"
    )
    text = zlib.decompress(zlib.compress(json.dumps(bench.envelope(1, datas[1])).encode()))
    doc = json.loads(text)
    assert doc["format"] == "patternstudio.snapshot" and doc["partition"] == 1
    assert [p for _, p in doc["data"]["event_seen"].values()] == [[1], [0, 2]]


def test_rejects_unknown_placement() -> None:
    with pytest.raises(SystemExit):
        bench.main(["--placements", "zzz", "--seconds", "1"])

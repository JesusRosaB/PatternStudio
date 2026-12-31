"""Size and write cost of snapshots that hold the event dedup state (spike V8 of 3.0, R25).

    python tests/benchmarks/dedup_snapshot_bench.py --out tests/benchmarks/results/dedup_snapshot.csv

A worker drops an event whose id ``<key>/<position>`` it saw in the same partition within the
event dedup window. The seen state is kept per batch key (a set of positions), is bounded by
``--event-dedup-max-keys`` over all partitions of the worker (the oldest key is shed first), and
is part of each partition snapshot. This benchmark simulates that state, with no Kafka and no
engine, to see whether it fits the snapshot bound and what it costs to write:

* load: ``--rate`` events per second (default 20 000) for ``--seconds`` (default the window,
  600 s, so the state is full), in batches of ``--batches`` events (default 1, 10, 60, 100,
  500), each batch with a fresh key of 32 hex characters (as a UUID in hex);
* ``--partitions`` partitions per worker (default 12). Placement ``batch`` puts all events of a
  batch in one partition (one entry per batch, batches in turn over the partitions); ``spread``
  puts the events of a batch in turn over the partitions, as a batch of events with different
  partition keys is, so one batch gives an entry in up to ``--partitions`` partitions;
* the state: one entry per (partition, key) with the append time of its last event and its
  positions; entries older than ``--window-s`` are forgotten and, past ``--max-keys`` (default
  200 000) entries in the worker, the oldest is shed;
* the snapshot of each partition, at the end of the load: the envelope of
  :class:`~patternstudio.runtime.kafka_state.KafkaSnapshotStore` around
  ``{"next_offset", "event_seen": {key: [last_ms, [positions]]}}``, made strict JSON with the
  snapshot module's ``_dumps`` and packed with ``zlib`` at level 1, as that store does. The
  bound ``--max-snapshot-bytes`` (256 MiB) applies to the JSON text of one partition. The
  engine state of a real snapshot comes on top, so the bench checks the dedup state against a
  quarter of the bound.

Write cost on the disk of ``--dir`` (default a temporary folder): ``write_ms`` is the median
over ``--repeat`` runs of writing the packed snapshots of all partitions of the worker, each to
its own file with ``fsync``, as the Kafka store would have them written if they were files;
``file_store_ms`` is the same with the real
:class:`~patternstudio.runtime.snapshot.FileSnapshotStore` (unpacked JSON, temp file, ``fsync``,
rename). ``encode_ms`` is the CPU time of JSON and zlib for all partitions. Sizes are those of
the largest partition and the sum over the worker.

The CSV has one row per placement and batch size; the same table is printed. ``.env.json``
next to the CSV records the machine and the parameters.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import platform
import random
import statistics
import sys
import tempfile
import time
import zlib
from collections import OrderedDict
from collections.abc import Sequence
from pathlib import Path
from typing import Any

if __package__ in (None, ""):  # run as a script: make the repository importable
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from patternstudio.runtime.kafka_state import MAX_SNAPSHOT_BYTES
from patternstudio.runtime.snapshot import FORMAT, FileSnapshotStore, _dumps

COLUMNS = [
    "placement",
    "batch_events",
    "events_per_s",
    "seconds",
    "window_s",
    "partitions",
    "max_keys",
    "keys_offered",
    "keys_held",
    "keys_shed",
    "json_bytes_max_partition",
    "zlib_bytes_max_partition",
    "json_bytes_worker",
    "zlib_bytes_worker",
    "bound_factor",
    "encode_ms",
    "write_ms",
    "file_store_ms",
]
PLACEMENTS = ("batch", "spread")
TOPIC = "events"
GROUP = "patternstudio-workers"


def simulate(
    *,
    batch: int,
    rate: int,
    seconds: int,
    window_s: int,
    partitions: int,
    max_keys: int,
    placement: str,
    seed: int = 1,
) -> tuple[list[dict[str, Any]], int, int]:
    """The data of each partition snapshot at the end of the load, keys offered, keys shed."""
    rng = random.Random(seed)
    state: OrderedDict[tuple[int, str], list[Any]] = OrderedDict()  # oldest first
    next_offset = [0] * partitions
    offered = shed = 0
    window_ms = window_s * 1000
    turn = 0  # partition of the next batch (batch) or of the next event (spread)
    for second in range(seconds):
        batches = max(1, rate // batch)
        for j in range(batches):
            now = second * 1000 + j * 1000 // batches
            key = f"{rng.getrandbits(128):032x}"
            if placement == "batch":
                entries = {turn: list(range(batch))}
                turn = (turn + 1) % partitions
            else:
                entries = {}
                for position in range(batch):
                    entries.setdefault(turn, []).append(position)
                    turn = (turn + 1) % partitions
            for partition, positions in entries.items():
                state[(partition, key)] = [now, positions]
                next_offset[partition] += len(positions)
                offered += 1
            while state and next(iter(state.values()))[0] < now - window_ms:
                state.popitem(last=False)
            while len(state) > max_keys:
                state.popitem(last=False)
                shed += 1
    seen: list[dict[str, list[Any]]] = [{} for _ in range(partitions)]
    for (partition, key), entry in state.items():
        seen[partition][key] = entry
    datas = [{"next_offset": next_offset[p], "event_seen": seen[p]} for p in range(partitions)]
    return datas, offered, shed


def envelope(partition: int, data: dict[str, Any]) -> dict[str, Any]:
    """The envelope that KafkaSnapshotStore.save writes."""
    return {"format": FORMAT, "group": GROUP, "topic": TOPIC, "partition": partition, "data": data}


def _write_files(root: Path, payloads: Sequence[bytes]) -> None:
    for partition, payload in enumerate(payloads):
        with open(root / f"p{partition}.zlib", "wb") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())


def measure(row_args: dict[str, Any], root: Path, repeat: int) -> dict[str, Any]:
    datas, offered, shed = simulate(**row_args)
    start = time.perf_counter()
    texts = [_dumps(envelope(p, d)).encode("utf-8") for p, d in enumerate(datas)]
    payloads = [zlib.compress(text, 1) for text in texts]
    encode_ms = (time.perf_counter() - start) * 1000
    root.mkdir(parents=True, exist_ok=True)
    store = FileSnapshotStore(root / "store")
    write_runs, store_runs = [], []
    for _ in range(repeat):
        start = time.perf_counter()
        _write_files(root, payloads)
        write_runs.append((time.perf_counter() - start) * 1000)
        start = time.perf_counter()
        for partition, data in enumerate(datas):
            store.save(TOPIC, partition, data)
        store_runs.append((time.perf_counter() - start) * 1000)
    json_max = max(len(t) for t in texts)
    return {
        "placement": row_args["placement"],
        "batch_events": row_args["batch"],
        "events_per_s": row_args["rate"],
        "seconds": row_args["seconds"],
        "window_s": row_args["window_s"],
        "partitions": row_args["partitions"],
        "max_keys": row_args["max_keys"],
        "keys_offered": offered,
        "keys_held": sum(len(d["event_seen"]) for d in datas),
        "keys_shed": shed,
        "json_bytes_max_partition": json_max,
        "zlib_bytes_max_partition": max(len(p) for p in payloads),
        "json_bytes_worker": sum(len(t) for t in texts),
        "zlib_bytes_worker": sum(len(p) for p in payloads),
        "bound_factor": round(MAX_SNAPSHOT_BYTES / json_max, 1),
        "encode_ms": round(encode_ms, 1),
        "write_ms": round(statistics.median(write_runs), 2),
        "file_store_ms": round(statistics.median(store_runs), 2),
    }


def _print_table(rows: Sequence[dict[str, Any]]) -> None:
    shown = [c for c in COLUMNS if c not in ("events_per_s", "seconds", "window_s", "max_keys")]
    widths = {c: max(len(c), *(len(str(r[c])) for r in rows)) for c in shown}
    print("  ".join(c.rjust(widths[c]) for c in shown))
    for r in rows:
        print("  ".join(str(r[c]).rjust(widths[c]) for c in shown))


def main(argv: Sequence[str] | None = None) -> list[dict[str, Any]]:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--rate", type=int, default=20_000, help="events per second")
    parser.add_argument("--window-s", type=int, default=600, help="event dedup window")
    parser.add_argument("--seconds", type=int, help="simulated load (default: the window)")
    parser.add_argument("--batches", default="1,10,60,100,500", help="events per batch")
    parser.add_argument("--partitions", type=int, default=12, help="partitions per worker")
    parser.add_argument("--max-keys", type=int, default=200_000, help="keys per worker")
    parser.add_argument("--placements", default=",".join(PLACEMENTS))
    parser.add_argument("--repeat", type=int, default=5, help="runs of each write")
    parser.add_argument("--dir", type=Path, help="folder on the disk to test")
    parser.add_argument("--out", type=Path, help="CSV to write")
    args = parser.parse_args(argv)
    batches = [int(b) for b in args.batches.split(",")]
    placements = args.placements.split(",")
    if any(p not in PLACEMENTS for p in placements):
        parser.error(f"--placements takes {', '.join(PLACEMENTS)}")
    if min(batches) < 1 or min(args.rate, args.partitions, args.max_keys, args.repeat) < 1:
        parser.error("batch sizes, rate, partitions, keys and runs must be at least 1")
    seconds = args.window_s if args.seconds is None else args.seconds
    rows = []
    with tempfile.TemporaryDirectory(dir=args.dir) as tmp:
        for placement in placements:
            for batch in batches:
                row_args = {
                    "batch": batch,
                    "rate": args.rate,
                    "seconds": seconds,
                    "window_s": args.window_s,
                    "partitions": args.partitions,
                    "max_keys": args.max_keys,
                    "placement": placement,
                }
                rows.append(measure(row_args, Path(tmp) / f"{placement}-{batch}", args.repeat))
    _print_table(rows)
    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        with args.out.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=COLUMNS)
            writer.writeheader()
            writer.writerows(rows)
        env = {
            "python": sys.version,
            "platform": platform.platform(),
            "processor": platform.processor(),
            "disk_folder": str(args.dir or tempfile.gettempdir()),
            "max_snapshot_bytes": MAX_SNAPSHOT_BYTES,
            "args": {k: str(v) for k, v in vars(args).items()},
        }
        args.out.with_suffix(".env.json").write_text(json.dumps(env, indent=2), encoding="utf-8")
    return rows


if __name__ == "__main__":
    main()

"""End-to-end worker benchmark of the PatternStudio v2 runtime (Plan 3, Task 8).

    python tests/benchmarks/runtime_bench.py --rules 250 --events 10000 \
        --out tests/benchmarks/results/runtime_bench.csv

Everything runs in ONE process on ONE thread: an in-memory broker (no Kafka, no network), the
real :class:`~patternstudio.runtime.worker.Worker` loop (``Worker.step`` until every record is
consumed, then ``Worker.stop``), the real JSON decode, one engine per partition (4 partitions),
rules published to the compacted rule log. It measures what the worker sustains per core with
the in-memory adapters; it says nothing about Kafka client, network or disk latency (the file
snapshot variant does include real file writes).

Workloads (rule shapes of ``engine_bench.py``, imported from there): ``a2`` = 250 calibrated
simple rules (about 2% alerts per rule evaluation), ``a`` = the 250 paper simple rules from
``static_rules_250.json`` (56.4% alerts, 141 matches per event). Events are the paper events
(``value = 10 + i % 50``, 20 sensors) JSON encoded and produced to the broker keyed by
``sensor_id`` over 4 partitions *before* the clock starts; the worker decodes them (included).

Variants (one fresh broker/worker/store per run):

  dedup_file    ``DedupSink`` (reads every ``match_id``) + ``FileSnapshotStore`` in a temp dir
  dedup_mem     ``DedupSink`` + ``MemorySnapshotStore``
  nodedup_file  plain counting sink (ids never read) + ``FileSnapshotStore``
  nodedup_mem   plain counting sink + ``MemorySnapshotStore``
  nodedup_nosnap plain counting sink, ``MemorySnapshotStore``, no periodic snapshot (only the
                final checkpoint of ``stop``): the engine-through-worker floor

Snapshots every ``--snapshot-every`` events per partition (default 1000; the time trigger is
disabled: the clock is a ``ManualClock``). The timed region covers the rule catch-up, every
step and the final ``stop`` (flush, save, commit per partition). Runs alternate between the
variants inside each repetition; the CSV holds the median over repetitions (min and max in
extra columns). ``.env.json`` next to the CSV records the machine and the parameters.
"""

from __future__ import annotations

import argparse
import cProfile
import csv
import gc
import json
import platform
import pstats
import statistics
import sys
import tempfile
import time
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
# allow ``python tests/benchmarks/runtime_bench.py``; first, so no foreign ``tests`` package wins
sys.path.insert(0, str(ROOT))

from patternstudio.engine.match import Match
from patternstudio.ir.compat_v1 import compile_v1
from patternstudio.ir.models import Rule
from patternstudio.runtime.clock import ManualClock
from patternstudio.runtime.contracts import RuleUpdate
from patternstudio.runtime.memory import MemoryBroker, MemoryRuleFeed
from patternstudio.runtime.sinks import DedupSink
from patternstudio.runtime.snapshot import FileSnapshotStore, MemorySnapshotStore, SnapshotStore
from patternstudio.runtime.worker import Worker, WorkerConfig
from tests.benchmarks import engine_bench

COLUMNS = [
    "scenario",
    "rules",
    "events",
    "partitions",
    "variant",
    "snapshot_every_events",
    "repeat_median",  # number of repetitions the medians are taken over (not a median)
    "events_per_s",
    "events_per_s_min",
    "events_per_s_max",
    "matches",
    "checkpoints",
]
SCENARIOS = ("a2", "a")
VARIANTS = ("dedup_file", "dedup_mem", "nodedup_file", "nodedup_mem", "nodedup_nosnap")
TOPIC = "events"
STREAM = "default"
GROUP = "bench"
PARTITIONS = 4
NEVER = 10**9


class CountingSink:
    """Counts matches without touching ``match_id`` (a plain consumer of the ``Sink`` contract)."""

    def __init__(self) -> None:
        self.count = 0

    def emit(self, match: Match) -> None:
        self.count += 1


@dataclass
class Result:
    events_per_s: float
    matches: int
    checkpoints: int


def build_rules(scenario: str, n_rules: int) -> list[Rule]:
    if scenario == "a2":
        v1 = engine_bench.calibrated_rules(n_rules, "a2")
    elif scenario == "a":
        v1 = engine_bench.load_static_rules(n_rules)
    else:
        raise SystemExit(f"unknown scenario {scenario!r}; choose from {list(SCENARIOS)}")
    return [compile_v1(r) for r in v1]


def encode_events(n: int, sensors: int, seed: int) -> list[tuple[bytes, bytes]]:
    """``(key, JSON value)`` of the paper events; ``timestamp`` is epoch **milliseconds**."""
    out: list[tuple[bytes, bytes]] = []
    for ev in engine_bench.build_events(n, sensors, seed, "paper"):
        ev["timestamp"] = int(ev["timestamp"] * 1000)
        out.append((ev["sensor_id"].encode(), json.dumps(ev).encode()))
    return out


def run_once(
    rules: list[Rule],
    encoded: list[tuple[bytes, bytes]],
    variant: str,
    snapshot_every: int,
    profile: cProfile.Profile | None = None,
) -> Result:
    """One run of ``variant``: fresh broker, worker, sink and store; returns events/s."""
    broker = MemoryBroker({TOPIC: PARTITIONS})
    for i, rule in enumerate(rules):
        broker.publish_rule(RuleUpdate(rule.id, rule, i))
    for key, value in encoded:
        broker.produce(TOPIC, key, value, 0)
    counting = CountingSink()
    dedup = variant.startswith("dedup")
    sink: Any = DedupSink(counting) if dedup else counting
    nosnap = variant.endswith("nosnap")
    tmp = tempfile.TemporaryDirectory() if variant.endswith("file") else None
    try:
        store: SnapshotStore = (
            FileSnapshotStore(Path(tmp.name)) if tmp is not None else MemorySnapshotStore()
        )
        config = WorkerConfig(
            topics={TOPIC: STREAM},
            snapshot_every_events=NEVER if nosnap else snapshot_every,
            snapshot_every_ms=NEVER,
        )
        worker = Worker(
            broker.join(GROUP, "m1", [TOPIC]),
            MemoryRuleFeed(broker),
            sink,
            store,
            ManualClock(1_700_000_000_000),
            config,
        )
        gc.collect()
        gc.disable()
        try:
            if profile is not None:
                profile.enable()
            start = time.perf_counter()
            done = 0
            while done < len(encoded):
                done += worker.step()
            worker.stop()
            elapsed = time.perf_counter() - start
            if profile is not None:
                profile.disable()
        finally:
            gc.enable()
        if worker.metrics["events"] != len(encoded):
            raise RuntimeError(f"worker processed {worker.metrics['events']} of {len(encoded)}")
        return Result(len(encoded) / elapsed, counting.count, worker.metrics["checkpoints"])
    finally:
        if tmp is not None:
            tmp.cleanup()


def environment() -> dict[str, str]:
    env = engine_bench.environment()
    env["setup"] = f"one laptop, Python {platform.python_version()}, no CPU pinning"
    return env


def run_all(
    n_rules: int, n_events: int, repeat: int, sensors: int, seed: int,
    scenarios: Sequence[str], variants: Sequence[str], snapshot_every: int,
) -> list[dict[str, Any]]:  # fmt: skip
    encoded = encode_events(n_events, sensors, seed)
    rules = {s: build_rules(s, n_rules) for s in scenarios}
    samples: dict[tuple[str, str], list[Result]] = {(s, v): [] for s in scenarios for v in variants}
    warm = encoded[: min(500, n_events)]
    for s in scenarios:  # warm-up: imports, caches, first-use costs (not measured)
        run_once(rules[s], warm, variants[0], snapshot_every)
    for rep in range(repeat):  # alternate variants (and scenarios) inside every repetition
        for s in scenarios:
            for v in variants:
                r = run_once(rules[s], encoded, v, snapshot_every)
                samples[(s, v)].append(r)
                print(
                    f"  rep {rep + 1}/{repeat} {s:3s} {v:14s} {r.events_per_s:>10.0f} ev/s  "
                    f"matches={r.matches} checkpoints={r.checkpoints}",
                    flush=True,
                )
    rows: list[dict[str, Any]] = []
    for (s, v), runs in samples.items():
        rates = [r.events_per_s for r in runs]
        rows.append(
            {
                "scenario": s,
                "rules": n_rules,
                "events": n_events,
                "partitions": PARTITIONS,
                "variant": v,
                "snapshot_every_events": "none" if v.endswith("nosnap") else snapshot_every,
                "repeat_median": len(runs),
                "events_per_s": f"{statistics.median(rates):.1f}",
                "events_per_s_min": f"{min(rates):.1f}",
                "events_per_s_max": f"{max(rates):.1f}",
                "matches": runs[-1].matches,
                "checkpoints": runs[-1].checkpoints,
            }
        )
    return rows


def profile_scenario(
    scenario: str, n_rules: int, n_events: int, sensors: int, seed: int, variant: str,
    snapshot_every: int, top: int,
) -> None:  # fmt: skip
    encoded = encode_events(n_events, sensors, seed)
    prof = cProfile.Profile()
    run_once(build_rules(scenario, n_rules), encoded, variant, snapshot_every, prof)
    print(
        f"\ncProfile, worker {variant}, scenario {scenario}, {n_rules} rules, {n_events} events "
        "(sorted by tottime; profiler overhead inflates times)"
    )
    pstats.Stats(prof).sort_stats("tottime").print_stats(top)


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    p.add_argument("--rules", type=int, default=250)
    p.add_argument("--scenarios", default=",".join(SCENARIOS), help="subset of a2,a")
    p.add_argument("--variants", default=",".join(VARIANTS))
    p.add_argument("--events", type=int, default=10_000)
    p.add_argument("--repeat", type=int, default=3, help="repetitions; the median is reported")
    p.add_argument("--sensors", type=int, default=20)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--snapshot-every", type=int, default=1000, help="events per partition")
    p.add_argument("--out", default=str(Path(__file__).parent / "results" / "runtime_bench.csv"))
    p.add_argument(
        "--profile",
        metavar="SCENARIO",
        help="only cProfile the worker (dedup_mem) on this scenario and print the top rows",
    )
    return p.parse_args(argv)


def _subset(text: str, allowed: Sequence[str], what: str) -> list[str]:
    chosen = [x.strip() for x in text.split(",") if x.strip()]
    unknown = [x for x in chosen if x not in allowed]
    if unknown or not chosen:
        raise SystemExit(f"unknown {what} {unknown}; choose from {list(allowed)}")
    return chosen


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    scenarios = _subset(args.scenarios, SCENARIOS, "scenarios")
    variants = _subset(args.variants, VARIANTS, "variants")
    if args.profile:
        _subset(args.profile, SCENARIOS, "scenario")
        profile_scenario(
            args.profile, args.rules, args.events, args.sensors, args.seed, "dedup_mem",
            args.snapshot_every, 8,
        )  # fmt: skip
        return 0
    env = environment()
    print("PatternStudio v2 runtime (worker) benchmark")
    for k, v in env.items():
        print(f"  {k}: {v}")
    print(
        f"  rules={args.rules} events={args.events} partitions={PARTITIONS} repeat={args.repeat} "
        f"snapshot_every={args.snapshot_every} seed={args.seed}\n"
    )
    rows = run_all(
        args.rules, args.events, args.repeat, args.sensors, args.seed,
        scenarios, variants, args.snapshot_every,
    )  # fmt: skip
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    out.with_suffix(".env.json").write_text(
        json.dumps(
            {
                **env,
                "rules": args.rules,
                "events": args.events,
                "partitions": PARTITIONS,
                "repeat": args.repeat,
                "seed": args.seed,
                "sensors": args.sensors,
                "snapshot_every_events": args.snapshot_every,
                "scenarios": scenarios,
                "variants": variants,
                "warmup": "one untimed run of 500 events per scenario",
                "clock": "ManualClock (time based checkpoint and watermark tick never fire)",
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    print(f"\nwrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

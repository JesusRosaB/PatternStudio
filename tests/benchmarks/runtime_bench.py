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
simple rules (about 2% alerts per rule evaluation), ``a`` = the 250 paper simple rules of
``tests.rules.paper_rules`` (56.4% alerts, 141 matches per event). Events are the paper events
(``value = 10 + i % 50``, 20 sensors) JSON encoded and produced to the broker keyed by
``sensor_id`` over 4 partitions *before* the clock starts; the worker decodes them (included).

Variants (one fresh broker/worker/store per run):

  dedup_file    ``DedupSink`` (reads every ``match_id``) + ``FileSnapshotStore`` in a temp dir
  dedup_mem     ``DedupSink`` + ``MemorySnapshotStore``
  nodedup_file  plain counting sink (ids never read) + ``FileSnapshotStore``
  nodedup_mem   plain counting sink + ``MemorySnapshotStore``
  nodedup_nosnap plain counting sink, ``MemorySnapshotStore``, no periodic snapshot (only the
                final checkpoint of ``stop``): the engine-through-worker floor

Time (``--time``): ``create`` produces the records with ``CreateTime`` (as in 2.0, the worker
times events by its clock, which stands still here); ``append`` gives them ``LogAppendTime``, so
every partition is in broker time (design 4.2: the watermark is advanced before each event whose
append time is new). ``--append-batch N`` records in a row, in produce order, share one append
time, as the records of one producer batch do in Kafka; the next ``N`` get one millisecond more.
With the default of 1, time moves at every record of every partition: the worst case.
``--shared`` makes the topic a shared one (``WorkerConfig.shared_topics``) whose records name
their stream in the header ``patternstudio-stream``. Neither option exists in 2.0.0, whose runs
equal ``--time create`` without ``--shared``.

``--event-ids`` gives every record the header ``patternstudio-event-id`` that the API writes for a
request with an ``Idempotency-Key`` (3.0, R25): ``<key>/<position>``, one key for each
``EVENT_ID_BATCH`` events in produce order, as batches of that size sent with a key each. The
worker then checks every event against the ids it saw and keeps them in its snapshots. 2.1 has no
such check (it ignores the header).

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
from patternstudio.ir.models import Rule
from patternstudio.runtime.clock import ManualClock
from patternstudio.runtime.contracts import RuleUpdate
from patternstudio.runtime.memory import MemoryBroker, MemoryRuleFeed
from patternstudio.runtime.sinks import DedupSink
from patternstudio.runtime.snapshot import FileSnapshotStore, MemorySnapshotStore, SnapshotStore
from patternstudio.runtime.streams import STREAM_HEADER, SharedTopic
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
TIMES = ("create", "append")
APPEND_T0_MS = 1_700_000_000_000  # append time of the first record
EVENT_ID_HEADER = "patternstudio-event-id"  # of 3.0 (runtime.event_dedup), as the API writes it
EVENT_ID_BATCH = 100
"""Events of one ``Idempotency-Key`` with ``--event-ids``."""


@dataclass(frozen=True)
class Timing:
    """``--time``, ``--shared`` and ``--append-batch``."""

    kind: str = "create"
    shared: bool = False
    append_batch: int = 1
    event_ids: bool = False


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
        return engine_bench.calibrated_rules(n_rules, "a2")
    if scenario == "a":
        return engine_bench.load_static_rules(n_rules)
    raise SystemExit(f"unknown scenario {scenario!r}; choose from {list(SCENARIOS)}")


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
    timing: Timing = Timing(),
) -> Result:
    """One run of ``variant``: fresh broker, worker, sink and store; returns events/s."""
    broker = MemoryBroker({TOPIC: PARTITIONS})
    for i, rule in enumerate(rules):
        broker.publish_rule(RuleUpdate(rule.id, rule, i))
    append, shared = timing.kind == "append", timing.shared
    headers = ((STREAM_HEADER, STREAM.encode()),) if shared else ()
    for i, (key, value) in enumerate(encoded):
        ts_ms = APPEND_T0_MS + i // timing.append_batch if append else 0
        record_headers = headers
        if timing.event_ids:
            event_id = f"bench-{i // EVENT_ID_BATCH}/{i % EVENT_ID_BATCH}".encode()
            record_headers = (*headers, (EVENT_ID_HEADER, event_id))
        broker.produce(TOPIC, key, value, ts_ms, append_time=append, headers=record_headers)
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
            topics={} if shared else {TOPIC: STREAM},
            shared_topics={TOPIC: SharedTopic()} if shared else {},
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
    timing: Timing = Timing(),
) -> list[dict[str, Any]]:  # fmt: skip
    encoded = encode_events(n_events, sensors, seed)
    rules = {s: build_rules(s, n_rules) for s in scenarios}
    samples: dict[tuple[str, str], list[Result]] = {(s, v): [] for s in scenarios for v in variants}
    warm = encoded[: min(500, n_events)]
    for s in scenarios:  # warm-up: imports, caches, first-use costs (not measured)
        run_once(rules[s], warm, variants[0], snapshot_every, None, timing)
    for rep in range(repeat):  # alternate variants (and scenarios) inside every repetition
        for s in scenarios:
            for v in variants:
                r = run_once(rules[s], encoded, v, snapshot_every, None, timing)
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
    snapshot_every: int, top: int, timing: Timing = Timing(),
) -> None:  # fmt: skip
    encoded = encode_events(n_events, sensors, seed)
    prof = cProfile.Profile()
    run_once(build_rules(scenario, n_rules), encoded, variant, snapshot_every, prof, timing)
    print(
        f"\ncProfile, worker {variant}, scenario {scenario}, {n_rules} rules, {n_events} events, "
        f"{timing} "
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
    p.add_argument("--time", choices=TIMES, default="create", help="timestamp type of the records")
    p.add_argument(
        "--append-batch", type=int, default=1, help="records with one append time (--time append)"
    )
    p.add_argument("--shared", action="store_true", help="the events topic is a shared one")
    p.add_argument(
        "--event-ids",
        action="store_true",
        help="every record has an event id, as with an Idempotency-Key on every request (3.0)",
    )
    p.add_argument("--top", type=int, default=8, help="rows printed by --profile")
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
    if args.append_batch < 1:
        raise SystemExit("--append-batch must be at least 1")
    if args.append_batch != 1 and args.time != "append":
        raise SystemExit("--append-batch needs --time append: records with CreateTime have none")
    timing = Timing(args.time, args.shared, args.append_batch, args.event_ids)
    if args.profile:
        _subset(args.profile, SCENARIOS, "scenario")
        profile_scenario(
            args.profile, args.rules, args.events, args.sensors, args.seed, "dedup_mem",
            args.snapshot_every, args.top, timing,
        )  # fmt: skip
        return 0
    env = environment()
    print("PatternStudio v2 runtime (worker) benchmark")
    for k, v in env.items():
        print(f"  {k}: {v}")
    print(
        f"  rules={args.rules} events={args.events} partitions={PARTITIONS} repeat={args.repeat} "
        f"snapshot_every={args.snapshot_every} seed={args.seed} time={args.time} "
        f"shared={args.shared} append_batch={args.append_batch} event_ids={args.event_ids}\n"
    )
    rows = run_all(
        args.rules, args.events, args.repeat, args.sensors, args.seed,
        scenarios, variants, args.snapshot_every, timing,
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
                "time": args.time,
                "shared": args.shared,
                "append_batch": args.append_batch,
                "event_ids": args.event_ids,
                "event_id_batch": EVENT_ID_BATCH,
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

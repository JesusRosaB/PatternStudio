"""Embedded benchmark of the PatternStudio v2 engine (Task 11, decision gate input).

    python tests/benchmarks/engine_bench.py --rules 10,50,100,250 --events 10000 \
        --out tests/benchmarks/results/engine_bench.csv

Everything runs in ONE process on ONE thread: no Kafka, no network, no JVM. Numbers are what the
in-process Python engine sustains per core, not a pipeline throughput (see
docs/decisions/2026-engine-benchmark.md for how to read them).

Scenarios
  a_simple  simple-only rules from static_rules_250.json (the 1.0 paper workload); events follow
            tests/benchmarks/benchmark.py (value = 10 + i % 50, sensor round robin, same fields).
            Engines: v2, v1_oracle (tests/legacy/v1_oracle.run as-is) and v1_lean (the real v1
            ``_evaluate_pattern`` with the oracle's deep copies and JSON round trips removed).
  b_mixed   50% simple / 20% sliding / 20% sequence / 10% absence, built directly as IR v2 Rule
            objects; value uniform in 10..59 (seeded); ``on_watermark`` every 100 events.
  a2_real   same rule shape and paper events as ``a`` but every simple rule is calibrated to match
            exactly 2 of the 50 values 10..59 (a 2% alert rate per rule evaluation, instead of the
            ~56% of ``a``). Engines: v2 and v1_lean.
  c_1000    1000 simple rules (fixed count, ignores --rules), same calibration as a2. Engines: v2
            and v1_lean.
  d_distinct_1000
            1000 ``value > t`` rules with 1000 DISTINCT thresholds (2% alerts); makes the numeric
            threshold index measurable. Fixed count, ignores --rules. Engines: v2 and v1_lean.

Per (scenario, rules, engine) and per repeat, with a fresh engine each time:
  * warm-up: the first WARMUP events go through the same engine and are not measured;
  * pass 1 (timed): per-``on_event`` latency with ``time.perf_counter_ns`` (percentiles);
  * pass 2 (untimed): wall clock around the whole loop (events/s) plus RSS/state/alerts. For
    scenario b the ``on_watermark`` calls are inside this loop clock (they are real work) but
    outside the per-event latency samples.
The CSV holds the median over repeats of each numeric metric.

``match_id`` is computed lazily (on first read). By default the v2 driver only counts the
returned matches, so the id cost is NOT measured (comparable with the Plan 2 gate run; before Plan 2
ids were computed eagerly in the engine: see docs/decisions/2026-engine-performance-gate.md).
``--read-ids`` reads ``match_id`` of every returned match, as a runtime that publishes or
deduplicates alerts does; it is recorded as ``read_ids`` in the ``.env.json`` next to the CSV
(the CSV columns are unchanged).
"""

from __future__ import annotations

import argparse
import cProfile
import csv
import gc
import json
import math
import platform
import pstats
import random
import statistics
import sys
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, cast

import psutil

ROOT = Path(__file__).resolve().parents[2]
# allow ``python tests/benchmarks/engine_bench.py``; first, so no foreign ``tests`` package wins
sys.path.insert(0, str(ROOT))

from patternstudio.engine.engine import Engine
from patternstudio.ir.compat_v1 import compile_v1
from patternstudio.ir.models import (
    Cmp,
    EventNode,
    Op,
    Rule,
    SequenceNode,
    Step,
    WindowNode,
    WindowSpec,
)
from tests.legacy import v1_oracle

COLUMNS = [
    "scenario",
    "rules",
    "events",
    "repeat_median",  # number of repetitions the medians are taken over (not a median)
    "events_per_s",
    "p50_us",
    "p95_us",
    "p99_us",
    "peak_rss_mb",
    "state_size",
    "alerts",
    "engine",
]
STATIC_RULES = Path(__file__).with_name("static_rules_250.json")
WARMUP = 500
WATERMARK_EVERY = 100
EVENT_STEP_S = 0.05  # 20 events/s overall of synthetic event time
KEY = "sensor_id"
SCENARIOS = ("a", "a2", "b", "c", "d")
C_RULES = 1000
D_RULES = 1000


# --------------------------------------------------------------------------- environment
def cpu_model() -> str:
    try:
        import winreg  # type: ignore[import-not-found,unused-ignore]

        with winreg.OpenKey(
            winreg.HKEY_LOCAL_MACHINE, r"HARDWARE\DESCRIPTION\System\CentralProcessor\0"
        ) as key:
            return str(winreg.QueryValueEx(key, "ProcessorNameString")[0]).strip()
    except Exception:  # noqa: BLE001  (not Windows / no registry access)
        return platform.processor() or platform.machine()


def timer_overhead_ns() -> float:
    """Median cost of one back-to-back ``perf_counter_ns`` pair (what each latency sample pays)."""
    pc = time.perf_counter_ns
    samples = []
    for _ in range(20_000):
        a = pc()
        b = pc()
        samples.append(b - a)
    return statistics.median(samples)


def environment() -> dict[str, str]:
    return {
        "cpu": cpu_model(),
        "logical_cpus": str(psutil.cpu_count()),
        "python": platform.python_version(),
        "os": f"{platform.system()} {platform.release()} ({platform.version()})",
        "timer_pair_overhead_ns": f"{timer_overhead_ns():.0f}",
    }


# --------------------------------------------------------------------------- workloads
def build_events(n: int, sensors: int, seed: int, value_mode: str) -> list[dict[str, Any]]:
    """Deterministic events shaped like ``benchmark.py::run_load_test``.

    Fields: sensor_id, value, timestamp (epoch s, synthetic and increasing), type, metadata.
    ``paper``: value = 10 + i % 50 (as in the 1.0 benchmark); ``random``: seeded uniform 10..59.
    The 1.0 benchmark used 100 sensors and wall-clock timestamps; here 20 sensors (brief) and
    event time advances 50 ms per event so windows and ``within`` behave reproducibly.
    """
    rng = random.Random(seed)
    base = 1_700_000_000.0
    events = []
    for i in range(n):
        value = 10 + (i % 50) if value_mode == "paper" else rng.randint(10, 59)
        events.append(
            {
                "sensor_id": f"sensor-{i % sensors}",
                "value": value,
                "timestamp": base + i * EVENT_STEP_S + rng.random() * 0.04,
                "type": "temp_reading",
                "metadata": {"batch": i // 1000},
            }
        )
    return events


def load_static_rules(n: int) -> list[dict[str, Any]]:
    rules: list[dict[str, Any]] = json.loads(STATIC_RULES.read_text(encoding="utf-8"))
    if n > len(rules):
        raise SystemExit(f"static_rules_250.json has {len(rules)} rules, asked for {n}")
    return rules[:n]


A2_ALERT_VALUES = 50  # paper events cycle through 50 distinct values (10..59)


def calibrated_rules(n: int, prefix: str) -> list[dict[str, Any]]:
    """v1 simple rules that each fire on exactly 1 of the 50 paper values (2%).

    Operators cycle ``>``, ``<``, ``>=``, ``<=``, ``==`` with thresholds at the extremes of 10..59
    (``== k`` for a rotating k); ``>=`` uses 59 so it also matches a single value. Deterministic.
    """
    out: list[dict[str, Any]] = []
    for i in range(n):
        slot = i % 5
        op, val = [(">", 58), ("<", 11), (">=", 59), ("<=", 10), ("==", 10 + (i // 5) % 50)][slot]
        out.append(
            {
                "id": f"{prefix}-{i:04d}",
                "name": f"{prefix}-{i}",
                "description": f"Calibrated rule {i}",
                "severity": "info",
                "window_type": "simple",
                "logic": {"field": "value", "operator": op, "value": val},
                "enabled": True,
                "tags": ["benchmark", prefix],
            }
        )
    return out


def distinct_threshold_rules(n: int, prefix: str) -> list[dict[str, Any]]:
    """v1 simple rules ``value > 58 + i/n``: ``n`` DISTINCT thresholds on one field.

    Paper values are integers 10..59, so each rule fires only on 59 (2% alert rate), but no two
    rules share a threshold (unlike ``calibrated_rules``, which has 4 distinct ones), which is
    the case the numeric threshold index is built for. Deterministic.
    """
    return [
        {
            "id": f"{prefix}-{i:04d}",
            "name": f"{prefix}-{i}",
            "description": f"Distinct threshold rule {i}",
            "severity": "info",
            "window_type": "simple",
            "logic": {"field": "value", "operator": ">", "value": 58 + i / n},
            "enabled": True,
            "tags": ["benchmark", prefix],
        }
        for i in range(n)
    ]


def _rule(rid: str, pattern: Any) -> Rule:
    return Rule(id=rid, name=rid, pattern=pattern, partition_by=[KEY], time_semantics="processing")


def mixed_rules(n: int) -> list[Rule]:
    """Rule ``i`` is: 0-4 simple, 5-6 sliding, 7-8 sequence, 9 absence (i % 10)."""
    static = load_static_rules(min(n, 250))
    aggs = [("avg", ">", 35), ("p95", ">", 57), ("count", ">=", 55), ("max", ">=", 59)]
    out: list[Rule] = []
    for i in range(n):
        slot = i % 10
        if slot < 5:
            logic = static[i % len(static)]["logic"]
            node: Any = EventNode(
                where=Cmp(field=logic["field"], op=logic["operator"], value=logic["value"])
            )
        elif slot < 7:
            agg, op, thr = aggs[(i // 10 + slot) % len(aggs)]
            node = WindowNode(
                window=WindowSpec(type="sliding", size_ms=60_000),
                field="value",
                agg=agg,
                op=cast(Op, op),
                value=thr,
            )
        elif slot < 9:
            lo = 12 + (i % 8)
            node = SequenceNode(
                steps=[
                    Step(event=EventNode(where=Cmp(field="value", op=">=", value=50))),
                    Step(event=EventNode(where=Cmp(field="value", op="<", value=lo))),
                    Step(event=EventNode(where=Cmp(field="value", op=">=", value=45))),
                ],
                within_ms=30_000,
            )
        else:  # absence: high reading NOT followed by a low one within 5 s
            node = SequenceNode(
                steps=[
                    Step(event=EventNode(where=Cmp(field="value", op=">=", value=57))),
                    Step(
                        event=EventNode(where=Cmp(field="value", op="<=", value=12)),
                        mode="not",
                    ),
                ],
                within_ms=5_000,
            )
        out.append(_rule(f"b-{i:04d}", node))
    return out


# --------------------------------------------------------------------------- measurement
def _pct(sorted_lat: list[int], p: float) -> float:
    if not sorted_lat:
        return float("nan")
    return sorted_lat[min(len(sorted_lat) - 1, int(p / 100 * len(sorted_lat)))] / 1000.0


def _rss_mb() -> float:
    return float(psutil.Process().memory_info().rss) / (1024 * 1024)


class Run:
    """Result of one (engine, rules, events) repetition."""

    def __init__(self) -> None:
        self.events_per_s = float("nan")
        self.p50 = self.p95 = self.p99 = float("nan")
        self.rss_mb = float("nan")
        self.state = float("nan")
        self.alerts = 0


# A "driver" builds a fresh engine from the rules and returns three closures:
#   feed(ev, ts_ms) -> number of alerts; watermark(ts_ms) -> alerts (or None); state() -> int
Driver = Callable[
    [], "tuple[Callable[[dict[str, Any], int], int], Callable[[int], int], Callable[[], int]]"
]


def v2_driver(rules: list[Rule], read_ids: bool = False) -> Driver:
    """``read_ids``: read ``match_id`` of every returned match (as a runtime does; it is
    computed lazily on first read, so without this the id cost is not measured)."""

    def build() -> Any:
        engine = Engine()
        for r in rules:
            engine.add_rule(r)

        if read_ids:

            def feed(ev: dict[str, Any], ts: int) -> int:
                matches = engine.on_event(ev, ts)
                for m in matches:
                    m.match_id  # noqa: B018  (force the lazy id)
                return len(matches)

        else:

            def feed(ev: dict[str, Any], ts: int) -> int:
                return len(engine.on_event(ev, ts))

        def wm(ts: int) -> int:
            return len(engine.on_watermark(ts))

        return feed, wm, engine.state_size

    return build


def lean_driver(rules: list[dict[str, Any]]) -> Driver:
    """v1 evaluator without the oracle's fidelity overhead.

    Same real v1 ``_evaluate_pattern`` code, same per-rule loop and per-rule exception swallowing,
    but: no JSON round trip of the event, no ``deepcopy`` of each rule per event, no
    deep-copying state. State maps are plain dicts per key (irrelevant for simple rules).
    """

    class PlainState:
        def __init__(self) -> None:
            self.data: dict[Any, Any] = {}

        def get(self, k: Any) -> Any:
            return self.data.get(k)

        def put(self, k: Any, v: Any) -> None:
            self.data[k] = v

        def remove(self, k: Any) -> None:
            self.data.pop(k, None)

    def build() -> Any:
        engine = v1_oracle._engine_class()(None)
        active = [r for r in rules if r.get("enabled", True)]
        keyed: dict[Any, tuple[PlainState, PlainState, PlainState]] = {}

        def feed(ev: dict[str, Any], ts: int) -> int:
            key = ev.get(KEY, "global")
            st = keyed.get(key)
            if st is None:
                st = keyed[key] = (PlainState(), PlainState(), PlainState())
            engine.buffer_state, engine.session_state, engine.sequence_state = st
            n = 0
            for rule in active:
                try:
                    if engine._evaluate_pattern(ev, rule, ts):
                        n += 1
                except Exception:  # noqa: BLE001, S110  (v1 swallows rule errors)
                    pass
            return n

        return feed, (lambda ts: 0), (lambda: 0)

    return build


def measure(
    driver: Driver, events: list[dict[str, Any]], watermarks: bool, warmup: int = WARMUP
) -> Run:
    """Two passes on fresh engines (timed latencies, then untimed throughput/memory)."""
    run = Run()
    ts_list = [int(e["timestamp"] * 1000) for e in events]
    warm = min(warmup, len(events) // 2)

    # pass 1: per-call latency
    feed, wm, _ = driver()
    for i in range(warm):
        feed(events[i], ts_list[i])
    lat: list[int] = []
    pc = time.perf_counter_ns
    gc.collect()
    for i in range(warm, len(events)):
        ev, ts = events[i], ts_list[i]
        t0 = pc()
        feed(ev, ts)
        lat.append(pc() - t0)
        if watermarks and i % WATERMARK_EVERY == WATERMARK_EVERY - 1:
            wm(ts)
    lat.sort()
    run.p50, run.p95, run.p99 = _pct(lat, 50), _pct(lat, 95), _pct(lat, 99)

    # pass 2: total loop clock, RSS delta, state, alerts (no per-call timing)
    gc.collect()
    rss0 = _rss_mb()
    feed, wm, state = driver()
    for i in range(warm):
        feed(events[i], ts_list[i])
    gc.collect()
    alerts: int = 0
    start = time.perf_counter()
    for i in range(warm, len(events)):
        alerts += feed(events[i], ts_list[i])
        if watermarks and i % WATERMARK_EVERY == WATERMARK_EVERY - 1:
            alerts += wm(ts_list[i])
    elapsed = time.perf_counter() - start
    run.rss_mb = _rss_mb() - rss0
    run.events_per_s = (len(events) - warm) / elapsed
    run.state = state()
    run.alerts = alerts
    return run


def measure_oracle(rules: list[dict[str, Any]], events: list[dict[str, Any]]) -> Run:
    """``v1_oracle.run`` as shipped: total loop only (it processes a whole list per call).

    Includes per-event JSON round trip, a deepcopy of every rule per event, deep-copying
    ``FakeMapState`` get/put, stdout redirection and (once per call) a JSON copy of the rule
    list. A fresh oracle state per call; warm-up = a separate call on the first events.
    """
    warm = min(WARMUP, len(events) // 2)
    v1_oracle.run(rules, events[:warm])  # warm-up (also builds the cached v1 class)
    measured = events[warm:]
    gc.collect()
    rss0 = _rss_mb()
    t0 = time.perf_counter()
    alerts = v1_oracle.run(rules, measured)
    elapsed = time.perf_counter() - t0
    run = Run()
    run.rss_mb = _rss_mb() - rss0
    run.events_per_s = len(measured) / elapsed
    run.alerts = len(alerts)
    return run


# --------------------------------------------------------------------------- orchestration
def median_run(runs: list[Run]) -> Run:
    out = Run()
    for attr in ("events_per_s", "p50", "p95", "p99", "rss_mb"):
        vals = [getattr(r, attr) for r in runs if not math.isnan(getattr(r, attr))]
        setattr(out, attr, statistics.median(vals) if vals else float("nan"))
    out.state, out.alerts = runs[-1].state, runs[-1].alerts
    return out


def fmt(x: float, nd: int = 1) -> str:
    return "" if math.isnan(x) else f"{x:.{nd}f}"


def run_all(
    rule_counts: list[int],
    n_events: int,
    repeat: int,
    sensors: int,
    seed: int,
    scenarios: frozenset[str] = frozenset(SCENARIOS),
    read_ids: bool = False,
) -> list[dict[str, Any]]:
    paper_events = build_events(n_events + WARMUP, sensors, seed, "paper")
    mixed_events = build_events(n_events + WARMUP, sensors, seed, "random")
    rows: list[dict[str, Any]] = []

    def add(scenario: str, n_rules: int, engine: str, runs: list[Run]) -> None:
        m = median_run(runs)
        rows.append(
            {
                "scenario": scenario,
                "rules": n_rules,
                "events": n_events,
                "repeat_median": len(runs),
                "events_per_s": fmt(m.events_per_s, 1),
                "p50_us": fmt(m.p50, 2),
                "p95_us": fmt(m.p95, 2),
                "p99_us": fmt(m.p99, 2),
                "peak_rss_mb": fmt(m.rss_mb, 2),
                "state_size": "" if math.isnan(m.state) else int(m.state),
                "alerts": m.alerts,
                "engine": engine,
            }
        )
        print(
            f"  {scenario:9s} rules={n_rules:<4d} {engine:10s} {m.events_per_s:>10.0f} ev/s  "
            f"p50={fmt(m.p50, 1) or '-':>7s} p95={fmt(m.p95, 1) or '-':>7s} "
            f"p99={fmt(m.p99, 1) or '-':>8s} us  rss+{fmt(m.rss_mb, 1)}MB  "
            f"state={rows[-1]['state_size'] or '-'}  alerts={m.alerts}",
            flush=True,
        )

    def add_simple(scenario: str, n_rules: int, v1_rules: list[dict[str, Any]]) -> None:
        v2_rules = [compile_v1(r) for r in v1_rules]
        add(
            scenario,
            n_rules,
            "v2",
            [measure(v2_driver(v2_rules, read_ids), paper_events, False) for _ in range(repeat)],
        )
        add(
            scenario,
            n_rules,
            "v1_lean",
            [measure(lean_driver(v1_rules), paper_events, False) for _ in range(repeat)],
        )

    if "c" in scenarios:
        add_simple("c_1000", C_RULES, calibrated_rules(C_RULES, "c"))
    if "d" in scenarios:
        add_simple("d_distinct_1000", D_RULES, distinct_threshold_rules(D_RULES, "d"))
    for n_rules in rule_counts:
        if "a2" in scenarios:
            add_simple("a2_real", n_rules, calibrated_rules(n_rules, "a2"))
        if "a" in scenarios:
            v1_rules = load_static_rules(n_rules)
            v2_rules = [compile_v1(r) for r in v1_rules]
            add(
                "a_simple",
                n_rules,
                "v2",
                [
                    measure(v2_driver(v2_rules, read_ids), paper_events, False)
                    for _ in range(repeat)
                ],
            )
            add(
                "a_simple",
                n_rules,
                "v1_oracle",
                [measure_oracle(v1_rules, paper_events) for _ in range(repeat)],
            )
            add(
                "a_simple",
                n_rules,
                "v1_lean",
                [measure(lean_driver(v1_rules), paper_events, False) for _ in range(repeat)],
            )
        if "b" in scenarios:
            mixed = mixed_rules(n_rules)
            add(
                "b_mixed",
                n_rules,
                "v2",
                [measure(v2_driver(mixed, read_ids), mixed_events, True) for _ in range(repeat)],
            )
    return rows


def profile_scenario_a(
    n_rules: int, n_events: int, sensors: int, seed: int, top: int, read_ids: bool = False
) -> None:
    events = build_events(n_events, sensors, seed, "paper")
    ts_list = [int(e["timestamp"] * 1000) for e in events]
    feed, _, _ = v2_driver([compile_v1(r) for r in load_static_rules(n_rules)], read_ids)()
    prof = cProfile.Profile()
    prof.enable()
    for ev, ts in zip(events, ts_list, strict=True):
        feed(ev, ts)
    prof.disable()
    ids = ", match_id read" if read_ids else ""
    print(f"\ncProfile, scenario a, {n_rules} rules, {n_events} events{ids} (sorted by tottime)")
    pstats.Stats(prof).sort_stats("tottime").print_stats(top)


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--rules", default="10,50,100,250", help="comma separated rule counts")
    p.add_argument(
        "--scenarios",
        default=",".join(SCENARIOS),
        help=(
            "comma separated subset of a (paper), a2 (2%% alerts), b (mixed), c (1000 rules), "
            "d (1000 distinct thresholds)"
        ),
    )
    p.add_argument("--events", type=int, default=10_000)
    p.add_argument("--repeat", type=int, default=3, help="repetitions; the median is reported")
    p.add_argument("--sensors", type=int, default=20)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--out", default=str(Path(__file__).parent / "results" / "engine_bench.csv"))
    p.add_argument("--profile", action="store_true", help="only cProfile scenario a (max rules)")
    p.add_argument(
        "--read-ids",
        action="store_true",
        help=(
            "v2: read match_id of every returned match (lazy, so off by default to stay "
            "comparable with earlier results; recorded as read_ids in the .env.json)"
        ),
    )
    return p.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    rule_counts = [int(x) for x in args.rules.split(",") if x.strip()]
    scenarios = frozenset(x.strip() for x in args.scenarios.split(",") if x.strip())
    unknown = scenarios - set(SCENARIOS)
    if unknown:
        raise SystemExit(f"unknown scenarios {sorted(unknown)}; choose from {list(SCENARIOS)}")
    if args.profile:
        profile_scenario_a(
            max(rule_counts), args.events, args.sensors, args.seed, 15, args.read_ids
        )
        return 0
    env = environment()
    print("PatternStudio v2 embedded engine benchmark")
    for k, v in env.items():
        print(f"  {k}: {v}")
    print(
        f"  events={args.events} (+{WARMUP} warm-up, not measured) repeat={args.repeat} "
        f"sensors={args.sensors} seed={args.seed} read_ids={args.read_ids}\n"
    )
    rows = run_all(
        rule_counts, args.events, args.repeat, args.sensors, args.seed, scenarios, args.read_ids
    )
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
                "events": args.events,
                "repeat": args.repeat,
                "seed": args.seed,
                "scenarios": sorted(scenarios),
                "read_ids": args.read_ids,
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

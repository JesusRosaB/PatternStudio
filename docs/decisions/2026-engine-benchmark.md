# Decision: embedded engine benchmark and gate (Plan 1, Task 11)

Date: 2026-12-13. Status: **gate FAILED** on the absolute-throughput condition; see "Gate" and "Recommendation".

> **Note (3.0):** this is a record of 2.0. The `v1_oracle` and `v1_lean` engines, `compile_v1`, `tests/legacy/`,
> `static_rules_250.json` and the v1 benchmark files it names were removed in 3.0. `engine_bench.py` now runs the `v2`
> engine only, and builds the same 250 rules of scenario a natively (`tests.rules.paper_rules`).

Reproduce: `python tests/benchmarks/engine_bench.py --rules 10,50,100,250 --events 10000 --out tests/benchmarks/results/engine_bench.csv`
(`--repeat 3` is the default, `--sensors 20`, `--seed 42`). Raw numbers: `tests/benchmarks/results/engine_bench.csv`; environment: `tests/benchmarks/results/engine_bench.env.json`.
In the CSV, the `repeat_median` column holds the **number of repetitions** the row's median was taken over (3), not a median value.
Profile: `python tests/benchmarks/engine_bench.py --profile --rules 250 --events 10000`.

## Environment

| | |
|---|---|
| CPU | 13th Gen Intel Core i7-13620H (16 logical CPUs; the benchmark uses one thread) |
| OS | Windows 11 (10.0.26300) |
| Python | **3.14.6** (the interpreter that `python` resolves to on this machine; not 3.12) |
| Run | laptop, foreground, nothing else deliberately running; no CPU pinning, no power-plan control |
| Timer | `time.perf_counter_ns`; a back-to-back pair costs about 100 ns (paid by every latency sample) |
| Workload | 10 000 measured events (+500 warm-up events, not measured), 20 sensors, seed 42, median of 3 repetitions |

Results are for this machine only; absolute numbers will move with CPU, Python version and power state. The ratios between engines are the more portable part.

## What is measured

* **Single thread, in process.** No Kafka, no network, no serialization, no JVM. Rule setup and event generation are outside the clock; a fresh engine is built per repetition and the first 500 events warm it up (not measured).
* **Two passes per repetition.** Pass 1 times every `on_event` call (`perf_counter_ns`) for p50/p95/p99 latency. Pass 2 has no per-call timing: it is the wall clock around the whole loop and gives `events_per_s`, the RSS delta, `state_size` and the alert count. For scenario b the `on_watermark` call (every 100 events) is inside the pass-2 clock (it is real work) and outside the latency samples.
* **Scenario a (simple).** The first N rules of `tests/benchmarks/static_rules_250.json` (all `simple`, 5 operator/threshold shapes, `field: value`), the workload of the 1.0 paper benchmark. Events follow `benchmark.py::run_load_test`: `sensor_id`, `value = 10 + i % 50`, `timestamp`, `type`, `metadata`. Differences: 20 sensors (1.0 used 100) and synthetic timestamps 50 ms apart (1.0 used wall-clock). v2 rules come from `compile_v1`.
* **Scenario b (mixed).** Rule `i` is, by `i % 10`: 0-4 simple, 5-6 sliding (60 s; avg/p95/count/max), 7-8 relaxed 3-step sequence within 30 s, 9 absence (`value >= 57` then `not value <= 12` within 5 s). That is 50/20/20/10 %. Built directly as IR v2 `Rule` objects, `partition_by=[sensor_id]`. `value` is uniform in 10..59 (seeded), because the paper formula gives each sensor only 5 distinct values. v2 only.
* **v1 baselines (scenario a only), what each includes:**
  * `v1_oracle` = `tests.legacy.v1_oracle.run()` as shipped: the real v1 `_evaluate_pattern` code, plus per event a JSON round trip, **a `deepcopy` of every rule for every event**, deep-copying `FakeMapState`, stdout redirection, and one JSON copy of the rule list per call. It returns `(rule_id, ts)` tuples; it does not build or serialize v1 alert payloads. Total-loop time only (it processes a list per call), so no per-call latency.
  * `v1_lean` = the same v1 `_evaluate_pattern` called directly, with the oracle's per-event JSON round trip, per-event rule `deepcopy` and state deep-copies removed (plain dict state per key). Same per-rule loop and exception swallowing. Per-call latency measured like v2. This is the closest thing to "what v1's evaluation logic costs in CPython without v1's serialization"; it is an approximation, since real v1 did deserialize the rule JSON per event (`json.loads(rule_str)`) and the event.
  * Neither baseline builds v1 alerts (`_create_alert` + `json.dumps`), while v2 builds a full `Match` (with `match_id`) for each alert. That favours the baselines (see the profile: emission is about a quarter of v2's time).
* **Alerts check.** v2, oracle and lean report identical alert counts in every scenario-a row, so all three do the same logical work.
* **Memory.** `peak_rss_mb` is the process RSS **delta** (end of the untimed pass minus before the engine was built), not a true peak. It is at the noise floor for v2 (Python reuses freed memory; 1 745 live slots is well under 1 MB). The oracle's +87 MB at 250 rules is mostly its retained list of 1.4 M alert tuples, which v2 and lean do not retain (they count alerts), so the memory columns are not comparable across engines. Treat memory as "small and not a concern at this size"; it is not a capacity study.

## Results (median of 3, 10 000 events)

### Scenario a: simple-only rules

| rules | v2 ev/s | v1_oracle ev/s | v1_lean ev/s | v2 / oracle | v2 / lean | alerts |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 14 328 | 16 400 | 184 665 | 0.87 | 0.078 | 56 400 |
| 50 | 2 873 | 3 682 | 38 433 | 0.78 | 0.075 | 282 000 |
| 100 | 1 424 | 1 857 | 19 526 | 0.77 | 0.073 | 564 000 |
| 250 | **573** | **755** | 7 837 | **0.76** | 0.073 | 1 410 000 |

Per-`on_event` latency, microseconds (pass 1; includes about 0.1 us timer cost):

| rules | v2 p50 / p95 / p99 | v1_lean p50 / p95 / p99 | oracle |
|---:|---|---|---|
| 10 | 69.7 / 77.8 / 109.0 | 5.4 / 5.7 / 5.9 | n/a (total loop only) |
| 50 | 350.5 / 376.7 / 463.8 | 25.4 / 26.7 / 30.9 | n/a |
| 100 | 700.2 / 814.3 / 1 064.3 | 50.6 / 59.0 / 67.5 | n/a |
| 250 | 1 776.9 / 2 021.7 / 2 538.5 | 125.5 / 132.8 / 211.1 | n/a |

Cost is linear in rules (v2 about 7 us per rule per event; lean about 0.5 us; oracle about 5 us) as expected from a loop over all rules with no indexing. Note that 56.4% of rule evaluations alert in this workload (1 410 000 alerts / (10 000 measured events x 250 rules); warm-up events are not measured; the same 56.4% holds at every rule count), because the thresholds are loose. That is much higher than a realistic alerting load.

### Scenario b: mixed rules (v2 only)

| rules | events/s | p50 / p95 / p99 us | state_size (live partition states) | alerts |
|---:|---:|---|---:|---:|
| 10 | 6 860 | 141.4 / 193.9 / 240.0 | 71 | 42 606 |
| 50 | 1 404 | 681.9 / 970.6 / 1 173.0 | 350 | 210 650 |
| 100 | 698 | 1 364.5 / 1 956.3 / 2 442.9 | 702 | 424 807 |
| 250 | **268** | 3 516.4 / 5 125.8 / 6 369.7 | 1 745 | 1 050 870 |

Scenario b is about 2.1x slower than scenario a at the same rule count (sliding windows and sequences do real per-event state work). RSS delta about 0.04 MB at most (noise floor, see above). State is bounded by rules x 20 sensors; no TTL was configured and none was needed.

## Baseline before Plan 2

Recorded with the extended benchmark (`tests/benchmarks/results/engine_bench_baseline.csv`, command
`python tests/benchmarks/engine_bench.py --rules 10,50,100,250 --events 10000 --repeat 3 --out
tests/benchmarks/results/engine_bench_baseline.csv`, median of 3, same seed 42). This is the
reference the Plan 2 gate compares against. New scenarios: `a2_real` (the same simple rules, but
each calibrated to match exactly 2 of the 50 event values) and `c_1000` (1000 such rules; the
`--rules` flag does not apply). v1_oracle is only run for scenario a.

Measured alert rate of a2_real (alerts / (events x rules)) is exactly 2.00% at every size (2 000 /
100 000 at 10 rules, 50 000 / 2 500 000 at 250 rules), against about 56% for scenario a at 10 rules.

| Scenario | Rules | v2 ev/s | v2 p50 us | v2 p99 us | v1_lean ev/s | Alerts (v2) |
|---|---:|---:|---:|---:|---:|---:|
| a2_real | 10 | 8 541 | 108 | 345 | 74 092 | 2 000 |
| a2_real | 50 | 1 705 | 538 | 1 501 | 14 355 | 10 000 |
| a2_real | 100 | 861 | 1 053 | 2 577 | 7 981 | 20 000 |
| a2_real | 250 | 265 | 2 575 | 6 354 | 2 518 | 50 000 |
| c_1000 | 1000 | 93.5 | 10 430 | 32 141 | 795 | 200 000 |
| a_simple | 10 | 3 680 | 257 | 690 | 70 271 | 56 400 |
| a_simple | 50 | 781 | 1 216 | 2 806 | 14 213 | 282 000 |
| a_simple | 100 | 405 | 2 445 | 4 687 | 7 229 | 564 000 |
| a_simple | 250 | 182 | 2 089 | 21 795 | 987 | 1 410 000 |
| b_mixed | 10 | 2 146 | 453 | 1 172 | n/a | 42 606 |
| b_mixed | 50 | 417 | 2 199 | 4 902 | n/a | 210 650 |
| b_mixed | 100 | 197 | 4 712 | 10 160 | n/a | 424 807 |
| b_mixed | 250 | 68 | 21 078 | 62 525 | n/a | 1 050 870 |

**PROVISIONAL.** The whole baseline (a, a2, b and c) was taken on a loaded machine over a long
session, so the absolute figures are lower than the table in Results above (for example a_simple at
10 rules, 3 680 against 14 328 ev/s). It is not a reference as committed. The Plan 2 gate (Task 7)
must use a quiet re-run of the Task-1 commit 3435b19, executed back-to-back with the new code on the
same machine, and compare against that.

**Replaced.** The provisional table above was superseded by a quiet re-run of `3435b19` done
back-to-back with the Plan 2 code; `engine_bench_baseline.csv` now holds that quiet baseline.
See `docs/decisions/2026-engine-performance-gate.md` for the numbers, the gate verdict and the
profiles.

Note: at 1000 rules the `c_1000` rules repeat heavily (the `>`, `<`, `>=`, `<=` rules use only 4
distinct thresholds, so 800 of the 1000 rules are duplicates of those 4; `==` has 50 distinct values).

## Comparison with the 1.0 numbers (not like-for-like)

What `tests/benchmarks/benchmark_results_paper.csv` columns are (read from `benchmark.py`):

* `throughput_events_sec` = `events_sent / duration`, where `duration` is **the time the producer took to `send()` + `flush()` the 10 000 events into Kafka**. It is the Kafka injection rate (40 326 to 47 911 ev/s), not the rate at which v1 evaluated rules. It does not vary with rules in a meaningful way (0.2 to 0.25 s per run) because the producer does not wait for the job.
* `latency_*_ms` = alert arrival time at a Kafka consumer minus the producer-side `timestamp` of the event that triggered the alert. It therefore includes Kafka produce and consume, the network, the queue backlog (the whole 10 000-event burst is sent in about 0.2 s, so events wait behind each other), JVM to Python (the Python bridge of v1) hops, the v1 scheduler, and alert serialization. Medians are 2.3 s (10 rules) to 14.4 s (250 rules).
* `processing_rate` = alerts / injection duration, again dominated by the injection time.
* Each scenario is a single repetition, with a 100-sensor key space, in a multi-container stack.
* `alerts_received` is far below what the workload implies: the paper's value formula (`10 + i % 50`) and thresholds imply the same 56.4% alert rate as scenario (a), i.e. about 56 400 alerts at 10 rules and about 1.41 M at 250 rules, but the paper run received 35 400 and 469 539. So the paper latency columns describe only the alerts that arrived (a subset), one more reason the comparison below is not like-for-like.

So there is no honest "v2 is N times faster than v1". Per-event latencies of 70 us to 2.5 ms in-process and 2-14 s end to end measure different things (and the 1.0 number is mostly queueing of a burst). The one inference that can be made, labelled as such: because the burst was injected in 0.2 s, the maximum alert latency is roughly the time v1 took to drain the 10 000-event backlog (4.6 s, 17.3 s, 27.1 s, 26.5 s for 10, 50, 100, 250 rules), i.e. an *implied* drain rate of very roughly 2 200 / 580 / 370 / 380 events/s. That is the same order of magnitude as what in-process v2 sustains on one core (14 328 / 2 873 / 1 424 / 573 ev/s). This is a back-of-envelope reading of a single noisy run, not a measurement of v1 capacity, and it says nothing about scaling out v1 parallelism, which is the thing v1 is for.

What can be stated: **in-process CPython v2 sustains about 570 ev/s at 250 always-matching simple rules on one core of this laptop** (about 14 000 ev/s at 10 rules), and it is about 0.76x the speed of the oracle (which pays heavy fidelity overhead) and about 0.07x the speed of the lean v1 evaluation.

## Where the time goes (cProfile, scenario a, 250 rules, 10 000 events, v2)

cProfile inflates absolute time about 3x (49 s vs about 17 s), so use proportions only. The profile is flat: no single function dominates; the cost is the per-rule, per-event path (2.5 M iterations).

Top 5 by own time (tottime):

| # | function | own s | cumulative s | calls |
|---|---|---:|---:|---:|
| 1 | `Engine.on_event` (the loop body: enabled, streams, lateness checks) | 8.6 | 52.4 | 10 000 |
| 2 | `predicates.evaluate` | 4.3 | 10.9 | 2.5 M |
| 3 | `Engine._emit` (builds `Match`) | 3.6 | 13.8 | 2.5 M |
| 4 | `EventMatcher.on_event` (`matcher.py:137`) | 3.4 | 16.1 | 2.5 M |
| 5 | `match.make_match_id` | 3.4 | 7.2 | 1.41 M |

Next: `_settle` 2.7 s own (5.5 cumulative), `partition_key` 2.1 s (+1.7 s genexpr, 5.3 cumulative), `isinstance` 2.6 s (15 M calls), `_drop_rule_state` 1.2 s own (2.0 cumulative; it is called for every non-matching rule because the slot is removed again after each call).

Evidence-based hypotheses for the next plan (**not implemented here**):

1. **Rule indexing by stream/field** (and, for simple threshold rules, by predicate) avoids the 2.5 M iterations of the generic path: only rules whose field is present or whose predicate can match need evaluation.
2. **Stateless fast path:** single-event rules create a `PartitionSlot` + matcher state, evaluate, then `_settle`/`_drop_rule_state` delete it again for every non-match. Evaluating a stateless rule without allocating a slot removes `_settle`, `_drop_rule_state` and part of `partition_key` (about 15% cumulative).
3. **Cheaper emission:** `_emit` + `make_match_id` are about 26% cumulative; a lazy `match_id`, avoiding the per-alert copies, would cut it. This matters most here because this workload alerts on 56.4% of all evaluations (about 141 alerts per event at 250 rules); with realistic alert rates it would shrink.
4. Precomputing per-rule constants (`rule.enabled`, `time_semantics`, `partition_by` tuple) and avoiding repeated `isinstance` dispatch in predicates.

Hypotheses 2 and 3 are pure-Python and might give a small multiple; reaching 5 000 ev/s at 250 rules from 573 needs about 9x, which is more than micro-optimisations on the current design are likely to deliver without indexing (1) or a native core. That is a judgement from the profile, not a measurement.

## Gate (author-approved thresholds)

"If scenario (a) at 250 rules is below 5 000 events/s per core, or more than 2x slower than the v1 oracle, the next plan starts with rule indexing (by field/stream) or a native core before building the runtime; otherwise proceed to the runtime plan."

| Condition | Measured | Result |
|---|---|---|
| Scenario (a), 250 rules, v2 events/s per core >= 5 000 | 573 ev/s | **FAIL** (about 8.7x below the threshold) |
| Scenario (a), 250 rules, v2 no more than 2x slower than the v1 oracle | 573 vs 755 ev/s: 1.32x slower | **PASS** |

At least one condition fails, so the gate outcome is: **do not go straight to the runtime plan; start the next plan with rule indexing (by field/stream) or a native core.**

Reading the two conditions together, honestly:

* The relative condition passes only because the oracle is deliberately slow (it deep-copies every rule per event to mimic v1 serialization). Against a lean evaluation of the real v1 logic, v2 is about 13.7x slower (573 vs 7 837 ev/s). So v2 is not a regression versus the v1 oracle, but it is far from competitive with v1's bare evaluation loop on this workload, and the extra cost is mostly v2's generality (partition slots, `Match` objects) that simple rules do not need.
* The workload is a stress case: every rule evaluated for every event, no indexing, and 56.4% of evaluations alert (so about 141 alerts per event materialised as `Match` objects at 250 rules; 5.6 per event at 10 rules). A realistic alerting rate would be lower and help v2 more than the baselines.
* Scenario b at 250 rules is 268 ev/s (p99 6.4 ms), which is far from "good enough on edge/near-edge" for a 250-rule set unless rules are indexed or partitioned across cores. At 10 to 50 rules v2 runs at 1 400 to 14 000 ev/s, so small deployments are fine.
* Caveat: one machine, Python 3.14, no CPU pinning, 3 repetitions. The 8.7x shortfall is well outside run-to-run noise (an earlier 1-repetition, 2 000-event smoke run gave 581 ev/s at 250 rules, consistent with the 573 median), but the decision that matters is the direction, not the exact figure.

## Recommendation

Fail the gate as written: the next plan should begin with **rule indexing (stream/field and predicate-level) plus a stateless fast path for single-event rules**, re-run this benchmark (the harness is in place), and only consider a native core if indexing plus the pure-Python fixes cannot reach the 5 000 ev/s at 250 rules threshold (or the author decides that the threshold is meant for a realistic alert rate rather than the paper's always-matching thresholds; in that case scenario (a) should first be re-run with realistic thresholds, which is a one-line change in the workload). The runtime plan (Kafka, API, packaging) can reasonably be designed in parallel, since it is independent of the matching loop, but the author decides.

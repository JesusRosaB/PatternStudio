# Engine performance gate (Plan 2, Task 7)

Date: 2026-12-14. Code under test: `e2c4496` (v2 branch, after Plan 2 Tasks 2-6). Baseline: commit
`3435b19` (engine before Plan 2 plus the benchmark scenarios).

## How it was measured

- One laptop (Intel Core i7-13620H, 16 logical CPUs, Windows 11), Python 3.14.6, **no CPU pinning**,
  nothing else deliberately running, but not an isolated benchmark machine. All numbers are
  in-process, single-thread, v2 engine only (v1_lean/v1_oracle were not re-run: they are unchanged
  code and were not part of the gate).
- The committed `engine_bench_baseline.csv` of Task 1 was PROVISIONAL (taken on a loaded machine).
  **It is replaced** by a fresh baseline: a `git worktree` of `3435b19` was benchmarked back-to-back
  with the new code, alternating baseline, new, baseline, new, baseline, new (six separate
  processes, one repetition per scenario in each, 10 000 measured events after 500 warm-up, seed 42),
  and the **median of the 3 runs** is reported. Same scenario builders and the same `measure()` of
  `tests/benchmarks/engine_bench.py` were used for both trees. Per-run spread was small (about 1-4%
  for the gate scenarios; individual runs are listed under the table).
- Reduced matrix (time budget): rules 10 and 250 for scenarios a, a2, b; c (1000 rules) and the new d
  once per process (so also 3 repetitions). Rules 50/100 from the provisional table were not re-run.
- Results: `tests/benchmarks/results/engine_bench_baseline.csv` (fresh baseline) and
  `tests/benchmarks/results/engine_bench.csv` (new code). The CSVs contain v2 rows only.
- Alert counts are identical between baseline and new code in every scenario (same matches).

## Before / after (median of 3, events per second, v2)

| Scenario | Rules | Baseline ev/s | New ev/s | Change |
|---|---:|---:|---:|---:|
| a2_real (2% alerts) | 10 | 39 542 | 448 740 | 11.3x |
| a2_real (2% alerts) | 250 | 1 602 | 33 758 | 21.1x |
| a_simple (56.4% alerts) | 10 | 20 285 | 56 232 | 2.8x |
| a_simple (56.4% alerts) | 250 | 816 | 2 552 | 3.1x |
| b_mixed | 10 | 9 749 | 12 727 | 1.31x |
| b_mixed | 250 | 375 | 555 | 1.48x |
| c_1000 (1000 rules, 4 distinct thresholds) | 1000 | 392 | 13 118 | 33.5x |
| d_distinct_1000 (new, 1000 distinct thresholds) | 1000 | not available | 15 727 | n/a |

Baseline spread across its 3 runs: a2@250 1 586-1 608, a@250 814-823, b@250 370-378. New code:
a2@250 33 318-34 216, a@250 2 513-2 585, b@250 540-556.

## Gate

| Condition | Required | Measured, ids not read | Measured, every `match_id` read | Result |
|---|---|---|---|---|
| a2 (about 2% alerts), 250 rules | >= 10 000 ev/s | 33 758 ev/s | 26 661 ev/s | **PASS** both ways |
| a (56.4% alerts), 250 rules | >= 2 000 ev/s | 2 552 ev/s | **1 660 ev/s** | **PASS only without id reads; FAILS with ids read** |
| No scenario regresses > 5% vs fresh baseline | >= 0.95x | worst is 1.31x (b_mixed@10); no regression | not re-run with ids read | **PASS** (ids not read) |

The "ids not read" column is the gate run of `e2c4496`; the "ids read" column is the fix-wave code,
measured as described in the next section. At 56.4% alerts the cost is dominated by building and
returning 1.41 million matches (see the cProfile of scenario a below), which no dispatch or index
change removes.

### Caveat found by the final review: the gate run did not read `match_id`

Since Task 6 `match_id` is computed lazily, on first read of `Match.match_id`. The benchmark's v2
driver only counted the returned matches (`len(engine.on_event(...))`), so the gate numbers
(column "ids not read") **do not include the id cost**, whereas the baseline `3435b19` computed
every id eagerly inside the engine. A runtime that publishes or deduplicates alerts reads every id,
so the "ids read" column is the one that matters for deployment.

Fix wave (after `4a44fea`): `engine_bench.py --read-ids` (default OFF, so results stay comparable
with the tables above; recorded as `read_ids` in the `.env.json`, CSV columns unchanged) reads
`m.match_id` of every returned match. `make_match_id` was rewritten for the hot path (plain loops
instead of generator expressions, single-timestamp shortcut, JSON fast path for exact `str`/`int`
ids) **without changing any id value**: the pinned ids and `test_without_event_id_behaviour_unchanged`
are unchanged, and `tests/unit/engine/test_match_id_fast.py` compares it with the verbatim Task 6
formulation on 20 000 random keys/timestamps/ids (odd types included: bool, IntEnum, str subclass,
floats, NaN/inf, lone surrogates, big ints; unserializable ids raise alike). Microbenchmark: about
1.8 us -> 1.2 us per id for the scenario-a match shape.

Re-measured on the same laptop, quiet (nothing else deliberately running), Python 3.14.6, one
process per run, alternating old (`4a44fea`) / new (fix wave) and ids not read / read, 3 rounds,
median of 3 (10 000 measured events after 500 warm-up, seed 42, same `measure()` and builders):

| Scenario @250 rules | `4a44fea`, ids not read | `4a44fea`, ids read | fix wave, ids not read | fix wave, ids read |
|---|---:|---:|---:|---:|
| a_simple (56.4% alerts) | 2 609 (2 587-2 636) | 1 441 (1 421-1 448) | 2 568 (2 552-2 596) | **1 660** (1 657-1 670) |
| a2_real (2% alerts) | 33 674 (33 663-34 387) | 24 376 (23 030-24 385) | 34 338 (34 128-34 374) | **26 661** (26 659-26 874) |

Alerts identical in every run (a: 1 410 000, a2: 50 000). The fix wave makes the id-reading runs
about 15% faster for a (1 441 -> 1 660 ev/s) and 9% for a2, and leaves the no-read numbers within
noise. The committed CSVs were not regenerated (they remain the no-read gate run).

**Plain statement:** with every `match_id` read, a2@250 passes (26 661 >= 10 000) but **a@250 fails**
(1 660 < 2 000, 17% short). The a gate **passes only without id reads**. At 56.4% alerts the engine
emits 141 matches per event; even after the fix wave each read id costs about 1.5 us (sha1 +
hexdigest alone are about 0.5 us, plus `repr` of the key, string building and the `cached_property`
access), about 210 us per event on top of about 390 us of matching and `Match` construction. No
further large gain is available without changing id values or the emission design: the stateless
emission path (and the stateful path, see scenario b) needs more work in Plan 3, e.g. cheaper
`Match` construction / batched emission, a cheaper id (changes ids: needs a decision), or a native
core for emission and hashing.

### cProfile of a_simple, 250 rules (fix-wave code, 10 000 events; profiler overhead inflates times)

`python tests/benchmarks/engine_bench.py --profile --rules 250 --events 10000 [--read-ids]`

Ids not read (5.9 s profiled, 14.4 M calls):

| Function | calls | own s | cum s |
|---|---:|---:|---:|
| `engine.py _emit_stateless` | 1 410 000 | 1.282 | 4.164 |
| `matcher.py:194 bind` | 1 410 000 | 1.213 | 2.342 |
| `engine.py _make_match` | 1 410 000 | 0.995 | 2.434 |
| `engine.py _run_index` | 10 000 | 0.823 | 7.542 |
| `engine.py on_event` | 10 000 | 0.189 | 8.112 |

Every `match_id` read (12.2 s profiled, 32.8 M calls): the same rows plus `match.py make_match_id`
(1 410 000 calls, 2.712 s own / 4.673 s cum), `functools.cached_property.__get__` (0.673 s own),
`hexdigest` (0.519 s) and `openssl_sha1` (0.381 s). In both, the cost is per emitted match
(binding, `Match` construction, id), not predicate evaluation (one indexed lookup per event).

## Threshold index: when it helps

The index (`threshold_index.py`) helps only when many rules compare one field against many DISTINCT
numeric thresholds. The a/a2/c scenarios use only 4 distinct thresholds for `>`, `<`, `>=`, `<=`
(`==` has 50 distinct values and is not indexed), so there the gain comes from compiled predicates,
dispatch and predicate deduplication, not from the index. Disabling it (`INDEX_ENABLED = False`) on
the new code confirms it: a2@250 33 488 ev/s without the index vs 33 758 with it, c_1000 13 052 vs
13 118 (both within noise).

To make the index measurable, scenario `d_distinct_1000` was added to `engine_bench.py` (1000
`value > 58 + i/1000` rules, 1000 distinct thresholds, exactly 2% alert rate): **15 727 ev/s with the
index vs 3 154 ev/s with `INDEX_ENABLED = False`, about 5.0x**, same alerts. Scenario d does not exist at
`3435b19`, so there is no baseline row for it.

## cProfile, new code, top 8 by own time (10 000 events, profiler overhead inflates absolute times)

**a2_real, 250 rules** (1.22 s profiled; 4.77 M calls, about 477 per event):

| Function | calls | own s | cum s |
|---|---:|---:|---:|
| `predicates.py:290 cmp` | 500 000 | 0.192 | 0.576 |
| `engine.py:388 on_event` | 10 000 | 0.177 | 1.258 |
| `predicates.py:424 numeric_eq` | 500 000 | 0.128 | 0.250 |
| `engine.py:464 _run_group` | 500 000 | 0.114 | 0.765 |
| `predicates.py:243 plain` | 500 000 | 0.087 | 0.135 |
| `predicates.py:404 <lambda>` | 500 000 | 0.085 | 0.122 |
| `dict.get` | 530 400 | 0.051 | 0.051 |
| `engine.py:658 _emit_stateless` | 50 000 | 0.050 | 0.161 |

The 50 `==` rules per event (50 distinct values, not indexed) are what is left: 500 000 evaluated
predicates for 10 000 events, plus 50 000 emitted matches.

**b_mixed, 250 rules** (40.4 s profiled; 91.8 M calls, about 9 200 per event):

| Function | calls | own s | cum s |
|---|---:|---:|---:|
| `engine.py:388 on_event` | 10 000 | 3.289 | 41.699 |
| `window.py:96 on_event` | 500 000 | 3.010 | 7.710 |
| `sequence.py:215 _option` | 1 880 606 | 2.770 | 7.004 |
| `window.py:68 _history` | 500 000 | 2.119 | 2.966 |
| `sequence.py:381 on_event` | 750 000 | 2.025 | 18.128 |
| `sequence.py:287 _advance` | 1 227 506 | 2.018 | 9.911 |
| `dict.get` | 9 500 595 | 1.223 | 1.223 |
| `engine.py:_settle` (584) | 1 262 039 | 1.109 | 2.242 |

## What remains slow in the stateful path (scenario b)

Scenario b gained only 1.3-1.5x because the stateful rules (sliding windows, sequences, absence,
40% of the rules) are not touched by the stateless fast path or the index: every event still reaches
every window and sequence matcher of its stream (500 000 window and 750 000 sequence `on_event` calls
for 10 000 events), each doing per-partition state lookup, history pruning (`_history`), sequence
run advancement (`_advance`, `_option`) and settlement (`_settle`). Roughly 9 000 Python calls per
event at 250 rules. Generic levers (not done here): cheap pre-filter of an event against the first
step / window `where` before touching partition state, incremental aggregates instead of
recomputing from history, fewer allocations per run in `_option`/`_advance`.

## Recommendation

Both numeric gate conditions pass **when ids are not read** and nothing regressed; **with every
`match_id` read (what the runtime does) the a@250 condition fails (1 660 < 2 000 ev/s)** while a2@250
passes with a wide margin. **Plan 3 is still the runtime** (Kafka/HTTP
integration, the pending §9.1 items), not a native-core spike. The a2 target is exceeded 3.4x (2.7x with ids read), the
paper-workload target only by 28% without id reads and missed by 17% with them, and the stateful path remains the weak spot (555 ev/s at 250
mixed rules); if the target deployment is dominated by windows and sequences, a stateful-path
optimisation task (or a native core for only that part) should be scheduled inside Plan 3 rather
than deferring all performance work; the same applies to the high-alert emission path (scenario a
with ids read), which must be addressed in Plan 3 before the a gate can be claimed for a runtime
that reads ids. No comparison against version 1 or any other system is claimed:
these are single-core, in-process Python numbers on one laptop.

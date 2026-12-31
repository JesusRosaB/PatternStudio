# Runtime throughput and the `match_id` cost question (Plan 3, Task 8)

Date: 2026-12-14. Code under test: `3f40fc9` (branch `v2`) plus `tests/benchmarks/runtime_bench.py`.

## How it was measured

- One laptop (Intel Core i7-13620H, 16 logical CPUs, Windows 11), Python 3.14.6, **no CPU pinning**,
  nothing else running during the run (the benchmark was started alone and waited for), but not an
  isolated benchmark machine. Single process, single thread.
- What runs: the real `Worker` (`step` loop, then `stop`), the real JSON decode, one `Engine` per
  partition over **4 partitions** of the in-memory broker (`MemoryBroker`), 250 rules published to the
  compacted rule log, `ManualClock`. **No Kafka, no network, no JVM**: this is the worker loop with
  in-memory adapters, not a deployed pipeline.
- Workloads (rule generators imported from `engine_bench.py`): `a2` = 250 calibrated simple rules
  (about 2% alerts per rule evaluation, 5 matches per event); `a` = the 250 paper rules of
  `static_rules_250.json` (removed in 3.0, now built by `tests.rules.paper_rules`; 56.4% alerts, 141 matches per event, 1 410 000 matches for 10 000 events).
  Events are the paper events (value = 10 + i % 50, 20 sensors, seed 42), **10 000 pre-produced
  JSON-encoded records**, keyed by `sensor_id` over the 4 partitions before the clock starts.
- Timed region: rule catch-up, every `step` until all 10 000 records are consumed, and `Worker.stop()`
  (final flush, save, commit of each partition). Decode is included. GC is disabled inside the timed
  region (as a collection pause is noise here); one untimed 500-event warm-up per scenario.
- Variants (fresh broker, worker, sink, store per run), snapshots every 1 000 events per partition
  (the time trigger is disabled; 2 500 events per partition -> 12 checkpoints per run, the final one
  from `stop`):
  `dedup_*` = `DedupSink` over a counting sink (reads every `match_id`), `nodedup_*` = plain counting
  sink (ids never read); `*_file` = `FileSnapshotStore` in a temp dir (real atomic file writes),
  `*_mem` = `MemorySnapshotStore`; `nodedup_nosnap` = no periodic snapshot (only the 4 final
  checkpoints): the engine-through-worker floor.
- Alternation: 3 repetitions, and inside each repetition every variant of every scenario runs once in
  turn; the table is the **median of 3** (min-max in the CSV). Spread (max/min of the 3) was at most 1.5% for `a`
  and 1.8% for `a2`.
- Results: `tests/benchmarks/results/runtime_bench.csv` and `runtime_bench.env.json`. Reproduce with
  `python tests/benchmarks/runtime_bench.py` (a few minutes).

## Numbers (events per second, median of 3, 250 rules, 4 partitions)

| Variant | a2 (2% alerts) | a (56.4% alerts) | Reads `match_id` | Snapshot store |
|---|---:|---:|:---:|---|
| `nodedup_nosnap` (floor) | 25 852 | 2 425 | no | memory, final only |
| `nodedup_mem` | 24 688 | 2 405 | no | memory, every 1 000 |
| `nodedup_file` | 23 407 | 2 386 | no | file, every 1 000 |
| `dedup_mem` | 19 207 | 1 395 | yes (+ LRU) | memory, every 1 000 |
| `dedup_file` | 18 350 | 1 393 | yes (+ LRU) | file, every 1 000 |

Reference, engine only (`engine_bench.py`, 250 rules, Python 3.14.6, same laptop; see the gate
document): a2 34 338 (ids not read) / 26 661 (ids read); a 2 568 / 1 660.

Derived (approximate, from the medians above):

- Snapshots every 1 000 events: -4.5% (a2, memory) and -9.5% (a2, file) against the floor; about -1%
  and -2% for `a`. The file store costs about 5% over the memory store at a2 (12 small JSON files per
  run on a local SSD; a networked volume would cost more, not measured).
- Worker overhead (decode, routing, per-partition bookkeeping, final checkpoint) against the engine
  alone, ids not read: a2 34 338 -> 25 852 (-25%), a 2 568 -> 2 425 (-6%). At a2 the engine is so
  fast (about 29 us per event) that the fixed per-record worker cost shows.
- Reading ids through `DedupSink`: a2 24 688 -> 19 207 (-22%), a 2 405 -> 1 395 (-42%). Per match
  that is about 2.1-2.3 us (about 1.5 us for `make_match_id` and the `cached_property`, about 0.6 us
  for the LRU `OrderedDict` operations), consistent with the engine-only measurement.

## What dominates (cProfile through the worker, `dedup_mem`, 10 000 events)

`python tests/benchmarks/runtime_bench.py --profile a2` (and `--profile a`); top 8 by own time;
profiler overhead inflates absolute times.

**a2, 250 rules** (1.86 s profiled, 6.5 M calls): the engine's predicate evaluation, as in the engine
profile; decode and worker code do not reach the top 8.

| Function | calls | own s | cum s |
|---|---:|---:|---:|
| `predicates.py:290 cmp` | 500 000 | 0.196 | 0.591 |
| `engine.py:410 on_event` | 10 000 | 0.180 | 1.292 |
| `predicates.py:424 numeric_eq` | 500 000 | 0.130 | 0.257 |
| `engine.py:500 _run_group` | 500 000 | 0.116 | 0.792 |
| `predicates.py:404 <lambda>` | 500 000 | 0.090 | 0.127 |
| `predicates.py:243 plain` | 500 000 | 0.090 | 0.138 |
| `builtins.isinstance` | 909 230 | 0.077 | 0.077 |
| `match.py:132 make_match_id` | 50 000 | 0.071 | 0.203 |

**a, 250 rules** (15.9 s profiled, 42.0 M calls): the per-match path dominates.

| Function | calls | own s | cum s |
|---|---:|---:|---:|
| `match.py:132 make_match_id` | 1 410 000 | 1.836 | 5.253 |
| `sinks.py:41 DedupSink.emit` | 1 410 000 | 1.649 | 8.957 |
| `match.py:110 _ids_json` | 1 410 000 | 1.338 | 2.086 |
| `engine.py:731 _emit_stateless` | 1 410 000 | 1.305 | 4.247 |
| `matcher.py:194 bind` | 1 410 000 | 1.267 | 2.416 |
| `engine.py:809 _make_match` | 1 410 000 | 1.024 | 2.473 |
| `engine.py:529 _run_index` | 10 000 | 0.859 | 7.757 |
| `functools.py:1110 cached_property.__get__` | 1 410 000 | 0.707 | 6.572 |

In `a`, match construction (`_emit_stateless`, `bind`, `_make_match`: 4.2 s cumulative) and the id
and dedup path (`DedupSink.emit` less the id, `make_match_id`, `_ids_json`, `cached_property`) are
the work; the worker's own code (decode, routing, checkpoints) is not in the top 8 and is small.

## The `match_id` cost question

Plan 2 left this open: scenario `a` at 250 rules passes its 2 000 ev/s engine gate only while ids are
not read (2 568) and fails when every id is read (1 660 ev/s). The runtime reads every id (it
deduplicates and publishes alerts keyed by it), so the question is whether the end-to-end numbers
change that conclusion.

**They do not.** With ids read and checkpoints on, the worker sustains **1 395 ev/s on `a`@250**
(1 393 with the file store), below the 2 000 ev/s gate by 30%, and lower than the engine-only
1 660 because the dedup LRU adds about 0.6 us per match. The worker is not bounded by something else
that makes the id irrelevant: decode, routing and snapshots cost 1-6% at this shape, the id and
dedup path costs 42%. Without ids the worker does 2 405 ev/s (gate passes), so the id read is exactly
what moves `a` under the gate.

At a realistic alert rate the picture is different: **`a2`@250 sustains 19 207 ev/s (18 350 with file
snapshots), 1.9x the 10 000 ev/s gate** with ids read and checkpoints on. The id cost there is 22% and
does not threaten the gate.

**Decision: do not mark `a`@250 as passing end-to-end and do not "accept" the id cost for that
shape; accept it for realistic alert rates (a2), and open a concrete follow-up.** The 141 matches per
event workload (every rule fires on 56% of events) is a stress shape; if it is a real target, a cheaper
id alone does not reach the gate: removing the id cost completely (about 1.5 us x 141 = 213 us per
event) would give about 1/(717 - 213) us = 1 985 ev/s, still just under 2 000 (arithmetic on the
measured medians, not a measurement). The cost is spread over per-match work: the id, the dedup LRU
and the construction of 141 `Match` objects per event.

**Follow-up task (not in Plan 3, no id value changes here):** "Per-match emission cost", to be scheduled
with the API plan or a performance plan, with these parts, each measured on `runtime_bench.py` `a`
and `a2`:

1. **Cheaper id with a versioned change of id values.** Replace sha1 over `repr`/JSON text
   (`_ids_json`, `repr(partition_key)`) with `hashlib.blake2b(digest_size=16)` (stdlib) or xxhash
   (new dependency; evaluate) over a compact binary preimage (length-prefixed rule id, canonical key
   bytes, event ids). Expected gain is bounded by the 1.5 us per match above (at most about 40% on
   `a`); verify with a microbenchmark before committing.
2. **Id scheme version.** Ids get a version tag (for example a `v2:` prefix, or a separate
   `match_id_version` field in the alert) so old and new ids are never confused. The pinned-id tests
   change deliberately in that commit.
3. **Migration note (to be written with the change).** Replay of events processed before the upgrade
   re-emits matches whose ids differ from the ones already delivered, so a downstream deduplicating by
   `match_id` sees them once more across the upgrade boundary (one-time duplicates, at-least-once is
   preserved). Deploy after the workers checkpointed (offsets committed), accept or filter the
   one-time duplicates, and rebuild any dedup store keyed by the old ids. Snapshots do not store ids
   (they store bound event ids), so they stay valid.
4. **Cheaper emission path.** Batched or lazy `Match` construction for stateless matches and a
   `DedupSink` that does less per match (for example one `dict` lookup instead of
   `in` + `move_to_end` on the hit path); this is where the rest of the gap to 2 000 ev/s must come
   from.

Until then the claim is: **a2@250: 19 207 ev/s end to end with ids and checkpoints (gate 10 000,
passes); a@250: 1 395 ev/s with ids and checkpoints (gate 2 000, fails), 2 405 without ids.**

## Limits of these numbers

In-memory broker and sink: no Kafka client, serialisation of alerts (`match_to_json`), network, broker
or disk latency of a real deployment is included except the local file snapshot writes. Python 3.14.6
on one laptop, no CPU pinning; absolute values will differ elsewhere. The stateful path (sliding
windows, sequences, absence; scenario b of the engine benchmark, 555 ev/s at 250 mixed rules) was not
run through the worker. No comparison with version 1 or any other system is made or implied.

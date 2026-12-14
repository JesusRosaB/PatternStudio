# PatternStudio 2.0 — Plan 2: Engine Performance

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make the pure-Python engine fast enough that the benchmark gate passes without changing semantics: compiled predicates, per-stream rule dispatch, a stateless fast path for single-event rules, predicate deduplication, a numeric threshold index, and cheaper match emission.

**Architecture:** All changes are inside `patternstudio/engine/` behind the existing `Engine` API. Semantics stay exactly as proven by the v1 parity suite. A rule keeps its insertion-order position for emitted matches. A rule without per-partition state (single `EventNode`, `cooldown_ms == 0`) never creates a partition slot.

**Tech Stack:** Python 3.12+, pydantic v2, pytest, hypothesis, ruff, mypy (same as Plan 1).

**Spec:** `docs/superpowers/specs/2026-12-13-patternstudio-v2-design.md` (§5.3, §9.1) and the decision record `docs/decisions/2026-engine-benchmark.md` (profile + hypotheses 1-3). Predecessor: `docs/superpowers/plans/2026-12-13-engine-foundation.md` (all tasks done; branch `v2`).

## Global Constraints
- Continue on branch `v2`; do not push; v2 stays private.
- No semantic change: `pytest tests/unit` (254 passed, 12 xfailed at start) must stay green at every commit; the 12 strict xfails stay xfail; the v1 parity suite is the safety net.
- `patternstudio/ir` and `patternstudio/engine` must not import kafka/flink/fastapi/requests. ruff line-length 100; mypy strict on `patternstudio.*`.
- Matches are emitted in rule-insertion order (the order of `Engine._rules`), then per-rule match order, exactly as today.
- Commits: Conventional Commits, each ending with exactly `Co-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>`.
- **Gate (assistant's call, replaces the Plan 1 gate; benchmark on the dev laptop, median of 3, 10 000 events):**
  - realistic workload (a2, ≈2% alert rate) at 250 rules: **≥ 10 000 events/s**;
  - paper workload (a, 56.4% alert rate) at 250 rules: **≥ 2 000 events/s** (it was 573);
  - no scenario regresses by more than 5% against the baseline recorded in Task 1.
  If both pass, Plan 3 is the runtime. If (a2) fails, Plan 3 starts with a native-core spike.

## Review Focus
1. Compiled predicates equal `evaluate` on odd inputs: missing field, `None`, `NaN`/`inf`, bool, huge ints, numeric strings, lists/dicts, invalid regex (Task 2).
2. Deduplication and the threshold index must not change the order of emitted matches or lose/duplicate a match when many rules share a predicate or when thresholds tie (Tasks 4-5).
3. `add_rule` upsert, `remove_rule` and disabling a rule update every dispatch/index structure: no stale rule fires, a replaced threshold takes effect immediately (Tasks 3-5).
4. The stateless path still applies event-time lateness (`late_dropped`), counts `stats["events"]`, isolates a raising matcher (`rule_errors`), and honours `cooldown_ms` by falling back to the stateful path (Task 3).
5. `restore()` and `snapshot()` stay correct and atomic with the new tables: a restored engine behaves identically, stateless rules leave nothing in the snapshot's partitions (Task 3).

---

### Task 1: Baseline and realistic scenario in the benchmark

**Files:**
- Modify: `tests/benchmarks/engine_bench.py`, `docs/decisions/2026-engine-benchmark.md`
- Create: `tests/benchmarks/results/engine_bench_baseline.csv`
- Test: `tests/unit/test_bench_smoke.py`

**Interfaces:** Produces scenario `a2` (same rules/event shape as `a` but thresholds chosen so ≈2% of rule evaluations alert; deterministic with `--seed`), scenario `c` (1000 simple rules, stateless-friendly), and CLI flag `--scenarios a,a2,b,c` (default all). CSV schema unchanged.

- [ ] **Step 1:** Extend `test_bench_smoke` (RED): run `main([... "--scenarios","a2","--rules","5" ...])`, assert rows exist with `scenario == "a2"`, and that `alerts / (events*rules)` for a2 at 5 rules is `< 0.10`.
- [ ] **Step 2:** Implement scenarios `a2` and `c` and the flag; run the smoke test (GREEN).
- [ ] **Step 3:** Run the full benchmark (`--rules 10,50,100,250 --events 10000 --repeat 3`, scenarios a, a2, b, c) and save the CSV as `tests/benchmarks/results/engine_bench_baseline.csv` (this is the Task-1 baseline the gate compares to). Add a "Baseline before Plan 2" table to the decision doc with the measured alert rate of a2.
- [ ] **Step 4:** Commit `bench: add realistic and 1000-rule scenarios and record baseline`.

### Task 2: Compiled predicates

**Files:**
- Modify: `patternstudio/engine/predicates.py`, `patternstudio/engine/matcher.py` (event matcher), `patternstudio/engine/window.py`, `patternstudio/engine/sequence.py` (use compiled predicates)
- Test: `tests/unit/engine/test_predicates_compiled.py`

**Interfaces — Produces:**
```python
Compiled = Callable[[dict[str, Any], dict[str, list[dict[str, Any]]] | None], bool]
def compile_predicate(pred: Predicate | None) -> Compiled   # None -> always True
```
`evaluate(pred, event, bindings)` stays public and may simply call `compile_predicate(pred)(event, bindings)` (cached by `id`-safe means) — its behaviour must not change. Every matcher compiles its predicates once in its factory/constructor, never per event.

- [ ] **Step 1 (RED):** `test_compiled_equals_evaluate_hypothesis`: Hypothesis builds random predicate trees (Cmp over all `Op` values, And/Or/Not depth ≤ 3, targets incl. numbers, numeric strings, lists, `Ref`) and random events (missing/None/NaN/inf/bool/huge int/str/list/dict values, bindings with and without the alias) and asserts `compile_predicate(p)(e, b) == evaluate(p, e, b)` (and neither raises). Plus explicit cases for Review Focus 1 (`{}`, `{"t": None}`, `{"t": "abc"}`, `{"t": float("nan")}`, `{"t": True}`, invalid regex).
- [ ] **Step 2:** Implement `compile_predicate`: resolve operator and target once (pre-convert numeric targets to float, precompile regex via the existing `lru_cache`), return a closure per node; `Ref` and dotted-field resolution keep the exact semantics of `evaluate`.
- [ ] **Step 3:** Switch the event, window (`where`) and sequence (step `where`/`until`) matchers to compiled predicates; run `pytest tests/unit` — all green, parity suite included.
- [ ] **Step 4:** Commit `perf(engine): compile predicates once per rule`.

### Task 3: Per-stream dispatch and stateless fast path

**Files:**
- Modify: `patternstudio/engine/engine.py`, `patternstudio/engine/matcher.py`
- Test: `tests/unit/engine/test_stateless_path.py`

**Interfaces — Consumes:** `Matcher` protocol (Plan 1). **Produces:** optional matcher capability
```python
class StatelessMatcher(Protocol):   # EventMatcher implements it
    def match_stateless(self, event: dict[str, Any], ts_ms: int, stream: str) -> list[RawMatch]: ...
```
A matcher advertises it with a class attribute `stateless: ClassVar[bool] = True`; the engine uses it only when the rule has `cooldown_ms == 0`. Engine builds, on `add_rule`/`remove_rule`/`restore`, an immutable dispatch table `dict[str, tuple[RuleEntry, ...]]` (stream → entries in insertion order) holding precomputed `rule`, `matcher`, `partition_by`, `time_semantics`, `allowed_lateness_ms`, `stateless`. Disabled rules are not in the table (`rule.enabled` is read at `add_rule` time — to disable a rule call `add_rule(rule.model_copy(update={"enabled": False}))`; document this in the Engine docstring and spec §9.1's "mutable Rule by reference" item).

- [ ] **Step 1 (RED):** tests: `test_stateless_rule_creates_no_slot` (`state_size() == 0` after matching and non-matching events), `test_stateless_snapshot_has_no_partitions` (and round-trip), `test_cooldown_rule_stays_stateful` (state exists, cooldown suppression unchanged), `test_stateless_respects_event_time_lateness` (`late_dropped` counted, no match), `test_stateless_matcher_error_isolated` (test-only stateless matcher raising: other rules still match, `rule_errors == 1`), `test_dispatch_updates_on_upsert_remove_disable` (replace threshold takes effect on the next event; removed rule never fires; disabled copy never fires), `test_match_order_is_insertion_order_mixed_stateless_and_stateful`, `test_restore_rebuilds_dispatch` (bad snapshot leaves dispatch untouched; good snapshot restores it).
- [ ] **Step 2:** Implement the dispatch table and `Engine.on_event` fast path: for each entry in `table[stream]`: late check → if `stateless`: call `match_stateless`, build `Match` objects only for results (partition key computed lazily only when a match exists); else existing slot logic. `stats["events"]` counted once per call as today.
- [ ] **Step 3:** `pytest tests/unit` all green (parity suite included). Run `engine_bench.py --scenarios a,a2 --rules 250 --repeat 1` and record the numbers in the commit message.
- [ ] **Step 4:** Commit `perf(engine): per-stream dispatch and stateless fast path for single-event rules`.

### Task 4: Predicate deduplication across rules

**Files:**
- Modify: `patternstudio/engine/engine.py` (dispatch table build), `patternstudio/engine/predicates.py` (canonical key)
- Test: `tests/unit/engine/test_dedup.py`

**Interfaces — Produces:** `def predicate_key(pred: Predicate | None) -> str` — canonical, order-stable key (e.g. `model_dump_json` with sorted keys) equal for equal predicates. Within a stream's dispatch, stateless rules that share `(predicate_key, time_semantics, allowed_lateness_ms)` form a group: the predicate is evaluated once per event, then one `Match` per rule in the group is built. Emission order stays global insertion order (collect results per entry index, then emit sorted by entry index).

- [ ] **Step 1 (RED):** `test_250_identical_predicates_evaluate_once` (a counting compiled predicate injected via monkeypatch is called once per event), `test_group_matches_keep_insertion_order_with_interleaved_rules` (rules A(p1) B(p2) C(p1) → matches A,B,C order), `test_dedup_does_not_merge_different_lateness_or_partition_by`, `test_dedup_group_survives_upsert_of_one_member`.
- [ ] **Step 2:** Implement; `pytest tests/unit` green.
- [ ] **Step 3:** Commit `perf(engine): evaluate identical predicates once per event`.

### Task 5: Numeric threshold index

**Files:**
- Create: `patternstudio/engine/threshold_index.py`
- Modify: `patternstudio/engine/engine.py` (use it in the dispatch table)
- Test: `tests/unit/engine/test_threshold_index.py`

**Interfaces — Produces:**
```python
class ThresholdIndex:
    def __init__(self, entries: Sequence[tuple[int, str, float]]) -> None   # (entry_index, op, threshold), op in > >= < <=
    def matching(self, value: float) -> list[int]                          # entry indices whose predicate holds, ascending
```
Applies to stateless rules whose predicate is a single `Cmp` on field `f` with op in `> >= < <=` and a numeric (finite float) target, grouped per `(stream, f, lateness settings)`. Event handling: `float(event[f])` — if the field is missing/None/non-numeric/non-finite the index yields no matches (same as `compare`). Use `bisect` over sorted thresholds per op; ties and `>=`/`>` boundaries must match `compare` exactly.

- [ ] **Step 1 (RED):** `test_index_equals_linear_scan_hypothesis` (random threshold sets incl. duplicates and boundaries, random values incl. non-numeric strings/None/NaN/inf/bool; `ThresholdIndex.matching == [i for ... if compare(v, op, t)]`), `test_engine_with_1000_threshold_rules_matches_linear_engine` (two engines, one built with the index disabled via a module flag, identical matches incl. order over random events), `test_index_updates_on_upsert_remove`.
- [ ] **Step 2:** Implement the index and wire it into the dispatch build; non-indexable rules keep the Task 3-4 path. Keep a module-level switch `INDEX_ENABLED` for the differential test.
- [ ] **Step 3:** `pytest tests/unit` green.
- [ ] **Step 4:** Commit `perf(engine): numeric threshold index for single-comparison rules`.

### Task 6: Cheaper emission and the match_id decision

**Files:**
- Modify: `patternstudio/engine/match.py`, `patternstudio/engine/engine.py`, `docs/superpowers/specs/2026-12-13-patternstudio-v2-design.md` (§9.1 resolved items)
- Test: `tests/unit/engine/test_match_id.py`

**Interfaces — Produces:** `Engine.on_event(event, ts_ms, stream="default", event_id: str | int | None = None)`. `Match.event_ids: tuple[str | int | None, ...]` (the `event_id` of each bound event, `None` when the caller gave none). **Decision (resolves spec §9.1):** `match_id` = sha1 of `f"{rule_id}|{canonical partition key}|{ids}"` where `ids` are the event ids when all are given, otherwise the event timestamps (documented to collide for same-millisecond events — callers that need dedup must pass `event_id`, e.g. a Kafka `topic:partition:offset`). The partition key is canonicalised so `1` and `1.0` hash equally. `match_id` is computed lazily on first access and cached (the attribute stays readable as before; `Match` stays immutable from the caller's view). Determinism across processes is required (no `hash()`/`id()`).

- [ ] **Step 1 (RED):** `test_same_ms_events_with_event_ids_get_distinct_ids`, `test_ids_stable_across_processes` (run a subprocess computing the id), `test_one_and_one_point_zero_same_id`, `test_match_id_lazy_not_computed_until_read` (monkeypatch `hashlib.sha1` counter), `test_without_event_id_behaviour_unchanged` (ids equal to Plan 1 values for the existing fixtures), plus all existing match_id tests.
- [ ] **Step 2:** Implement (lazy cached id via a private slot/`__dict__` trick appropriate for the dataclass; thread `event_id` through `RawMatch`/sequence/composite bindings so `event_ids` aligns with `event_ts`). Update spec §9.1: mark "match_id collision" and "1 vs 1.0" resolved with the decision above.
- [ ] **Step 3:** `pytest tests/unit` green; mypy strict clean.
- [ ] **Step 4:** Commit `feat(engine): per-event ids in match_id and lazy match_id computation`.

### Task 7: Re-benchmark, profile and gate

**Files:**
- Modify: `docs/decisions/2026-engine-benchmark.md`
- Create: `tests/benchmarks/results/engine_bench.csv` (overwrite with the new run), `docs/decisions/2026-engine-performance-gate.md`

- [ ] **Step 1:** Run the full benchmark (all scenarios, rules 10/50/100/250/1000 where applicable, 10 000 events, repeat 3) → `engine_bench.csv`.
- [ ] **Step 2:** cProfile of (a2) at 250 rules and of the stateful scenario (b) at 250 rules (top 8 functions each).
- [ ] **Step 3:** Write `2026-engine-performance-gate.md`: before/after table per scenario against `engine_bench_baseline.csv`, the three gate conditions with PASS/FAIL and numbers, the profile, what remains slow in the stateful path (scenario b), and the recommendation (Plan 3 = runtime if gate passes; native-core spike if (a2) fails). State plainly that all numbers are one laptop, Python version, no CPU pinning.
- [ ] **Step 4:** Commit `docs: record engine performance gate results`.

---

## Self-review
- Spec coverage: §5.3 engine performance (Tasks 2-5), §9.1 match_id items (Task 6), benchmark gate (Tasks 1, 7). Not in this plan (still in §9.1 for Plan 3): nesting-depth cap, regex timeouts, cooldown slots without TTL, non-dict event validation, mutable Rule by reference (partially documented in Task 3).
- Interfaces: `Compiled`, `StatelessMatcher`, `predicate_key`, `ThresholdIndex`, `event_id`/`event_ids` named consistently across tasks.
- Proportion: code limited to signatures; behaviour pinned by named tests and Review Focus.

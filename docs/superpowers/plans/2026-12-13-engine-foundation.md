# PatternStudio 2.0 — Plan 1: IR v2, Engine Core, v1 Parity, Benchmark Gate

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the pure-Python `patternstudio` package (IR v2 + CEP engine), prove it reproduces v1 behavior with differential tests, and measure it against v1 so we can decide the next steps with data.

**Architecture:** Pydantic IR v2 models compiled into per-partition NFA runs inside an `Engine` with an explicit clock/watermark. No Kafka, Flink or HTTP in this plan. v1 rules compile to v2. A legacy oracle (the 1.0 evaluator loaded with pyflink stubbed) is used only in tests.

**Tech Stack:** Python 3.12, pydantic v2, pytest, hypothesis, ruff, mypy, hatchling.

**Spec:** `docs/superpowers/specs/2026-12-13-patternstudio-v2-design.md` (sections 5.1–5.3, 5.7). Later plans (not here): runtime/Kafka workers, `/v2` API + SDK, NL layer v2, joins + reference tables, frontend, docs/release.

## Global Constraints
- Work on branch `v2` (from `master`, which has tag `v1.0.0`). Never modify `flink_job/`, `api/`, `frontend/` in this plan.
- Package name `patternstudio`, `src` layout is NOT used: package lives at `patternstudio/` in repo root (spec 5.1).
- `patternstudio/engine/` and `patternstudio/ir/` must not import kafka, flink, fastapi or requests.
- IR carries `"ir_version": 2`. Skip strategies: `no_skip`, `skip_past_last`, `skip_to_next`. Contiguity: `strict`, `relaxed`, `any`.
- Delivery semantics are at-least-once; match ids are deterministic.
- Repo docs/comments in English. Commit messages Conventional Commits, ending with `Co-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>`.
- Do not push; do not commit anything under `.env*` or real API keys.

## Review Focus
1. Event with missing field, `null`, or non-numeric string in a numeric comparison → predicate is `False`, never an exception (Task 3).
2. Late event (older than watermark − `allowed_lateness_ms`) in event-time → dropped and counted in `Engine.stats["late_dropped"]`, no match (Task 8).
3. Upserting a rule with an existing id replaces it and discards its old runs/window state; removing a rule frees its state (Task 5).
4. Many distinct partition keys do not grow state without bound: idle partitions are evicted after `state_ttl_ms` on watermark (Task 8).
5. Invalid IR (empty `steps`, window size ≤ 0, quantifier `min > max`, sequence ending in `not` without `within_ms`, unknown alias in a `Ref`) is rejected at model validation, not at runtime (Task 2).

---

### Task 1: Skeleton, tooling, CI, branch

**Files:**
- Create: `pyproject.toml`, `patternstudio/__init__.py`, `patternstudio/ir/__init__.py`, `patternstudio/engine/__init__.py`, `tests/unit/__init__.py`, `tests/conftest.py`, `.github/workflows/ci.yml`
- Test: `tests/unit/test_smoke.py`

**Interfaces:** Produces: importable `patternstudio.__version__ == "2.0.0.dev0"`.

- [ ] **Step 1:** `git checkout -b v2`.
- [ ] **Step 2:** Write `tests/unit/test_smoke.py::test_version` asserting `patternstudio.__version__ == "2.0.0.dev0"`. Run `pytest tests/unit -v`; expect FAIL (ImportError).
- [ ] **Step 3:** Create `pyproject.toml` (hatchling; deps `pydantic>=2.6`; optional `dev` extra: pytest, hypothesis, ruff, mypy; pytest `testpaths=["tests/unit","tests/integration"]`, marker `integration`, `benchmark`; ruff line-length 100; mypy strict on `patternstudio.ir` and `patternstudio.engine`). Add package `__init__` files and `__version__`.
- [ ] **Step 4:** `.github/workflows/ci.yml`: on push/PR, Python 3.12, `pip install -e .[dev]`, run `ruff check`, `mypy patternstudio`, `pytest -m "not integration and not benchmark"`.
- [ ] **Step 5:** Run `pip install -e .[dev]` then `pytest tests/unit -v`; expect PASS. Commit `chore: scaffold patternstudio 2.0 package and CI`.

### Task 2: IR v2 models and validation

**Files:**
- Create: `patternstudio/ir/models.py`, `patternstudio/ir/validate.py`
- Test: `tests/unit/ir/test_models.py`

**Interfaces — Produces** (all Pydantic v2 `BaseModel`, `model_config = ConfigDict(extra="forbid")`):
```python
Op = Literal[">","<",">=","<=","==","!=","between","in","contains","starts_with","ends_with","regex","exists"]
class Ref(BaseModel): ref: str                       # "alias.field" of an earlier step
class Cmp(BaseModel): kind: Literal["cmp"]="cmp"; field: str; op: Op; value: Any = None   # value may be Ref
class And(BaseModel): kind: Literal["and"]="and"; items: list["Predicate"]
class Or(BaseModel):  kind: Literal["or"]="or";   items: list["Predicate"]
class Not(BaseModel): kind: Literal["not"]="not"; item: "Predicate"
Predicate = Cmp | And | Or | Not
class EventNode(BaseModel): kind: Literal["event"]="event"; stream: str="default"; alias: str|None=None; where: Predicate|None=None
class Quantifier(BaseModel): min: int=1; max: int|None=1; greedy: bool=True; until: Predicate|None=None   # max None = unbounded
class Step(BaseModel): event: EventNode; mode: Literal["match","not"]="match"; contiguity: Literal["strict","relaxed","any"]="relaxed"; quantifier: Quantifier|None=None
class SequenceNode(BaseModel): kind: Literal["sequence"]="sequence"; steps: list[Step]; within_ms: int|None=None
class WindowSpec(BaseModel): type: Literal["tumbling","sliding","session"]; size_ms: int|None=None; gap_ms: int|None=None
class WindowNode(BaseModel): kind: Literal["window"]="window"; stream: str="default"; where: Predicate|None=None; window: WindowSpec; field: str; agg: str; op: Op; value: Any   # agg in AGGREGATORS
class AllOf(BaseModel): kind: Literal["all_of"]="all_of"; items: list["PatternNode"]; within_ms: int|None=None   # any order
class AnyOf(BaseModel): kind: Literal["any_of"]="any_of"; items: list["PatternNode"]
PatternNode = EventNode | SequenceNode | WindowNode | AllOf | AnyOf
class Rule(BaseModel): ir_version: Literal[2]=2; id: str; name: str; description: str=""; severity: Literal["info","warning","critical"]="info"; enabled: bool=True; tags: list[str]=[]; pattern: PatternNode; partition_by: list[str]=[]; time_semantics: Literal["processing","event"]="processing"; allowed_lateness_ms: int=0; skip: Literal["no_skip","skip_past_last","skip_to_next"]="skip_past_last"; cooldown_ms: int=0; output: dict[str, Any]|None=None
AGGREGATORS = ("avg","sum","max","min","count","stddev","variance","p50","p90","p95","p99","rate","delta","first","last","distinct_count")
```
`validate.py`: `def validate_rule(rule: Rule) -> None` raising `RuleValidationError(ValueError)`; also wired as a `model_validator` on `Rule` so construction fails.

- [ ] **Step 1:** Write tests: `test_rejects_empty_steps`, `test_rejects_window_size_not_positive`, `test_rejects_quantifier_min_gt_max`, `test_rejects_trailing_not_without_within`, `test_rejects_unknown_alias_ref` (a `Ref("b.temp")` in step 1 when no alias `b` precedes), `test_rejects_unknown_aggregator`, `test_roundtrip_json` (`Rule.model_validate_json(rule.model_dump_json()) == rule`), `test_valid_sequence_rule_ok`.
- [ ] **Step 2:** Run `pytest tests/unit/ir/test_models.py -v`; expect FAIL.
- [ ] **Step 3:** Implement models and `validate_rule` (alias scoping is left-to-right through sequence steps; a `not` step may not define an alias; session window needs `gap_ms`, tumbling/sliding need `size_ms`).
- [ ] **Step 4:** Run tests; expect PASS. Commit `feat(ir): add IR v2 models and validation`.

### Task 3: Predicate evaluation

**Files:** Create `patternstudio/engine/predicates.py`; Test `tests/unit/engine/test_predicates.py`

**Interfaces:** Consumes `Predicate`, `Cmp`, `Ref`. Produces:
```python
def evaluate(pred: Predicate | None, event: dict, bindings: dict[str, list[dict]] | None = None) -> bool
def compare(value: Any, op: str, target: Any) -> bool   # exact v1 `_compare` semantics, never raises
```
`None` predicate → `True`. `Ref("a.temp")` resolves to field `temp` of the **last** event bound to alias `a`; unresolved ref → `False`.

- [ ] **Step 1:** Tests (parametrized): numeric ops (`compare(81,">",80)`, string numerics `compare("81",">",80)` is True), float equality tolerance `compare(0.1+0.2,"==",0.3)`, `between` with `[1,5]`, `in` list and substring, `regex`, `contains`, `starts_with`, `ends_with`, `exists` (True when field present and not None), **Review Focus 1**: `evaluate(Cmp(field="t",op=">",value=5), {})`, `{"t": None}`, `{"t": "abc"}` all `False` without raising; `test_ref_to_previous_alias` (`b.temp > a.temp`); `test_and_or_not`.
- [ ] **Step 2:** Run; expect FAIL.
- [ ] **Step 3:** Port semantics of `EnhancedPatternEngine._compare` (flink_job/job.py) into `compare`; implement `evaluate` recursively. Use `re.search`; cache compiled regex with `functools.lru_cache`.
- [ ] **Step 4:** Run; expect PASS. Commit `feat(engine): predicate evaluation`.

### Task 4: v1 → v2 compiler

**Files:** Create `patternstudio/ir/compat_v1.py`; Test `tests/unit/ir/test_compat_v1.py`

**Interfaces:** Consumes the v1 rule dict (fields `id,name,description,severity,enabled,tags,window_type,logic`). Produces:
```python
class UnsupportedV1Rule(ValueError): ...
def compile_v1(rule: dict, key_field: str = "sensor_id") -> Rule
```
Mapping: `simple` → `EventNode(where=…)` (v1 `{type:"AND"|"OR"|"NOT", conditions}` → `And/Or/Not`); `tumbling`/`sliding` → `WindowNode` (`window_seconds*1000` → `size_ms`; `aggregator`→`agg`); `session` → `WindowNode(window=session, gap_ms=session_gap_seconds*1000)`; `sequence` → `SequenceNode(steps=[Step(...relaxed)], within_ms=within_seconds*1000)`; all with `partition_by=[key_field]`, `skip="skip_past_last"`, `time_semantics="processing"`. `join` raises `UnsupportedV1Rule("join: planned for plan 2")`.

- [ ] **Step 1:** Tests: one per type using the examples in `README.md` (simple temp>80, sliding p95 latency, session count>5, sequence view→cart→checkout); `test_combined_logic_maps_to_and_or_not`; `test_join_unsupported`; `test_all_rules_in_persistence_db_compile` (loads `persistence/patterns_db.json`, skips `join`).
- [ ] **Step 2:** Run; expect FAIL. **Step 3:** Implement. **Step 4:** Run; PASS. Commit `feat(ir): compile v1 rules to IR v2`.

### Task 5: Engine core (single events, partitions, rules registry, matches)

**Files:** Create `patternstudio/engine/engine.py`, `patternstudio/engine/match.py`, `patternstudio/engine/clock.py`; Test `tests/unit/engine/test_engine_simple.py`

**Interfaces:** Consumes `Rule`, `evaluate`. Produces:
```python
@dataclass(frozen=True)
class Match: rule_id: str; rule_name: str; severity: str; ts_ms: int; partition_key: tuple; events: dict[str, list[dict]]; details: dict[str, Any]; match_id: str
class Engine:
    def __init__(self, state_ttl_ms: int | None = None) -> None
    def add_rule(self, rule: Rule) -> None          # upsert: replaces rule AND discards its state
    def remove_rule(self, rule_id: str) -> None     # frees all state of the rule
    def on_event(self, event: dict, ts_ms: int, stream: str = "default") -> list[Match]
    def on_watermark(self, ts_ms: int) -> list[Match]
    def snapshot(self) -> dict            # JSON-serializable
    def restore(self, snap: dict) -> None
    stats: dict[str, int]                 # keys: events, matches, late_dropped, evicted_partitions
```
`partition_key` = tuple of `event.get(f)` for `partition_by` fields (events missing a partition field use `None`). `match_id` = sha1 hex of `rule_id|partition_key|ts_ms of bound events` (deterministic). Disabled rules are skipped. `cooldown_ms`: after a match in a partition, further matches within the cooldown are suppressed.

- [ ] **Step 1:** Tests: `test_simple_rule_matches` (temp>80 → 1 match, event bound under alias `"_"` when no alias), `test_no_match`, `test_partitioning_isolated` (two sensors), `test_disabled_rule_skipped`, `test_cooldown_suppresses`, `test_match_id_deterministic` (same input in two engines → same id), `test_upsert_discards_old_state` and `test_remove_rule_frees_state` (**Review Focus 3**, using a sliding-window rule added in Task 6 → mark these two `xfail(strict=False)` now and remove the marker in Task 6), `test_snapshot_restore_roundtrip` (`json.dumps(snapshot)` works; restored engine gives same next match).
- [ ] **Step 2:** Run; expect FAIL. **Step 3:** Implement. Rule dispatch: one compiled "matcher" object per rule behind a small internal protocol `Matcher.on_event(partition_state, event, ts, stream) -> list[Match]` and `Matcher.on_watermark(...)`; Task 5 implements the `EventNode` matcher only. State is `dict[rule_id][partition_key] -> matcher state`. **Step 4:** PASS. Commit `feat(engine): engine core with partitioned single-event rules`.

### Task 6: Windows and aggregations

**Files:** Create `patternstudio/engine/aggregates.py`, `patternstudio/engine/window.py`; Test `tests/unit/engine/test_aggregates.py`, `tests/unit/engine/test_window.py`

**Interfaces:** Produces `def aggregate(name: str, values: list[float], ts_ms: list[int]) -> float` (v1 definitions: `avg,sum,max,min,count,stddev,variance` (0 if <2 values), `p50` median, `p90/p95/p99` linear interpolation as v1 `_percentile`, `rate` = events/sec over first→last timestamp (0 if span 0), `delta` = last−first; new `first,last,distinct_count`). Window matcher plugs into Task 5's `Matcher` protocol; evaluates the aggregate on **every** event and emits a match whenever `op(agg, value)` holds (v1 semantics). Tumbling buckets by `ts - ts % size`; sliding keeps `ts > now - size`; session resets when `ts - last_ts > gap` (v1 semantics). Match `details = {"agg": name, "value": float, "count": n}`.

- [ ] **Step 1:** Tests: one value-check per aggregator (e.g. `aggregate("p95",[1..100],…)==95.05`), `test_tumbling_resets_each_bucket`, `test_sliding_drops_old_events`, `test_session_gap_resets`, `test_window_where_filters_events`, non-numeric values ignored (**Review Focus 1**), and remove the `xfail` markers from Task 5.
- [ ] **Step 2–4:** Run FAIL; implement; run PASS. Commit `feat(engine): windows and aggregations`.

### Task 7: Sequence NFA (contiguity, quantifiers, skip, within)

**Files:** Create `patternstudio/engine/sequence.py`; Test `tests/unit/engine/test_sequence.py`

**Interfaces:** `Matcher` for `SequenceNode` handling `mode="match"` steps (negation is Task 8). Semantics to pin:
- A run starts when an event satisfies step 0; each run keeps `start_ts`, bindings `alias -> list[event]`, current step index and loop count.
- `strict`: the next event in the partition must satisfy the step or the run dies. `relaxed`: non-matching events are skipped; the first matching event advances. `any`: a matching event **forks** (one run advances, one keeps waiting).
- Quantifier `{min,max}` loops on its step (greedy: prefer more; `until` predicate ends the loop); a step with `min=0` is optional. Bindings under an alias accumulate all looped events; `Ref` resolves to the last.
- `within_ms`: a run is discarded when `ts - start_ts > within_ms` (equal is still valid).
- After a match: `no_skip` keeps other runs; `skip_past_last` discards all runs that started at or before the last event of the match; `skip_to_next` discards only runs that started at the same first event.
- Alias default is `step_{i}`. Match `details = {"duration_ms": int}`.

- [ ] **Step 1:** Tests with explicit event lists (`A`,`B`,`C` via `{"t":"A"}`), one per rule: `test_relaxed_skips_noise` (A X B → match), `test_strict_dies_on_noise` (A X B → no match, A B → match), `test_any_forks` (A B B → 2 matches with `no_skip`), `test_quantifier_plus` (A B B B C), `test_quantifier_range_min_max` (`{2,3}`), `test_optional_step`, `test_until_terminates_loop`, `test_within_boundary` (exact `within_ms` ok, +1 ms expired), `test_skip_past_last_vs_no_skip` (A A B → 1 vs 2 matches), `test_skip_to_next`, `test_ref_between_steps` (`b.temp > a.temp`: temps 70,75,80 rising), `test_three_consecutive_rises` (spec example 2).
- [ ] **Step 2–4:** Run FAIL; implement (list of run objects per partition; cap runs per partition at `max_runs=1000` with a `stats["runs_evicted"]` counter); run PASS. Commit `feat(engine): sequence NFA with quantifiers and skip strategies`.

### Task 8: Absence, event time, lateness, TTL

**Files:** Modify `patternstudio/engine/sequence.py`, `engine.py`; Test `tests/unit/engine/test_absence_time.py`

**Interfaces:** A `Step(mode="not")` between two match steps means no such event occurs between them (run dies if it does). A **trailing** `not` step (validated to require `within_ms`) produces a match when `on_watermark(ts)` reaches `start_ts + within_ms` with no such event seen (absence; "order created, no payment in 10 min"). For `time_semantics="event"`, `on_event` ts is event time and the engine tracks a per-engine watermark = max watermark given; events with `ts < watermark - allowed_lateness_ms` are dropped (`stats["late_dropped"]`). For `"processing"`, late check is skipped. `on_watermark` also evicts partitions idle longer than `state_ttl_ms` (`stats["evicted_partitions"]`).

- [ ] **Step 1:** Tests: `test_not_between_steps_kills_run`, `test_trailing_not_fires_on_watermark` (A, watermark before deadline → none, at deadline → 1 match with `details["absent"]==True`), `test_trailing_not_cancelled_by_event`, `test_heartbeat_absent_per_device` (partition_by device, spec example 3), `test_late_event_dropped` and `test_late_within_allowed_lateness_kept` (**Review Focus 2**), `test_out_of_order_event_time_sequence`, `test_idle_partition_evicted` (10 000 distinct keys, watermark beyond TTL → `len(engine._partitions)==0`, **Review Focus 4**), `test_snapshot_keeps_pending_absence`.
- [ ] **Step 2–4:** Run FAIL; implement (deadline min-heap per rule, rebuilt on `restore`); run PASS. Commit `feat(engine): absence, event time, lateness and state TTL`.

### Task 9: AllOf / AnyOf

**Files:** Create `patternstudio/engine/composite.py`; Test `tests/unit/engine/test_composite.py`

**Interfaces:** `AnyOf` matches when any child pattern matches (child matches are re-emitted under the parent rule). `AllOf` matches when every child has matched, in any order, within `within_ms` of the first child match; bindings merged. Children are matched with the same partition key.

- [ ] **Step 1:** Tests: `test_any_of_either`, `test_all_of_any_order`, `test_all_of_within_expired`, `test_nested_sequence_in_all_of`.
- [ ] **Step 2–4:** FAIL; implement by composing Matchers; PASS. Commit `feat(engine): all_of and any_of patterns`.

### Task 10: v1 parity (differential tests)

**Files:** Create `tests/legacy/v1_oracle.py`, `tests/unit/test_v1_parity.py`

**Interfaces:** `v1_oracle.run(rules: list[dict], events: list[dict], key_field="sensor_id") -> list[tuple[str, int]]` returns `(rule_id, ts_ms)` alerts. It loads `flink_job/job.py` (path from `git show v1.0.0:flink_job/job.py` fallback to the working file) with `pyflink.*` replaced by `unittest.mock` modules in `sys.modules`, instantiates `EnhancedPatternEngine(None)`, injects dict-backed fake `buffer_state/session_state/sequence_state` (with `get/put/remove`) **per key**, and calls `_evaluate_pattern(event, rule, ts_ms)` with `ts_ms=int(event["timestamp"]*1000)`.

- [ ] **Step 1:** Write tests: `test_parity_fixed_scenarios` (one scripted stream per v1 type incl. combined AND/OR/NOT) comparing `[(rule_id, ts_ms)]` from the oracle with `Engine` fed through `compile_v1` (events with `timestamp` seconds → `ts_ms=int(ts*1000)`), and `test_parity_random` using Hypothesis: random streams (2–3 sensors, 5–60 events, values 0–100, non-decreasing timestamps) × the rule set from `tests/benchmarks/static_rules_250.json` (first 20) + hand-written sliding/session/sequence rules.
- [ ] **Step 2:** Run; investigate each mismatch. A mismatch is either a v2 bug (fix) or a documented v1 quirk: record accepted deviations in `docs/v1-compat-notes.md` and encode them as explicit `xfail(reason=...)` cases. Do not weaken assertions to pass.
- [ ] **Step 3:** Run `pytest tests/unit -v`; expect PASS (with documented xfails only). Commit `test: v1 differential parity`.

### Task 11: Embedded benchmark and decision gate

**Files:** Create `tests/benchmarks/engine_bench.py`, `tests/benchmarks/results/.gitkeep`, `docs/decisions/2026-engine-benchmark.md`; Test `tests/unit/test_bench_smoke.py`

**Interfaces:** `engine_bench.py` CLI: `python tests/benchmarks/engine_bench.py --rules 10,50,100,250 --events 10000 --out tests/benchmarks/results/engine_bench.csv`. Scenarios: (a) simple-only rules from `static_rules_250.json` (same workload as the 1.0 paper benchmark, 10 000 events, 20 sensors); (b) mixed: 50% simple, 20% sliding, 20% sequence, 10% absence. Metrics per scenario: events/s (single thread), p50/p95/p99 per-`on_event` latency µs, peak RSS MB, state entries after run. Also measures the v1 oracle (Task 10) on scenario (a) in the same process for a like-for-like baseline. Prints a table and writes CSV.

- [ ] **Step 1:** Smoke test `test_bench_smoke`: runs `engine_bench.main(["--rules","5","--events","200","--out",tmp])` and asserts the CSV has the expected columns and `events_per_s > 0`.
- [ ] **Step 2:** Implement; run smoke test (PASS).
- [ ] **Step 3:** Run the full benchmark and save the CSV. Fill `docs/decisions/2026-engine-benchmark.md` with: environment, results table, comparison with the 1.0 Flink numbers in `tests/benchmarks/benchmark_results_paper.csv` (state clearly that the Flink numbers include Kafka and network), and the **gate**: if scenario (a) at 250 rules is below 5 000 events/s per core, or more than 2× slower than the v1 oracle, the next plan starts with rule indexing (by field/stream) or a native core before building the runtime; otherwise proceed to the runtime plan.
- [ ] **Step 4:** Commit `bench: embedded engine benchmark and decision notes`. Report results to the author; they decide the next plan.

---

## Self-review
- Spec coverage: 5.2 IR (T2; joins/tables deferred to plan 2, stated), 5.3 engine (T5–T9), v1 compile + parity (T4, T10), testing 5.7 (T1, T10, property tests), benchmarks (T11). Runtime 5.4, API 5.4b, NL 5.5, platform 5.6, publishing deferred to later plans.
- Types: `Rule`, `Step`, `Match`, `Engine` signatures used consistently across tasks; `Matcher` protocol introduced in T5 and implemented in T6–T9.
- Proportion: code blocks limited to interfaces; behaviors pinned by named tests.

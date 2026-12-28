# PatternStudio 2.0 — Design

Status: draft for approval. Date: 2026-12-13. Baseline: tag `v1.0.0` (the version described in the published paper).

## 1. Intent and why

PatternStudio 1.0 lets a non-expert describe a situation in natural language (or via a wizard), validates it into a JSON rule, and hot-deploys it into a running Apache Flink job without restart (1.0). The author likes this UX and does **not** want to change it.

What 1.0 lacks is expressiveness. It supports six fixed rule shapes (simple, tumbling, sliding, session, join, sequence) evaluated by a hand-written evaluator inside the Flink function. Commercial CEP engines (Esper, Siddhi, Flink CEP) let users describe far richer situations. 2.0 keeps the UX and extends what can be said, so that "describe it in plain language, get a deployed rule" holds for situations comparable to those engines, and the repo can be published as a usable open-source tool with tests, docs and releases.

Success = a user can write, in natural language or the wizard, situations such as:
- "A login failure repeated 3 or more times, followed by a success within 5 minutes, per user, with no MFA event in between."
- "Temperature rises 3 consecutive readings, then pressure exceeds 2 bar within 60 s."
- "No heartbeat from a device for 30 s after it was last seen."
- "Order created but no payment within 10 minutes" (absence).
- "Average of orders per customer over 1 h above 3× that customer's 24 h average."
- Correlate stream A with stream B and a reference table (e.g. device → threshold).

and get a correct alert, with a human-readable explanation of what rule was understood.

## 2. Goals, non-goals, anti-goals

Goals
- Composable rule language (IR v2) covering the CEP feature set in section 4.
- Pure-Python engine core, fully unit-testable, with deterministic time for tests.
- **No Flink.** Own lightweight runtime that keeps what Flink was used for in 1.0: horizontal distribution and hot deploy of rules.
- **API-first**: everything the UI does is available through a documented REST API (and a Python library), so PatternStudio can be embedded as the CEP engine of other products.
- NL → IR v2 with validation and NL back-explanation; wizard and UI extended to the new constructs.
- v1 rules keep working unchanged (compiled to v2).
- Publishable: pytest suite, CI, docs, examples, packaging, LICENSE, releases.

Non-goals
- Not a new query language to replace NL. A textual DSL is optional later (v2.x), not required for 2.0.
- No SQL / `MATCH_RECOGNIZE` compilation (breaks hot deploy).
- No multi-tenant SaaS, no exactly-once guarantees (at-least-once with deduplicable match ids).
- No beating Esper / Flink CEP on raw throughput; target is "good enough on edge/near-edge", measured.

Anti-goals (would be a failure even if it works)
- The simple cases (one threshold, one window) become harder to create than in 1.0.
- The engine only works inside a heavy cluster runtime (untestable, unusable standalone or embedded).
- Breaking existing v1 rules or the existing API contracts without a migration path.

## 3. Constraints
- Keep: FastAPI control plane, Kafka bus, Bootstrap/vanilla-JS frontend, Docker Compose deployment (single node and multi-node).
- Drop: Apache Flink / PyFlink (1.0 stays available at tag `v1.0.0`; the published paper describes 1.0 only).
- Engine is Python; performance measured against the 1.0 benchmarks in `tests/benchmarks`. A native (e.g. Rust) core behind the same engine interface is a possible later optimization, not part of 2.0.
- LLM provider stays pluggable (currently Gemini; benchmarks already compare other models).
- Repo docs in English with Spanish README kept.

## 4. Approaches considered

- **A. Extend current JSON and evaluator in place.** Cheapest, no breakage; but each new capability is a bespoke case, combinations explode, and logic stays welded to the runtime (untestable).
- **B. New composable IR v2 + decoupled NFA engine (chosen).** Pattern algebra, engine as library with its own light runtime, v1 compiled to v2. More work; only option that reaches commercial-engine expressiveness maintainably and yields a reusable, testable library.
- **C. Compile to Flink CEP / `MATCH_RECOGNIZE`.** Reuses Flink's engine, but PyFlink lacks a CEP API and SQL jobs are static, so it breaks hot deploy. Rejected.

Chosen by the author: B. Release flow: current state is frozen as `v1.0.0`; all new work targets `v2.0.0`.

Runtime sub-decision (author: Flink was only there for distribution and hot deploy; drop it if the same can be done lighter): **no Flink in 2.0**. Rejected alternatives: keep Flink as sole runtime (heavy, JVM + Python bridge bottleneck, hostile to "simple to use"); pluggable Flink adapter (two runtimes to maintain for no stated need).

## 5. Design (B)

### 5.1 Layout
```
patternstudio/            # installable package (pyproject)
  ir/                     # IR v2 models (Pydantic), JSON Schema export, v1->v2 compiler, validator
  engine/                 # pure-Python CEP core (no runtime/Kafka imports)
  runtime/                # worker: Kafka/HTTP ingestion, partition ownership, state store, timers, alert sinks
  nl/                     # NL->IR prompt, provider adapters, back-explanation
api/                      # FastAPI control plane + ingestion (uses patternstudio.ir / nl)
sdk/                      # thin Python client for the REST API
frontend/                 # UI (wizard + new constructs)
tests/unit, tests/integration, tests/benchmarks
docs/, examples/
```

### 5.2 IR v2 (versioned: `"ir_version": 2`)
A rule = metadata + `pattern` tree + optional `partition_by`, `within`, `having`, `output`.

Pattern nodes (composable):
- `event`: stream, alias, predicate (field comparisons, AND/OR/NOT, regex, in, between, null checks, arithmetic and references to earlier aliases, e.g. `b.temp > a.temp`).
- `sequence`: ordered steps with contiguity per step: `strict` (next), `relaxed` (followed-by), `any` (non-deterministic followed-by).
- `quantifier` on a step: `{min,max}`, `+`, `*`, `?`, greedy/reluctant, `until` condition.
- `not`: absence of an event between two steps or within a time bound.
- `absent`: no event matching X for T after trigger (timer-based).
- `and` / `or` of sub-patterns (any order / either).
- `window`: tumbling, sliding, session, count-based; aggregations over it (existing set + `first`, `last`, `distinct_count`, `ratio`, `trend`) with `having`.
- `join`: stream-stream interval join, stream-table enrichment against reference tables.
- Cross-rule: pattern outputs may feed a named derived stream (rule chaining) — stretch goal inside 2.0.

Rule-level: `partition_by` (one or many fields), `within` (global time bound), `time_semantics` (`processing` | `event` with `allowed_lateness`), `output` (alert template with captured aliases and computed fields), `cooldown` / dedup.

v1 `window_type` rules are accepted and compiled to v2 by `ir.compile_v1()`; round-trip tests keep behavior identical (verified against v1 benchmark rules and the NL gold set).

### 5.3 Engine
- Pattern → NFA compilation (SASE / Flink-CEP style) with per-partition runs; match buffers with skip strategies (`no_skip`, `skip_past_last`, `skip_to_next`).
- Time abstraction (`Clock`) with explicit watermarks; processing- and event-time supported; late events dropped or side-output.
- Bounded state: per-rule and per-partition TTL, run limits, eviction metrics. Replaces the no-op `_cleanup_rule_state`.
- Serializable state (JSON/pickle-safe snapshot) so the runtime can snapshot and restore it.
- API: `Engine.add_rule(rule)`, `remove_rule(id)`, `on_event(stream, event, ts) -> [Match]`, `on_watermark(ts) -> [Match]`.

### 5.4 Runtime (replaces Flink)
One process type, `worker`, run as one or many instances (same image):
- **Distribution**: events are keyed by `partition_by` and consumed from a Kafka topic through a consumer group; Kafka partitions are the unit of distribution, so adding workers scales out and rebalances automatically. Single-node = one worker.
- **Hot deploy**: rules live in a compacted `rules` topic; every worker consumes it from the beginning and applies upserts/deletes without restart (same semantics as the 1.0 broadcast state). The API writes to it; the API database is the source of truth and re-publishes on startup.
- **State and recovery**: per-partition engine state in an embedded store; periodic snapshots plus Kafka offset commit after the snapshot give at-least-once recovery; matches carry a deterministic id so downstream can deduplicate. Exactly-once is a non-goal.
- **Timers**: a per-worker timer wheel drives `absent`, `within`, session close and state TTL, driven by processing time or by watermarks (event time).
- **Sources**: Kafka (default), HTTP/WebSocket ingestion endpoint, MQTT later. **Sinks**: Kafka alerts topic, webhook, SSE/WebSocket to the UI.
- **Embedded mode**: `from patternstudio import Engine` runs the same core in-process with no Kafka, for tests and for apps that embed it.

**Status after Plan 3** (details: `docs/runtime.md`, `docs/decisions/2026-runtime-throughput.md`):
- **Delivered**: distribution (one worker type, consumer groups, eager rebalance), hot deploy through the compacted rules topic (version = topic offset), snapshots plus offset commit (flush, save, commit) with recovery, timers driven by processing-time or event-time watermarks, Kafka source/rule feed/sink, and the embedded in-memory mode.
- **Decision, snapshot per partition**: one `Engine` per assigned partition, one snapshot per `(topic, partition)` holding `next_offset`, engine state, rule versions and watermark; a rebalance moves state by snapshot and offset, never by key migration. Workers share one state directory.
- **Limit, co-partitioning**: the worker does not repartition; a rule is only correct if the producer keys events by a non-empty subset of its `partition_by` (or by one constant key). Not detected by the worker; the API's Kafka mode refuses rules that break it.
- **Not delivered**: exactly-once (non-goal), repartitioning, MQTT; the HTTP/WebSocket source and the webhook/SSE sinks are left for the API plan.
- **Verified once, not soaked**: the integration test, compose stack and image build passed one smoke run against a single real broker (2026-12-24); fault injection, sustained load and the risks listed in `docs/runtime.md` remain unchecked.

### 5.4b API-first
- REST (OpenAPI generated from the Pydantic models): rules CRUD with versions, enable/disable, validate, explain (IR → NL), `ai-generate` (NL → IR), dry-run/replay against sample events, event ingestion (single and batch), alert query/stream, streams/schemas/reference tables, health and metrics.
- The UI is just a client of this API; no UI-only functionality.
- API versioned under `/v2`; v1 rule payloads are accepted and compiled.
- Auth by API token; Python SDK in `sdk/`.

**Status after Plan 4** (details, limits and what was not verified: `docs/api.md`; contract: `docs/api/openapi.json`):
- **Delivered**: rules CRUD with versions and restore, enable/disable, validate, explain (EN/ES), dry-run in a child process, HTTP event ingestion (single and batch), alert query, SSE stream and webhooks, stream registry (validation warnings only), token auth, `ai-generate` with a minimal prompt, a validation loop and a rate limit, health, metrics, JSON access log, OpenAPI document, Python SDK, examples.
- **Decision, location**: the code is in `patternstudio/api` and `patternstudio/sdk` (extras `api` and `sdk`), not in top-level `api/` and `sdk/` as sketched in 5.1. The v1 `api/main.py` stays until the frontend moves.
- **Decision, two backends**: embedded (engine in the API process) and Kafka (Plan 3 workers) behind one protocol. One API process per rule database file.
- **Limit**: the alert buffer and the webhook registry are in memory, per API instance.
- **Limit, regexes**: the safety check is a heuristic; the residual risk is described in `docs/api.md`.
- **Not delivered**: reference tables and joins, WebSocket ingestion, NL prompt work and gold set, UI on `/v2`, per-rule permissions, tenants.
- **Not verified**: the Kafka integration test and the compose stack passed once, before the last changes to the Kafka backend, and were not run again; no load, multi-instance or real-model test.

### 5.5 NL layer
- Prompt/grammar targets IR v2; output validated by Pydantic + semantic checks (aliases defined, windows positive, referenced fields exist if a schema is registered).
- Back-explanation: IR → short NL; shown in the UI so the user confirms intent before deploy.
- Evaluate with the existing gold-set harness (extended with v2 cases); report exact/structural match.
- Provider adapters (Gemini default; OpenAI-compatible endpoint for others/local).

### 5.6 Platform items (priority order inside 2.0)
1. Schemas / named streams registry, and reference tables.
2. Dry-run / replay endpoint: test a rule against sample or recorded events before deploying.
3. Rule versioning and enable/disable; persistence abstraction (JSON → optional SQLite).
4. API auth (token), rate limit on `/ai-generate`.
5. Metrics (Prometheus endpoint) and structured logs.
6. Additional sink/source connectors (HTTP/webhook sink, MQTT source); Kafka stays default.
7. Frontend: wizard blocks for sequence-with-quantifiers, absence, partitioning; visual rule preview.

### 5.7 Testing and publishing
- Unit tests for IR validation, v1 compilation, every pattern construct and skip strategy, time/watermark behavior, state TTL. Property-based tests (Hypothesis) for operator semantics.
- Differential tests: engine results vs hand-written expected matches; v1 evaluator vs v2-compiled behavior.
- Integration tests: Docker Compose stack with Kafka + 2-3 workers (marked, run in CI nightly), API contract tests.
- Benchmarks in `tests/benchmarks` re-run for v2 to document the cost of generality vs 1.0.
- CI (GitHub Actions): lint, type check, unit tests, build; release workflow tags and publishes.
- Docs: README (EN/ES), IR reference generated from the models, cookbook of NL examples → rules, architecture, upgrade guide v1→v2. Examples folder with runnable scenarios.

## 6. Delivery plan (high level, detailed plan comes next)
- M0: v1.0.0 frozen (done locally: tag `v1.0.0`; not pushed).
- M1: package skeleton, IR v2 models, v1 compiler, test infrastructure, CI.
- M2: engine core: predicates, sequence, quantifiers, within, partitioning, aggregations/windows.
- M3: absence/not, and/or, skip strategies, event time + watermarks, state TTL.
- M4: worker runtime (Kafka consumer groups, rules topic, state store + snapshots, timers, sinks); v1 parity verified against the 1.0 benchmark rule sets; multi-worker test; benchmarks vs 1.0.
- M5: NL layer v2 + back-explanation + gold set; `/v2` API, SDK, dry-run, ingestion endpoints.
  - *Partly done (Plan 4)*: `/v2` API, SDK, dry-run, ingestion, back-explanation and a minimal `ai-generate`. Remaining: the NL prompt work, the gold set and the step where the user confirms the explanation.
- M6: joins/reference tables, schemas, frontend, auth, metrics, connectors.
  - *Partly done (Plan 4)*: token auth, API metrics, stream registry (warnings only), webhook and SSE alerts. Remaining: the v2 frontend, joins/reference tables, MQTT.
- M7: docs, examples, release `v2.0.0`, public GitHub repo.

## 7. Left to the builder
Exact IR field names and Pydantic modeling; NFA data structures; embedded state store (SQLite vs RocksDB) and snapshot format; choice of lint/type tools (suggest ruff + mypy); packaging backend; how to represent aliases in the UI; which stretch items (rule chaining, SQLite) fit in 2.0.

## 8. Calls made by the assistant (not yet agreed with the author)
- Docs in English; `tests/benchmarks` for the former `paper_tests`.
- MIT license with author "Jesus Rosa" (README already claimed MIT).
- Package name `patternstudio`; optional DSL deferred.
- Flink removed from 2.0; at-least-once (not exactly-once) recovery; compacted Kafka topic for rule distribution.
- Hypothesis for property tests; GitHub Actions for CI.
- `.env`-like files with API keys excluded; templates `env.*.example` committed.

## 9. Known limitations / follow-ups (engine, from Plan 1 Task 8)
- **No event-time reorder buffer.** Event-time rules match in arrival order. `allowed_lateness` only decides which events are dropped; it does not reorder them. So a true `A(1000) -> B(2000)` that arrives as `B, A` is missed. The fix is a per-rule buffer that releases events sorted by ts as the watermark passes; it is deferred to a later plan. The current behaviour is pinned by `test_event_time_out_of_order_arrival_is_not_reordered_known_limitation`.
- **`not` after a loop closes the gap at the loop minimum.** In `A, B+, not X, C`, the gap opens as soon as B's `min` is met, and later loop iterations do not reopen it. So `A B X B C` does not match.
- **Absence fires at deadline + allowed lateness.** In event-time rules, an absence (or a `within` expiry) is resolved when the watermark reaches `start_ts + within_ms + allowed_lateness_ms`. The match still carries `ts_ms = start_ts + within_ms`. Alerts are therefore delayed by the lateness allowance.
- **Time-driven work is O(state).** The TTL pass is O(slots) per watermark, and a sequence's `next_deadline` is O(runs) per call. A timer wheel or an idle-ordered index is a later optimization.

### 9.1 Must decide at the start of Plan 2 (runtime/API), from the final Plan 1 review

These were found by the final whole-branch review of Plan 1. They are recorded here, not fixed, because the right fix depends on the runtime's event identity and ingestion design.

- **Deeply nested event payloads break `snapshot()`.** An event whose payload nests more than about 500 levels (e.g. `{"k":"x","t":"A","p":[[[...]]]}` with 600 levels of `[`) is accepted by `on_event`, but while a sequence run (or `all_of` memory) holding it lives, `Engine.snapshot()` raises `RecursionError` from `copy.deepcopy` (`sequence.py` `snapshot_state`, `composite.py` `snapshot_state`). Snapshots stay broken until that run ends or is evicted. Proposed direction: cap nesting depth at ingestion in the runtime (reject or truncate payloads deeper than a fixed limit, well below the recursion limit), so the engine never stores them.
- **`match_id` collisions and type-sensitivity.** `make_match_id` hashes `rule_id | repr(partition_key) | sorted bound-event ts`. Two distinct events of the same partition in the same millisecond that both match a single-event rule get the **same** `match_id` (downstream dedup would drop one alert). Conversely `{"k": 1}` and `{"k": 1.0}` are the same partition but give **different** ids (`repr`). Proposed direction: include a per-event identity in the id (source offset / sequence number assigned by the runtime, or a stable hash of the bound events), and normalise `1` vs `1.0` (and `True`) in partition keys before hashing.
  **Resolved (Plan 2 Task 6).** `Engine.on_event(event, ts_ms, stream="default", event_id=None)` takes an optional per-event id (`str` or `int`); `Match.event_ids` holds the id of every bound event (`None` where none was given), flattened in `event_ts` order, and sequence runs / `all_of` memory keep the ids of their bound events through `snapshot`/`restore` (snapshots taken before Task 6, without ids, still restore: their ids are `None`). `match_id` = sha1 of `rule_id|canonical partition key|ids`, where `ids` are the event ids when **all** bound events have one (sorted by their JSON text, so `1` and `"1"` differ), otherwise the sorted bound-event timestamps as before. **Decision:** without `event_id`, same-millisecond events of one partition still collide; callers that need dedup must pass `event_id` (e.g. a Kafka `topic:partition:offset`). The id is deterministic across processes (no `hash()`/`id()`) and is computed lazily on first read of `Match.match_id` (then cached; `Match` is frozen but only shallowly immutable, and `match_id` is not a dataclass field, so `asdict()` omits it). Since the Plan 2 final fix wave `on_event` rejects an `event_id` that is not `None`/`str`/`int` (`bool` included) with `TypeError`. For calls without `event_id` and keys without integral floats, ids are unchanged from Plan 1 (pinned by `test_without_event_id_behaviour_unchanged`).
  **`1` vs `1.0` resolved (Plan 2 Task 6):** the partition key is canonicalised before hashing (integral floats become ints, also `-0.0` -> `0`), so `{"k": 1}` and `{"k": 1.0}` give the same `match_id`; this changes the id only for matches whose key holds an integral float. `True` is **not** folded into `1` (kept to leave existing ids of boolean keys unchanged), so `True` and `1` share a partition but still give different ids; this stays with the type-tagged key decision of the "Partition-key collisions" item below.
- **Regex in rules is unbounded.** `op: "regex"` patterns are compiled and executed by Python's backtracking `re` with no limit: `^(a+)+$` on a 25-character input (`"a"*24 + "b"`) takes about 0.69 s per evaluation, per rule, per event. Mitigation is required before the NL layer generates rules: a timeout per evaluation, or a linear-time regex engine (e.g. RE2), or a validation-time pattern check.
- **Restore: order of same-deadline partitions (pre-existing since Plan 1).** `restore` rebuilds each rule's deadline heap with tie-break ticks in the snapshot's partition (dict) order, while the live engine's ticks follow the order in which deadlines were armed. Partitions whose deadlines fire at the **same** time may therefore be emitted by `on_watermark` in a different order after a restore than without it (same matches, different list order). Callers must not rely on the order of matches with equal deadlines across a restore.
- **Restore: `True`/`1` partition keys (pre-existing since Plan 1; next to "Partition-key collisions").** Because `True`, `1` (and `1.0`) are one partition, a slot is stored under whichever of these values arrived first, and matches emitted from the slot itself (e.g. at a deadline) carry that stored value, while event-driven matches carry the value of the current event. The Plan 2 final review reported that after a snapshot/restore such a key can be represented as the other value, changing `partition_key` and therefore `match_id` (`True` and `1` hash differently, see the `match_id` item). A plain JSON round trip of a single window slot keeps the stored value, so the trigger is not that. It is reproducible with a sequence rule (`A`, then `not X`, `within=1000`, `cooldown_ms=500`, `partition_by k`): event `A` with `k=True` at ts=100, `on_watermark(1200)` (slot stays under `(True,)`), event `A` with `k=1` at ts=2000, snapshot, restore, `on_watermark(3100)`. The live engine emits `(1,)` because deadline matches carry the key stored in the heap entry (the event that last armed it), while `_build_restore` re-arms with the slot's dict key and emits `(True,)`. Treat `partition_key`/`match_id` of `True`/`1`/`1.0` partitions as not guaranteed stable across restore until the type-tagged canonical key decision below is made.
- **Partition-key collisions.** Keys use Python equality: `True`, `1` and `1.0` share one partition, and a list `[1]` shares the partition of the string `"[1]"` (lists become their JSON text). A sequence can therefore complete across what the user sees as two different keys. Decide on a type-tagged canonical key.
- **Cooldown-only slots are never released without a TTL.** A slot kept only for cooldown memory (`cooldown_ms > 0`, stateless rule) is dropped only by the TTL pass; with `state_ttl_ms=None` (the default) every distinct key ever matched stays forever (10 000 keys -> 10 000 slots even after the watermark passed every cooldown). Either release slots whose cooldown has expired on the watermark, or require a TTL in the runtime.
  **Resolved (2.0.1):** the engine drops a slot without a deadline once its windows and its cooldown are over.
- **`session` window history is unbounded while the gap is never exceeded.** A session that keeps receiving events within `gap_ms` keeps every event in its history. Decide on a max-session-length or max-history cap.
- **Caller contract: event shape and timestamps.** The engine assumes `event` is a `dict` and `ts_ms` an `int`. A non-dict event makes `on_event` raise (`AttributeError` from partition-key extraction, which is outside the per-rule error isolation); `ts_ms=None` is accepted and yields matches with `ts_ms=None`; an int partition value with more than 4 300 digits (possible only from non-JSON sources) makes `match_id` (`repr`) raise (since Plan 2 Task 6 on the first read of `Match.match_id`, not in `on_event`). The runtime must validate event shape, timestamp type and value sizes at ingestion.
- **NaN / inf break strict JSON stores.** A NaN or inf partition-key value (e.g. parsed from `{"k": NaN}`) is stored as-is, and `snapshot()` is then not strict JSON (`json.dumps(..., allow_nan=False)` fails); (NaN keys only share a partition when they are the same float object, as with `json.loads`, which reuses one NaN constant.) Window aggregates no longer emit non-finite values (fixed in the final review), but keys are not normalised. Decide whether the runtime rejects or normalises non-finite numbers.
- **Rules are mutable and stored by reference.** `Engine.add_rule` keeps the caller's pydantic `Rule` object; mutating it afterwards (e.g. `rule.enabled = False`, `rule.cooldown_ms = ...`) changes the running rule without validation or state reset. Plan 2 should either copy the rule in the engine or make the IR models frozen.
  *Plan 2 Task 3:* `enabled` (and `partition_by`, `time_semantics`, `allowed_lateness_ms`, the stateless/cooldown choice) are now read at `add_rule` time into the dispatch table, so mutating them later has no effect; disable with `add_rule(rule.model_copy(update={"enabled": False}))`. Other fields (e.g. `name`) are still read by reference, and a non-zero `cooldown_ms` set by mutation is only read for rules that were already stateful at `add_rule`. `snapshot()` serializes the mutated `Rule`, so an engine restored from it then differs from the live one.
- **Deferred from the Plan 2 final review (not fixed in Plan 2):**
  - *Freeze `Match.event_ts`.* `Match` is a frozen dataclass but `events`, `details` and `event_ts` are mutable dicts; mutating `event_ts` before the first read of `match_id` changes the (lazily computed) id. Freeze it (tuples / read-only mapping) or compute the id input eagerly when the runtime is built.
  - *`EventMatcher.on_event` duplicates `match_stateless`.* The stateful-path `on_event` of the single-event matcher repeats the body of `match_stateless` (used by the stateless fast path); factor it so the two cannot drift.
  - *Matcher errors look like missing matches.* A rule whose matcher raises only increments `stats["rule_errors"]` and yields no match, which downstream is indistinguishable from "no alert". The runtime must export and alert on `rule_errors` (per rule, ideally); consider a strict/debug engine flag that re-raises instead of isolating.
  - *A slot whose `on_watermark` keeps raising is re-armed forever.* After a failing `matcher.on_watermark` the slot is settled and its deadline re-armed, so it fails again on every later watermark (one `rule_errors` per watermark, forever). Plan 3: quarantine (drop or park) a slot after N consecutive failures and report it.

### 9.2 Closed or carried out of Plan 3 (runtime)
- **Closed in Plan 3:** a failing slot is no longer re-armed forever (quarantine after repeated failures), the engine has a strict flag (`WorkerConfig.strict`), and the runtime exports `rule_errors` and the quarantine counters (`docs/runtime.md`, Metrics). Event shape, timestamp type and JSON nesting depth are validated at ingestion (`runtime/decode.py`), which closes the nesting-depth item for runtime-fed events.
- **Open, processing-time determinism:** the default processing-time watermark follows the wall clock, so the match set of a replay can differ from the original and event-time rules are unsafe under it (the worker warns and counts `semantics_mismatch`). Also open: holding the processing-time watermark while the worker lags.
- **Open, same-deadline firing order after restore** (see the restore item in 9.1): not addressed; callers must not rely on the order of equal-deadline matches across a restore.
- **Open, `match_id` cost:** with ids read through `DedupSink` and snapshots every 1 000 events, a2@250 sustains 19 207 ev/s (gate 10 000, passes) but a@250 sustains 1 395 ev/s (gate 2 000, fails; 2 405 without id reads). Follow-up "per-match emission cost" (cheaper versioned id, cheaper emission and dedup) is defined in `docs/decisions/2026-runtime-throughput.md`; no id value changed in Plan 3.
- **Open, real-Kafka verification:** one smoke run passed (2026-12-24); no repeats, soak or broker faults. Still unchecked: the risks (seek in the assignment callback, `on_lost`, `max.poll.interval.ms`, forced eager assignor) are listed in `docs/runtime.md`.
- **Left for the API plan:** HTTP/WebSocket ingestion source, webhook and SSE sinks.
- **Still open, unchanged:** regex ReDoS, partition-key canonicalisation of `True`/`1`, event-time reorder buffer.

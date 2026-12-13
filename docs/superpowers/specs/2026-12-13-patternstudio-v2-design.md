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

### 5.4b API-first
- REST (OpenAPI generated from the Pydantic models): rules CRUD with versions, enable/disable, validate, explain (IR → NL), `ai-generate` (NL → IR), dry-run/replay against sample events, event ingestion (single and batch), alert query/stream, streams/schemas/reference tables, health and metrics.
- The UI is just a client of this API; no UI-only functionality.
- API versioned under `/v2`; v1 rule payloads are accepted and compiled.
- Auth by API token; Python SDK in `sdk/`.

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
- M6: joins/reference tables, schemas, frontend, auth, metrics, connectors.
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

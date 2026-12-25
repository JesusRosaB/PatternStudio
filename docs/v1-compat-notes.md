# v1 compatibility notes

PatternStudio 2.0 runs v1 rule dicts through `patternstudio.ir.compat_v1.compile_v1` and the
v2 `Engine`. `tests/unit/test_v1_parity.py` compares the alerts `(rule_id, ts_ms)` with the
**real** v1 evaluator (`flink_job/job.py` at tag `v1.0.0`, run without Flink by
`tests/legacy/v1_oracle.py`): fixed scenarios per v1 rule type and a Hypothesis property over
random multi-sensor streams.

Everything not listed here is expected to match v1 exactly. Each accepted deviation below except D8
is pinned by a strict xfail test (`test_deviation_*`), so if v2 ever starts to match v1 on it the
suite fails and this page must be updated; `test_deviation_pins_exact_outputs` also pins the
exact v2 output for D1, D3, D4, D5 and D7.

## Accepted deviations

### D1. Sequence `within` is tracked per run, not per rule cursor

- **v1:** one cursor per rule and key. The cursor's `start_ts` is the first matching event.
  When an event arrives more than `within` after it, the cursor is reset and the same event is
  re-evaluated against step 0 only. Events matching step 0 while the cursor waits are ignored.
- **v2:** one run per start event (NFA, `skip_past_last`). Each run has its own `start_ts`, so
  a later start can still complete after the earliest run expired.
- **Why:** this is the standard CEP semantic (Flink CEP, SASE). The v1 behaviour misses real
  occurrences of the pattern that fit inside the window.
- **Example:** steps `action == A`, `action == B`, `within 10 s`. Stream `A@0, A@8, B@11`:
  v1 emits nothing; v2 emits at 11 s (A@8 -> B@11).
- **Scope:** only after a v1 cursor timeout. With no timeout, the earliest v2 run is exactly
  the v1 cursor (relaxed steps advance greedily), so the alerts are identical.
- **Tests:** `test_deviation_sequence_within_per_run` (strict xfail) and
  `test_deviation_pins_exact_outputs` (v1 `[]`, v2 alerts at 11 s). In `test_parity_random`,
  rule `seq_long` (within 3600 s, longer than any generated stream) is compared exactly with
  v1; rule `seq_short` (within 15 s) is compared exactly with v1 per partition up to the first
  v1 cursor timeout. For both rules, v2 must also equal a brute-force reference model of the
  per-run semantics over the whole stream (`seq_reference`), and that model must equal v1
  wherever v1 had no timeout, so the part after a timeout is still checked.

### D2. Empty `AND` / `OR` / `NOT` conditions are rejected

- **v1:** `AND []` is always true (`all([])`), `OR []` and `NOT []` are always false.
- **v2:** `compile_v1` raises `UnsupportedV1Rule` ("AND without conditions", ...).
- **Why:** an `AND []` rule fires on every event of every key, which is never intended; the v1
  API does not prevent it. Rejecting it at compile time is safer than reproducing it.
- **Example:** `{"type": "AND", "conditions": []}` with any event: v1 alerts, v2 refuses the
  rule.
- **Tests:** `test_deviation_empty_combined_conditions[AND|OR|NOT]`; random rules never use
  empty conditions.

### D3. Non-finite values (`"nan"`, `"inf"`) are ignored by windows

- **v1:** history stores `str(value)` and any `float()`-parsable string counts, including
  `"nan"`, `"inf"`, `"-inf"`, so they enter `count`, `avg`, `max`...
- **v2:** a value is numeric only if `float(str(value))` is finite. Non-finite values are
  recorded for `rate` like other non-numeric values but do not feed aggregates.
- **Why:** keeps window state JSON-safe (snapshots) and avoids aggregates poisoned by `nan`.
- **Example:** sliding `count >= 2` over 60 s, stream `10@0, "nan"@1, "inf"@2`: v1 alerts at 1 s
  and 2 s; v2 never (count is 1).
- **Tests:** `test_deviation_non_finite_window_values`; the random generator draws no
  non-finite strings.

### D4. Tumbling windows forget old buckets

- **v1:** one buffer entry per bucket, kept forever, so an out-of-order event can join any old
  bucket.
- **v2:** keeps the buckets from the older to the newer of the last two events. An event of any other
  bucket opens a fresh one. This is about rules in processing time, which is what `compile_v1`
  produces; an event-time rule keeps every bucket that an event accepted by its
  `allowed_lateness_ms` can still fall in.
- **Why:** v1 state grows without bound per key. Only out-of-order input is affected.
- **Example:** tumbling 10 s, `sum >= 10`, stream `5@0, 1@25, 1@26, 5@3`: v1 alerts at 3 s (bucket
  0 holds 5 + 5); v2 does not.
- **Tests:** `test_deviation_tumbling_out_of_order_older_bucket`; random timestamps are
  non-decreasing.

### D5. v1 never expires a sequence or session started at timestamp 0

- **v1:** the timeout check is `if seq['start_ts'] and ...`, so a cursor started at
  `ts_ms == 0` (epoch 0) never times out. Sessions have the same check on their last event.
- **v2:** `within` applies to every run, and the gap to every session.
- **Why:** v1 bug (falsy zero). Real event timestamps are not 0.
- **Example:** `A@0 s, B@100 s`, within 10 s: v1 alerts at 100 s; v2 does not.
- **Tests:** `test_deviation_sequence_started_at_epoch_zero` and, for sessions,
  `test_deviation_pins_exact_outputs`; random streams start at `1_700_000_000 s`.

### D6. Unknown v1 operators and aggregators are refused

- **v1:** an operator `_compare` does not know (`exists`, `~~`, ...) evaluates to false, and
  an aggregator `_calculate_aggregation` does not know (`first`, `last`, `distinct_count`, ...)
  evaluates to 0, which is then compared. So such rules can alert: `first < 50`, `last <= 10`
  and `distinct_count == 0` alert on every event, and `NOT [value exists]` is always true.
- **v2:** `compile_v1` raises `UnsupportedV1Rule` for any operator outside the v1 set
  (`> < >= <= == != between regex in contains starts_with ends_with`) and any aggregator outside
  the v1 set (`avg sum max min count stddev variance p50 p90 p95 p99 rate delta`). The v2-only
  operator `exists` and aggregators `first`, `last`, `distinct_count` are refused too, rather
  than compiled to their (different) v2 meaning.
- **Why:** these rules cannot be created through the v1 API (its `Operator` / `Aggregator`
  enums reject them), and their v1 behaviour is an accident of fall-through code.
- **Example:** sliding 10 s `first < 50`, stream `60@0, 70@1`: v1 alerts at 0 s and 1 s; v2
  refuses the rule.
- **Tests:** `test_deviation_non_v1_operator_or_aggregator[...]` (asserts the v1 alerts from
  the oracle, then expects `UnsupportedV1Rule`); `test_invalid_v1_shapes_raise` in
  `tests/unit/ir/test_compat_v1.py`. Random rules only use v1-API operators and aggregators.
- **Other rule shapes `compile_v1` refuses** (same `UnsupportedV1Rule`, so no alert
  comparison is possible): a condition without `field` (v1: false, so true under `NOT`);
  `window_type: "join"` (supported by v1, not by v2; a sequence whose second step has a `ref` to the
  first covers the same case); window or sequence rules
  missing a required key (v1 raises on every event, so it never alerts); an unknown
  `window_type` (v1 never alerts). Plus the empty conditions of D2.

### D7. Sliding and session windows place out-of-order events by timestamp

- **v1:** the window is what is left in the history in arrival order. An older event is
  evaluated together with newer ones, however far apart they are.
- **v2:** an event is evaluated against its own window: the entries of the last `size` before
  its timestamp, or the session its timestamp belongs to.
- **Why:** v1 raises alerts for windows that never existed. Ordered input is not affected.
- **Example:** sliding 10 s `count >= 2`, stream `5@100, 5@0`: v1 alerts at 0 s with two
  events 100 s apart; v2 does not.
- **Tests:** `test_deviation_window_out_of_order_event[sliding|session]`; random timestamps are
  non-decreasing.

### D8. The running services measure rules by the time they process each event

- **v1:** windows and sequences use the event's `timestamp`, also for a backlog.
- **v2:** the worker (without `--event-time`) and the embedded API give compiled v1 rules the time at which
  they process the event, by their own clock, as `time_semantics: "processing"` says. A device with a wrong clock cannot disturb a window, but events
  that a device sends late, or in one go, count as happening when they are processed. `rate` still uses
  the spread of the event times, up to the size of the window. The engine as a library, the dry-run and a worker with
  `--event-time` use the event timestamps. Definition: `docs/runtime.md`, "Watermarks and timers".
- **Tests:** the parity suite drives the engine with event timestamps, so it does not cover this;
  `tests/unit/runtime/test_processing_time.py`, `test_processing_time_window_ignores_event_timestamps`
  and
  `test_under_an_event_time_watermark_every_rule_uses_event_timestamps` in
  `tests/unit/runtime/test_review_regressions.py` do.

### D9. `between` needs two ordered numbers

- **v1:** accepts any value. With bounds in the wrong order (`[5, 1]`), text such as `"1,5"`, a `null` or
  text bounds, the condition is always false, and always true under `NOT`.
- **v2:** `compile_v1` raises `UnsupportedV1Rule` unless the value is a list of two numbers, the lower
  first. Text that is a number counts as one, so `["1", "5"]` matches 3.
- **Why:** such a condition is a mistake that would never, or always, alert.
- **Tests:** `test_deviation_unusable_between`, `test_deviation_between_text_bounds`.

### D10. An invalid regular expression is refused

- **v1:** the comparison raises for every event; the engine swallows the error and the rule never alerts.
- **v2:** the engine raises `RuleValidationError` when the rule is added, the API answers 422, and a worker
  rejects the rule.
- **Why:** the author learns of the mistake. As a condition that is always false, it would also alert on
  every event under `NOT`.
- **Tests:** `test_deviation_invalid_regex`, and `test_the_engine_refuses_a_rule_with_an_invalid_regex`
  in `tests/unit/engine/test_predicates_compiled.py`.

### D11. `==` and `!=` compare two texts, or two integers, exactly

- **v1:** converts both sides to a floating-point number when it can, also two texts.
- **v2:** two texts are equal if they are the same text, and two integers if they are the same number.
  This also holds for a comparison with an earlier event (`ref`). Values of different types are still
  compared as numbers when both can be read as one, so the number 100 equals the text `"100.0"`.
- **Why:** a floating-point number holds about 16 digits. With v1, the ids `1234567890123456789` and
  `1234567890123456790` are equal, and so are the texts `"1e5"` and `"100000"`, while the text `"nan"`
  is not equal to itself. A sequence could join the events of two customers.
- **What to check:** a rule that compares a text field with a number written as text (`"value": "100"`)
  no longer matches the text `"100.0"`. Write the number as a number.
- **Limit:** an id that is a text on one side and an integer on the other is still compared as a number.
  `in` compares the text of both sides, as in v1, so it has none of these problems.
- **Tests:** `test_deviation_equality_of_two_texts_or_two_integers`, and
  `tests/unit/engine/test_predicates.py`.

## Not deviations (checked)

- Session reset is `ts - last_ts > gap` (strict), in both (except after timestamp 0, D5).
- `rate` spans the first to last history entry including non-numeric entries, in both.
- An event without the window field still evaluates the window (sliding/session/tumbling) and
  can alert, in both.
- Equal timestamps and missing `status`/`value` fields are covered by the random generator.

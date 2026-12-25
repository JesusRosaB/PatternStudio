"""Differential parity: v2 ``Engine`` (via ``compile_v1``) against the real v1 evaluator.

The oracle (``tests/legacy/v1_oracle.py``) executes ``flink_job/job.py`` with pyflink stubbed.
Every accepted difference is documented in ``docs/v1-compat-notes.md`` and pinned below as a
strict xfail; the random generator only avoids input classes listed there (see comments).
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pytest
from hypothesis import HealthCheck, event, given, note, settings
from hypothesis import strategies as st

from patternstudio.engine.engine import Engine
from patternstudio.ir.compat_v1 import UnsupportedV1Rule, compile_v1
from patternstudio.ir.validate import RuleValidationError
from tests.legacy import v1_oracle

T0 = 1_700_000_000.0  # realistic epoch seconds; v1 treats ts 0 as "unset" (see notes, D5)

Alert = tuple[str, int]


def run_v2(rules: list[dict[str, Any]], events: list[dict[str, Any]]) -> list[Alert]:
    engine = Engine()
    for rule in rules:
        engine.add_rule(compile_v1(rule))
    out: list[Alert] = []
    for ev in events:
        for m in engine.on_event(dict(ev), int(ev["timestamp"] * 1000)):
            out.append((m.rule_id, m.ts_ms))
    return out


def ev(t: float, sensor: str = "s1", **fields: Any) -> dict[str, Any]:
    return {"sensor_id": sensor, "timestamp": T0 + t, **fields}


def simple(rid: str, field: str, op: str, value: Any, **extra: Any) -> dict[str, Any]:
    logic = {"field": field, "operator": op, "value": value}
    return {"id": rid, "name": rid, "window_type": "simple", "logic": logic, **extra}


def combined(rid: str, ltype: str, conds: list[dict[str, Any]]) -> dict[str, Any]:
    logic = {"type": ltype, "conditions": conds}
    return {"id": rid, "name": rid, "window_type": "simple", "logic": logic}


def cond(field: str, op: str, value: Any) -> dict[str, Any]:
    return {"field": field, "operator": op, "value": value}


def window(
    rid: str, wtype: str, agg: str, op: str, value: Any, secs: int, field: str = "value"
) -> dict[str, Any]:
    key = "session_gap_seconds" if wtype == "session" else "window_seconds"
    logic = {"field": field, "aggregator": agg, "operator": op, "value": value, key: secs}
    return {"id": rid, "name": rid, "window_type": wtype, "logic": logic}


def seq(rid: str, steps: list[dict[str, Any]], within: int) -> dict[str, Any]:
    logic = {"steps": steps, "within_seconds": within}
    return {"id": rid, "name": rid, "window_type": "sequence", "logic": logic}


# --------------------------------------------------------------------------- fixed scenarios

_MIXED_VALUES = [5, 12.5, "42", 100, "abc", None, 0, 50, 51.0, "100.0", 7, 99.9]

FIXED: dict[str, tuple[list[dict[str, Any]], list[dict[str, Any]]]] = {
    "simple_numeric": (
        [
            simple("gt", "value", ">", 50),
            simple("lt", "value", "<", 10),
            simple("ge", "value", ">=", 50),
            simple("le", "value", "<=", 0),
            simple("eq", "value", "==", 100),
            simple("ne", "value", "!=", 100),
            simple("between", "value", "between", [10, 50]),
            simple("disabled", "value", ">", 0, enabled=False),
        ],
        [
            ev(i, "s1" if i % 2 else "s2", **({} if v is None else {"value": v}))
            for i, v in enumerate(_MIXED_VALUES)
        ],
    ),
    "simple_string": (
        [
            simple("contains", "status", "contains", "err"),
            simple("regex", "status", "regex", "^(warn|crit)"),
            simple("in_list", "status", "in", ["ok", "warn", 3]),
            simple("in_str", "status", "in", "ok,warning"),
            simple("starts", "status", "starts_with", "cr"),
            simple("ends", "status", "ends_with", "ing"),
            simple("eq_str", "status", "==", "ok"),
            simple("ne_str", "status", "!=", "ok"),
        ],
        [
            ev(i, "s1", status=s)
            for i, s in enumerate(["ok", "warn", "error", "critical", "warning", 3, "OK", "x"])
        ]
        + [ev(9, "s1", value=1)],
    ),
    "combined": (
        [
            combined("and", "AND", [cond("value", ">", 50), cond("status", "in", ["warn", "err"])]),
            combined("or", "OR", [cond("status", "contains", "crit"), cond("value", "<", 5)]),
            combined("not", "NOT", [cond("status", "regex", "^ok")]),
            combined("not_multi", "NOT", [cond("value", ">", 10), cond("value", "<", 1000)]),
            combined(
                "nested",
                "AND",
                [
                    {"type": "OR", "conditions": [cond("value", ">", 90), cond("value", "<", 10)]},
                    {"type": "NOT", "conditions": [cond("status", "==", "ok")]},
                ],
            ),
        ],
        [
            ev(0, "s1", value=60, status="warn"),
            ev(1, "s1", value=60, status="ok"),
            ev(2, "s2", value=3, status="critical"),
            ev(3, "s2", value=95),
            ev(4, "s1", status="ok"),
            ev(5, "s1", value="abc", status="err"),
            ev(6, "s2", value=5, status="ok"),
            ev(7, "s1", value=99, status="err"),
            ev(8, "s1"),
        ],
    ),
    "tumbling": (
        [
            window("tsum", "tumbling", "sum", ">", 100, 10),
            window("tcount", "tumbling", "count", ">=", 3, 10),
            window("tdelta", "tumbling", "delta", ">", 20, 30),
        ],
        [
            ev(0, "s1", value=40),
            ev(3, "s1", value=50),
            ev(4, "s2", value=70),
            ev(6, "s1", value=20),
            ev(9.9, "s1", value="n/a"),
            ev(10, "s1", value=90),
            ev(12, "s1"),
            ev(15, "s1", value=30),
            ev(19.5, "s2", value=10),
            ev(25, "s1", value=5),
            ev(29, "s1", value=99),
        ],
    ),
    "sliding": (
        [
            window("savg", "sliding", "avg", ">", 60, 10),
            window("sp95", "sliding", "p95", ">", 90, 30),
            window("scount", "sliding", "count", ">=", 4, 10),
            window("srate", "sliding", "rate", ">", 0.5, 10),
        ],
        [
            ev(t, "s1" if t % 3 else "s2", **({"value": v} if v is not None else {}))
            for t, v in [
                (0, 50),
                (1, 80),
                (2, 95),
                (3, "x"),
                (4, 70),
                (6, None),
                (9, 20),
                (10, 99),
                (11, 10),
                (12, 65),
                (13, 64),
                (25, 91),
                (26, 92),
                (40, 10),
            ]
        ],
    ),
    "session": (
        [
            window("sessavg", "session", "avg", ">", 50, 5),
            window("sesscount", "session", "count", ">=", 3, 5),
        ],
        [
            ev(0, "s1", value=60),
            ev(2, "s1", value=40),
            ev(4, "s1", value=70),
            ev(9, "s1", value=10),  # gap exactly 5: same session (v1 resets only on > gap)
            ev(15, "s1", value=80),  # new session
            ev(16, "s1"),  # no field: extends the session, no value
            ev(21, "s1", value=90),
            ev(22, "s2", value=55),
        ],
    ),
    "sequence": (
        [
            seq(
                "seq3",
                [cond("value", ">", 70), cond("status", "==", "alarm"), cond("value", "<", 20)],
                30,
            ),
        ],
        [
            ev(0, "s1", value=80),
            ev(1, "s1", value=50),  # noise
            ev(2, "s2", value=90),
            ev(3, "s1", status="ok"),  # noise
            ev(5, "s1", status="alarm"),
            ev(6, "s2", status="alarm"),
            ev(8, "s1", value=75),  # noise for s1 (cursor waits for value < 20)
            ev(10, "s1", value=10),  # s1 completes (duration 10 s)
            ev(12, "s1", value=10),
            ev(20, "s1", value=99),
            ev(25, "s1", status="alarm"),
            ev(55, "s1", value=5),  # 35 s after start: expired, no match
            ev(60, "s2", value=1),  # s2 completes within 58 s? no: 58 > 30 -> expired
            ev(61, "s2", value=88),
            ev(70, "s2", status="alarm"),
            ev(91, "s2", value=3),  # 30 s exactly: still valid
        ],
    ),
}


@pytest.mark.parametrize("name", sorted(FIXED))
def test_parity_fixed_scenarios(name: str) -> None:
    rules, events = FIXED[name]
    expected = v1_oracle.run(rules, events)
    assert expected, f"{name}: scenario must produce v1 alerts to be meaningful"
    assert run_v2(rules, events) == expected


def test_oracle_uses_real_v1_source() -> None:
    v1_oracle.run([], [])
    assert v1_oracle.SOURCE_ORIGIN in ("git:v1.0.0", "file:flink_job/job.py")
    # the oracle must not leave pyflink stubs behind
    import sys

    assert not any(m == "pyflink" or m.startswith("pyflink.") for m in sys.modules)


# ------------------------------------------------------------------ documented deviations


@pytest.mark.xfail(
    strict=True, raises=AssertionError, reason="docs/v1-compat-notes.md D1: per-run `within`"
)
def test_deviation_sequence_within_per_run() -> None:
    rules = [seq("ab", [cond("action", "==", "A"), cond("action", "==", "B")], 10)]
    events = [ev(0, action="A"), ev(8, action="A"), ev(11, action="B")]
    assert v1_oracle.run(rules, events) == []
    assert run_v2(rules, events) == []  # v2: [("ab", ...11000)]


@pytest.mark.xfail(
    strict=True, raises=UnsupportedV1Rule, reason="docs/v1-compat-notes.md D2: empty AND/OR/NOT"
)
@pytest.mark.parametrize("ltype", ["AND", "OR", "NOT"])
def test_deviation_empty_combined_conditions(ltype: str) -> None:
    rules = [combined("empty", ltype, [])]
    events = [ev(0, value=1)]
    assert run_v2(rules, events) == v1_oracle.run(rules, events)


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="docs/v1-compat-notes.md D3: nan/inf ignored in windows",
)
def test_deviation_non_finite_window_values() -> None:
    rules = [window("cnt", "sliding", "count", ">=", 2, 60)]
    events = [ev(0, value=10), ev(1, value="nan"), ev(2, value="inf")]
    assert v1_oracle.run(rules, events) != []
    assert run_v2(rules, events) == v1_oracle.run(rules, events)


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="docs/v1-compat-notes.md D4: tumbling forgets old buckets",
)
def test_deviation_tumbling_out_of_order_older_bucket() -> None:
    rules = [window("tsum", "tumbling", "sum", ">=", 10, 10)]
    events = [ev(0, value=5), ev(25, value=1), ev(26, value=1), ev(3, value=5)]  # out of order
    assert v1_oracle.run(rules, events) != []
    assert run_v2(rules, events) == v1_oracle.run(rules, events)


@pytest.mark.xfail(
    strict=True, raises=AssertionError, reason="docs/v1-compat-notes.md D5: v1 start_ts 0 is falsy"
)
def test_deviation_sequence_started_at_epoch_zero() -> None:
    rules = [seq("ab", [cond("action", "==", "A"), cond("action", "==", "B")], 10)]
    events = [
        {"sensor_id": "s1", "timestamp": 0, "action": "A"},
        {"sensor_id": "s1", "timestamp": 100, "action": "B"},
    ]
    assert v1_oracle.run(rules, events) != []
    assert run_v2(rules, events) == v1_oracle.run(rules, events)


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="docs/v1-compat-notes.md D7: windows place events by timestamp",
)
@pytest.mark.parametrize("kind", ["sliding", "session"])
def test_deviation_window_out_of_order_event(kind: str) -> None:
    rules = [window("cnt", kind, "count", ">=", 2, 10)]
    events = [ev(100, value=5), ev(0, value=5)]  # the second is 100 s older
    assert v1_oracle.run(rules, events) != []
    assert run_v2(rules, events) == v1_oracle.run(rules, events)


@pytest.mark.xfail(
    strict=True,
    raises=UnsupportedV1Rule,
    reason="docs/v1-compat-notes.md D9: between without two ordered numbers is refused",
)
@pytest.mark.parametrize("bounds", [[5, 1], "1,5", [1, None], ["a", "b"]])
def test_deviation_unusable_between(bounds: Any) -> None:
    leaf = {"field": "value", "operator": "between", "value": bounds}
    events = [ev(0, value=3)]
    assert v1_oracle.run([combined("in", "AND", [leaf])], events) == []
    rules = [combined("out", "NOT", [leaf])]
    assert v1_oracle.run(rules, events) != []
    assert run_v2(rules, events) == v1_oracle.run(rules, events)


@pytest.mark.xfail(
    strict=True, raises=AssertionError, reason="docs/v1-compat-notes.md D9: text bounds are numbers"
)
def test_deviation_between_text_bounds() -> None:
    rules = [combined("in", "AND", [cond("value", "between", ["1", "5"])])]
    events = [ev(0, value=3)]
    assert v1_oracle.run(rules, events) == []
    assert run_v2(rules, events) == v1_oracle.run(rules, events)


@pytest.mark.xfail(
    strict=True,
    raises=RuleValidationError,
    reason="docs/v1-compat-notes.md D10: an invalid regex is refused",
)
def test_deviation_invalid_regex() -> None:
    rules = [simple("bad", "status", "regex", "(unclosed")]
    events = [ev(0, status="ok")]
    assert v1_oracle.run(rules, events) == []
    assert run_v2(rules, events) == []


@pytest.mark.xfail(
    strict=True, raises=AssertionError, reason="docs/v1-compat-notes.md D11: exact equality"
)
@pytest.mark.parametrize(
    ("value", "target"),
    [
        ("1e5", "100000"),
        ("1234567890123456789", "1234567890123456790"),
        (1234567890123456789, 1234567890123456790),
    ],
)
def test_deviation_equality_of_two_texts_or_two_integers(value: Any, target: Any) -> None:
    rules = [simple("same", "id", "==", target)]
    events = [ev(0, id=value)]
    assert len(v1_oracle.run(rules, events)) == 1
    assert run_v2(rules, events) == v1_oracle.run(rules, events)


def ms(t: float) -> int:
    return int((T0 + t) * 1000)


def test_deviation_pins_exact_outputs() -> None:
    """Positive pins for D1, D3, D4, D5, D7: the exact v1 and v2 outputs, so that a crash or a
    different wrong v2 output cannot hide behind the strict xfails above."""
    ab = [seq("ab", [cond("action", "==", "A"), cond("action", "==", "B")], 10)]
    d1 = [ev(0, action="A"), ev(8, action="A"), ev(11, action="B")]
    assert v1_oracle.run(ab, d1) == []
    assert run_v2(ab, d1) == [("ab", ms(11))]

    cnt = [window("cnt", "sliding", "count", ">=", 2, 60)]
    d3 = [ev(0, value=10), ev(1, value="nan"), ev(2, value="inf")]
    assert v1_oracle.run(cnt, d3) == [("cnt", ms(1)), ("cnt", ms(2))]
    assert run_v2(cnt, d3) == []

    tsum = [window("tsum", "tumbling", "sum", ">=", 10, 10)]
    d4 = [ev(0, value=5), ev(25, value=1), ev(26, value=1), ev(3, value=5)]
    assert v1_oracle.run(tsum, d4) == [("tsum", ms(3))]
    assert run_v2(tsum, d4) == []

    d5 = [
        {"sensor_id": "s1", "timestamp": 0, "action": "A"},
        {"sensor_id": "s1", "timestamp": 100, "action": "B"},
    ]
    assert v1_oracle.run(ab, d5) == [("ab", 100_000)]
    assert run_v2(ab, d5) == []

    # same falsy zero in v1 sessions: an event at 0 never closes one
    session = [window("cnt", "session", "count", ">=", 2, 10)]
    zero = [{"sensor_id": "s1", "timestamp": t, "value": 1} for t in (0, 100)]
    assert v1_oracle.run(session, zero) == [("cnt", 100_000)]
    assert run_v2(session, zero) == []

    d7 = [ev(100, value=5), ev(0, value=5)]
    for kind in ("sliding", "session"):
        rules = [window("cnt", kind, "count", ">=", 2, 10)]
        assert v1_oracle.run(rules, d7) == [("cnt", ms(0))]
        assert run_v2(rules, d7) == []


@pytest.mark.xfail(
    strict=True,
    raises=UnsupportedV1Rule,
    reason="docs/v1-compat-notes.md D6: unknown v1 operator/aggregator refused",
)
@pytest.mark.parametrize(
    "rule",
    [
        window("first_lt", "sliding", "first", "<", 50, 10),
        window("last_le", "tumbling", "last", "<=", 10, 10),
        window("distinct_eq", "session", "distinct_count", "==", 0, 10),
        combined("not_exists", "NOT", [cond("value", "exists", None)]),
        combined("not_unknown_op", "NOT", [cond("value", "~~", 1)]),
    ],
)
def test_deviation_non_v1_operator_or_aggregator(rule: dict[str, Any]) -> None:
    """v1 evaluates an unknown aggregator as 0 and an unknown operator as False, so these rules
    alert on EVERY event in v1 (asserted from the oracle). ``compile_v1`` refuses them."""
    events = [ev(0, value=60), ev(1, value=70)]
    v1 = v1_oracle.run([rule], events)
    assert v1 == [(rule["id"], ms(0)), (rule["id"], ms(1))]
    assert run_v2([rule], events) == v1


# ------------------------------------------------------------------------- random property

_STATIC = json.loads(
    (Path(__file__).resolve().parents[1] / "benchmarks" / "static_rules_250.json").read_text(
        encoding="utf-8"
    )
)[:20]

# Sequence rule whose `within` exceeds any generated stream span (60 events x 20 s = 1200 s):
# v1 never times out, so it must match v2 exactly.
SEQ_LONG = seq(
    "seq_long",
    [cond("value", ">", 70), cond("status", "in", ["warn", "error"]), cond("value", "<", 30)],
    3600,
)
# Short `within`: subject to deviation D1 (per-run within). Compared exactly per partition up
# to the first v1 cursor timeout in that partition, see _check_sequences / notes D1.
SEQ_SHORT = seq("seq_short", [cond("value", ">", 60), cond("value", "<", 40)], 15)

HAND_RULES: list[dict[str, Any]] = [
    window("w_slide_avg", "sliding", "avg", ">", 60, 10),
    window("w_slide_p95", "sliding", "p95", ">", 90, 30),
    window("w_slide_count", "sliding", "count", ">=", 4, 20),
    window("w_slide_rate", "sliding", "rate", ">", 0.3, 30),
    window("w_slide_std", "sliding", "stddev", ">", 30, 60),
    window("w_slide_delta", "sliding", "delta", "<", -40, 30),
    window("w_tumb_sum", "tumbling", "sum", ">", 200, 60),
    window("w_tumb_min", "tumbling", "min", "<", 5, 30),
    window("w_tumb_p50", "tumbling", "p50", "between", [40, 60], 20),
    window("w_sess_avg", "session", "avg", ">", 50, 15),
    window("w_sess_count", "session", "count", ">=", 4, 10),
    window("w_sess_var", "session", "variance", ">", 500, 10),
    combined("c_and", "AND", [cond("value", ">", 50), cond("status", "in", ["warn", "error"])]),
    combined("c_or", "OR", [cond("status", "contains", "err"), cond("value", "<", 5)]),
    combined("c_not", "NOT", [cond("status", "regex", "^ok")]),
    combined(
        "c_nested",
        "AND",
        [
            {"type": "OR", "conditions": [cond("value", ">", 90), cond("value", "<", 10)]},
            {"type": "NOT", "conditions": [cond("status", "==", "ok")]},
        ],
    ),
    simple("s_between", "value", "between", [20, 40]),
    simple("s_eq_str", "status", "==", "warn"),
    SEQ_LONG,
    SEQ_SHORT,
]
RULES = _STATIC + HAND_RULES

# Values: ints/floats in [0, 100], numeric strings, non-numeric strings, or missing (None).
# Non-finite strings ("nan", "inf") are excluded: deviation D3 in docs/v1-compat-notes.md.
_values = st.one_of(
    st.integers(0, 100),
    st.integers(0, 100),
    st.floats(0, 100, allow_nan=False, allow_infinity=False),
    st.sampled_from(["42", "7.5", "abc", "N/A", ""]),
    st.none(),
)
_status = st.one_of(st.none(), st.sampled_from(["ok", "warn", "error", "critical", "okish"]))


@st.composite
def streams(draw: st.DrawFn) -> list[dict[str, Any]]:
    sensors = draw(st.sampled_from([["s1", "s2"], ["s1", "s2", "s3"]]))
    n = draw(st.integers(5, 60))
    # Gaps in deciseconds: 0 (equal timestamps) or 0.1-20 s. Timestamps are non-decreasing,
    # which keeps out-of-order input (deviation D4) out of the generator.
    gaps = draw(st.lists(st.one_of(st.just(0), st.integers(1, 200)), min_size=n, max_size=n))
    events: list[dict[str, Any]] = []
    total_ds = 0
    for gap in gaps:
        total_ds += gap
        e: dict[str, Any] = {
            "sensor_id": draw(st.sampled_from(sensors)),
            "timestamp": (int(T0) * 10 + total_ds) / 10,
        }
        value = draw(_values)
        if value is not None:
            e["value"] = value
        status = draw(_status)
        if status is not None:
            e["status"] = status
        events.append(e)
    return events


def seq_reference(rule: dict[str, Any], sub: list[dict[str, Any]]) -> list[int]:
    """Brute-force model of the v2 semantics of a compiled v1 sequence (one partition).

    Written from the documented semantics, not from the v2 code: relaxed steps, at most one
    step per run per event; every event satisfying step 0 starts a run (also when it advanced
    others); before an event, runs with ``ts - start_ts > within`` are dropped (per run, D1);
    on the first completion one alert is emitted at that event and all runs are discarded
    (``skip_past_last``). Step predicates are v1's own (``v1_oracle.v1_condition``). Where v1
    has no cursor timeout this model must equal v1, which ``_check_sequences`` asserts too.
    """
    steps = rule["logic"]["steps"]
    within = rule["logic"]["within_seconds"] * 1000
    runs: list[list[int]] = []  # [start_ts, next_step]
    out: list[int] = []
    for e in sub:
        ts = int(e["timestamp"] * 1000)
        hits = [v1_oracle.v1_condition(e, step) for step in steps]
        runs = [r for r in runs if ts - r[0] <= within]
        done = False
        for r in runs:
            if hits[r[1]]:
                r[1] += 1
                done = done or r[1] == len(steps)
        if hits[0]:
            runs.append([ts, 1])
            done = done or len(steps) == 1
        if done:
            out.append(ts)
            runs = []
    return out


FAMILIES = ("simple", "combined", "sliding", "tumbling", "session", "seq_long", "seq_short")
_FAMILY_PREFIX = {
    "P-STATIC-": "simple",
    "s_": "simple",
    "c_": "combined",
    "w_slide_": "sliding",
    "w_tumb_": "tumbling",
    "w_sess_": "session",
    "seq_long": "seq_long",
    "seq_short": "seq_short",
}
STATS: dict[str, int] = {}


def _family(rule_id: str) -> str:
    return next(f for p, f in _FAMILY_PREFIX.items() if rule_id.startswith(p))


def _check_sequences(events: list[dict[str, Any]]) -> None:
    """Sequence checks per partition (partitions are independent in both engines).

    * Both sequence rules: v2 must equal ``seq_reference`` on the whole stream, so v2 expiry
      (``within``) is checked even where v1 cannot be compared.
    * Without a v1 cursor timeout in the partition, v1 must equal both v2 and the model.
    * With one (deviation D1, only reachable by ``seq_short``), v1 and v2 are compared exactly
      for alerts before the first timeout's ts; the remainder is checked by the model only.
    """
    for rule in (SEQ_LONG, SEQ_SHORT):
        for sensor in sorted({e["sensor_id"] for e in events}):
            sub = [e for e in events if e["sensor_id"] == sensor]
            v1_alerts, timeouts = v1_oracle.run_traced([rule], sub)
            a = [ts for _, ts in v1_alerts]
            b = [ts for _, ts in run_v2([rule], sub)]
            model = seq_reference(rule, sub)
            where = f"{rule['id']} partition {sensor!r}: v1={a} v2={b} model={model}"
            assert b == model, where
            if not timeouts:
                assert a == b, where
                continue
            STATS[f"{rule['id']}: v1 timeout"] = STATS.get(f"{rule['id']}: v1 timeout", 0) + 1
            if a != b:
                event(f"{rule['id']}: suffix after v1 timeout differs (D1)")
                STATS["D1 suffix differs"] = STATS.get("D1 suffix differs", 0) + 1
            cut = timeouts[0][2]
            assert [t for t in b if t < cut] == [t for t in a if t < cut], where


@settings(
    # HYPOTHESIS_PROFILE=random PARITY_EXAMPLES=5000 python -m pytest ... -k random  for a longer
    # campaign with other inputs each time; the default is the same inputs in every run
    max_examples=int(os.environ.get("PARITY_EXAMPLES", "300")),
    deadline=None,
    print_blob=True,
    suppress_health_check=[HealthCheck.too_slow],
)
@given(streams())
def _parity_property(events: list[dict[str, Any]]) -> None:
    v1_all = v1_oracle.run(RULES, events)
    v2_all = run_v2(RULES, events)
    note(f"events={json.dumps(events)}")
    note(f"v1={v1_all}")
    note(f"v2={v2_all}")
    STATS["examples"] = STATS.get("examples", 0) + 1
    for fam in {_family(rid) for rid, _ in v1_all}:
        STATS[f"fires:{fam}"] = STATS.get(f"fires:{fam}", 0) + 1
    v1 = [x for x in v1_all if x[0] != "seq_short"]
    v2 = [x for x in v2_all if x[0] != "seq_short"]
    assert v2 == v1
    _check_sequences(events)


def test_parity_random() -> None:
    """Runs the property, then fails if some rule family never produced a v1 alert (vacuity)."""
    STATS.clear()
    _parity_property()
    print(f"parity stats: {dict(sorted(STATS.items()))}")
    silent = [f for f in FAMILIES if not STATS.get(f"fires:{f}")]
    assert not silent, f"rule families that never fired in v1: {silent} ({STATS})"

import json
import os
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from patternstudio.engine import sequence
from patternstudio.engine.engine import Engine
from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule, SequenceNode
from tests.rules import cmp
from tests.rules import sequence as sequence_rule


def _is(t: str) -> dict[str, Any]:
    return {"kind": "cmp", "field": "t", "op": "==", "value": t}


def _step(
    t: str | None = None,
    alias: str | None = None,
    contiguity: str = "relaxed",
    quantifier: dict[str, Any] | None = None,
    where: dict[str, Any] | None = None,
    stream: str = "default",
    mode: str = "match",
) -> dict[str, Any]:
    event: dict[str, Any] = {"kind": "event", "stream": stream}
    if alias is not None:
        event["alias"] = alias
    if where is not None:
        event["where"] = where
    elif t is not None:
        event["where"] = _is(t)
    step: dict[str, Any] = {"event": event, "contiguity": contiguity, "mode": mode}
    if quantifier is not None:
        step["quantifier"] = quantifier
    return step


def _rule(
    steps: list[dict[str, Any]],
    skip: str = "skip_past_last",
    within: int | None = None,
    partition_by: list[str] | None = None,
) -> Rule:
    return Rule.model_validate(
        {
            "id": "seq",
            "name": "Seq",
            "pattern": {"kind": "sequence", "steps": steps, "within_ms": within},
            "partition_by": partition_by or [],
            "skip": skip,
        }
    )


def _engine(rule: Rule) -> Engine:
    e = Engine()
    e.add_rule(rule)
    return e


def _feed(e: Engine, tokens: str, step_ms: int = 1000) -> list[Match]:
    """Feed space-separated tokens as {"t": token} at ts = index * step_ms."""
    out: list[Match] = []
    for i, tok in enumerate(tokens.split()):
        out.extend(e.on_event({"t": tok}, i * step_ms))
    return out


def _ts(m: Match) -> list[int]:
    return sorted(t for ts in m.event_ts.values() for t in ts)


# --------------------------------------------------------------- contiguity
def test_relaxed_skips_noise() -> None:
    e = _engine(_rule([_step("A"), _step("B")]))
    (m,) = _feed(e, "A X B")
    assert m.events == {"step_0": [{"t": "A"}], "step_1": [{"t": "B"}]}
    assert m.event_ts == {"step_0": [0], "step_1": [2000]}
    assert m.details == {"duration_ms": 2000}
    assert m.ts_ms == 2000


def test_strict_dies_on_noise() -> None:
    rule = _rule([_step("A"), _step("B", contiguity="strict")])
    assert _feed(_engine(rule), "A X B") == []
    (m,) = _feed(_engine(rule), "A B")
    assert m.event_ts == {"step_0": [0], "step_1": [1000]}


def test_any_forks() -> None:
    e = _engine(_rule([_step("A"), _step("B", contiguity="any")], skip="no_skip"))
    out = _feed(e, "A B B")
    assert [_ts(m) for m in out] == [[0, 1000], [0, 2000]]
    # relaxed never branches: same input, one match
    e2 = _engine(_rule([_step("A"), _step("B")], skip="no_skip"))
    assert [_ts(m) for m in _feed(e2, "A B B")] == [[0, 1000]]


def test_strict_counts_events_of_any_stream_of_the_matcher() -> None:
    steps = [_step("A", stream="door"), _step("B", stream="motion", contiguity="strict")]
    e = _engine(_rule(steps))
    assert e.on_event({"t": "A"}, 0, "door") == []
    assert e.on_event({"t": "X"}, 1, "door") == []  # breaks strict contiguity
    assert e.on_event({"t": "B"}, 2, "motion") == []
    assert e.on_event({"t": "A"}, 3, "door") == []
    assert e.on_event({"t": "A"}, 4, "motion") == []  # wrong stream for step 0: noise
    assert e.on_event({"t": "B"}, 5, "motion") == []
    e.on_event({"t": "A"}, 6, "door")
    (m,) = e.on_event({"t": "B"}, 7, "motion")
    assert m.event_ts == {"step_0": [6], "step_1": [7]}


# --------------------------------------------------------------- quantifiers
def test_quantifier_plus() -> None:
    rule = _rule(
        [_step("A"), _step("B", alias="b", quantifier={"min": 1, "max": None}), _step("C")]
    )
    (m,) = _feed(_engine(rule), "A B X B B C")
    assert m.events["b"] == [{"t": "B"}] * 3
    assert m.event_ts == {"step_0": [0], "b": [1000, 3000, 4000], "step_2": [5000]}
    assert _feed(_engine(rule), "A C") == []


def test_quantifier_range_min_max() -> None:
    rule = _rule([_step("A"), _step("B", alias="b", quantifier={"min": 2, "max": 3}), _step("C")])
    assert _feed(_engine(rule), "A B C") == []
    (m,) = _feed(_engine(rule), "A B B C")
    assert len(m.events["b"]) == 2
    (m,) = _feed(_engine(rule), "A B B B B C")  # 4th B ignored (max reached, relaxed C)
    assert m.event_ts["b"] == [1000, 2000, 3000]


def test_reluctant_quantifier_prefers_next_step() -> None:
    any_t = {"kind": "cmp", "field": "t", "op": "exists"}
    q = {"min": 1, "max": None, "greedy": False}
    steps = [_step("A"), _step(alias="b", where=any_t, quantifier=q), _step("C")]
    (m,) = _feed(_engine(_rule(steps)), "A B C")
    assert m.event_ts["b"] == [1000]
    greedy = [
        _step("A"),
        _step(alias="b", where=any_t, quantifier={"min": 1, "max": 2}),
        _step("C"),
    ]
    (m,) = _feed(_engine(_rule(greedy)), "A B C C")  # greedy: first C looped into b
    assert m.event_ts == {"step_0": [0], "b": [1000, 2000], "step_2": [3000]}


def test_optional_step() -> None:
    rule = _rule([_step("A"), _step("B", alias="b", quantifier={"min": 0, "max": 1}), _step("C")])
    (m,) = _feed(_engine(rule), "A C")
    assert "b" not in m.events
    assert m.event_ts == {"step_0": [0], "step_2": [1000]}
    (m,) = _feed(_engine(rule), "A B C")
    assert m.event_ts["b"] == [1000]


def test_until_terminates_loop() -> None:
    q = {"min": 1, "max": None, "until": _is("U")}
    rule = _rule([_step("A"), _step("B", alias="b", quantifier=q), _step("C")])
    (m,) = _feed(_engine(rule), "A B B U C")
    assert m.event_ts == {"step_0": [0], "b": [1000, 2000], "step_2": [4000]}
    assert all(ev["t"] != "U" for evs in m.events.values() for ev in evs)  # not bound
    (m,) = _feed(_engine(rule), "A B U B C")  # loop closed by U: later B is noise
    assert m.event_ts["b"] == [1000]
    q2 = {"min": 2, "max": None, "until": _is("U")}
    rule2 = _rule([_step("A"), _step("B", quantifier=q2), _step("C")])
    assert _feed(_engine(rule2), "A B U B C") == []  # until before min: run dies


def test_until_after_a_trailing_loop_does_not_repeat_its_match() -> None:
    q = {"min": 1, "max": None, "until": _is("U")}
    e = _engine(_rule([_step("A"), _step("B", alias="b", quantifier=q)], skip="no_skip"))
    out = _feed(e, "A B B U")
    # the trailing loop is accepting at every iteration (no lookahead); U closes it but binds
    # nothing, so there is no new match to report
    assert [(m.ts_ms, m.event_ts["b"]) for m in out] == [(1000, [1000]), (2000, [1000, 2000])]
    assert len({m.match_id for m in out}) == 2
    assert e.state_size() == 0  # the closed run is gone


def test_until_event_bound_by_an_optional_step_still_emits() -> None:
    q = {"min": 1, "max": None, "until": _is("U")}
    optional = {"min": 0, "max": 1}
    steps = [
        _step("A"),
        _step("B", alias="b", quantifier=q),
        _step("U", alias="u", quantifier=optional),
    ]
    out = _feed(_engine(_rule(steps, skip="no_skip")), "A B U")
    assert [m.event_ts for m in out] == [
        {"step_0": [0], "b": [1000]},
        {"step_0": [0], "b": [1000], "u": [2000]},
    ]


def test_until_event_offered_to_next_step() -> None:
    q = {"min": 1, "max": None, "until": _is("C")}
    rule = _rule([_step("A"), _step("B", alias="b", quantifier=q), _step("C", alias="c")])
    (m,) = _feed(_engine(rule), "A B C")
    assert m.events == {"step_0": [{"t": "A"}], "b": [{"t": "B"}], "c": [{"t": "C"}]}
    assert m.event_ts == {"step_0": [0], "b": [1000], "c": [2000]}


def test_until_event_not_matching_next_step_is_unbound_terminator() -> None:
    q = {"min": 1, "max": None, "until": _is("U")}
    rule = _rule([_step("A"), _step("B", alias="b", quantifier=q), _step("C", alias="c")])
    e = _engine(rule)
    assert _feed(e, "A B U") == []
    (m,) = e.on_event({"t": "C"}, 5000)
    assert m.event_ts == {"step_0": [0], "b": [1000], "c": [5000]}  # U bound nowhere


# Pinned limitation (no lookahead): trailing optional / greedy loop completes at the first
# opportunity under skip_past_last. Changing this must be a deliberate decision.
def test_trailing_optional_completes_early_under_skip_past_last() -> None:
    rule = _rule([_step("A"), _step("B", quantifier={"min": 0, "max": 1})])
    (m,) = _feed(_engine(rule), "A B")
    assert m.events == {"step_0": [{"t": "A"}]}
    assert m.ts_ms == 0


def test_trailing_greedy_loop_completes_early_under_skip_past_last() -> None:
    rule = _rule([_step("A"), _step("B", alias="b", quantifier={"min": 1, "max": None})])
    (m,) = _feed(_engine(rule), "A B B B")
    assert m.event_ts == {"step_0": [0], "b": [1000]}


# --------------------------------------------------------------- within
def test_within_boundary() -> None:
    rule = _rule([_step("A"), _step("B")], within=10_000)
    e = _engine(rule)
    e.on_event({"t": "A"}, 0)
    (m,) = e.on_event({"t": "B"}, 10_000)
    assert m.details == {"duration_ms": 10_000}
    e = _engine(rule)
    e.on_event({"t": "A"}, 0)
    assert e.on_event({"t": "B"}, 10_001) == []


# --------------------------------------------------------------- skip strategies
def test_skip_past_last_vs_no_skip() -> None:
    steps = [_step("A"), _step("B")]
    (m,) = _feed(_engine(_rule(steps, skip="skip_past_last")), "A A B")
    assert _ts(m) == [0, 2000]  # earliest-started run wins
    out = _feed(_engine(_rule(steps, skip="no_skip")), "A A B")
    assert [_ts(m) for m in out] == [[0, 2000], [1000, 2000]]  # start order
    # skip_past_last: nothing survives the match, so a later B alone does not match
    assert len(_feed(_engine(_rule(steps, skip="skip_past_last")), "A A B B")) == 1
    # an unfinished run started before the match end is discarded by skip_past_last
    abc = [_step("A"), _step("B"), _step("C")]
    out = _feed(_engine(_rule(abc, skip="skip_past_last")), "A B A C B C")
    assert [_ts(m) for m in out] == [[0, 1000, 3000]]
    out = _feed(_engine(_rule(abc, skip="no_skip")), "A B A C B C")
    assert [_ts(m) for m in out] == [[0, 1000, 3000], [2000, 4000, 5000]]


def test_skip_to_next() -> None:
    forking = [_step("A"), _step("B", contiguity="any")]
    out = _feed(_engine(_rule(forking, skip="skip_to_next")), "A B B")
    assert [_ts(m) for m in out] == [[0, 1000]]  # waiting fork shared the first event
    out = _feed(_engine(_rule([_step("A"), _step("B")], skip="skip_to_next")), "A A B")
    assert [_ts(m) for m in out] == [[0, 2000], [1000, 2000]]  # different first events
    # two forks of one run complete on the same event: one match per first event
    abc = [_step("A"), _step("B", contiguity="any"), _step("C")]
    out = _feed(_engine(_rule(abc, skip="skip_to_next")), "A B B C")
    assert [_ts(m) for m in out] == [[0, 1000, 3000]]
    out = _feed(_engine(_rule(abc, skip="no_skip")), "A B B C")
    assert [_ts(m) for m in out] == [[0, 1000, 3000], [0, 2000, 3000]]


def test_strict_step_after_relaxed_loop() -> None:
    """The loop waits through noise, but strict C must directly follow the last B."""
    rule = _rule(
        [
            _step("A"),
            _step("B", quantifier={"min": 1, "max": None}),
            _step("C", contiguity="strict"),
        ]
    )
    assert _feed(_engine(rule), "A B X C") == []
    (m,) = _feed(_engine(rule), "A B X B C")
    assert _ts(m) == [0, 1000, 3000, 4000]


# --------------------------------------------------------------- references
def _temp_gt(alias: str) -> dict[str, Any]:
    return {"kind": "cmp", "field": "temp", "op": ">", "value": {"ref": f"{alias}.temp"}}


_HAS_TEMP = {"kind": "cmp", "field": "temp", "op": "exists"}


def _temps(e: Engine, temps: list[float]) -> list[Match]:
    out: list[Match] = []
    for i, t in enumerate(temps):
        out.extend(e.on_event({"temp": t}, i * 1000))
    return out


def test_ref_between_steps() -> None:
    steps = [
        _step(alias="a", where=_HAS_TEMP),
        _step(alias="b", where=_temp_gt("a")),
        _step(alias="c", where=_temp_gt("b")),
    ]
    rule = _rule(steps)
    (m,) = _temps(_engine(rule), [70, 75, 80])
    assert [m.events[k][0]["temp"] for k in ("a", "b", "c")] == [70, 75, 80]
    assert _temps(_engine(rule), [70, 75, 72]) == []


def test_ref_resolves_to_last_looped_event() -> None:
    q = {"min": 2, "max": 2}
    same_as_b = {"kind": "cmp", "field": "temp", "op": "==", "value": {"ref": "b.temp"}}
    steps = [
        _step(alias="a", where=_HAS_TEMP),
        _step(alias="b", where=_HAS_TEMP, quantifier=q),
        _step(alias="c", where=same_as_b, contiguity="strict"),
    ]
    # b binds 1 and 2; c must equal the LAST b (2), not the first (1)
    (m,) = _temps(_engine(_rule(steps)), [0, 1, 2, 2])
    assert m.event_ts == {"a": [0], "b": [1000, 2000], "c": [3000]}
    assert _temps(_engine(_rule(steps)), [0, 1, 2, 1]) == []


def test_three_consecutive_rises() -> None:
    """Spec example: temperature rises 3 consecutive readings, then pressure > 2 within 60 s.

    Modelled as 4 temperature readings linked by strict steps with Refs (3 rises), then a
    relaxed pressure step. ``within_ms`` bounds the whole sequence.
    """
    steps = [
        _step(alias="t0", where=_HAS_TEMP),
        _step(alias="t1", where=_temp_gt("t0"), contiguity="strict"),
        _step(alias="t2", where=_temp_gt("t1"), contiguity="strict"),
        _step(alias="t3", where=_temp_gt("t2"), contiguity="strict"),
        _step(alias="p", where={"kind": "cmp", "field": "pressure", "op": ">", "value": 2}),
    ]
    rule = _rule(steps, within=60_000, partition_by=["sensor_id"])

    def run(readings: list[tuple[int, dict[str, Any]]]) -> list[Match]:
        e = _engine(rule)
        out: list[Match] = []
        for ts, ev in readings:
            out.extend(e.on_event({"sensor_id": "s1", **ev}, ts))
        return out

    rising = [(i * 1000, {"temp": 70 + i}) for i in range(4)]
    (m,) = run([*rising, (5000, {"temp": 80}), (10_000, {"pressure": 2.5})])
    assert [m.events[k][0]["temp"] for k in ("t0", "t1", "t2", "t3")] == [70, 71, 72, 73]
    assert m.events["p"] == [{"sensor_id": "s1", "pressure": 2.5}]
    assert m.details == {"duration_ms": 10_000}
    # dip breaks the chain: 70 71 70 72 73 -> only 2 rises from the second 70
    dip = [(i * 1000, {"temp": t}) for i, t in enumerate([70, 71, 70, 72, 73])]
    assert run([*dip, (6000, {"pressure": 3})]) == []
    # pressure too late
    assert run([*rising, (60_001, {"pressure": 3})]) == []


# --------------------------------------------------------------- state
def test_snapshot_roundtrip_mid_sequence() -> None:
    steps = [
        _step("A", alias="a"),
        _step("B", alias="b", contiguity="any", quantifier={"min": 1, "max": None}),
        _step("C"),
    ]
    rule = _rule(steps, skip="no_skip", within=60_000, partition_by=["k"])
    live = _engine(rule)
    for ts, k, t in [(0, 1, "A"), (1, 2, "A"), (2, 1, "B"), (3, 1, "A"), (4, 2, "B")]:
        assert live.on_event({"k": k, "t": t}, ts) == []
    snap = json.loads(json.dumps(live.snapshot()))
    runs = [len(p["state"]["runs"]) for p in snap["partitions"]["seq"]]
    assert sum(runs) >= 4  # real mid-sequence runs, including forks
    restored = Engine()
    restored.restore(snap)
    tail = [(5, 1, "B"), (6, 2, "X"), (7, 1, "C"), (8, 2, "C"), (9, 1, "C")]
    a = [m for ts, k, t in tail for m in live.on_event({"k": k, "t": t}, ts)]
    b = [m for ts, k, t in tail for m in restored.on_event({"k": k, "t": t}, ts)]
    assert a and a == b


def test_max_runs_evicts_oldest(monkeypatch: pytest.MonkeyPatch) -> None:
    assert sequence.MAX_RUNS == 1000
    monkeypatch.setattr(sequence, "MAX_RUNS", 3)
    e = _engine(_rule([_step("A"), _step("B")]))
    (m,) = _feed(e, "A A A A A B")
    assert e.stats["runs_evicted"] == 2
    assert _ts(m) == [2000, 5000]  # two oldest runs were evicted


def test_partition_isolation() -> None:
    e = _engine(_rule([_step("A"), _step("B", contiguity="strict")], partition_by=["k"]))
    assert e.on_event({"k": 1, "t": "A"}, 0) == []
    assert e.on_event({"k": 2, "t": "X"}, 1) == []  # other partition: not noise for k=1
    assert e.on_event({"k": 2, "t": "B"}, 2) == []
    (m,) = e.on_event({"k": 1, "t": "B"}, 3)
    assert m.partition_key == (1,)
    assert m.event_ts == {"step_0": [0], "step_1": [3]}


def test_leading_not_step_rejected() -> None:
    # validation rejects it (tests/unit/ir); the factory guard is defensive, so bypass the
    # model validator with model_copy(update=...) to reach it
    with pytest.raises(ValueError, match="must start with a 'match' step"):
        _rule([_step("X", mode="not"), _step("B")])
    bad_node = SequenceNode.model_validate(
        {"steps": [_step("X", mode="not"), _step("B")], "within_ms": None}
    )
    rule = _rule([_step("B")]).model_copy(update={"pattern": bad_node})
    with pytest.raises(ValueError, match="must start with a 'match' step"):
        Engine().add_rule(rule)


def test_streams_union_of_steps() -> None:
    rule = _rule([_step("A", stream="s1"), _step("B", stream="s2")])
    e = _engine(rule)
    assert e.on_event({"t": "A"}, 0, "s3") == []
    assert e.state_size() == 0  # s3 not offered to the matcher


# --------------------------------------------------------------- a journey per key
_JOURNEY: Rule = Rule.model_validate(
    sequence_rule(
        cmp("action", "==", "page_view"),
        cmp("action", "==", "add_to_cart"),
        cmp("action", "==", "checkout"),
        within_ms=300_000,
        id="journey",
        name="Complete Customer Journey",
        partition_by=["sensor_id"],
    )
)


def _actions(e: Engine, items: list[tuple[int, str, str]]) -> list[Match]:
    return [m for ts, u, a in items for m in e.on_event({"sensor_id": u, "action": a}, ts)]


def test_sequence_end_to_end() -> None:
    e = _engine(_JOURNEY)
    out = _actions(
        e,
        [
            (0, "u1", "page_view"),
            (1000, "u1", "page_view"),
            (2000, "u2", "page_view"),
            (3000, "u1", "scroll"),
            (4000, "u1", "add_to_cart"),
            (5000, "u1", "checkout"),
            (6000, "u1", "checkout"),
        ],
    )
    (m,) = out  # the first view starts the run, completion ends it
    assert m.partition_key == ("u1",)
    assert _ts(m) == [0, 4000, 5000]
    assert m.details == {"duration_ms": 5000}
    assert m.severity == "info"
    late = _engine(_JOURNEY)
    assert (
        _actions(late, [(0, "u", "page_view"), (1, "u", "add_to_cart"), (300_001, "u", "checkout")])
        == []
    )


def test_start_ts_per_run() -> None:
    """Each run has its own start: B@11 s is too late for the run of A@0 but not for A@8 s."""
    rule = sequence_rule(
        cmp("action", "==", "A"),
        cmp("action", "==", "B"),
        within_ms=10_000,
        id="ab",
        partition_by=["sensor_id"],
    )
    e = _engine(Rule.model_validate(rule))
    (m,) = _actions(e, [(0, "u", "A"), (8000, "u", "A"), (11_000, "u", "B")])
    assert _ts(m) == [8000, 11_000]


def test_a_run_from_time_zero_expires_like_any_other() -> None:
    rule = sequence_rule(
        cmp("action", "==", "A"), cmp("action", "==", "B"), within_ms=10_000, id="ab",
        partition_by=["sensor_id"],
    )  # fmt: skip
    e = _engine(Rule.model_validate(rule))
    assert _actions(e, [(0, "u", "A"), (100_000, "u", "B")]) == []


# --------------------------------------------------- a brute-force model of a relaxed sequence
_CHECKS = [("value", ">", 70), ("status", "in", ["warn", "error"]), ("value", "<", 30)]


def _holds(event: dict[str, Any], check: tuple[str, str, Any]) -> bool:
    field, op, value = check
    if field not in event:
        return False
    if op == "in":
        return bool(event[field] in value)
    return bool(event[field] > value if op == ">" else event[field] < value)


def _model(within_ms: int, events: list[dict[str, Any]], ts: list[int]) -> list[int]:
    """Written from the documented semantics, not from the engine: relaxed steps, at most one
    step per run and event; each event that holds step 0 starts a run (also after it advanced
    others); runs older than ``within_ms`` are dropped first; the first completion emits one
    match at that event and drops every run (``skip_past_last``)."""
    runs: list[list[int]] = []  # [start_ts, next step]
    out: list[int] = []
    for e, t in zip(events, ts, strict=True):
        hits = [_holds(e, c) for c in _CHECKS]
        runs = [r for r in runs if t - r[0] <= within_ms]
        done = False
        for r in runs:
            if hits[r[1]]:
                r[1] += 1
                done = done or r[1] == len(_CHECKS)
        if hits[0]:
            runs.append([t, 1])
        if done:
            out.append(t)
            runs = []
    return out


_EVENT = st.fixed_dictionaries(
    {},
    optional={
        "value": st.one_of(st.integers(0, 100), st.floats(0, 100, allow_nan=False)),
        "status": st.sampled_from(["ok", "warn", "error"]),
    },
)


@settings(max_examples=int(os.environ.get("SEQUENCE_EXAMPLES", "300")), deadline=None)
@given(
    st.lists(st.tuples(_EVENT, st.one_of(st.just(0), st.integers(1, 20_000))), max_size=60),
    st.sampled_from([15_000, 3_600_000]),
)
def test_sequence_equals_the_model(items: list[tuple[dict[str, Any], int]], within: int) -> None:
    rule = sequence_rule(*(cmp(*c) for c in _CHECKS), within_ms=within)
    e = _engine(Rule.model_validate(rule))
    ts = [1_700_000_000_000 + sum(gap for _, gap in items[: i + 1]) for i in range(len(items))]
    events = [ev for ev, _ in items]
    got = [m.ts_ms for ev, t in zip(events, ts, strict=True) for m in e.on_event(ev, t)]
    assert got == _model(within, events, ts)


# --- final review G: the completing event and step 0 ------------------------


def test_completing_event_that_satisfies_step_0_starts_a_new_run() -> None:
    """``A -> A`` (first and last steps not mutually exclusive) on ``A A A A``.

    Documented order per event: existing runs first, then a new run may start (so the event
    that completes a match also starts a run). What happens to that run is the skip strategy:
    ``no_skip`` keeps every run that can continue, so matches overlap and each completing A
    starts the next one; ``skip_to_next`` drops only runs sharing an emitted match's first
    event, so the new run (first event = the completing A) survives too; ``skip_past_last``
    drops every run started at or before the match's last event, including the run just
    started by the completing event, so matches do not overlap.
    """
    steps = [_step("A", alias="first"), _step("A", alias="second")]
    overlapping = [[0, 1000], [1000, 2000], [2000, 3000]]
    for skip in ("no_skip", "skip_to_next"):
        out = _feed(_engine(_rule(steps, skip=skip)), "A A A A")
        assert [_ts(m) for m in out] == overlapping, skip
        assert [m.event_ts for m in out][1] == {"first": [1000], "second": [2000]}
    out = _feed(_engine(_rule(steps, skip="skip_past_last")), "A A A A")
    assert [_ts(m) for m in out] == [[0, 1000], [2000, 3000]]

from typing import Any

import pytest
from pydantic import ValidationError

from patternstudio.ir.models import (
    Cmp,
    EventNode,
    Quantifier,
    Ref,
    Rule,
    SequenceNode,
    Step,
    WindowNode,
    WindowSpec,
)
from patternstudio.ir.validate import RuleValidationError

from ..timing import within


def ev(alias: str | None = None, where: Cmp | None = None) -> EventNode:
    return EventNode(alias=alias, where=where)


def rule(pattern: SequenceNode | WindowNode | EventNode) -> Rule:
    return Rule(id="r1", name="r", pattern=pattern)


def test_valid_sequence_rule_ok() -> None:
    r = rule(
        SequenceNode(
            steps=[
                Step(event=ev("a")),
                Step(
                    event=ev("b", Cmp(field="temp", op=">", value=Ref(ref="a.temp"))),
                    quantifier=Quantifier(min=1, max=None),
                ),
            ],
            within_ms=1000,
        )
    )
    assert r.ir_version == 2


def test_cmp_value_ref_coercion() -> None:
    c = Cmp.model_validate({"field": "t", "op": ">", "value": {"ref": "a.t"}})
    assert isinstance(c.value, Ref)
    assert Cmp(field="t", op="in", value=[1, 2]).value == [1, 2]
    assert Cmp(field="t", op=">", value=3).value == 3


def test_rejects_empty_steps() -> None:
    with pytest.raises(ValidationError, match="sequence must have at least one step"):
        rule(SequenceNode(steps=[]))


def test_rejects_window_size_not_positive() -> None:
    with pytest.raises(ValidationError, match="tumbling window requires positive size_ms"):
        rule(
            WindowNode(
                window=WindowSpec(type="tumbling", size_ms=0),
                field="t",
                agg="avg",
                op=">",
                value=1,
            )
        )


def test_rejects_session_without_gap() -> None:
    with pytest.raises(ValidationError, match="session window requires positive gap_ms"):
        rule(
            WindowNode(
                window=WindowSpec(type="session", size_ms=10),
                field="t",
                agg="avg",
                op=">",
                value=1,
            )
        )


def test_rejects_quantifier_min_gt_max() -> None:
    with pytest.raises(ValidationError, match="quantifier min must be <= max"):
        rule(SequenceNode(steps=[Step(event=ev(), quantifier=Quantifier(min=3, max=2))]))


def test_rejects_trailing_not_without_within() -> None:
    steps = [Step(event=ev("a")), Step(event=ev(), mode="not")]
    with pytest.raises(ValidationError, match="a trailing 'not' step requires within_ms"):
        rule(SequenceNode(steps=steps))
    rule(SequenceNode(steps=steps, within_ms=500))


def test_rejects_leading_not_step() -> None:
    steps = [Step(event=ev(), mode="not"), Step(event=ev("b"))]
    with pytest.raises(ValidationError, match="must start with a 'match' step"):
        rule(SequenceNode(steps=steps, within_ms=5))


def test_rejects_alias_on_not_step() -> None:
    with pytest.raises(ValidationError, match="a 'not' step may not define an alias"):
        rule(
            SequenceNode(steps=[Step(event=ev("a")), Step(event=ev("b"), mode="not")], within_ms=5)
        )


def test_rejects_unknown_alias_ref() -> None:
    steps = [
        Step(event=ev("a")),
        Step(event=ev("c", Cmp(field="temp", op=">", value=Ref(ref="b.temp")))),
    ]
    with pytest.raises(ValidationError, match="reference to unknown or later alias: 'b.temp'"):
        rule(SequenceNode(steps=steps))


def test_rejects_unknown_aggregator() -> None:
    with pytest.raises(ValidationError, match="unknown aggregator: 'median'"):
        rule(
            WindowNode(
                window=WindowSpec(type="tumbling", size_ms=10),
                field="t",
                agg="median",
                op=">",
                value=1,
            )
        )


def test_roundtrip_json() -> None:
    r = rule(
        SequenceNode(
            steps=[
                Step(event=ev("a")),
                Step(event=ev(None, Cmp(field="t", op="<", value=Ref(ref="a.t")))),
            ]
        )
    )
    assert Rule.model_validate_json(r.model_dump_json()) == r


# --- final review fix D: validation gaps and parked T2 negative tests --------


def _is(field: str, value: Any) -> dict[str, Any]:
    return {"kind": "cmp", "field": field, "op": "==", "value": value}


def _ref(field: str, ref: str) -> dict[str, Any]:
    return {"kind": "cmp", "field": field, "op": "==", "value": {"ref": ref}}


def _seq(*steps: dict[str, Any], within_ms: int | None = None) -> dict[str, Any]:
    return {"kind": "sequence", "steps": list(steps), "within_ms": within_ms}


def _ev(alias: str | None = None, where: dict[str, Any] | None = None) -> dict[str, Any]:
    return {"kind": "event", "alias": alias, "where": where}


def _win(window: dict[str, Any], where: dict[str, Any] | None = None) -> dict[str, Any]:
    node = {"kind": "window", "window": window, "field": "v", "agg": "avg", "op": ">", "value": 1}
    return {**node, "where": where}


def _rule_dict(pattern: dict[str, Any], **extra: Any) -> Rule:
    return Rule.model_validate({"id": "r", "name": "r", "pattern": pattern, **extra})


def test_semantic_errors_are_rule_validation_errors() -> None:
    with pytest.raises(ValidationError) as info:
        rule(SequenceNode(steps=[]))
    assert isinstance(info.value.errors()[0]["ctx"]["error"], RuleValidationError)


@pytest.mark.parametrize(
    ("pattern", "extra", "message"),
    [
        (
            _win({"type": "sliding", "size_ms": -5}),
            {},
            "sliding window requires positive size_ms",
        ),
        (_seq({"event": _ev("a")}, within_ms=0), {}, "within_ms must be positive"),
        (_seq({"event": _ev("a")}, within_ms=-1), {}, "within_ms must be positive"),
        (
            {"kind": "all_of", "items": [_ev("a"), _ev("b")], "within_ms": 0},
            {},
            "all_of within_ms must be positive",
        ),
        (
            {"kind": "all_of", "items": [_ev("a"), _ev("b")], "within_ms": -5},
            {},
            "all_of within_ms must be positive",
        ),
        (
            _seq({"event": _ev("a"), "quantifier": {"min": -1, "max": 2}}),
            {},
            "quantifier min must be >= 0",
        ),
        (
            _seq({"event": _ev("a"), "quantifier": {"min": 0, "max": 0}}),
            {},
            r"quantifier max must be >= 1 \(or None\)",
        ),
        (_seq({"event": _ev("a")}, {"event": _ev("a")}), {}, "duplicate alias: 'a'"),
        ({"kind": "all_of", "items": [_ev("a"), _ev("a")]}, {}, "duplicate alias: 'a'"),
        ({"kind": "all_of", "items": []}, {}, "composite pattern must have at least one item"),
        ({"kind": "any_of", "items": []}, {}, "composite pattern must have at least one item"),
        (
            _seq(
                {"event": _ev("a")},
                {
                    "event": _ev("b"),
                    "quantifier": {"min": 1, "max": None, "until": _ref("x", "c.x")},
                },
                {"event": _ev("c")},
            ),
            {},
            "reference to unknown or later alias: 'c.x'",
        ),
        (_ev("a"), {"cooldown_ms": -1}, "cooldown_ms must be >= 0"),
        (
            _ev("a"),
            {"allowed_lateness_ms": -100, "time_semantics": "event"},
            "allowed_lateness_ms must be >= 0",
        ),
        (_ev("a"), {"partition_by": ["k", "k"]}, r"duplicate partition_by field in \['k', 'k'\]"),
        (
            _seq({"event": _ev("step_1")}, {"event": _ev()}),
            {},
            "alias 'step_1' is reserved: 'step_<n>' names unaliased sequence steps",
        ),
        (_ev("step_0"), {}, "alias 'step_0' is reserved"),
        (
            {"kind": "all_of", "items": [_ev("a"), _ev("b", _ref("y", "a.y"))]},
            {},
            (
                "reference 'a.y' in an event pattern outside a sequence: Refs are only allowed "
                "inside a sequence"
            ),
        ),
        (
            {"kind": "any_of", "items": [_ev("a"), _ev("b", _ref("y", "a.y"))]},
            {},
            "reference 'a.y' in an event pattern outside a sequence",
        ),
        (_ev("a", _ref("y", "a.y")), {}, "reference 'a.y' in an event pattern outside"),
        (
            {
                "kind": "all_of",
                "items": [
                    _ev("a"),
                    _win({"type": "sliding", "size_ms": 10}, _ref("y", "a.y")),
                ],
            },
            {},
            "reference 'a.y' in a window 'where'",
        ),
        (
            {
                "kind": "all_of",
                "items": [_seq({"event": _ev("a")}), _seq({"event": _ev("b", _ref("y", "a.y"))})],
            },
            {},
            "reference to unknown or later alias: 'a.y'",
        ),
    ],
)
def test_rejects_invalid_rule(pattern: dict[str, Any], extra: dict[str, Any], message: str) -> None:
    with pytest.raises(ValidationError, match=message):
        _rule_dict(pattern, **extra)


def test_refs_and_aliases_still_valid_where_bindings_exist() -> None:
    seq = _seq(
        {"event": _ev("a")},
        {"event": _ev(None, _ref("y", "a.y")), "mode": "not"},
        {"event": _ev("b", _ref("y", "a.y")), "quantifier": {"min": 1, "max": None}},
        {"event": _ev("c")},
        within_ms=1000,
    )
    seq["steps"][2]["quantifier"]["until"] = _ref("z", "a.z")
    _rule_dict(seq)
    # a sequence nested in a composite keeps its own Ref scope; aliases stay rule-unique
    _rule_dict({"kind": "all_of", "items": [_ev("x"), seq], "within_ms": 10})
    _rule_dict(_seq({"event": _ev("step")}, {"event": _ev("step_a")}, {"event": _ev("my_step_1")}))
    _rule_dict(_seq({"event": _ev("a"), "quantifier": {"min": 0, "max": 1}}, {"event": _ev("b")}))
    _rule_dict(_ev("a"), partition_by=["k", "j"], cooldown_ms=0, allowed_lateness_ms=0)


def test_nested_and_or_depth_30_validates_fast() -> None:
    import time

    from patternstudio.ir.models import Rule

    node: dict[str, object] = {"kind": "cmp", "field": "t", "op": ">", "value": 1}
    for i in range(30):
        node = {"kind": "and" if i % 2 else "or", "items": [node]}
    payload = {
        "ir_version": 2,
        "id": "r",
        "name": "r",
        "pattern": {"kind": "event", "where": node},
    }
    t0 = time.perf_counter()
    rule = Rule.model_validate(payload)
    assert within(time.perf_counter() - t0, 0.5)
    assert rule.pattern.kind == "event"  # type: ignore[union-attr]


def test_missing_or_unknown_kind_fails_fast() -> None:
    import pytest
    from pydantic import ValidationError

    from patternstudio.ir.models import Rule

    for where in ({"items": []}, {"kind": "nope"}, {"field": "t", "op": ">", "value": 1}):
        with pytest.raises(ValidationError):
            Rule.model_validate(
                {
                    "id": "r",
                    "name": "r",
                    "pattern": {"kind": "event", "where": where},
                }
            )
    with pytest.raises(ValidationError):
        Rule.model_validate({"id": "r", "name": "r", "pattern": {"items": []}})

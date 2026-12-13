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

INVALID = (RuleValidationError, ValidationError)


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
    with pytest.raises(INVALID):
        rule(SequenceNode(steps=[]))


def test_rejects_window_size_not_positive() -> None:
    with pytest.raises(INVALID):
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
    with pytest.raises(INVALID):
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
    with pytest.raises(INVALID):
        rule(SequenceNode(steps=[Step(event=ev(), quantifier=Quantifier(min=3, max=2))]))


def test_rejects_trailing_not_without_within() -> None:
    steps = [Step(event=ev("a")), Step(event=ev(), mode="not")]
    with pytest.raises(INVALID):
        rule(SequenceNode(steps=steps))
    rule(SequenceNode(steps=steps, within_ms=500))


def test_rejects_leading_not_step() -> None:
    steps = [Step(event=ev(), mode="not"), Step(event=ev("b"))]
    with pytest.raises(INVALID, match="must start with a 'match' step"):
        rule(SequenceNode(steps=steps, within_ms=5))


def test_rejects_alias_on_not_step() -> None:
    with pytest.raises(INVALID):
        rule(
            SequenceNode(steps=[Step(event=ev("a")), Step(event=ev("b"), mode="not")], within_ms=5)
        )


def test_rejects_unknown_alias_ref() -> None:
    steps = [
        Step(event=ev("a")),
        Step(event=ev("c", Cmp(field="temp", op=">", value=Ref(ref="b.temp")))),
    ]
    with pytest.raises(INVALID):
        rule(SequenceNode(steps=steps))


def test_rejects_unknown_aggregator() -> None:
    with pytest.raises(INVALID):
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

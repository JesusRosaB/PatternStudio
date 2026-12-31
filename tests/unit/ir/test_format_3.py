"""Rule format 3: what a new rule may say (R8 and R26 fields, R10, R13)."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from patternstudio.ir import IR_VERSION, Rule, RuleValidationError, is_current_ir
from patternstudio.ir.models import DEFAULT_MAX_RUN_EVENTS, SequenceNode, WindowNode
from tests.rules import cmp, sequence, threshold, window

MISSING = object()


def refusal(doc: dict[str, Any]) -> RuleValidationError:
    """The semantic error that refuses ``doc`` (a failure if it is accepted or refused otherwise)."""
    with pytest.raises(ValidationError) as info:
        Rule.model_validate(doc)
    causes = [e.get("ctx", {}).get("error") for e in info.value.errors()]
    assert len(causes) == 1 and isinstance(causes[0], RuleValidationError), info.value
    return causes[0]


def code(doc: dict[str, Any]) -> str:
    return refusal(doc).code


def test_the_format_is_3() -> None:
    assert IR_VERSION == 3
    assert Rule.model_validate(threshold("v", ">", 1)).ir_version == 3
    with pytest.raises(ValidationError):
        Rule.model_validate({**threshold("v", ">", 1), "ir_version": 2})
    assert not is_current_ir({"ir_version": 3.0}) and not is_current_ir({"ir_version": True})
    assert is_current_ir({"ir_version": 2}) and is_current_ir({"ir_version": 3})


def _emit(kind: str, **spec: Any) -> str:
    size = {"gap_ms": 1000} if kind == "session" else {"size_ms": 1000}
    pattern = Rule.model_validate(window(kind, "v", "avg", ">", 1, **size, **spec)).pattern
    assert isinstance(pattern, WindowNode)
    return pattern.emit


def test_new_window_defaults() -> None:
    assert [_emit(k) for k in ("tumbling", "session", "sliding")] == [
        "on_close",
        "on_close",
        "every_event",
    ]


@pytest.mark.parametrize("kind", ["tumbling", "session"])
def test_every_event_can_be_asked_for(kind: str) -> None:
    doc = window(kind, "v", "avg", ">", 1, size_ms=1000, gap_ms=1000)
    doc["pattern"]["emit"] = "every_event"
    assert Rule.model_validate(doc).pattern.emit == "every_event"  # type: ignore[union-attr]


def test_on_close_on_sliding_is_refused() -> None:
    doc = window("sliding", "v", "avg", ">", 1, size_ms=1000)
    doc["pattern"]["emit"] = "on_close"
    error = refusal(doc)
    assert error.code == "invalid_rule" and error.path.endswith("emit")
    doc["pattern"]["emit"] = "every_event"
    Rule.model_validate(doc)


def test_on_close_on_a_nested_sliding_window_names_its_path() -> None:
    inner = window("sliding", "v", "avg", ">", 1, size_ms=1000)["pattern"] | {"emit": "on_close"}
    doc = threshold("v", ">", 1) | {"pattern": {"kind": "any_of", "items": [inner]}}
    assert refusal(doc).path == "pattern.items.0.emit"


@pytest.mark.parametrize("op", [">", ">=", "<", "<="])
@pytest.mark.parametrize("value", ["75", True, None, [1], MISSING], ids=repr)
def test_numeric_ops_need_numbers(op: str, value: Any) -> None:
    doc = threshold("v", op, 0)
    if value is MISSING:
        del doc["pattern"]["where"]["value"]
    else:
        doc["pattern"]["where"]["value"] = value
    error = refusal(doc)
    assert error.code == "invalid_literal" and error.path == "pattern.where.value"


@pytest.mark.parametrize("op", [">", ">=", "<", "<="])
@pytest.mark.parametrize("value", [75, -1.5, 0, 10**400])
def test_numeric_ops_take_numbers(op: str, value: float) -> None:
    Rule.model_validate(threshold("v", op, value))


@pytest.mark.parametrize("value", ["75", True, None])
def test_a_window_value_on_a_numeric_op_is_a_number(value: Any) -> None:
    assert code(window("tumbling", "v", "avg", ">", value, size_ms=1000)) == "invalid_literal"


def test_a_numeric_op_in_a_sequence_names_its_path() -> None:
    doc = sequence(cmp("a", "==", 1), {"kind": "and", "items": [cmp("v", ">", "9")]})
    assert refusal(doc).path == "pattern.steps.1.event.where.items.0.value"


def test_a_ref_is_a_value_of_any_op() -> None:
    first = {"kind": "event", "alias": "a", "where": cmp("v", ">", 1)}
    Rule.model_validate(sequence(first, cmp("v", ">", {"ref": "a.v"})))


def test_other_ops_take_any_literal() -> None:
    for value in ("75", True, None, [1], {"a": 1}):
        Rule.model_validate(threshold("v", "==", value))


def _between(value: Any) -> dict[str, Any]:
    return threshold("v", "between", value)


def test_between() -> None:
    Rule.model_validate(_between([1, 2.5]))
    assert (
        code(_between(["1", 2]))
        == code(_between([True, 2]))
        == code(_between([1]))
        == ("invalid_literal")
    )
    assert code(_between([3, 2])) == "invalid_literal"


def test_non_finite_numbers_are_not_literals() -> None:
    assert code(threshold("v", ">", float("nan"))) == "invalid_literal"
    assert code(_between([float("-inf"), 2])) == "invalid_literal"


@pytest.mark.parametrize("output", [{}, None, {"text": "hot"}])
def test_output_is_refused(output: Any) -> None:
    with pytest.raises(ValidationError):
        Rule.model_validate({**threshold("v", ">", 1), "output": output})
    assert "output" not in Rule.model_fields


def _quantified(**quantifier: Any) -> dict[str, Any]:
    step = {"event": {"kind": "event", "where": cmp("v", ">", 1)}, "quantifier": quantifier}
    return sequence(cmp("a", "==", 1), step, within_ms=1000)


def _step_bound(doc: dict[str, Any]) -> int | None:
    pattern = Rule.model_validate(doc).pattern
    assert isinstance(pattern, SequenceNode)
    q = pattern.steps[1].quantifier
    assert q is not None
    return q.max_run_events


def test_run_bound_default() -> None:
    assert DEFAULT_MAX_RUN_EVENTS == 1000
    assert _step_bound(_quantified(min=1, max=None)) == 1000
    assert _step_bound(_quantified(min=0, max=None)) == 1000
    assert _step_bound(_quantified(min=1, max=None, max_run_events=7)) == 7
    assert _step_bound(_quantified(min=1, max=3)) is None
    assert code(_quantified(min=1, max=None, max_run_events=0)) == "invalid_rule"


def test_a_bound_on_a_step_with_a_maximum_is_refused() -> None:
    error = refusal(_quantified(min=1, max=3, max_run_events=10))
    assert error.code == "invalid_rule" and error.path.endswith("max_run_events")


def test_a_valid_rule_dumps_and_reads_the_same() -> None:
    doc = window("tumbling", "v", "avg", ">", 1, size_ms=1000)
    rule = Rule.model_validate(doc)
    assert Rule.model_validate(rule.model_dump()) == rule
    assert rule.model_dump()["pattern"]["emit"] == "on_close"


# ----------------------------------------- literals that can never match (R10, after Task 10)


@pytest.mark.parametrize("op", ["contains", "starts_with", "ends_with", "regex"])
@pytest.mark.parametrize("value", [5, 5.0, True, None, ["a"], {"a": 1}], ids=repr)
def test_text_ops_need_a_text(op: str, value: Any) -> None:
    error = refusal(threshold("v", op, value))
    assert error.code == "invalid_literal" and error.path == "pattern.where.value"


@pytest.mark.parametrize("op", ["contains", "starts_with", "ends_with", "regex"])
def test_text_ops_take_a_text(op: str) -> None:
    Rule.model_validate(threshold("v", op, "a"))
    Rule.model_validate(threshold("v", op, ""))


def test_a_regex_text_still_goes_through_the_regex_check(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(pattern: str) -> None:
        raise ValueError("no")

    monkeypatch.setattr("patternstudio.ir.validate.REGEX_CHECK", refuse)
    assert code(threshold("v", "regex", "a")) == "regex_unsupported"


@pytest.mark.parametrize("value", [1, True, None, {"a": 1}], ids=repr)
def test_in_needs_a_list_or_a_text(value: Any) -> None:
    error = refusal(threshold("v", "in", value))
    assert error.code == "invalid_literal" and error.path == "pattern.where.value"


@pytest.mark.parametrize("value", [[1, "a"], [], "abc"], ids=repr)
def test_in_takes_a_list_or_a_text(value: Any) -> None:
    Rule.model_validate(threshold("v", "in", value))


def test_a_never_matching_literal_under_not_names_its_path() -> None:
    doc = threshold("v", ">", 1)
    doc["pattern"]["where"] = {"kind": "not", "item": cmp("v", "contains", 7)}
    assert refusal(doc).path == "pattern.where.item.value"


@pytest.mark.parametrize("op", ["contains", "starts_with", "ends_with", "regex", "in", "exists"])
def test_a_window_op_compares_numbers(op: str) -> None:
    error = refusal(window("tumbling", "v", "avg", op, "a", size_ms=1000))
    assert error.code == "invalid_literal" and error.path == "pattern.op"


@pytest.mark.parametrize("op", [">", ">=", "<", "<=", "==", "!="])
def test_a_window_takes_ordered_and_equality_ops(op: str) -> None:
    Rule.model_validate(window("tumbling", "v", "avg", op, 3, size_ms=1000))
    Rule.model_validate(window("tumbling", "v", "avg", "between", [1, 3], size_ms=1000))


@pytest.mark.parametrize("op", ["==", "!="])
@pytest.mark.parametrize("value", ["3", True, None, [3]], ids=repr)
def test_a_window_equality_needs_a_number(op: str, value: Any) -> None:
    error = refusal(window("tumbling", "v", "avg", op, value, size_ms=1000))
    assert error.code == "invalid_literal" and error.path == "pattern.value"

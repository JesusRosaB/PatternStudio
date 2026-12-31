"""PatternStudio IR v2 models."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Annotated, Any, Final, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

IR_VERSION: Final = 2
"""The ``ir_version`` that this release reads and writes."""
UNKNOWN_RULE_FORMAT: Final = f"unknown rule format: a rule needs ir_version: {IR_VERSION}"
"""Why a document in another format (a rule of 1.x included) is refused."""


def is_current_ir(doc: Mapping[str, Any]) -> bool:
    """Whether ``doc`` says it is in the format of this release (``ir_version`` 2, not ``true``)."""
    version = doc.get("ir_version")
    return version == IR_VERSION and not isinstance(version, bool)


Op = Literal[
    ">", "<", ">=", "<=", "==", "!=", "between", "in", "contains",
    "starts_with", "ends_with", "regex", "exists",
]  # fmt: skip

AGGREGATORS = (
    "avg", "sum", "max", "min", "count", "stddev", "variance",
    "p50", "p90", "p95", "p99", "rate", "delta", "first", "last", "distinct_count",
)  # fmt: skip


class _Base(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Ref(_Base):
    ref: str  # "alias.field" of an earlier step


class Cmp(_Base):
    kind: Literal["cmp"] = "cmp"
    field: str
    op: Op
    value: Ref | Any = None


class And(_Base):
    kind: Literal["and"] = "and"
    items: list[Predicate]


class Or(_Base):
    kind: Literal["or"] = "or"
    items: list[Predicate]


class Not(_Base):
    kind: Literal["not"] = "not"
    item: Predicate


# Discriminated on ``kind`` (required in the input): validation is linear in the size of the rule.
# Undiscriminated unions made pydantic try every member at every level (exponential in depth).
Predicate = Annotated[Cmp | And | Or | Not, Field(discriminator="kind")]


class EventNode(_Base):
    kind: Literal["event"] = "event"
    stream: str = "default"
    alias: str | None = None
    where: Predicate | None = None


class Quantifier(_Base):
    min: int = 1
    max: int | None = 1  # None = unbounded
    greedy: bool = True
    until: Predicate | None = None


class Step(_Base):
    event: EventNode
    mode: Literal["match", "not"] = "match"
    contiguity: Literal["strict", "relaxed", "any"] = "relaxed"
    quantifier: Quantifier | None = None


class SequenceNode(_Base):
    kind: Literal["sequence"] = "sequence"
    steps: list[Step]
    within_ms: int | None = None


class WindowSpec(_Base):
    type: Literal["tumbling", "sliding", "session"]
    size_ms: int | None = None
    gap_ms: int | None = None


class WindowNode(_Base):
    kind: Literal["window"] = "window"
    stream: str = "default"
    where: Predicate | None = None
    window: WindowSpec
    field: str
    agg: str  # one of AGGREGATORS
    op: Op
    value: Any


class AllOf(_Base):
    kind: Literal["all_of"] = "all_of"
    items: list[PatternNode]
    within_ms: int | None = None  # any order


class AnyOf(_Base):
    kind: Literal["any_of"] = "any_of"
    items: list[PatternNode]


PatternNode = Annotated[
    EventNode | SequenceNode | WindowNode | AllOf | AnyOf, Field(discriminator="kind")
]


class Rule(_Base):
    ir_version: Literal[2] = 2
    id: str
    name: str
    description: str = ""
    severity: Literal["info", "warning", "critical"] = "info"
    enabled: bool = True
    tags: list[str] = []
    pattern: PatternNode
    partition_by: list[str] = []
    time_semantics: Literal["processing", "event"] = "processing"
    allowed_lateness_ms: int = 0
    skip: Literal["no_skip", "skip_past_last", "skip_to_next"] = "skip_past_last"
    cooldown_ms: int = 0
    output: dict[str, Any] | None = None  # reserved for alert templates: only empty is accepted

    @model_validator(mode="after")
    def _validate_ir(self) -> Rule:
        from patternstudio.ir.validate import validate_rule

        validate_rule(self)
        return self


for _m in (And, Or, Not, EventNode, Step, SequenceNode, WindowNode, AllOf, AnyOf, Rule):
    _m.model_rebuild()

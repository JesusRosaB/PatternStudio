"""PatternStudio rule models, format 3 (``ir_version: 3``)."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Annotated, Any, Final, Literal, get_args

from pydantic import BaseModel, ConfigDict, Field, model_validator

IR_VERSION: Final = 3
"""The ``ir_version`` that this release writes. It reads 2 too, through
:func:`patternstudio.ir.upgrade`."""
UNKNOWN_RULE_FORMAT: Final = f"unknown rule format: a rule needs ir_version: {IR_VERSION}"
"""Why a document in another format (a rule of 1.x included) is refused."""


READABLE_VERSIONS: Final = (2, IR_VERSION)
"""The formats this release reads: 2 is upgraded when read (:func:`patternstudio.ir.upgrade`)."""
DEFAULT_MAX_RUN_EVENTS: Final = 1000
"""``max_run_events`` of a repeating step without a maximum when the rule does not say it."""


def is_current_ir(doc: Mapping[str, Any]) -> bool:
    """Whether ``doc`` says it is in a format this release reads (``ir_version`` 2 or 3, an
    integer: not ``true`` or ``2.0``)."""
    version = doc.get("ir_version")
    return type(version) is int and version in READABLE_VERSIONS


Op = Literal[
    ">", "<", ">=", "<=", "==", "!=", "between", "in", "contains",
    "starts_with", "ends_with", "regex", "exists",
]  # fmt: skip

WindowOp = Literal[">", "<", ">=", "<=", "==", "!=", "between"]
"""The operators that can compare the aggregate of a window, a number. ``WindowNode.op`` keeps the
type ``Op``, so that validation names any other one as ``invalid_literal`` at ``pattern.op``; the
OpenAPI document, and so the console, offer only these."""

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
    max_run_events: int | None = None
    """Most events one run may hold for this step; only for a step without ``max``, where it is
    filled with :data:`DEFAULT_MAX_RUN_EVENTS` when left out."""

    @model_validator(mode="after")
    def _default_bound(self) -> Quantifier:
        if self.max is None and self.max_run_events is None:
            self.max_run_events = DEFAULT_MAX_RUN_EVENTS
        return self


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
    op: Op = Field(json_schema_extra={"enum": list(get_args(WindowOp))})  # validated: WindowOp
    value: Any
    emit: Literal["on_close", "every_event"] = "on_close"
    """When the window alerts: once when it closes, or at every event that meets the condition.
    Left out, ``on_close`` for tumbling and session windows and ``every_event`` for sliding ones
    (whose only meaning it is)."""

    @model_validator(mode="before")
    @classmethod
    def _default_emit(cls, data: Any) -> Any:
        if isinstance(data, dict) and "emit" not in data:
            spec = data.get("window")
            kind = spec.get("type") if isinstance(spec, dict) else getattr(spec, "type", None)
            if kind == "sliding":
                return {**data, "emit": "every_event"}
        return data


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
    ir_version: Literal[3] = 3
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

    @model_validator(mode="after")
    def _validate_ir(self) -> Rule:
        from patternstudio.ir.validate import validate_rule

        validate_rule(self)
        return self


for _m in (And, Or, Not, EventNode, Quantifier, Step, SequenceNode, WindowNode, AllOf, AnyOf, Rule):
    _m.model_rebuild()

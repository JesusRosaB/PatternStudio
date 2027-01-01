"""Request parsing and response shapes for the rules and streams routes."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from typing import Annotated, Any, NotRequired, TypedDict

from fastapi import Path
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

from patternstudio.api.errors import ApiError
from patternstudio.api.messages import translate
from patternstudio.api.settings import Settings
from patternstudio.api.shape import check_payload_shape
from patternstudio.api.store import InvalidRule, StoredRule
from patternstudio.api.streams import MAX_FIELDS, FieldType
from patternstudio.explain import Lang
from patternstudio.ir.models import UNKNOWN_RULE_FORMAT, Rule
from patternstudio.ir.upgrade import UpgradeError, upgrade
from patternstudio.ir.validate import RuleValidationError, run_bounds

RULE_ID_PATTERN = r"^[A-Za-z0-9_.:-]{1,128}$"
_RULE_ID_RE = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
STREAM_NAME_PATTERN = r"^[A-Za-z0-9_.-]{1,64}$"
RuleId = Annotated[str, Path(pattern=RULE_ID_PATTERN)]
StreamName = Annotated[str, Path(pattern=STREAM_NAME_PATTERN)]


class StoredRuleOut(TypedDict):
    rule: dict[str, Any]
    version: int
    deploy_status: str
    deploy_error: str | None
    created_at_ms: int
    updated_at_ms: int
    invalid: str | None


class OverflowOut(TypedDict):
    """Runs of the rule dropped because a step went over its ``max_run_events`` (R26): how many,
    and the time of the last one (``None`` before the first)."""

    count: int
    last_ms: int | None


class RuleOut(StoredRuleOut):
    """``GET /v2/rules/{id}``: the stored rule and its overflows (one server: those of its alert
    log; with Kafka: those in the dead-letter topic of the workers, when the API reads it)."""

    overflow: OverflowOut


class RuleChangeOut(StoredRuleOut):
    """The answer of a rule change: ``rules_position`` is the offset after the change in the rules
    topic, which the workers report as ``patternstudio_rule_feed_position``; ``None`` when nothing
    was written there, or there is no rules topic. ``routed``: whether routers copy the events of
    the rule into a topic keyed by its ``partition_by`` (R28): only with ``--config-topic``, for
    an enabled rule over several topics or whose ``partition_by`` does not fit the event key.
    ``upgraded_from``: 2 when the body was a rule of format 2, which was upgraded; absent for a body
    of format 3."""

    rules_position: int | None
    routed: bool
    upgraded_from: NotRequired[int]


class VersionOut(TypedDict):
    version: int
    created_at_ms: int
    note: str
    rule: dict[str, Any]
    invalid: str | None


def stored_out(s: StoredRule | InvalidRule, lang: Lang = "en") -> StoredRuleOut:
    """``invalid`` says why this release refuses the stored rule (``None``: it does not)."""
    return {
        "rule": s.document if isinstance(s, InvalidRule) else s.rule.model_dump(mode="json"),
        "version": s.version,
        "deploy_status": s.deploy_status,
        "deploy_error": s.deploy_error,
        "created_at_ms": s.created_at_ms,
        "updated_at_ms": s.updated_at_ms,
        "invalid": translate(s.reason, lang) if isinstance(s, InvalidRule) else None,
    }


MAX_DETAILS = 20
MAX_TEXT = 160


def trunc(text: str) -> str:
    return text if len(text) <= MAX_TEXT else text[: MAX_TEXT - 3] + "..."


def cap_details(details: list[dict[str, str]]) -> list[dict[str, str]]:
    """At most ``MAX_DETAILS`` entries, each field at most ``MAX_TEXT`` characters."""
    return [
        {"path": trunc(d["path"]), "message": trunc(d["message"])} for d in details[:MAX_DETAILS]
    ]


def _invalid(details: list[dict[str, str]]) -> ApiError:
    return ApiError(422, "invalid_rule", "rule is invalid", cap_details(details))


def _details(exc: ValidationError) -> list[dict[str, str]]:
    out: list[dict[str, str]] = []
    # include_input/include_url False: never echo the caller's values; of ctx only the error
    for e in exc.errors(include_input=False, include_url=False)[:MAX_DETAILS]:
        cause = e.get("ctx", {}).get("error")
        if isinstance(cause, RuleValidationError):  # a check of the rule names its place
            out.append({"path": cause.path, "message": str(cause)})
            continue
        path = ".".join(str(p) for p in e.get("loc", ())) or "$"
        msg = str(e.get("msg", "invalid")).removeprefix("Value error, ")
        out.append({"path": path, "message": msg})
    return out


def _refused(exc: UpgradeError) -> ApiError:
    """422 with the reason of ``exc`` as the code: ``invalid_literal`` (R10), ``regex_unsupported``
    or ``invalid_rule``; ``unknown_rule_format`` for anything that is not format 2 or 3."""
    if exc.reason == "unknown_rule_format":
        return ApiError(422, "unknown_rule_format", UNKNOWN_RULE_FORMAT)
    cause = exc.__cause__
    if isinstance(cause, ValidationError):
        details = _details(cause)
    elif isinstance(cause, RuleValidationError):
        details = [{"path": cause.path, "message": str(cause)}]
    else:
        details = [{"path": "$", "message": exc.detail}]
    return ApiError(422, exc.reason, "rule is invalid", cap_details(details))


_GENERIC = (ValueError, TypeError, OverflowError, RecursionError, AttributeError, KeyError)


def parse_rule_body(payload: object, settings: Settings) -> tuple[Rule, int | None]:
    """The one intake of a rule body (P8): JSON with ``ir_version`` 3, or 2 (upgraded, R6 and D1)
    -> the validated ``Rule`` and ``upgraded_from`` (2, or ``None`` for a body of format 3).
    Raises ``ApiError``: anything else, a rule of 1.x included, is ``unknown_rule_format``; a value
    that its operator cannot compare is ``invalid_literal`` (R10)."""
    if not isinstance(payload, dict):
        raise ApiError(422, "invalid_rule", "rule must be a JSON object")
    check_payload_shape(payload)  # iterative, bounded: must precede anything recursive
    try:
        size = len(json.dumps(payload, ensure_ascii=False, allow_nan=False).encode("utf-8"))
    except _GENERIC:
        raise _invalid([{"path": "$", "message": "rule could not be serialised"}]) from None
    if size > settings.max_rule_bytes:
        raise ApiError(413, "rule_too_large", f"rule JSON exceeds {settings.max_rule_bytes} bytes")
    try:
        rule = upgrade(payload)
    except UpgradeError as exc:
        raise _refused(exc) from None
    except _GENERIC:
        raise _invalid([{"path": "$", "message": "rule could not be processed"}]) from None
    if _RULE_ID_RE.fullmatch(rule.id) is None:
        raise _invalid([{"path": "id", "message": "id must match [A-Za-z0-9_.:-]{1,128}"}])
    if rule.id in (".", ".."):  # a browser resolves them in a URL: /v2/rules/.. is /v2
        raise _invalid([{"path": "id", "message": "id must not be '.' or '..'"}])
    ensure_within_cap(rule, settings)
    return rule, upgraded_from(payload)


def ensure_within_cap(rule: Rule, settings: Settings) -> None:
    """422 ``max_run_events_above_cap`` when a step of ``rule`` states a ``max_run_events`` above
    the cap of this server (R26)."""
    cap = settings.max_run_events_cap
    above = [(path, n) for path, n in run_bounds(rule) if n > cap]
    if not above:
        return
    path, n = above[0]
    message = f"max_run_events of {path} is {n}, above the cap of this server: {cap}"
    details = [
        {"path": p, "message": f"max_run_events of {p} is {m}, above the cap of this server: {cap}"}
        for p, m in above
    ]
    raise ApiError(422, "max_run_events_above_cap", message, cap_details(details))


def upgraded_from(payload: Mapping[str, Any]) -> int | None:
    """2 for a body of format 2 (which :func:`parse_rule_body` took), else ``None``."""
    version = payload.get("ir_version")
    return 2 if type(version) is int and version == 2 else None


def with_upgrade[T: Mapping[str, Any]](answer: T, upgraded: int | None) -> T:
    """``answer`` with ``"upgraded_from"`` when the body was upgraded; as it is otherwise."""
    if upgraded is None:
        return answer
    return {**answer, "upgraded_from": upgraded}  # type: ignore[return-value]


class StreamBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    fields: dict[Annotated[str, Field(min_length=1, max_length=128)], FieldType] = {}
    description: Annotated[str, Field(max_length=1000)] = ""

    @field_validator("fields")
    @classmethod
    def _limit(cls, v: dict[str, str]) -> dict[str, str]:
        if len(v) > MAX_FIELDS:
            raise ValueError(f"at most {MAX_FIELDS} fields per stream")
        return v


class StreamOut(TypedDict):
    name: str
    fields: dict[str, str]
    description: str

"""Request parsing and response shapes for the rules and streams routes."""

from __future__ import annotations

import json
import re
from typing import Annotated, Any, TypedDict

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
from patternstudio.ir.validate import RuleValidationError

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


class RuleChangeOut(StoredRuleOut):
    """The answer of a rule change: ``rules_position`` is the offset after the change in the rules
    topic, which the workers report as ``patternstudio_rule_feed_position``; ``None`` when nothing
    was written there, or there is no rules topic."""

    rules_position: int | None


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
    # include_input/include_url False: never echo the caller's values; ctx is not copied either
    for e in exc.errors(include_input=False, include_url=False, include_context=False)[
        :MAX_DETAILS
    ]:
        path = ".".join(str(p) for p in e.get("loc", ())) or "$"
        msg = str(e.get("msg", "invalid")).removeprefix("Value error, ")
        out.append({"path": path, "message": msg})
    return out


_GENERIC = (ValueError, TypeError, OverflowError, RecursionError, AttributeError, KeyError)


def parse_rule_payload(payload: object, settings: Settings) -> Rule:
    """Rule JSON with ``ir_version`` 3, or 2 (upgraded) -> validated ``Rule``; raises ``ApiError``.
    Anything else, a rule of 1.x included, is ``unknown_rule_format``."""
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
        if exc.reason == "unknown_rule_format":
            raise ApiError(422, "unknown_rule_format", UNKNOWN_RULE_FORMAT) from None
        if isinstance(exc.__cause__, ValidationError):
            raise _invalid(_details(exc.__cause__)) from None
        raise _invalid([{"path": "$", "message": exc.detail}]) from None
    except RuleValidationError as exc:
        raise _invalid([{"path": "$", "message": str(exc)}]) from None
    except _GENERIC:
        raise _invalid([{"path": "$", "message": "rule could not be processed"}]) from None
    if _RULE_ID_RE.fullmatch(rule.id) is None:
        raise _invalid([{"path": "id", "message": "id must match [A-Za-z0-9_.:-]{1,128}"}])
    if rule.id in (".", ".."):  # a browser resolves them in a URL: /v2/rules/.. is /v2
        raise _invalid([{"path": "id", "message": "id must not be '.' or '..'"}])
    return rule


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

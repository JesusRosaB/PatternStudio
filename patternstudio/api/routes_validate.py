"""``POST /v2/rules/validate`` and ``GET /v2/templates``."""

from __future__ import annotations

from typing import Annotated, Any, NotRequired, TypedDict

from fastapi import APIRouter, Body, Request

from patternstudio.api.context import ApiContext, problem_details
from patternstudio.api.errors import ApiError
from patternstudio.api.lint import rule_warnings
from patternstudio.api.messages import lang_of, translate, translate_details
from patternstudio.api.safety import check_regex_safety
from patternstudio.api.schemas import parse_rule_body, with_upgrade
from patternstudio.api.templates import build_templates
from patternstudio.explain import memory_estimate_bytes


class ValidateOut(TypedDict):
    valid: bool
    rule: dict[str, Any] | None
    errors: list[dict[str, str]]
    warnings: list[str]
    # R26: one open sequence per key at the bounds of its steps, with events of 1 KB; None for a
    # rule without a repeating step without max, or an invalid one
    memory_estimate_bytes: int | None
    upgraded_from: NotRequired[int]


def _errors_of(exc: ApiError) -> list[dict[str, str]]:
    if isinstance(exc.details, list):
        return [d for d in exc.details if isinstance(d, dict)]
    return [{"path": "$", "message": exc.message}]


def build_validate_router(ctx: ApiContext) -> APIRouter:
    router = APIRouter(prefix="/v2", tags=["rules"])

    @router.post("/rules/validate", response_model=ValidateOut)
    def validate_rule(payload: Annotated[Any, Body()], request: Request) -> ValidateOut:
        """Never stores or deploys; reports problems in ``errors`` instead of failing. A rule of
        format 2 is upgraded: ``rule`` is format 3 and ``"upgraded_from": 2`` says so."""
        lang = lang_of(request)

        def refused(errors: list[dict[str, str]]) -> ValidateOut:
            errors = translate_details(errors, lang)
            return {
                "valid": False,
                "rule": None,
                "errors": errors,
                "warnings": [],
                "memory_estimate_bytes": None,
            }

        try:
            rule, upgraded = parse_rule_body(payload, ctx.settings)
        except ApiError as exc:
            return refused(_errors_of(exc))
        unsafe = check_regex_safety(rule, ctx.settings.max_event_string_len)
        if unsafe:
            return refused(problem_details(unsafe))
        out: ValidateOut = {
            "valid": True,
            "rule": rule.model_dump(mode="json"),
            "errors": [],
            "warnings": [translate(w, lang) for w in rule_warnings(rule, ctx.streams, ctx.backend)],
            "memory_estimate_bytes": memory_estimate_bytes(rule),
        }
        return with_upgrade(out, upgraded)

    @router.get("/templates")
    def templates() -> dict[str, dict[str, Any]]:
        return build_templates(ctx.settings.event_key_fields)

    return router

"""``POST /v2/dry-run``: replay events through a fresh engine; read-only, no write lock.

``lint`` lists what the events suggest for the rule (:func:`patternstudio.api.lint.sample_lint`),
as ``{"code", "message"}``: the code stays, the message is translated."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Request
from pydantic import BaseModel, ConfigDict, Field

from patternstudio.api.context import ApiContext, ensure_safe_regex, store_errors
from patternstudio.api.errors import ApiError
from patternstudio.api.lint import sample_lint
from patternstudio.api.messages import lang_of, translate, translate_details
from patternstudio.api.sandbox import DryRunSandbox
from patternstudio.api.schemas import RULE_ID_PATTERN, parse_rule_body

_INT64 = 2**63 - 1


StreamText = Annotated[str, Field(min_length=1, max_length=64)]


class DryRunBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    rule: Any = None
    rule_id: str | None = Field(default=None, pattern=RULE_ID_PATTERN)
    events: list[Any]
    final_watermark_ms: int | None = Field(default=None, ge=-_INT64 - 1, le=_INT64)
    stream: StreamText = "default"
    streams: list[StreamText] | None = Field(
        default=None, description="The stream of each event, in place of `stream` for all of them."
    )


def build_dryrun_router(ctx: ApiContext) -> APIRouter:
    router = APIRouter(prefix="/v2", tags=["dry-run"])
    sandbox = DryRunSandbox(
        ctx.settings.dryrun_timeout_s,
        ctx.settings.dryrun_max_concurrent,
        ctx.settings.dryrun_child_target,
    )

    @router.post("/dry-run")
    def dry_run(body: DryRunBody, request: Request) -> dict[str, Any]:
        has_rule = "rule" in body.model_fields_set and body.rule is not None
        if has_rule == (body.rule_id is not None):
            raise ApiError(422, "validation_error", "provide exactly one of rule or rule_id")
        if len(body.events) > ctx.settings.max_dryrun_events:
            raise ApiError(
                413,
                "too_many_events",
                f"at most {ctx.settings.max_dryrun_events} events per dry-run",
            )
        if body.streams is not None:
            if "stream" in body.model_fields_set:
                raise ApiError(422, "validation_error", "provide stream or streams, not both")
            if len(body.streams) != len(body.events):
                raise ApiError(422, "validation_error", "streams must have one name per event")
        upgraded = None
        if body.rule_id is not None:
            with store_errors():
                rule = ctx.store.get(body.rule_id).rule
        else:
            rule, upgraded = parse_rule_body(body.rule, ctx.settings)
        ensure_safe_regex(rule, ctx.settings)
        out = sandbox.run(
            rule=rule.model_dump(mode="json"),
            events=body.events,
            final_watermark_ms=body.final_watermark_ms,
            stream=body.stream,
            max_event_bytes=ctx.settings.max_event_bytes,
            max_string_len=ctx.settings.max_event_string_len,
            max_run_events_cap=ctx.settings.max_run_events_cap,
            streams=body.streams,
        )
        lang = lang_of(request)
        out["event_errors"] = translate_details(out.get("event_errors", []), lang)
        stats = out.get("stats")
        if isinstance(stats, dict) and isinstance(stats.get("hint"), str):
            stats["hint"] = translate(stats["hint"], lang)
        out["lint"] = [
            {"code": item["code"], "message": translate(item["message"], lang)}
            for item in sample_lint(rule, body.events)
        ]
        if upgraded is not None:
            out["upgraded_from"] = upgraded  # a rule of format 2 was upgraded
        return out

    return router

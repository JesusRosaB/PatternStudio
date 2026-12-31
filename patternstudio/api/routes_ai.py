"""``POST /v2/ai-generate``: natural language -> validated rule. Never stores or deploys.

With ``rule`` in the body the text says what to change in that rule.

The model output is untrusted: it goes through the same ``parse_rule_payload`` +
``ensure_safe_regex`` pipeline as user-submitted rules. Prompts, rules, model output, feedback and
provider exception messages are never logged (only token id, attempts, validity, duration and
the error class and the provider's HTTP status, a number).
"""

from __future__ import annotations

import math
import threading
import time
import unicodedata
from typing import Annotated, Any, Literal, TypedDict

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel, ConfigDict

from patternstudio.api.auth import require_token
from patternstudio.api.context import ApiContext, ensure_safe_regex, log
from patternstudio.api.errors import ApiError
from patternstudio.api.messages import lang_of, translate_line
from patternstudio.api.ratelimit import TokenBucket
from patternstudio.api.routes_rules import ExplainOut
from patternstudio.api.schemas import parse_rule_payload
from patternstudio.ir.models import Rule
from patternstudio.nl.gemini import GeminiProvider
from patternstudio.nl.generate import MAX_CURRENT_CHARS, current_rule_json, generate_rule
from patternstudio.nl.provider import (
    NLProvider,
    ProviderError,
    ProviderUnavailable,
    RuleRejected,
)

_ALLOWED_CONTROL = frozenset("\n\t")


class AiBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    text: str
    lang: Literal["en", "es"] = "en"
    rule: dict[str, Any] | None = None


class AiOut(TypedDict):
    valid: bool
    rule: dict[str, Any] | None
    explanation: ExplainOut | None
    attempts: int
    errors: list[str]


def _clean_text(text: str, max_chars: int) -> str:
    cleaned = text.strip()
    if not 1 <= len(cleaned) <= max_chars:
        raise ApiError(422, "validation_error", f"text must be 1 to {max_chars} characters")
    for ch in cleaned:
        if ch not in _ALLOWED_CONTROL and unicodedata.category(ch) == "Cc":
            raise ApiError(422, "validation_error", "text contains control characters")
        if unicodedata.category(ch) == "Cs":
            raise ApiError(422, "validation_error", "text contains invalid unicode")
    return cleaned


def _rejected_messages(exc: ApiError) -> list[str]:
    if isinstance(exc.details, list):
        out = []
        for d in exc.details:
            if isinstance(d, dict):
                out.append(f"{d.get('path', '$')}: {d.get('message', '')}")
        if out:
            return out
    return [exc.message]


def build_ai_router(ctx: ApiContext) -> APIRouter:
    router = APIRouter(prefix="/v2", tags=["ai"])
    s = ctx.settings
    bucket = TokenBucket(s.ai_rate_per_min, s.ai_burst)
    slots = threading.BoundedSemaphore(s.ai_max_concurrent)
    lazy: list[NLProvider] = []
    lazy_lock = threading.Lock()

    def provider() -> NLProvider:
        if ctx.nl is not None:
            return ctx.nl
        if s.ai_provider == "gemini":
            with lazy_lock:
                if not lazy:
                    lazy.append(
                        GeminiProvider(model=s.ai_model)
                    )  # the SDK and the key are read at first call
                return lazy[0]
        raise ApiError(503, "ai_not_configured", "no AI provider is configured")

    def current_rule(payload: dict[str, Any]) -> Rule:
        rule = parse_rule_payload(payload, s)
        ensure_safe_regex(rule, s)
        # the reply is the whole rule: a longer one is cut every time, and every attempt is paid
        if len(current_rule_json(rule)) > MAX_CURRENT_CHARS:
            raise ApiError(
                413,
                "rule_too_large",
                f"a rule to change may have at most {MAX_CURRENT_CHARS} characters as JSON",
            )
        return rule

    def validator(payload: dict[str, Any]) -> Rule:
        """The user-rule pipeline (shape guards, size limit, v1 compile, regex safety)."""
        try:
            rule = parse_rule_payload(payload, s)
            ensure_safe_regex(rule, s)
        except ApiError as exc:
            raise RuleRejected(_rejected_messages(exc)) from None
        return rule

    @router.post("/ai-generate", response_model=AiOut)
    def ai_generate(
        body: AiBody, token: Annotated[str, Depends(require_token)], request: Request
    ) -> AiOut:
        text = _clean_text(body.text, s.ai_max_text_chars)
        current = None if body.rule is None else current_rule(body.rule)
        nl = provider()
        if not slots.acquire(blocking=False):
            raise ApiError(
                429,
                "busy",
                "too many AI generations in flight",
                headers={"Retry-After": "1"},
            )
        started = time.monotonic()
        try:
            # inside the slot, so that a busy answer costs no token; before any provider call
            allowed, retry = bucket.allow(token)
            if not allowed:
                raise ApiError(
                    429,
                    "rate_limited",
                    "too many AI generation requests",
                    headers={"Retry-After": str(max(1, math.ceil(retry)))},
                )
            result = generate_rule(
                nl,
                text,
                lang=body.lang,
                max_attempts=s.ai_max_attempts,
                key_field=s.v1_key_field,
                timeout_s=s.ai_timeout_s,
                validator=validator,
                current=current,
            )
        except ApiError:
            raise
        except ProviderUnavailable:
            ctx.metrics.ai_failure("provider_unavailable")
            _log(token, 0, False, started, "ProviderUnavailable")
            raise ApiError(503, "ai_not_configured", "the AI provider is not available") from None
        except Exception as exc:  # noqa: BLE001 - provider text must not reach the response
            ctx.metrics.ai_failure("provider_error")
            status = exc.status if isinstance(exc, ProviderError) else None
            _log(token, 0, False, started, type(exc).__name__, status)
            raise ApiError(502, "ai_provider_error", "the AI provider request failed") from None
        finally:
            slots.release()
        ctx.metrics.ai_attempts(result.attempts)
        if result.rule is None:
            ctx.metrics.ai_failure("invalid")
        _log(token, result.attempts, result.rule is not None, started, None)
        e = result.explanation
        return {
            "valid": result.rule is not None,
            "rule": None if result.rule is None else result.rule.model_dump(mode="json"),
            "explanation": (
                None
                if e is None
                else {"summary": e.summary, "steps": list(e.steps), "notes": list(e.notes)}
            ),
            "attempts": result.attempts,
            "errors": [translate_line(e, lang_of(request)) for e in result.errors],
        }

    return router


def _log(
    token: str,
    attempts: int,
    valid: bool,
    started: float,
    error: str | None,
    provider_status: int | None = None,
) -> None:
    log.info(
        "ai-generate token=%s attempts=%d valid=%s duration_ms=%d error=%s provider_status=%s",
        token,
        attempts,
        valid,
        int((time.monotonic() - started) * 1000),
        error or "-",
        provider_status or "-",
    )

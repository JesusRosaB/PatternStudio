"""Generation loop: ask the provider, extract JSON, validate, re-prompt with the errors.

LLM output is untrusted. ``GenerationResult.rule`` is set only when a validator accepted the
candidate; callers that deal with user-facing rules inject the same validator the API uses for
user-submitted rules so model output can never bypass those defences.

Nothing here logs: prompts, model output and validation feedback may hold user data.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import ValidationError

from patternstudio.explain import Explanation, explain
from patternstudio.ir.compat_v1 import UnsupportedV1Rule, compile_v1
from patternstudio.ir.models import Rule
from patternstudio.ir.validate import RuleValidationError
from patternstudio.nl.prompt import SYSTEM_PROMPT_REFINE, SYSTEM_PROMPT_V2
from patternstudio.nl.provider import NLProvider, RuleRejected

MAX_OUTPUT_CHARS = 20_000  # of one model reply
# Of a rule to change, as JSON. The reply is the whole rule, so it has to fit in what the provider
# writes: 2048 tokens for Gemini, at a cautious guess of 3 characters each.
MAX_CURRENT_CHARS = 6000
MAX_PREVIOUS_OUTPUT = 2000
MAX_ERROR_CHARS = 300
MAX_ERRORS = 10
_MAX_START_POINTS = 20  # how many '{' are tried as the start of the object (prose with braces)
_DELIMITER_TAGS = re.compile(
    r"<(\s*/?\s*(?:request|current_rule|previous_output|validation_errors)\b)", re.IGNORECASE
)

Validator = Callable[[dict[str, Any]], Rule]


@dataclass(frozen=True)
class GenerationResult:
    rule: Rule | None  # None: never valid
    raw: str  # last model output (capped at ``max_output_chars``)
    attempts: int
    errors: list[str]  # messages of the final attempt (empty when valid)
    explanation: Explanation | None


def _clip(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[: limit - 3] + "..."


def _escape_tags(text: str) -> str:
    """Stop untrusted text from closing or opening the delimiters used in the prompt."""
    return _DELIMITER_TAGS.sub(r"&lt;\1", text)


def current_rule_json(rule: Rule) -> str:
    """``rule`` as it is put in the prompt. Delimiters inside its strings are escaped the JSON way,
    so the model still reads the same values."""
    text = json.dumps(rule.model_dump(mode="json"), ensure_ascii=False, separators=(",", ":"))
    return _DELIMITER_TAGS.sub(r"\\u003c\1", text)


def _balanced_end(text: str, start: int) -> int | None:
    """Index just past the object that starts at ``text[start] == '{'`` (string-aware)."""
    depth = 0
    in_string = False
    escaped = False
    for i in range(start, len(text)):
        ch = text[i]
        if in_string:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_string = False
        elif ch == '"':
            in_string = True
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return i + 1
    return None


def _candidates(text: str) -> Iterator[str]:
    """Balanced ``{...}`` substrings in order of appearance; iterative and bounded."""
    pos = 0
    tried = 0
    while tried < _MAX_START_POINTS:
        start = text.find("{", pos)
        if start < 0:
            return
        tried += 1
        end = _balanced_end(text, start)
        if end is None:
            pos = start + 1
        else:
            yield text[start:end]
            pos = end


def _reject_constant(name: str) -> Any:
    raise ValueError(f"non-finite number ({name}) is not valid JSON")


def _finite_float(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise ValueError("number out of range")
    return value


def extract_object(text: str) -> tuple[dict[str, Any] | None, str | None]:
    """First balanced JSON object of ``text`` that strictly parses; else ``(None, reason)``."""
    reason = "no JSON object found in the reply"
    for candidate in _candidates(text):
        try:
            value = json.loads(
                candidate, parse_constant=_reject_constant, parse_float=_finite_float
            )
        except RecursionError:
            reason = "JSON is nested too deeply"
        except ValueError as exc:
            reason = f"reply is not valid JSON: {_clip(str(exc), 120)}"
        else:
            if isinstance(value, dict):
                return value, None
            reason = "reply must be a JSON object"
    return None, reason


def _validation_messages(exc: ValidationError) -> list[str]:
    out = []
    for e in exc.errors(include_input=False, include_url=False, include_context=False):
        path = ".".join(str(p) for p in e.get("loc", ())) or "$"
        msg = str(e.get("msg", "invalid")).removeprefix("Value error, ")
        out.append(f"{path}: {msg}")
    return out


def _messages_of(exc: Exception) -> list[str]:
    if isinstance(exc, RuleRejected):
        return exc.messages or ["rule is invalid"]
    if isinstance(exc, ValidationError):
        return _validation_messages(exc) or ["rule is invalid"]
    if isinstance(exc, (RuleValidationError, UnsupportedV1Rule)):
        return [str(exc)]
    if isinstance(exc, RecursionError):
        return ["rule is nested too deeply"]
    if isinstance(exc, KeyError):
        return [f"rule is missing required key {exc}"]
    return ["rule could not be processed"]


def _default_validator(key_field: str) -> Validator:
    def validate(payload: dict[str, Any]) -> Rule:
        if payload.get("ir_version") == 2:
            return Rule.model_validate(payload)
        if "ir_version" in payload:
            raise RuleRejected(["unsupported ir_version (expected 2)"])
        if "window_type" in payload:
            return compile_v1(payload, key_field=key_field)
        raise RuleRejected(["not an IR v2 rule (ir_version: 2) nor a v1 rule (window_type)"])

    return validate


def _user_message(
    text: str, previous: str | None, errors: list[str], current: Rule | None = None
) -> str:
    msg = f"<request>\n{_escape_tags(text)}\n</request>"
    if current is not None:
        msg = f"<current_rule>\n{current_rule_json(current)}\n</current_rule>\n\n{msg}"
    if previous is None:
        return msg
    listed = "\n".join(f"- {_escape_tags(e)}" for e in errors)
    return (
        f"{msg}\n\nYour previous reply was not a valid rule.\n"
        f"<previous_output>\n{_escape_tags(_clip(previous, MAX_PREVIOUS_OUTPUT))}\n"
        f"</previous_output>\n<validation_errors>\n{listed}\n</validation_errors>\n"
        "Reply again with ONLY the corrected JSON object."
    )


def _try(
    output: str, validator: Validator, max_output_chars: int, current: Rule | None
) -> tuple[Rule | None, list[str]]:
    if len(output) > max_output_chars:
        return None, [f"reply too long (more than {max_output_chars} characters)"]
    payload, reason = extract_object(output)
    if payload is None:
        return None, [reason or "no JSON object found in the reply"]
    payload.setdefault("id", "ai-generated" if current is None else current.id)
    payload.setdefault("name", "AI generated rule" if current is None else current.name)
    try:
        return validator(payload), []
    except Exception as exc:  # noqa: BLE001 - any validator failure means "not valid"
        return None, [_clip(m, MAX_ERROR_CHARS) for m in _messages_of(exc)[:MAX_ERRORS]]


def generate_rule(
    provider: NLProvider,
    text: str,
    *,
    lang: Literal["en", "es"] = "en",
    max_attempts: int = 3,
    key_field: str = "sensor_id",
    timeout_s: float = 20.0,
    max_output_chars: int = MAX_OUTPUT_CHARS,
    validator: Validator | None = None,
    current: Rule | None = None,
) -> GenerationResult:
    """Turn ``text`` into a validated rule, re-prompting with the errors up to ``max_attempts``.

    Provider exceptions propagate. ``validator`` (dict -> Rule, raising anything on failure,
    ``RuleRejected`` to carry messages) defaults to plain IR v2 / v1 validation. With ``current``
    the text says what to change in that rule, and the result is the whole changed rule.
    """
    system = SYSTEM_PROMPT_V2 if current is None else SYSTEM_PROMPT_REFINE
    check = validator if validator is not None else _default_validator(key_field)
    attempts = max(1, max_attempts)
    raw = ""
    errors: list[str] = []
    previous: str | None = None
    for attempt in range(1, attempts + 1):
        output = provider.complete(
            system, _user_message(text, previous, errors, current), timeout_s=timeout_s
        )
        raw = output[:max_output_chars]
        rule, errors = _try(output, check, max_output_chars, current)
        if rule is not None:
            return GenerationResult(rule, raw, attempt, [], explain(rule, lang))
        previous = raw
    return GenerationResult(None, raw, attempts, errors, None)

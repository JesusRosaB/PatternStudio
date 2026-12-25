from __future__ import annotations

import json
import logging
import threading
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.settings import Settings
from patternstudio.ir.models import Rule
from patternstudio.nl.gemini import MAX_OUTPUT_TOKENS
from patternstudio.nl.generate import MAX_CURRENT_CHARS, MAX_OUTPUT_CHARS
from patternstudio.nl.provider import ProviderError, ProviderUnavailable

from .conftest import TOKEN
from .fakes import GOOD, GOOD_RULE, Fake, mk_ai, seq_rule


def gen(c: TestClient, text: str = "alert when t > 80", **extra: Any) -> Any:
    return c.post("/v2/ai-generate", json={"text": text, **extra})


def test_valid_response_shape_and_never_stores_or_deploys() -> None:
    fake = Fake()
    c, deployer = mk_ai(nl=fake)
    r = gen(c, lang="es")
    assert r.status_code == 200
    body = r.json()
    assert body["valid"] is True and body["attempts"] == 1 and body["errors"] == []
    assert body["rule"]["id"] == "hot" and body["rule"]["ir_version"] == 2
    assert set(body["explanation"]) == {"summary", "steps", "notes"}
    assert c.get("/v2/rules").json()["rules"] == []  # the rule was not stored
    assert deployer.applied == [] and deployer.removed == []
    assert fake.calls[0][2] == 20.0


def test_endpoint_does_not_call_backend() -> None:
    # a deploy would show up in the fake deployer
    c, deployer = mk_ai(nl=Fake())
    assert gen(c).json()["valid"] is True
    assert deployer.applied == []


def test_invalid_after_retries_reports_errors() -> None:
    fake = Fake(json.dumps({**GOOD_RULE, "severity": "nope"}))
    c, _ = mk_ai(nl=fake, ai_max_attempts=2)
    body = gen(c).json()
    assert body["valid"] is False and body["rule"] is None and body["explanation"] is None
    assert body["attempts"] == 2 and len(fake.calls) == 2
    assert 1 <= len(body["errors"]) <= 10 and all(len(e) <= 300 for e in body["errors"])


def test_llm_output_goes_through_user_rule_defences() -> None:
    evil = {
        **GOOD_RULE,
        "pattern": {
            "kind": "event",
            "where": {"kind": "cmp", "field": "m", "op": "regex", "value": "(a+)+$"},
        },
    }
    c, _ = mk_ai(nl=Fake(json.dumps(evil)), ai_max_attempts=1)
    body = gen(c).json()
    assert body["valid"] is False and body["rule"] is None
    assert any("unsafe" in e.lower() or "regex" in e.lower() for e in body["errors"])


def test_llm_output_size_and_depth_limits_apply() -> None:
    node: dict[str, Any] = {"kind": "cmp", "field": "a", "op": ">", "value": 1}
    for _ in range(100):
        node = {"kind": "not", "item": node}
    deep = {**GOOD_RULE, "pattern": {"kind": "event", "where": node}}
    c, _ = mk_ai(nl=Fake(json.dumps(deep)), ai_max_attempts=1)
    assert gen(c).json()["valid"] is False
    c2, _ = mk_ai(nl=Fake(GOOD), max_rule_bytes=50, ai_max_attempts=1)
    assert gen(c2).json()["valid"] is False


def test_v1_shaped_output_compiled_with_settings_key_field() -> None:
    v1 = {
        "id": "v1",
        "name": "old",
        "window_type": "simple",
        "logic": {"field": "v", "operator": ">", "value": 1},
    }
    c, _ = mk_ai(nl=Fake(json.dumps(v1)), v1_key_field="device")
    body = gen(c).json()
    assert body["valid"] is True and body["rule"]["partition_by"] == ["device"]


def test_requires_auth() -> None:
    c, _ = mk_ai(nl=Fake())
    anon = TestClient(c.app, raise_server_exceptions=False)
    assert anon.post("/v2/ai-generate", json={"text": "x"}).status_code == 401


def test_not_configured_503_and_no_bucket_use() -> None:
    c, _ = mk_ai(nl=None)
    r = gen(c)
    assert r.status_code == 503 and r.json()["error"]["code"] == "ai_not_configured"


def test_gemini_setting_without_key_is_503(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    c, _ = mk_ai(nl=None, ai_provider="gemini")
    r = gen(c)
    assert r.status_code == 503 and r.json()["error"]["code"] == "ai_not_configured"


def test_provider_unavailable_is_503() -> None:
    c, _ = mk_ai(nl=Fake(error=ProviderUnavailable("API key not configured")))
    assert gen(c).json()["error"]["code"] == "ai_not_configured"


def test_provider_error_502_without_leak(caplog: pytest.LogCaptureFixture) -> None:
    secret = "SDK-SECRET-https://leak.example/key=abc"
    c, _ = mk_ai(nl=Fake(error=ProviderError(secret)))
    with caplog.at_level(logging.DEBUG):
        r = gen(c)
    assert r.status_code == 502 and r.json()["error"]["code"] == "ai_provider_error"
    assert secret not in r.text and secret not in caplog.text
    c2, _ = mk_ai(nl=Fake(error=RuntimeError(secret)))
    r2 = gen(c2)
    assert r2.status_code == 502 and secret not in r2.text


def test_provider_status_is_logged_but_not_returned(caplog: pytest.LogCaptureFixture) -> None:
    c, _ = mk_ai(nl=Fake(error=ProviderError("x", 429)))
    with caplog.at_level(logging.INFO):
        r = gen(c)
    plain, _ = mk_ai(nl=Fake(error=ProviderError("x")))
    assert r.status_code == 502 and r.json() == gen(plain).json()
    assert "Retry-After" not in r.headers
    assert "error=ProviderError provider_status=429" in caplog.text


@pytest.mark.parametrize(
    "payload",
    [
        {"text": "x" * 2001},
        {"text": ""},
        {"text": "   \n "},
        {"text": "a\x00b"},
        {"text": "a\x1bb"},
        {"text": "a\rb"},
        {"text": "ok", "lang": "fr"},
        {"text": 5},
        {"lang": "en"},
        {"text": "ok", "extra": 1},
    ],
)
def test_bad_bodies_422_without_calling_provider(payload: dict[str, Any]) -> None:
    fake = Fake()
    c, _ = mk_ai(nl=fake)
    r = c.post("/v2/ai-generate", json=payload)
    assert r.status_code == 422 and fake.calls == []


def test_text_limits_boundaries_and_allowed_whitespace() -> None:
    fake = Fake()
    c, _ = mk_ai(nl=fake)
    assert gen(c, "x" * 2000).status_code == 200
    assert gen(c, "line1\n\tline2").status_code == 200
    assert gen(c, "  padded  ").status_code == 200
    assert "<request>\npadded\n</request>" in fake.calls[-1][1]
    c2, _ = mk_ai(nl=fake, ai_max_text_chars=10)
    assert gen(c2, "x" * 11).status_code == 422


def test_rate_limit_429_retry_after_and_per_token_isolation() -> None:
    fake = Fake()
    c, _ = mk_ai(nl=fake, tokens=(TOKEN, "other-token"), ai_burst=2, ai_rate_per_min=1)
    assert gen(c).status_code == 200 and gen(c).status_code == 200
    n = len(fake.calls)
    r = gen(c)
    assert r.status_code == 429 and r.json()["error"]["code"] == "rate_limited"
    assert int(r.headers["Retry-After"]) >= 1
    assert len(fake.calls) == n  # the bucket is consulted before the provider
    r2 = c.post(
        "/v2/ai-generate",
        json={"text": "hi"},
        headers={"Authorization": "Bearer other-token"},
    )
    assert r2.status_code == 200


def test_concurrency_cap_429_busy() -> None:
    entered = threading.Event()
    release = threading.Event()

    class Slow(Fake):
        def complete(self, system: str, user: str, *, timeout_s: float) -> str:
            entered.set()
            release.wait(10)
            return GOOD

    c, _ = mk_ai(nl=Slow(), ai_max_concurrent=1, ai_burst=5)
    first: list[Any] = []
    t = threading.Thread(target=lambda: first.append(gen(c)))
    t.start()
    assert entered.wait(5)
    r = gen(c)
    release.set()
    t.join(10)
    assert r.status_code == 429 and r.json()["error"]["code"] == "busy"
    assert r.headers["Retry-After"] == "1"
    assert first[0].status_code == 200
    assert gen(c).status_code == 200  # the slot is free again


def test_busy_does_not_spend_a_rate_limit_token() -> None:
    entered = threading.Event()
    release = threading.Event()

    class Slow(Fake):
        def complete(self, system: str, user: str, *, timeout_s: float) -> str:
            entered.set()
            release.wait(10)
            return GOOD

    c, _ = mk_ai(nl=Slow(), ai_max_concurrent=1, ai_burst=2, ai_rate_per_min=1)
    t = threading.Thread(target=lambda: gen(c))
    t.start()
    assert entered.wait(5)
    codes = [gen(c).json()["error"]["code"] for _ in range(5)]
    release.set()
    t.join(10)
    assert codes == ["busy"] * 5
    assert gen(c).status_code == 200  # the second token of the burst is still there
    # a rate limited request gives its slot back
    assert [gen(c).json()["error"]["code"] for _ in range(3)] == ["rate_limited"] * 3


def test_lone_surrogates_in_the_text_are_422() -> None:
    fake = Fake()
    c, _ = mk_ai(nl=fake)
    r = c.post(
        "/v2/ai-generate",
        content=b'{"text": "a \\ud800 b"}',
        headers={"Content-Type": "application/json"},
    )
    assert r.status_code == 422 and r.json()["error"]["code"] == "validation_error"
    assert fake.calls == []


def test_slot_released_after_provider_error() -> None:
    c, _ = mk_ai(nl=Fake(error=ProviderError("x")), ai_max_concurrent=1)
    assert gen(c).status_code == 502
    assert gen(c).status_code == 502


def test_prompt_and_output_not_logged(caplog: pytest.LogCaptureFixture) -> None:
    secret_in = "SECRET-REQUEST-TEXT-9f3a"
    secret_out = "SECRET-MODEL-OUTPUT-77c1"
    bad = json.dumps({**GOOD_RULE, "severity": secret_out})
    c, _ = mk_ai(nl=Fake(bad, GOOD))
    with caplog.at_level(logging.DEBUG):
        r = gen(c, secret_in)
    assert r.status_code == 200
    assert secret_in not in caplog.text and secret_out not in caplog.text
    assert any("ai-generate" in rec.getMessage() for rec in caplog.records)
    # a failing run (feedback built from the output) logs nothing sensitive either
    caplog.clear()
    c2, _ = mk_ai(nl=Fake(bad), ai_max_attempts=2)
    with caplog.at_level(logging.DEBUG):
        gen(c2, secret_in)
    assert secret_in not in caplog.text and secret_out not in caplog.text


def test_settings_validation() -> None:
    for bad in (
        {"ai_rate_per_min": 0},
        {"ai_burst": 0},
        {"ai_max_attempts": 0},
        {"ai_max_attempts": 6},
        {"ai_timeout_s": 0.0},
        {"ai_timeout_s": float("inf")},
        {"ai_timeout_s": float("nan")},
        {"ai_max_text_chars": 0},
        {"ai_max_concurrent": 0},
        {"ai_provider": "nope"},
        {"ai_model": ""},
        {"ai_model": "a b"},
        {"ai_model": "m;rm"},
        {"ai_model": "x" * 101},
    ):
        with pytest.raises(ValueError):
            Settings(**bad)
    s = Settings()
    assert (s.ai_rate_per_min, s.ai_burst, s.ai_max_attempts) == (10, 5, 3)
    assert (s.ai_timeout_s, s.ai_max_text_chars, s.ai_max_concurrent) == (20.0, 2000, 4)
    assert s.ai_provider == ""


def test_settings_from_env() -> None:
    s = Settings.from_env(
        {
            "PATTERNSTUDIO_API_AI_PROVIDER": "gemini",
            "PATTERNSTUDIO_API_AI_RATE_PER_MIN": "3",
            "PATTERNSTUDIO_API_AI_TIMEOUT_S": "5",
        }
    )
    assert s.ai_provider == "gemini" and s.ai_rate_per_min == 3 and s.ai_timeout_s == 5.0


def test_ai_model_setting_from_env_and_wired_into_the_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert (
        Settings.from_env({"PATTERNSTUDIO_API_AI_MODEL": " models/m-1.5 "}).ai_model
        == "models/m-1.5"
    )
    assert Settings.from_env({}).ai_model == Settings().ai_model
    with pytest.raises(ValueError):
        Settings.from_env({"PATTERNSTUDIO_API_AI_MODEL": "bad model"})
    seen: list[str] = []

    class Spy:
        def __init__(self, model: str) -> None:
            seen.append(model)

        def complete(self, system: str, user: str, *, timeout_s: float) -> str:
            raise ProviderError("x")

    monkeypatch.setattr("patternstudio.api.routes_ai.GeminiProvider", Spy)
    c, _ = mk_ai(ai_provider="gemini", ai_model="my-model")
    c.post("/v2/ai-generate", json={"text": "alert on x", "lang": "en"})
    assert seen == ["my-model"]


REFINE = "change the time limit to 5 minutes"


def test_refine_sends_the_current_rule_and_returns_the_new_one() -> None:
    new = {**GOOD_RULE, "name": "Hotter"}
    fake = Fake(json.dumps(new))
    c, deployer = mk_ai(nl=fake)
    r = gen(c, REFINE, rule=seq_rule("mine"))
    assert r.status_code == 200 and r.json()["rule"]["name"] == "Hotter"
    system, user, _ = fake.calls[0]
    sent = user.split("<current_rule>\n", 1)[1].split("\n</current_rule>", 1)[0]
    assert json.loads(sent) == Rule.model_validate(seq_rule("mine")).model_dump(mode="json")
    assert f"<request>\n{REFINE}\n</request>" in user
    assert "<current_rule>" in system
    assert c.get("/v2/rules").json()["rules"] == [] and deployer.applied == []


def test_refine_accepts_a_v1_rule_and_keeps_large_integers() -> None:
    fake = Fake()
    c, _ = mk_ai(nl=fake)
    v1 = {
        "id": "v1",
        "name": "old",
        "window_type": "simple",
        "logic": {"field": "v", "operator": ">", "value": 9007199254740993},
    }
    assert gen(c, REFINE, rule=v1).status_code == 200
    assert "9007199254740993" in fake.calls[0][1] and "window_type" not in fake.calls[0][1]


@pytest.mark.parametrize(
    ("rule", "code"),
    [
        ({**GOOD_RULE, "severity": "nope"}, "invalid_rule"),
        ({}, "unknown_rule_format"),
        (
            {
                **GOOD_RULE,
                "pattern": {
                    "kind": "event",
                    "where": {"kind": "cmp", "field": "m", "op": "regex", "value": "(a+)+$"},
                },
            },
            "unsafe_regex",
        ),
        ([], "validation_error"),
    ],
)
def test_refine_refuses_a_bad_current_rule_without_calling_the_provider(
    rule: Any, code: str
) -> None:
    fake = Fake()
    c, _ = mk_ai(nl=fake)
    r = gen(c, REFINE, rule=rule)
    assert r.status_code == 422 and r.json()["error"]["code"] == code
    assert fake.calls == []


def test_refine_refuses_a_rule_too_long_for_a_reply() -> None:
    fake = Fake()
    c, _ = mk_ai(nl=fake)
    r = gen(c, REFINE, rule={**GOOD_RULE, "description": "d" * MAX_CURRENT_CHARS})
    assert r.status_code == 413 and r.json()["error"]["code"] == "rule_too_large"
    assert fake.calls == []


def test_a_rule_that_can_be_refined_fits_in_a_reply_of_the_provider() -> None:
    chars_per_token = 3  # a cautious guess for JSON
    assert MAX_CURRENT_CHARS <= chars_per_token * MAX_OUTPUT_TOKENS
    assert MAX_CURRENT_CHARS < MAX_OUTPUT_CHARS


def test_refine_with_a_null_rule_is_a_plain_generation() -> None:
    fake = Fake()
    c, _ = mk_ai(nl=fake)
    gen(c)
    gen(c, rule=None)
    assert fake.calls[0] == fake.calls[1]


def test_refine_does_not_log_the_rule(caplog: pytest.LogCaptureFixture) -> None:
    c, _ = mk_ai(nl=Fake())
    with caplog.at_level(logging.DEBUG):
        gen(c, REFINE, rule={**GOOD_RULE, "name": "SECRET-RULE-NAME"})
        gen(c, REFINE, rule={**GOOD_RULE, "severity": "SECRET-RULE-NAME"})
    assert "SECRET-RULE-NAME" not in caplog.text

"""Patterns that make ``re.compile`` itself fail in odd ways, or take long."""

from __future__ import annotations

import json
import re
from typing import Any

import pytest

from patternstudio.api.safety import check_regex_safety
from patternstudio.ir.models import Rule

from .test_ai_api import Fake, mk

HUGE_LOOKBEHIND = "(?<=a{4294967294})"


def _rule(*patterns: str) -> dict[str, Any]:
    items = [{"kind": "cmp", "field": "msg", "op": "regex", "value": p} for p in patterns]
    where = {"kind": "or", "items": items}
    return {"ir_version": 2, "id": "r", "name": "r", "pattern": {"kind": "event", "where": where}}


def _check(*patterns: str) -> list[str]:
    return check_regex_safety(Rule.model_validate(_rule(*patterns)))


@pytest.mark.parametrize(
    "pattern", [HUGE_LOOKBEHIND, "(?<=[a-c]{4294967294})", "(?<!a{3000000000})"]
)
def test_an_internal_compiler_error_is_an_invalid_regex(pattern: str) -> None:
    assert _check(pattern) == ["pattern.where.items[0]: invalid regex"]


@pytest.mark.parametrize("error", [RuntimeError, OverflowError, MemoryError, RecursionError])
def test_no_error_of_the_compiler_escapes(
    monkeypatch: pytest.MonkeyPatch, error: type[Exception]
) -> None:
    def fail(pattern: str) -> None:
        raise error

    rule = Rule.model_validate(_rule("abc"))
    monkeypatch.setattr(re, "compile", fail)
    assert check_regex_safety(rule) == ["pattern.where.items[0]: invalid regex"]


def test_every_route_refuses_a_pattern_that_breaks_the_compiler() -> None:
    bad = _rule(HUGE_LOOKBEHIND)
    client, _ = mk(nl=Fake(json.dumps(bad)), ai_max_attempts=1)
    assert client.post("/v2/rules", json=_rule("abc")).status_code == 201
    for method, path, body in (
        ("POST", "/v2/rules", bad),
        ("PUT", "/v2/rules/r", bad),
        ("POST", "/v2/explain", {"rule": bad}),
        ("POST", "/v2/dry-run", {"rule": bad, "events": [{"msg": "a"}]}),
    ):
        r = client.request(method, path, json=body)
        assert (r.status_code, r.json()["error"]["code"]) == (422, "unsafe_regex"), path
    r = client.post("/v2/rules/validate", json=bad)
    assert (r.status_code, r.json()["valid"]) == (200, False)
    r = client.post("/v2/ai-generate", json={"text": "alert on a"})
    assert (r.status_code, r.json()["valid"]) == (200, False)

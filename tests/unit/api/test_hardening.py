"""Review fixes: nesting caps, bad unicode / numbers, truncation, no 500 on client input."""

from __future__ import annotations

import json
import time
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.settings import Settings
from patternstudio.api.store import MemoryRuleStore
from patternstudio.ir.models import Rule

from ..timing import within
from .conftest import TOKEN
from .fakes import Fake

H = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}
LEAF: dict[str, Any] = {"kind": "cmp", "field": "t", "op": ">", "value": 1}
BAD_LEAF: dict[str, Any] = {"kind": "cmp", "field": "t", "op": "NOPE", "value": 1}


class SpyStore(MemoryRuleStore):
    def __init__(self) -> None:
        super().__init__()
        self.writes = 0

    def create(self, rule: Any, note: str = "") -> Any:
        self.writes += 1
        return super().create(rule, note)

    def replace(self, rule: Any, note: str = "") -> Any:
        self.writes += 1
        return super().replace(rule, note)


def client(store: Any = None) -> TestClient:
    app = create_app(Settings(tokens=(TOKEN,)), store=store)
    return TestClient(app, raise_server_exceptions=False, headers=H)


def rule(pattern: dict[str, Any], rid: str = "r1") -> dict[str, Any]:
    return {"ir_version": 2, "id": rid, "name": f"n-{rid}", "pattern": pattern}


def pred_chain(depth: int, leaf: dict[str, Any]) -> dict[str, Any]:
    node = leaf
    for i in range(depth):
        node = {"kind": "and" if i % 2 else "or", "items": [node]}
    return node


def pattern_chain(depth: int, leaf: dict[str, Any]) -> dict[str, Any]:
    node: dict[str, Any] = {"kind": "event", "where": leaf}
    for i in range(depth):
        node = {"kind": "all_of" if i % 2 else "any_of", "items": [node]}
    return node


def v1_chain(depth: int) -> dict[str, Any]:
    logic: dict[str, Any] = {"field": "t", "operator": ">", "value": 1}
    for _ in range(depth):
        logic = {"type": "OR", "conditions": [logic]}
    return {"id": "v", "name": "v", "window_type": "simple", "logic": logic}


def _fast_small(r: Any) -> None:
    assert len(r.content) < 20_000


def v1_not(depth: int) -> dict[str, Any]:
    logic: dict[str, Any] = {"field": "t", "operator": ">", "value": 1}
    for _ in range(depth):
        logic = {"type": "NOT", "conditions": [logic]}
    return {"id": "v", "name": "v", "window_type": "simple", "logic": logic}


def _timed(fn: Any, *args: Any, **kwargs: Any) -> Any:
    t0 = time.perf_counter()
    r = fn(*args, **kwargs)
    assert within(time.perf_counter() - t0, 0.5)
    assert len(r.content) < 20_000
    return r


def _shapes(depth: int, leaf: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        rule({"kind": "event", "where": pred_chain(depth, leaf)}),
        rule(pattern_chain(depth, leaf)),
        rule({"kind": "event", "where": {"kind": "not", "item": pred_chain(depth, leaf)}}),
    ]


@pytest.mark.parametrize("depth", [14, 20, 30])
def test_deep_tagged_rules_valid_and_invalid_are_fast_and_small(depth: int) -> None:
    store = SpyStore()
    c = client(store)
    for k, ok in enumerate(_shapes(depth, LEAF)):
        ok["id"] = f"ok{k}"
        ok["name"] = f"ok{k}"
        r = _timed(c.post, "/v2/rules", content=json.dumps(ok))
        assert r.status_code == 201, r.text[:200]
        v = _timed(c.post, "/v2/rules/validate", content=json.dumps(ok))
        assert v.json()["valid"] is True
        r = _timed(c.put, f"/v2/rules/ok{k}", content=json.dumps(ok))
        assert r.status_code == 200
    for bad in _shapes(depth, BAD_LEAF):
        r = _timed(c.post, "/v2/rules", content=json.dumps(bad))
        assert r.status_code == 422 and r.json()["error"]["code"] == "invalid_rule"
        assert len(r.json()["error"]["details"]) <= 20
        v = _timed(c.post, "/v2/rules/validate", content=json.dumps(bad))
        assert v.status_code == 200 and v.json()["valid"] is False
        r = _timed(c.put, "/v2/rules/ok0", content=json.dumps(bad | {"id": "ok0"}))
        assert r.status_code == 422
    assert store.writes == 6  # 3 creates + 3 replaces of the valid rules only


def test_v1_deep_rules() -> None:
    c = client()
    r = _timed(c.post, "/v2/rules", content=json.dumps(v1_chain(18)))
    assert r.status_code == 201
    for payload in (v1_not(100), v1_chain(100)):
        r = _timed(c.post, "/v2/rules", content=json.dumps(payload))
        assert r.status_code == 422
        v = _timed(c.post, "/v2/rules/validate", content=json.dumps(payload))
        assert v.status_code == 200 and v.json()["valid"] is False


def test_beyond_nesting_cap_is_rejected_cheaply() -> None:
    c = client()
    for payload in _shapes(40, LEAF) + _shapes(70, BAD_LEAF):
        r = _timed(c.post, "/v2/rules", content=json.dumps(payload))
        assert r.status_code == 422


def _nokind(n: int, op: str, every: int = 10) -> dict[str, Any]:
    x: dict[str, Any] = {"kind": "cmp", "field": "t", "op": op, "value": 1}
    for i in range(n):
        x = {"items": [x]}
        if i % every == every - 1:
            x["kind"] = "and"
    return x


def _mislabel(groups: int, per: int, op: str) -> dict[str, Any]:
    x: dict[str, Any] = {"kind": "cmp", "field": "t", "op": op, "value": 1}
    for _ in range(groups):
        for _ in range(per):
            x = {"kind": "and", "items": [x]}
        x = {"kind": "event", "items": [x]}
    return {"kind": "event", "where": x}


@pytest.mark.parametrize("op", [">", "NOPE"])
def test_review_bypass_payloads_rejected_fast_and_small(op: str) -> None:
    c = client()
    for where in (_nokind(20, op), _nokind(18, op, 9)):
        p = rule({"kind": "event", "where": where})
        r = _timed(c.post, "/v2/rules", content=json.dumps(p))
        assert r.status_code == 422
        v = _timed(c.post, "/v2/rules/validate", content=json.dumps(p))
        assert v.status_code == 200 and v.json()["valid"] is False
    p = rule(_mislabel(3, 4, op))
    r = _timed(c.post, "/v2/rules", content=json.dumps(p))
    assert r.status_code == 422


def test_wide_flat_rule_of_3000_comparisons_validates() -> None:
    c = client()
    leaves = [{"kind": "cmp", "field": f"f{i}", "op": ">", "value": i} for i in range(3000)]
    p = rule({"kind": "event", "where": {"kind": "and", "items": leaves}})
    t0 = time.perf_counter()
    r = c.post("/v2/rules/validate", content=json.dumps(p))
    assert r.status_code == 200 and r.json()["valid"] is True
    assert within(time.perf_counter() - t0, 2.0)


def test_unknown_shape_raw_depth_and_node_caps() -> None:
    c = client()
    deep: Any = 1
    for _ in range(80):
        deep = {"x": [deep]}
    r = c.post("/v2/rules", content=json.dumps(rule({"kind": "event"}) | {"output": deep}))
    assert r.status_code == 422 and r.json()["error"]["message"] == "rule nesting too deep"
    wide = rule({"kind": "event"}) | {"output": {"a": list(range(25_000))}}
    r = c.post("/v2/rules", content=json.dumps(wide))
    assert r.status_code == 422 and "too large" in r.json()["error"]["message"]


def test_lone_surrogate_nan_and_overflow_are_422() -> None:
    c = client()
    r = c.post(
        "/v2/rules", content='{"ir_version":2,"id":"s","name":"\\ud800","pattern":{"kind":"event"}}'
    )
    assert r.status_code == 422
    r = c.post(
        "/v2/rules/validate",
        content='{"ir_version":2,"id":"s","name":"\\ud800x","pattern":{"kind":"event"}}',
    )
    assert r.status_code == 200 and r.json()["valid"] is False
    key = '{"ir_version":2,"id":"s","name":"n","pattern":{"kind":"event"},"output":{"\\udc00":1}}'
    assert c.post("/v2/rules", content=key).status_code == 422
    nan = (
        '{"ir_version":2,"id":"n","name":"n","pattern":{"kind":"event","where":'
        '{"kind":"cmp","field":"f","op":">","value":NaN}}}'
    )
    r = c.post("/v2/rules", content=nan)
    assert r.status_code == 422 and r.json()["error"]["code"] == "invalid_rule"
    assert "non-finite" in json.dumps(r.json())
    r = c.post("/v2/rules/validate", content=nan.replace("NaN", "Infinity"))
    assert r.status_code == 200 and r.json()["valid"] is False
    assert c.put("/v2/rules/n", content=nan.replace("NaN", "-Infinity")).status_code == 422
    v1 = (
        '{"id":"o","name":"o","window_type":"sliding","logic":{"field":"f",'
        '"window_seconds":1e999,"aggregator":"avg","operator":">","value":1}}'
    )
    assert c.post("/v2/rules", content=v1).status_code == 422
    r = c.post("/v2/rules/validate", content=v1)
    assert r.status_code == 200 and r.json()["valid"] is False
    huge = v1.replace("1e999", "10" + "0" * 400)
    assert c.post("/v2/rules", content=huge).status_code in (201, 422)


def test_v1_odd_shapes_never_500() -> None:
    c = client()
    for logic in (
        [1],
        "x",
        {"type": "AND", "conditions": "nope"},
        {"type": "NOT", "conditions": [5]},
    ):
        p = {"id": "q", "name": "q", "window_type": "simple", "logic": logic}
        assert c.post("/v2/rules", content=json.dumps(p)).status_code == 422, logic
        r = c.post("/v2/rules/validate", content=json.dumps(p))
        assert r.status_code == 200 and r.json()["valid"] is False


def test_details_capped_truncated_and_without_input_or_ctx() -> None:
    c = client()
    items = [{"kind": "cmp", "field": "f" * 400, "op": "BAD" * 100, "value": 1} for _ in range(60)]
    p = rule({"kind": "event", "where": {"kind": "and", "items": items}})
    r = c.post("/v2/rules", content=json.dumps(p))
    assert r.status_code == 422
    details = r.json()["error"]["details"]
    assert 0 < len(details) <= 20
    for d in details:
        assert set(d) == {"path", "message"}
        assert len(d["message"]) <= 160 and len(d["path"]) <= 160
    assert '"input"' not in r.text and '"ctx"' not in r.text and "BADBAD" not in r.text


def test_every_rule_route_refuses_too_many_regex_conditions() -> None:
    cmp = {"kind": "cmp", "field": "f", "op": "regex", "value": "a*a*a*$b"}
    bad = rule({"kind": "event", "where": {"kind": "or", "items": [cmp] * 21}})
    store = MemoryRuleStore()
    store.create(Rule.model_validate(bad))  # as an older version of the API may have stored it
    store.replace(Rule.model_validate(rule({"kind": "event"})))
    store.create(Rule.model_validate({**bad, "id": "r2", "name": "r2"}))
    c = client(store)
    message = "more than 20 regex conditions in one rule"
    refused = [
        c.post("/v2/rules", json={**bad, "id": "new", "name": "new"}),
        c.put("/v2/rules/r1", json=bad),
        c.post("/v2/rules/r1/versions/1/restore"),
        c.post("/v2/explain", json={"rule": bad}),
        c.post("/v2/dry-run", json={"rule": bad, "events": []}),
        c.post("/v2/dry-run", json={"rule_id": "r2", "events": []}),
    ]
    for r in refused:
        error = r.json()["error"]
        assert (r.status_code, error["code"]) == (422, "unsafe_regex"), r.text
        assert error["details"] == [{"path": "pattern", "message": message}]
    r = c.post("/v2/rules/validate", json=bad)
    assert r.json()["valid"] is False
    assert r.json()["errors"] == [{"path": "pattern", "message": message}]
    ai = TestClient(create_app(Settings(tokens=(TOKEN,)), nl=Fake(json.dumps(bad))), headers=H)
    body = ai.post("/v2/ai-generate", json={"text": "x"}).json()
    assert body["valid"] is False and any(message in e for e in body["errors"])


def test_a_stored_rule_over_the_regex_caps_cannot_be_enabled() -> None:
    fast = {"kind": "cmp", "field": "f", "op": "regex", "value": "a*a*$b"}
    slow = {**fast, "value": "a*a*a*$b"}
    store = MemoryRuleStore()  # filled directly, as before the caps existed
    for rid, items in (("total", [fast] * 21), ("slow", [fast, slow]), ("fine", [fast] * 2)):
        where = {"kind": "or", "items": items}
        old = {**rule({"kind": "event", "where": where}, rid), "enabled": False}
        store.create(Rule.model_validate(old))
    c = client(store)
    for rid in ("total", "slow"):
        r = c.post(f"/v2/rules/{rid}/enable")
        error = r.json()["error"]
        assert (r.status_code, error["code"]) == (422, "unsafe_regex")
        assert error["details"][0]["path"].startswith("pattern")
        assert store.get(rid).rule.enabled is False
        assert c.post(f"/v2/rules/{rid}/disable").status_code == 200  # always possible
    assert c.post("/v2/rules/fine/enable").status_code == 200


def test_a_longer_text_limit_makes_the_regex_check_stricter() -> None:
    doc = rule(
        {"kind": "event", "where": {"kind": "cmp", "field": "f", "op": "regex", "value": "a*a*$b"}}
    )
    for limit, status in ((256, 201), (1024, 422)):
        app = create_app(Settings(tokens=(TOKEN,), max_event_string_len=limit))
        c = TestClient(app, headers=H)
        assert c.post("/v2/rules", json=doc).status_code == status
        assert c.post("/v2/rules/validate", json=doc).json()["valid"] is (status == 201)
        assert (c.post("/v2/dry-run", json={"rule": doc, "events": []}).status_code == 200) is (
            status == 201
        )


def test_the_position_headers_pass_cors() -> None:
    origin = "https://ui.example.com"
    c = TestClient(create_app(Settings(tokens=(TOKEN,), cors_origins=(origin,))))
    asked = c.options(
        "/v2/rules",
        headers={
            "Origin": origin,
            "Access-Control-Request-Method": "GET",
            "Access-Control-Request-Headers": "authorization, patternstudio-config-position",
        },
    )
    assert asked.status_code == 200
    assert "patternstudio-config-position" in asked.headers["access-control-allow-headers"].lower()
    r = c.get("/v2/rules", headers={**H, "Origin": origin})
    exposed = {h.strip().lower() for h in r.headers["access-control-expose-headers"].split(",")}
    assert exposed >= {
        "patternstudio-config-position",
        "patternstudio-rules-position",
        "patternstudio-stale",
    }

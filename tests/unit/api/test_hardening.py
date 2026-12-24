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

from .conftest import TOKEN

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


SHAPES = []
for d in (14, 18, 25, 40):
    for leaf in (LEAF, BAD_LEAF):
        SHAPES.append(rule({"kind": "event", "where": pred_chain(d, leaf)}))
        SHAPES.append(rule(pattern_chain(d, leaf)))
        SHAPES.append(
            rule({"kind": "event", "where": {"kind": "not", "item": pred_chain(d, leaf)}})
        )
SHAPES.append(v1_chain(18))
SHAPES.append(v1_chain(100))
SHAPES.append(v1_chain(30))


def _v1_not(depth: int) -> dict[str, Any]:
    logic: dict[str, Any] = {"field": "t", "operator": ">", "value": 1}
    for _ in range(depth):
        logic = {"type": "NOT", "conditions": [logic]}
    return {"id": "v", "name": "v", "window_type": "simple", "logic": logic}


SHAPES.append(_v1_not(100))


@pytest.mark.parametrize("payload", SHAPES)
def test_deep_nesting_rejected_fast_and_small(payload: dict[str, Any]) -> None:
    store = SpyStore()
    c = client(store)
    t0 = time.perf_counter()
    r = c.post("/v2/rules", content=json.dumps(payload))
    assert r.status_code == 422 and r.json()["error"]["code"] == "invalid_rule"
    _fast_small(r)
    assert len(r.json()["error"]["details"]) <= 20
    v = c.post("/v2/rules/validate", content=json.dumps(payload))
    assert v.status_code == 200 and v.json()["valid"] is False
    _fast_small(v)
    # replace
    seed = rule({"kind": "event"}, payload.get("id", "r1"))
    c.post("/v2/rules", content=json.dumps(seed))
    before = store.writes
    r = c.put(f"/v2/rules/{seed['id']}", content=json.dumps({**payload, "id": seed["id"]}))
    assert r.status_code == 422
    _fast_small(r)
    assert store.writes == before  # the store never saw the hostile rule
    assert time.perf_counter() - t0 < 1.0


def test_depth_at_the_limit_is_accepted_and_fast() -> None:
    c = client()
    t0 = time.perf_counter()
    ok = rule({"kind": "event", "where": pred_chain(10, LEAF)})
    assert c.post("/v2/rules", content=json.dumps(ok)).status_code == 201
    ok2 = rule(pattern_chain(9, LEAF), "r2")
    assert c.post("/v2/rules", content=json.dumps(ok2)).status_code == 201
    assert time.perf_counter() - t0 < 1.0
    over = rule({"kind": "event", "where": pred_chain(11, LEAF)}, "r3")
    assert c.post("/v2/rules", content=json.dumps(over)).status_code == 422
    over2 = rule(pattern_chain(10, LEAF), "r4")  # 10 containers + the event = 11 levels
    assert c.post("/v2/rules", content=json.dumps(over2)).status_code == 422


def test_unknown_shape_raw_depth_and_node_caps() -> None:
    c = client()
    deep: Any = 1
    for _ in range(40):
        deep = {"x": [deep]}
    r = c.post("/v2/rules", content=json.dumps(rule({"kind": "event"}) | {"output": deep}))
    assert r.status_code == 422 and r.json()["error"]["code"] == "invalid_rule"
    wide = rule({"kind": "event"}) | {"output": {"a": list(range(25_000))}}
    r = c.post("/v2/rules", content=json.dumps(wide))
    assert r.status_code == 422 and r.json()["error"]["code"] == "invalid_rule"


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


def _wide(depth: int, width: int, leaf: dict[str, Any]) -> dict[str, Any]:
    node = leaf
    for i in range(depth):
        node = {"kind": "and" if i % 2 else "or", "items": [node] + [leaf] * width}
    return node


def _full(depth: int, leaf: dict[str, Any], i: int = 0) -> dict[str, Any]:
    if depth == 0:
        return leaf
    return {
        "kind": "and" if i % 2 else "or",
        "items": [_full(depth - 1, leaf, i + 1), _full(depth - 1, leaf, i + 1)],
    }


@pytest.mark.parametrize("leaf", [LEAF, BAD_LEAF])
@pytest.mark.parametrize(
    "make", [lambda x: _wide(10, 5, x), lambda x: _full(6, x), lambda x: _full(9, x)]
)
def test_wide_trees_within_depth_limit_cannot_burn_cpu(leaf: dict[str, Any], make: Any) -> None:
    c = client()
    p = rule({"kind": "event", "where": make(leaf)})
    for call in (
        lambda: c.post("/v2/rules", content=json.dumps(p)),
        lambda: c.post("/v2/rules/validate", content=json.dumps(p)),
    ):
        t0 = time.perf_counter()
        r = call()
        assert time.perf_counter() - t0 < 1.0
        assert r.status_code in (200, 201, 422)
        _fast_small(r)

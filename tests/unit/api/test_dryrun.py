from __future__ import annotations

import json
import threading
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.limits import check_event_limits
from patternstudio.api.settings import Settings
from patternstudio.api.store import MemoryRuleStore
from patternstudio.engine.engine import Engine
from patternstudio.ir.models import Rule
from patternstudio.runtime.serialize import match_to_dict

from .conftest import TOKEN
from .test_rules_api import FakeDeployer, mk, v2


@pytest.fixture
def c() -> TestClient:
    return mk()[0]


def _cmp(field: str, op: str, value: Any) -> dict[str, Any]:
    return {"kind": "cmp", "field": field, "op": op, "value": value}


def seq_rule(rid: str = "seq") -> dict[str, Any]:
    def step(t: str, alias: str) -> dict[str, Any]:
        return {"event": {"kind": "event", "alias": alias, "where": _cmp("t", "==", t)}}

    return {
        "ir_version": 2,
        "id": rid,
        "name": f"n-{rid}",
        "partition_by": ["k"],
        "pattern": {"kind": "sequence", "steps": [step("a", "a"), step("b", "b")]},
    }


def absence_rule() -> dict[str, Any]:
    return {
        "ir_version": 2,
        "id": "abs",
        "name": "abs",
        "partition_by": ["k"],
        "time_semantics": "event",
        "pattern": {
            "kind": "sequence",
            "within_ms": 1000,
            "steps": [
                {"event": {"kind": "event", "where": _cmp("t", "==", "a")}},
                {"event": {"kind": "event", "where": _cmp("t", "==", "b")}, "mode": "not"},
            ],
        },
    }


EVENTS = [
    {"t": "a", "k": "x"},
    {"t": "b", "k": "y"},
    {"t": "b", "k": "x"},
    {"t": "a", "k": "y"},
    {"t": "b", "k": "y"},
]


def test_dry_run_sequence_matches_expected(c: TestClient) -> None:
    r = c.post("/v2/dry-run", json={"rule": seq_rule(), "events": EVENTS})
    assert r.status_code == 200
    body = r.json()
    assert len(body["matches"]) == 2
    assert body["event_errors"] == []
    assert body["stats"]["events_processed"] == 5
    assert body["stats"]["events_rejected"] == 0
    assert body["stats"]["matches"] == 2
    assert "elapsed_ms" in body["stats"]
    assert body["matches"][0]["event_ids"] == ["dry-run:0:0", "dry-run:0:2"]


def test_dry_run_matches_equal_embedded_engine_run(c: TestClient) -> None:
    rule = Rule.model_validate(seq_rule())
    eng = Engine()
    eng.add_rule(rule)
    expected = []
    for i, ev in enumerate(EVENTS):
        expected += [match_to_dict(m) for m in eng.on_event(ev, i, "default", f"dry-run:0:{i}")]
    r = c.post("/v2/dry-run", json={"rule": seq_rule(), "events": EVENTS})
    assert r.json()["matches"] == json.loads(json.dumps(expected))
    assert [m["match_id"] for m in r.json()["matches"]] == [m["match_id"] for m in expected]


def test_rule_id_and_disabled_rule(c: TestClient) -> None:
    assert c.post("/v2/rules", json={**seq_rule(), "enabled": False}).status_code == 201
    r = c.post("/v2/dry-run", json={"rule_id": "seq", "events": EVENTS})
    assert r.status_code == 200 and len(r.json()["matches"]) == 2


def test_exactly_one_of_rule_and_rule_id(c: TestClient) -> None:
    assert c.post("/v2/dry-run", json={"events": []}).status_code == 422
    both = {"rule": seq_rule(), "rule_id": "seq", "events": []}
    assert c.post("/v2/dry-run", json=both).status_code == 422
    r = c.post("/v2/dry-run", json={"rule_id": "nope", "events": []})
    assert r.status_code == 404
    assert c.post("/v2/dry-run", json={"rule": seq_rule(), "events": []}).status_code == 200


def test_absence_rule_needs_final_watermark_and_fires_with_it(c: TestClient) -> None:
    ev = [{"t": "a", "k": "x", "timestamp": 1000}]
    r = c.post("/v2/dry-run", json={"rule": absence_rule(), "events": ev})
    assert r.json()["matches"] == []
    assert r.json()["stats"]["hint"] == "pending deadlines: pass final_watermark_ms"
    r = c.post(
        "/v2/dry-run", json={"rule": absence_rule(), "events": ev, "final_watermark_ms": 5000}
    )
    assert len(r.json()["matches"]) == 1
    assert "hint" not in r.json()["stats"]


def test_bad_events_reported_by_index_and_rest_processed(c: TestClient) -> None:
    ev: list[Any] = [
        {"t": "a", "k": "x"},
        "nope",
        {"t": "b", "k": "x", "timestamp": "123"},
        {"t": "b", "k": "x", "timestamp": 5},
        [1],
    ]
    body = c.post("/v2/dry-run", json={"rule": seq_rule(), "events": ev}).json()
    assert [e["index"] for e in body["event_errors"]] == [1, 2, 4]
    assert body["event_errors"][0]["reason"] == "event must be a JSON object"
    assert "timestamp" in body["event_errors"][1]["reason"]
    assert len(body["matches"]) == 1
    assert body["stats"]["events_processed"] == 2
    assert body["stats"]["events_rejected"] == 3


def test_over_limit_413() -> None:
    cl, _ = mk(Settings(tokens=(TOKEN,), max_dryrun_events=3))
    r = cl.post("/v2/dry-run", json={"rule": seq_rule(), "events": [{}] * 4})
    assert r.status_code == 413
    assert r.json()["error"]["code"] == "too_many_events"
    assert cl.post("/v2/dry-run", json={"rule": seq_rule(), "events": [{}] * 3}).status_code == 200


def test_nested_too_deep_event_is_reported_not_500(c: TestClient) -> None:
    deep: Any = {"x": 1}
    for _ in range(70):
        deep = {"n": deep}
    r = c.post("/v2/dry-run", json={"rule": seq_rule(), "events": [deep, {"t": "a", "k": "x"}]})
    assert r.status_code == 200
    errs = r.json()["event_errors"]
    assert len(errs) == 1 and errs[0]["index"] == 0 and "deeply" in errs[0]["reason"]


def test_strings_and_size_caps(c: TestClient) -> None:
    long = {"t": "a", "k": "x" * 300}
    nested = {"t": "a", "k": "x", "l": [{"m": "y" * 257}]}
    big = {"t": "a", "k": "x", "l": ["z" * 200] * 400}
    body = c.post("/v2/dry-run", json={"rule": seq_rule(), "events": [long, nested, big]}).json()
    assert [e["index"] for e in body["event_errors"]] == [0, 1, 2]
    assert body["event_errors"][0]["reason"] == "string value too long"
    assert body["event_errors"][2]["reason"] == "event too large"


def test_huge_numbers(c: TestClient) -> None:
    raw = b'{"rule": %s, "events": [{"t":"a","k":"x","v":1e400},{"t":"a","k":"x","v":%s}]}' % (
        json.dumps(seq_rule()).encode(),
        b"9" * 400,
    )
    r = c.post("/v2/dry-run", content=raw, headers={"Content-Type": "application/json"})
    assert r.status_code in (200, 422)  # never 500
    if r.status_code == 200:
        assert len(r.json()["event_errors"]) >= 1


def test_check_event_limits_unit() -> None:
    assert check_event_limits({"a": "b"}) is None
    assert check_event_limits({"a": "b" * 10}, max_string_len=5) == "string value too long"
    assert check_event_limits({"a": ["x" * 10]}, max_string_len=5) == "string value too long"
    assert check_event_limits({"a": "b" * 100}, max_event_bytes=50) == "event too large"
    deep: Any = {"s": "q" * 999}
    for _ in range(5000):
        deep = {"n": deep}
    assert check_event_limits(deep) is not None  # iterative: no RecursionError


def test_dry_run_does_not_touch_live_state() -> None:
    store = MemoryRuleStore()
    dep = FakeDeployer()
    cl, _ = mk(store=store, deployer=dep)
    assert cl.post("/v2/rules", json=seq_rule()).status_code == 201
    applied, removed = len(dep.applied), len(dep.removed)
    count = store.count()
    before = cl.get("/v2/rules/seq").json()
    cl.post("/v2/dry-run", json={"rule_id": "seq", "events": EVENTS})
    cl.post("/v2/dry-run", json={"rule": seq_rule("other"), "events": EVENTS})
    assert (len(dep.applied), len(dep.removed)) == (applied, removed)
    assert store.count() == count
    assert cl.get("/v2/rules/seq").json() == before
    assert cl.get("/v2/rules/other").status_code == 404


@pytest.mark.parametrize("pat", ["(a+)+$", "(a|aa)+", "(.*)*"])
def test_regex_nested_quantifier_rejected_422(c: TestClient, pat: str) -> None:
    rule = v2()
    rule["pattern"]["where"] = _cmp("t", "regex", pat)
    r = c.post("/v2/dry-run", json={"rule": rule, "events": []})
    assert r.status_code == 422 and r.json()["error"]["code"] == "unsafe_regex"


def test_safe_regex_allowed(c: TestClient) -> None:
    rule = v2()
    rule["pattern"]["where"] = _cmp("t", "regex", "^ab+c$")
    r = c.post("/v2/dry-run", json={"rule": rule, "events": [{"t": "abbc"}, {"t": "zz"}]})
    assert r.status_code == 200 and len(r.json()["matches"]) == 1


def test_v1_payload_accepted(c: TestClient) -> None:
    v1 = {
        "id": "v1",
        "name": "old",
        "window_type": "simple",
        "logic": {"field": "value", "operator": ">", "value": 10},
    }
    r = c.post(
        "/v2/dry-run", json={"rule": v1, "events": [{"sensor_id": "s", "value": 11}, {"value": 1}]}
    )
    assert r.status_code == 200 and len(r.json()["matches"]) == 1


def test_matches_truncated(c: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    import patternstudio.api.dryrun as d

    monkeypatch.setattr(d, "MAX_MATCHES", 2)
    r = c.post("/v2/dry-run", json={"rule": v2(), "events": [{"t": 5}] * 5})
    body = r.json()
    assert len(body["matches"]) == 2 and body["stats"]["matches_truncated"] is True


def test_concurrent_dry_runs_independent() -> None:
    cl, _ = mk()
    results: dict[int, Any] = {}

    def work(i: int) -> None:
        rule = v2(f"r{i}")
        rule["pattern"]["where"] = _cmp("t", ">", i)
        events = [{"t": j} for j in range(20)]
        results[i] = cl.post("/v2/dry-run", json={"rule": rule, "events": events}).json()

    threads = [threading.Thread(target=work, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    for i in range(8):
        assert len(results[i]["matches"]) == 19 - i
        assert {m["rule_id"] for m in results[i]["matches"]} == {f"r{i}"}


def test_requires_auth(settings: Settings) -> None:
    from patternstudio.api.app import create_app

    cl = TestClient(create_app(settings), raise_server_exceptions=False)
    assert cl.post("/v2/dry-run", json={"rule_id": "x", "events": []}).status_code == 401

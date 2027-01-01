from __future__ import annotations

import copy
import json
import logging
import threading
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.settings import Settings
from patternstudio.api.store import MemoryRuleStore, SqliteRuleStore, StoredRule, StoreError
from patternstudio.ir.models import Rule
from tests.rules import threshold, window

from ..timing import join_all
from .conftest import TOKEN
from .fakes import FakeDeployer, H, mk, v2


@pytest.fixture
def c() -> TestClient:
    return mk()[0]


def _code(r: Any) -> str:
    return str(r.json()["error"]["code"])


def test_create_v2_rule_201_and_get_equal(c: TestClient) -> None:
    r = c.post("/v2/rules", json=v2("r1", tags=["a"]))
    assert r.status_code == 201
    assert r.headers["location"] == "/v2/rules/r1"
    body = r.json()
    assert set(body) == {
        "rule",
        "version",
        "deploy_status",
        "deploy_error",
        "created_at_ms",
        "updated_at_ms",
        "invalid",
        "rules_position",
        "routed",
    }
    assert body["version"] == 1 and body["deploy_status"] == "deployed"
    assert body["deploy_error"] is None and body.pop("rules_position") is None
    assert body.pop("routed") is False  # one server routes nothing (R28)
    assert body["rule"] == Rule.model_validate(v2("r1", tags=["a"])).model_dump(mode="json")
    g = c.get("/v2/rules/r1")
    assert g.status_code == 200 and g.json() == {**body, "overflow": {"count": 0, "last_ms": None}}


def test_create_window_payload_is_stored_as_given(c: TestClient) -> None:
    body = window(
        "sliding", "temperature", "avg", ">", 75, size_ms=60_000,
        id="old", name="old rule", severity="warning", partition_by=["sensor_id"],
    )  # fmt: skip
    r = c.post("/v2/rules", json=body)
    assert r.status_code == 201
    rule = r.json()["rule"]
    assert rule["ir_version"] == 3 and rule["pattern"]["kind"] == "window"
    assert rule["partition_by"] == ["sensor_id"] and rule["severity"] == "warning"
    assert c.get("/v2/rules/old").json()["rule"] == rule


def test_unknown_payload_422_with_code(c: TestClient) -> None:
    r = c.post("/v2/rules", json={"id": "x", "name": "y"})
    assert r.status_code == 422 and _code(r) == "unknown_rule_format"
    r = c.post("/v2/rules", json=[1, 2])
    assert r.status_code == 422
    r = c.post("/v2/rules", content=b"{nope", headers={"Content-Type": "application/json"})
    assert r.status_code == 422


def test_semantic_error_surfaces_as_422_with_path(c: TestClient) -> None:
    bad = v2("seq")
    bad["pattern"] = {
        "kind": "sequence",
        "steps": [
            {"event": {"kind": "event", "alias": "a"}},
            {
                "event": {
                    "kind": "event",
                    "where": {"kind": "cmp", "field": "f", "op": "==", "value": {"ref": "q.f"}},
                }
            },
        ],
    }
    r = c.post("/v2/rules", json=bad)
    assert r.status_code == 422 and _code(r) == "invalid_rule"
    details = r.json()["error"]["details"]
    assert details and set(details[0]) == {"path", "message"}
    assert "unknown or later alias" in details[0]["message"]
    assert c.get("/v2/rules/seq").status_code == 404

    typo = v2("t")
    typo["pattern"]["where"]["op"] = "LEAKY"
    r = c.post("/v2/rules", json=typo)
    assert r.status_code == 422 and "LEAKY" not in r.text


def test_unsupported_regex_422_on_create_replace_and_validate(c: TestClient) -> None:
    bad = v2("re1")
    bad["pattern"]["where"] = {"kind": "cmp", "field": "m", "op": "regex", "value": "(?<=a)b"}
    r = c.post("/v2/rules", json=bad)
    assert r.status_code == 422 and _code(r) == "regex_unsupported"
    assert c.get("/v2/rules/re1").status_code == 404
    c.post("/v2/rules", json=v2("re1"))
    r = c.put("/v2/rules/re1", json=bad)
    assert r.status_code == 422 and _code(r) == "regex_unsupported"
    assert c.get("/v2/rules/re1").json()["version"] == 1
    r = c.post("/v2/rules/validate", json=bad)
    assert r.status_code == 200 and r.json()["valid"] is False
    assert any("a lookbehind at position 0" in e["message"] for e in r.json()["errors"])


def test_the_first_unsupported_regex_is_named(c: TestClient) -> None:
    items = [{"kind": "cmp", "field": "m", "op": "regex", "value": "(a)\\1"} for _ in range(30)]
    bad = v2("many")
    bad["pattern"]["where"] = {"kind": "and", "items": items}
    r = c.post("/v2/rules", json=bad)
    assert r.status_code == 422 and _code(r) == "regex_unsupported"
    [detail] = r.json()["error"]["details"]
    assert detail["path"] == "pattern.where.items.0.value"
    assert detail["message"].endswith("a backreference at position 3")
    v = c.post("/v2/rules/validate", json=bad).json()
    assert v["errors"] == [detail]


def test_stream_warnings_are_capped_and_deduped(c: TestClient) -> None:
    c.put("/v2/streams/default", json={"fields": {"temp": "number"}})
    rule = v2("w")
    items = [
        {"kind": "cmp", "field": f"f{i}" + "x" * 300, "op": ">", "value": 1} for i in range(80)
    ]
    items += items[:10]  # duplicates
    rule["pattern"]["where"] = {"kind": "and", "items": items}
    j = c.post("/v2/rules/validate", json=rule).json()
    assert j["valid"] is True
    assert len(j["warnings"]) == 50
    assert all(len(w) <= 160 for w in j["warnings"])
    assert len(set(j["warnings"])) == 50


def test_duplicate_id_409_duplicate_name_409(c: TestClient) -> None:
    assert c.post("/v2/rules", json=v2("a", "same")).status_code == 201
    r = c.post("/v2/rules", json=v2("a", "other"))
    assert r.status_code == 409 and _code(r) == "rule_exists"
    r = c.post("/v2/rules", json=v2("b", "same"))
    assert r.status_code == 409 and _code(r) == "rule_exists"


def test_put_id_mismatch_422(c: TestClient) -> None:
    c.post("/v2/rules", json=v2("a"))
    r = c.put("/v2/rules/a", json=v2("zzz"))
    assert r.status_code == 422 and _code(r) == "id_mismatch"
    assert c.put("/v2/rules/ghost", json=v2("ghost")).status_code == 404


def test_put_creates_new_version_and_versions_listed_newest_first(c: TestClient) -> None:
    c.post("/v2/rules", json=v2("a"))
    r = c.put("/v2/rules/a", json=v2("a", description="second"))
    assert r.status_code == 200 and r.json()["version"] == 2
    c.put("/v2/rules/a", json=v2("a", description="third"))
    vs = c.get("/v2/rules/a/versions").json()["versions"]
    assert [v["version"] for v in vs] == [3, 2, 1]
    assert vs[0]["rule"]["description"] == "third"
    one = c.get("/v2/rules/a/versions/2").json()
    assert one["version"] == 2 and one["rule"]["description"] == "second"
    assert c.get("/v2/rules/a/versions/9").status_code == 404
    assert c.get("/v2/rules/a/versions/0").status_code == 422
    assert c.get("/v2/rules/nope/versions").status_code == 404


def test_versions_are_pruned_and_paged() -> None:
    app = create_app(Settings(tokens=(TOKEN,), max_rule_versions=5), deployer=FakeDeployer())
    c = TestClient(app, headers=H)
    c.post("/v2/rules", json=v2("a"))
    for i in range(7):
        assert c.put("/v2/rules/a", json=v2("a", description=str(i))).status_code == 200

    def page(**params: int) -> tuple[list[int], int | None]:
        body = c.get("/v2/rules/a/versions", params=params).json()
        return [v["version"] for v in body["versions"]], body["next_before"]

    assert page() == ([8, 7, 6, 5, 4], None)
    assert page(limit=2) == ([8, 7], 7)
    assert page(limit=2, before=7) == ([6, 5], 5)
    assert page(limit=2, before=5) == ([4], None)
    assert page(limit=5) == ([8, 7, 6, 5, 4], None)  # no empty last page
    assert page(before=4) == ([], None)
    assert c.get("/v2/rules/a/versions/3").status_code == 404
    assert c.post("/v2/rules/a/versions/3/restore").status_code == 404
    for bad in ({"limit": 0}, {"limit": 101}, {"before": 0}, {"before": 2**31}):
        assert c.get("/v2/rules/a/versions", params=bad).status_code == 422, bad


def test_a_page_of_versions_is_bounded_by_default(c: TestClient) -> None:
    c.post("/v2/rules", json=v2("a"))
    for i in range(24):
        c.put("/v2/rules/a", json=v2("a", description=str(i)))
    body = c.get("/v2/rules/a/versions").json()
    assert len(body["versions"]) == 20 and body["next_before"] == 6


def test_restore_version_creates_new_version(c: TestClient, caplog: Any) -> None:
    c.post("/v2/rules", json=v2("a", description="first"))
    c.put("/v2/rules/a", json=v2("a", description="second"))
    r = c.post("/v2/rules/a/versions/1/restore")
    assert r.status_code == 200
    body = r.json()
    assert body["version"] == 3 and body["rule"]["description"] == "first"
    vs = c.get("/v2/rules/a/versions").json()["versions"]
    assert [v["version"] for v in vs] == [3, 2, 1] and "restore" in vs[0]["note"]
    assert c.post("/v2/rules/a/versions/42/restore").status_code == 404
    assert c.post("/v2/rules/ghost/versions/1/restore").status_code == 404


def test_restore_keeps_current_enabled_flag() -> None:
    c, d = mk()
    c.post("/v2/rules", json=v2("a", description="first"))
    c.put("/v2/rules/a", json=v2("a", description="second"))
    c.post("/v2/rules/a/disable")
    r = c.post("/v2/rules/a/versions/1/restore")
    body = r.json()
    assert body["rule"]["description"] == "first" and body["rule"]["enabled"] is False
    assert d.removed[-1] == "a"
    c.post("/v2/rules/a/enable")
    c.put("/v2/rules/a", json=v2("a", description="third", enabled=False))
    r = c.post("/v2/rules/a/versions/1/restore")  # v1 itself was enabled=True
    assert r.json()["rule"]["enabled"] is False


def test_enable_disable_idempotent_and_deploys() -> None:
    c, d = mk()
    c.post("/v2/rules", json=v2("a"))
    for _ in range(2):
        r = c.post("/v2/rules/a/disable")
        assert r.status_code == 200 and r.json()["rule"]["enabled"] is False
    assert d.removed == ["a", "a"]
    for _ in range(2):
        r = c.post("/v2/rules/a/enable")
        assert r.status_code == 200 and r.json()["rule"]["enabled"] is True
    assert len(d.applied) == 3  # create + two enables
    assert c.get("/v2/rules/a").json()["deploy_status"] == "deployed"
    assert c.post("/v2/rules/ghost/enable").status_code == 404


def test_disabled_rule_is_removed_not_applied() -> None:
    c, d = mk()
    r = c.post("/v2/rules", json=v2("a", enabled=False))
    assert r.status_code == 201 and r.json()["deploy_status"] == "deployed"
    assert d.applied == [] and d.removed == ["a"]


def test_delete_then_404() -> None:
    c, d = mk()
    c.post("/v2/rules", json=v2("a"))
    r = c.delete("/v2/rules/a")
    assert r.status_code == 204 and r.content == b""
    assert d.removed == ["a"]
    assert c.get("/v2/rules/a").status_code == 404
    assert c.delete("/v2/rules/a").status_code == 404
    assert c.get("/v2/rules/a/versions").status_code == 404


def test_deploy_failure_502_marks_failed_but_keeps_rule() -> None:
    c, d = mk()
    d.fail = "x" * 900
    r = c.post("/v2/rules", json=v2("a"))
    assert r.status_code == 502 and _code(r) == "deploy_failed"
    g = c.get("/v2/rules/a").json()
    assert g["deploy_status"] == "failed" and len(g["deploy_error"]) == 500
    r = c.put("/v2/rules/a", json=v2("a", description="n"))
    assert r.status_code == 502
    assert c.get("/v2/rules/a").json()["version"] == 2
    r = c.post("/v2/rules/a/disable")
    assert r.status_code == 502
    d.fail = None
    r = c.post("/v2/rules/a/enable")
    assert r.status_code == 200 and r.json()["deploy_status"] == "deployed"
    d.fail = "down"
    r = c.delete("/v2/rules/a")
    assert r.status_code == 502 and _code(r) == "deploy_failed"
    assert "runtime may still hold" in str(r.json()["error"]["details"])
    assert c.get("/v2/rules/a").status_code == 404


def test_unexpected_deployer_exception_marks_failed_without_leaking() -> None:
    class Boom:
        def apply(self, stored: StoredRule) -> None:
            raise RuntimeError("secret C:\\path")

        def remove(self, rule_id: str) -> None:
            raise RuntimeError("secret C:\\path")

    c, _ = mk(deployer=Boom())
    r = c.post("/v2/rules", json=v2("a"))
    assert r.status_code == 502 and "secret" not in r.text
    assert c.get("/v2/rules/a").json()["deploy_status"] == "failed"


def test_rule_count_limit_409_rule_limit() -> None:
    c, _ = mk(Settings(tokens=(TOKEN,), max_rules=2))
    assert c.post("/v2/rules", json=v2("a")).status_code == 201
    assert c.post("/v2/rules", json=v2("b")).status_code == 201
    r = c.post("/v2/rules", json=v2("c"))
    assert r.status_code == 409 and _code(r) == "rule_limit"
    c.delete("/v2/rules/a")
    assert c.post("/v2/rules", json=v2("c")).status_code == 201


def test_rule_limit_holds_under_concurrency() -> None:
    store = MemoryRuleStore()
    c, _ = mk(Settings(tokens=(TOKEN,), max_rules=5), store=store)
    results: list[int] = []

    def go(i: int) -> None:
        results.append(c.post("/v2/rules", json=v2(f"r{i}")).status_code)

    threads = [threading.Thread(target=go, args=(i,)) for i in range(20)]
    for t in threads:
        t.start()
    join_all(threads)
    assert results.count(201) == 5 and results.count(409) == 15
    assert store.count() == 5


def test_oversize_rule_413() -> None:
    c, _ = mk(Settings(tokens=(TOKEN,), max_rule_bytes=300))
    r = c.post("/v2/rules", json=v2("a", description="x" * 400))
    assert r.status_code == 413 and _code(r) == "rule_too_large"
    r = c.put("/v2/rules/a", json=v2("a", description="x" * 400))
    assert r.status_code == 413


def test_deeply_nested_json_body_is_not_a_500(c: TestClient) -> None:
    body = b'{"a":' * 5000 + b"1" + b"}" * 5000
    r = c.post("/v2/rules", content=body, headers={"Content-Type": "application/json"})
    assert r.status_code in (400, 413, 422)


def test_validate_reports_errors_not_exceptions_and_never_stores(c: TestClient) -> None:
    r = c.post("/v2/rules/validate", json=v2("ok"))
    assert r.status_code == 200
    j = r.json()
    assert j["valid"] is True and j["errors"] == [] and j["warnings"] == []
    assert j["rule"] == Rule.model_validate(v2("ok")).model_dump(mode="json")
    no_value = threshold("f", ">", None, id="v")  # R10: '>' needs a number
    j = c.post("/v2/rules/validate", json=no_value).json()
    assert j["valid"] is False and "needs a number" in j["errors"][0]["message"]
    j = c.post("/v2/rules/validate", json=threshold("f", "exists", None, id="v")).json()
    assert j["valid"] is True and j["rule"]["ir_version"] == 3
    for bad in (
        {"id": "x"},
        {"ir_version": 3, "id": "x", "name": "n", "pattern": {"kind": "nope"}},
        [1],
        "str",
    ):
        r = c.post("/v2/rules/validate", json=bad)
        assert r.status_code == 200, bad
        j = r.json()
        assert j["valid"] is False and j["rule"] is None
        assert j["errors"] and set(j["errors"][0]) == {"path", "message"}
    assert c.get("/v2/rules").json()["rules"] == []
    r = c.post("/v2/rules/validate", content=b"{x", headers={"Content-Type": "application/json"})
    assert r.status_code == 422  # not JSON at all


def test_validate_warns_on_unregistered_field(c: TestClient) -> None:
    c.put("/v2/streams/default", json={"fields": {"temp": "number"}})
    rule = v2("w")
    rule["pattern"]["where"] = {"kind": "cmp", "field": "humidity", "op": ">", "value": 1}
    j = c.post("/v2/rules/validate", json=rule).json()
    assert j["valid"] is True
    assert len(j["warnings"]) == 1 and "humidity" in j["warnings"][0]
    rule["pattern"]["where"]["field"] = "temp"
    assert c.post("/v2/rules/validate", json=rule).json()["warnings"] == []
    # stream not registered -> no warning
    seq = v2("s")
    seq["pattern"] = {
        "kind": "sequence",
        "steps": [
            {
                "event": {
                    "kind": "event",
                    "stream": "orders",
                    "alias": "o",
                    "where": {"kind": "cmp", "field": "zzz", "op": "==", "value": 1},
                }
            },
            {
                "event": {
                    "kind": "event",
                    "stream": "default",
                    "where": {"kind": "cmp", "field": "temp", "op": "==", "value": {"ref": "o.q"}},
                }
            },
        ],
    }
    j = c.post("/v2/rules/validate", json=seq).json()
    assert j["valid"] is True and j["warnings"] == []
    c.put("/v2/streams/orders", json={"fields": {"id": "string"}})
    j = c.post("/v2/rules/validate", json=seq).json()
    assert any("zzz" in w for w in j["warnings"]) and any("'q'" in w for w in j["warnings"])
    # creating a rule with warnings still works
    assert c.post("/v2/rules", json=seq).status_code == 201


def test_validate_warns_on_event_time_rule(c: TestClient) -> None:
    c.put("/v2/streams/default", json={"fields": {"temp": "number"}})
    j = c.post("/v2/rules/validate", json=v2("e", time_semantics="event")).json()
    assert j["valid"] is True and j["errors"] == []
    first, second = j["warnings"]  # the runtime warning, then the undeclared field
    for word in ("processing time", "late", "dry-run", "workers", "--event-time"):
        assert word in first
    assert len(first) <= 160 and "not declared" in second
    j = c.post("/v2/rules/validate", json=v2("p", time_semantics="processing")).json()
    assert len(j["warnings"]) == 1


def test_list_pagination_and_filters(c: TestClient) -> None:
    for i in range(5):
        c.post(
            "/v2/rules",
            json=v2(f"r{i}", tags=["even"] if i % 2 == 0 else ["odd"], enabled=i != 2),
        )
    j = c.get("/v2/rules?limit=2").json()
    assert [x["rule"]["id"] for x in j["rules"]] == ["r0", "r1"]
    assert j["next_after"] == "r1"
    j = c.get("/v2/rules?limit=2&after=r1").json()
    assert [x["rule"]["id"] for x in j["rules"]] == ["r2", "r3"]
    j = c.get("/v2/rules?limit=2&after=r3").json()
    assert [x["rule"]["id"] for x in j["rules"]] == ["r4"] and j["next_after"] is None
    assert len(c.get("/v2/rules?tag=even").json()["rules"]) == 3
    assert [x["rule"]["id"] for x in c.get("/v2/rules?enabled=false").json()["rules"]] == ["r2"]
    assert len(c.get("/v2/rules?enabled=true&tag=even").json()["rules"]) == 2
    assert c.get("/v2/rules?limit=0").status_code == 422
    assert c.get("/v2/rules?limit=100000").status_code == 422
    assert c.get("/v2/rules?enabled=maybe").status_code == 422


def test_rule_id_in_path_validated(c: TestClient) -> None:
    for bad in ("a b", "x" * 129, "a%2Fb", "a%00b", "ä"):
        r = c.get(f"/v2/rules/{bad}")
        assert r.status_code == (404 if bad == "a%2Fb" else 422), bad  # slash: no route
    assert c.get("/v2/rules/a:b.c_d-e").status_code == 404
    c.post("/v2/rules", json=v2("a:b.c_d-e"))
    assert c.get("/v2/rules/a%3Ab.c_d-e").status_code == 200


def test_create_with_bad_body_id_422(c: TestClient) -> None:
    r = c.post("/v2/rules", json=v2("bad id"))
    assert r.status_code == 422 and _code(r) == "invalid_rule"


def test_corrupt_store_row_is_500_store_corrupt_and_logged(caplog: Any) -> None:
    store = SqliteRuleStore(":memory:")
    c, _ = mk(store=store)
    c.post("/v2/rules", json=v2("a"))
    bad = '{"ir_version":3,"id":"a","TOPSECRET":1}'
    store._conn.execute("UPDATE rules SET rule_json = ? WHERE id = 'a'", (bad,))
    store._conn.execute("UPDATE rule_versions SET rule_json = ? WHERE rule_id = 'a'", (bad,))
    with caplog.at_level(logging.ERROR, logger="patternstudio.api"):
        for url in ("/v2/rules/a", "/v2/rules/a/versions/1"):
            r = c.get(url)
            assert r.status_code == 500 and _code(r) == "store_corrupt", url
            assert "TOPSECRET" not in r.text
        for url, key in (("/v2/rules", "rules"), ("/v2/rules/a/versions", "versions")):
            r = c.get(url)
            [item] = r.json()[key]
            assert item["rule"] == {"id": "a"} and "errors" in item["invalid"], url
            assert "TOPSECRET" not in r.text
    assert any("store" in rec.getMessage() for rec in caplog.records)
    assert "TOPSECRET" not in caplog.text
    assert c.get("/v2/rules/missing").status_code == 404


def test_other_store_error_is_500_not_404() -> None:
    class Broken(MemoryRuleStore):
        def get(self, rule_id: str) -> StoredRule:
            raise StoreError("boom")

    c, _ = mk(store=Broken())
    assert c.get("/v2/rules/a").status_code == 500


def test_auth_required_on_all_rule_routes() -> None:
    c = TestClient(create_app(Settings(tokens=(TOKEN,))), raise_server_exceptions=False)
    for method, url in [
        ("get", "/v2/rules"),
        ("post", "/v2/rules"),
        ("get", "/v2/rules/a"),
        ("put", "/v2/rules/a"),
        ("delete", "/v2/rules/a"),
        ("post", "/v2/rules/validate"),
        ("get", "/v2/templates"),
        ("get", "/v2/streams"),
    ]:
        assert c.request(method, url, json={}).status_code == 401, (method, url)


def test_templates_are_valid_v2_rules(c: TestClient) -> None:
    r = c.get("/v2/templates")
    assert r.status_code == 200
    t = r.json()
    assert set(t) == {"high_temperature", "rapid_spike", "order_payment_join", "user_journey"}
    for key, rule in t.items():
        parsed = Rule.model_validate(rule)
        assert parsed.id == f"tpl_{key}"
        assert rule["ir_version"] == 3
        j = c.post("/v2/rules/validate", json=copy.deepcopy(rule)).json()
        assert j["valid"] is True, (key, j)
    assert t["order_payment_join"]["pattern"]["kind"] == "sequence"
    assert not any(rule["tags"] for rule in t.values())
    # templates can be instantiated as-is
    assert c.post("/v2/rules", json=t["high_temperature"]).status_code == 201


def test_openapi_has_all_routes_with_security_scheme() -> None:
    app = create_app(Settings(tokens=(TOKEN,)))
    spec = app.openapi()
    paths = spec["paths"]
    expected = {
        ("/v2/rules", "post"),
        ("/v2/rules", "get"),
        ("/v2/rules/{rule_id}", "get"),
        ("/v2/rules/{rule_id}", "put"),
        ("/v2/rules/{rule_id}", "delete"),
        ("/v2/rules/{rule_id}/enable", "post"),
        ("/v2/rules/{rule_id}/disable", "post"),
        ("/v2/rules/{rule_id}/versions", "get"),
        ("/v2/rules/{rule_id}/versions/{version}", "get"),
        ("/v2/rules/{rule_id}/versions/{version}/restore", "post"),
        ("/v2/rules/validate", "post"),
        ("/v2/templates", "get"),
        ("/v2/streams", "get"),
        ("/v2/streams/{name}", "put"),
        ("/v2/streams/{name}", "get"),
        ("/v2/streams/{name}", "delete"),
        ("/v2/health", "get"),
    }
    have = {(p, m) for p, item in paths.items() for m in item}
    assert expected <= have
    assert "/v2/_whoami" not in paths
    schemes = spec["components"]["securitySchemes"]
    assert schemes["bearerAuth"]["type"] == "http" and schemes["bearerAuth"]["scheme"] == "bearer"
    assert spec["security"] == [{"bearerAuth": []}]
    assert paths["/v2/health"]["get"]["security"] == []


def _with_refused_rule() -> tuple[TestClient, FakeDeployer, SqliteRuleStore]:
    """Rules a, b and c; b was stored by a release that did not limit the sum of ``max``."""
    store = SqliteRuleStore(":memory:")
    c, d = mk(store=store)
    for rid in "abc":
        assert c.post("/v2/rules", json=v2(rid)).status_code == 201
    step = {"event": {"kind": "event"}, "quantifier": {"min": 1, "max": 5000}}
    document = c.get("/v2/rules/b").json()["rule"]
    document["pattern"] = {"kind": "sequence", "within_ms": 1000, "steps": [step]}
    for table, key in (("rules", "id"), ("rule_versions", "rule_id")):
        store._conn.execute(
            f"UPDATE {table} SET rule_json = ? WHERE {key} = 'b'", (json.dumps(document),)
        )
    return c, d, store


def test_a_stored_rule_that_is_refused_now_does_not_break_the_list() -> None:
    c, _, _ = _with_refused_rule()
    rules = c.get("/v2/rules").json()["rules"]
    assert [r["rule"]["id"] for r in rules] == ["a", "b", "c"]
    assert [r["invalid"] is None for r in rules] == [True, False, True]
    assert "1000" in rules[1]["invalid"]  # the limit it exceeds
    assert rules[1]["rule"]["pattern"]["steps"][0]["quantifier"]["max"] == 5000  # to correct it
    page = c.get("/v2/rules", params={"limit": 2}).json()
    assert page["next_after"] == "b"
    page = c.get("/v2/rules", params={"limit": 2, "after": "b"}).json()
    assert [r["rule"]["id"] for r in page["rules"]] == ["c"]


def test_versions_that_are_refused_now_are_listed_and_not_restored() -> None:
    c, _, _ = _with_refused_rule()
    assert c.put("/v2/rules/b", json=v2("b")).status_code == 200  # corrected
    versions = c.get("/v2/rules/b/versions").json()["versions"]
    assert [(v["version"], v["invalid"] is None) for v in versions] == [(2, True), (1, False)]
    for method, url in (
        ("GET", "/v2/rules/b/versions/1"),
        ("POST", "/v2/rules/b/versions/1/restore"),
    ):
        r = c.request(method, url)
        assert (r.status_code, _code(r)) == (409, "stored_rule_invalid"), url
        assert "1000" in r.json()["error"]["details"]["reason"]
    assert c.get("/v2/rules/b").json()["version"] == 2


def test_requests_for_one_refused_rule_say_why_and_change_nothing() -> None:
    c, d, store = _with_refused_rule()
    before = ((list(d.applied), list(d.removed)), store.list()[1])
    for method, url in (
        ("GET", "/v2/rules/b"),
        ("GET", "/v2/rules/b/explain"),
        ("POST", "/v2/rules/b/enable"),
        ("POST", "/v2/rules/b/disable"),
    ):
        r = c.request(method, url)
        assert (r.status_code, _code(r)) == (409, "stored_rule_invalid"), url
        assert "1000" in r.json()["error"]["details"]["reason"]
    r = c.post("/v2/dry-run", json={"rule_id": "b", "events": []})
    assert _code(r) == "stored_rule_invalid"
    assert ((d.applied, d.removed), store.list()[1]) == before
    assert c.delete("/v2/rules/b").status_code == 204
    assert [r["rule"]["id"] for r in c.get("/v2/rules").json()["rules"]] == ["a", "c"]


def test_a_stored_rule_with_a_regex_re2_refuses_is_not_enabled_restored_or_run() -> None:
    """2.1 stored it (Python ``re`` read it); RE2 refuses it, so it is a broken version (R29)."""
    store = SqliteRuleStore(":memory:")
    c, d = mk(store=store)
    assert c.post("/v2/rules", json=v2("b")).status_code == 201
    document = c.get("/v2/rules/b").json()["rule"]
    document["enabled"] = False
    document["pattern"]["where"] = {"kind": "cmp", "field": "m", "op": "regex", "value": "a(?=b)"}
    for table, key in (("rules", "id"), ("rule_versions", "rule_id")):
        store._conn.execute(
            f"UPDATE {table} SET rule_json = ? WHERE {key} = 'b'", (json.dumps(document),)
        )
    applied = list(d.applied)
    for method, url in (
        ("POST", "/v2/rules/b/enable"),
        ("POST", "/v2/rules/b/versions/1/restore"),
    ):
        r = c.request(method, url)
        assert (r.status_code, _code(r)) == (409, "stored_rule_invalid"), url
        assert "a lookahead at position 1" in r.json()["error"]["details"]["reason"]
    r = c.post("/v2/dry-run", json={"rule_id": "b", "events": []})
    assert _code(r) == "stored_rule_invalid"
    assert d.applied == applied


def test_a_refused_rule_is_reported_at_startup(caplog: pytest.LogCaptureFixture) -> None:
    _, _, store = _with_refused_rule()
    c, _ = mk(store=store)
    with c:
        rules = c.get("/v2/rules").json()["rules"]
    assert [r["deploy_status"] for r in rules] == ["deployed", "failed", "deployed"]
    assert "1000" in rules[1]["deploy_error"]
    [text] = [r.getMessage() for r in caplog.records if "startup: rule b" in r.getMessage()]
    assert "1000" in text
    assert store.deploy_status_counts()["failed"] == 1  # what the metrics show


@pytest.mark.parametrize("damaged", [False, True])
@pytest.mark.parametrize("enabled", [False, True])
def test_a_good_old_version_can_replace_an_invalid_current_rule(
    enabled: bool, damaged: bool
) -> None:
    c, d, store = _with_refused_rule()
    assert c.put("/v2/rules/b", json=v2("b")).status_code == 200  # version 2 is good
    if not enabled:
        assert c.post("/v2/rules/b/disable").status_code == 200
    bad = '{"id": "b"' if damaged else json.dumps(store.versions("b")[0].document)  # type: ignore[union-attr]
    store._conn.execute(
        "INSERT INTO rule_versions (rule_id, version, rule_json, created_at_ms, note)"
        " VALUES ('b', 3, ?, 0, '')",
        (bad,),
    )
    store._conn.execute("UPDATE rules SET rule_json = ?, version = 3 WHERE id = 'b'", (bad,))
    assert c.get("/v2/rules/b").status_code == (500 if damaged else 409)
    applied, removed = len(d.applied), len(d.removed)

    r = c.post("/v2/rules/b/versions/2/restore")

    assert r.status_code == 200
    body = r.json()
    assert (body["version"], body["invalid"], body["deploy_status"]) == (4, None, "deployed")
    assert body["rule"]["enabled"] is enabled  # the state it had is kept
    assert body["rule"]["pattern"] == c.get("/v2/rules/a").json()["rule"]["pattern"]
    assert (len(d.applied) - applied, len(d.removed) - removed) == (enabled, not enabled)
    assert c.put("/v2/rules/b", json=v2("b")).status_code == 200
    assert c.post("/v2/rules/b/versions/99/restore").status_code == 404
    assert c.post("/v2/rules/nope/versions/1/restore").status_code == 404


# --------------------------------------------------------------- the version a change starts from
def _put(c: Any, rule: dict[str, Any], **expected: int) -> Any:
    return c.put(f"/v2/rules/{rule['id']}", json=rule, params=expected)


def _changed(name: str) -> dict[str, Any]:
    return v2("a", name)


def test_a_replacement_can_name_the_version_it_starts_from() -> None:
    c, d = mk()
    first = c.post("/v2/rules", json=v2("a")).json()
    assert _put(c, _changed("other"), expected_version=1).json()["version"] == 2
    d.applied.clear()
    r = _put(c, _changed("mine"), expected_version=1)
    assert r.status_code == 409
    error = r.json()["error"]
    now = c.get("/v2/rules/a").json()
    assert error["code"] == "version_conflict"
    assert error["details"] == {"version": 2, "updated_at_ms": now["updated_at_ms"]}
    assert now["rule"]["name"] == "other" and d.applied == [] and first["version"] == 1
    # without a version the last one wins, as before
    assert _put(c, _changed("mine")).json()["version"] == 3


def test_switching_a_rule_off_is_a_change_too() -> None:
    times = iter(range(1000, 2000, 10))
    c, _ = mk(store=MemoryRuleStore(clock=lambda: next(times)))
    first = c.post("/v2/rules", json=v2("a")).json()
    base = {"expected_version": 1, "expected_updated_at_ms": first["updated_at_ms"]}
    c.post("/v2/rules/a/disable")
    r = _put(c, _changed("mine"), **base)
    assert (r.status_code, r.json()["error"]["code"]) == (409, "version_conflict")
    assert c.get("/v2/rules/a").json()["rule"]["enabled"] is False
    details = r.json()["error"]["details"]
    again = {f"expected_{k}": v for k, v in details.items()}
    assert _put(c, _changed("mine"), **again).status_code == 200


def test_the_same_rule_is_no_conflict() -> None:
    """The answer to the first try was lost, and the client tries again."""
    c, _ = mk()
    c.post("/v2/rules", json=v2("a"))
    assert _put(c, _changed("mine"), expected_version=1).json()["version"] == 2
    r = _put(c, _changed("mine"), expected_version=1)
    assert (r.status_code, r.json()["version"]) == (200, 2)


@pytest.mark.parametrize(("mine", "theirs"), [(True, 1), (1, 1.0), (False, 0)])
def test_values_that_python_takes_as_equal_are_a_conflict(mine: Any, theirs: Any) -> None:
    def rule(value: Any) -> dict[str, Any]:
        where = {"kind": "cmp", "field": "x", "op": "==", "value": value}
        return {**v2("a"), "pattern": {"kind": "event", "stream": "default", "where": where}}

    c, _ = mk()
    c.post("/v2/rules", json=rule(mine))
    assert _put(c, rule(theirs), expected_version=1).json()["version"] == 2
    r = _put(c, rule(mine), expected_version=1)
    assert (r.status_code, r.json()["error"]["code"]) == (409, "version_conflict")


def test_expected_version_of_a_missing_rule_and_bad_values() -> None:
    c, _ = mk()
    assert _put(c, v2("a"), expected_version=1).status_code == 404
    assert _put(c, v2("a"), expected_version=0).status_code == 422


def test_expected_version_of_a_refused_rule() -> None:
    c, _, _ = _with_refused_rule()
    now = next(r for r in c.get("/v2/rules").json()["rules"] if r["invalid"] is not None)
    rule = v2(now["rule"]["id"], now["rule"]["name"])
    assert _code(_put(c, rule, expected_version=now["version"] + 1)) == "version_conflict"
    assert _put(c, rule, expected_version=now["version"]).status_code == 200


# ------------------------------------------------------------------------ run bounds (R26)
def _bounded(rid: str = "s1", bound: int | None = None) -> dict[str, Any]:
    loop: dict[str, Any] = {"min": 1, "max": None}
    if bound is not None:
        loop["max_run_events"] = bound
    steps = [
        {"event": {"kind": "event", "where": {"kind": "cmp", "field": "t", "op": "==", "value": t}}}
        for t in "ABC"
    ]
    steps[1]["quantifier"] = loop
    return v2(rid, pattern={"kind": "sequence", "steps": steps}, partition_by=["k"])


def test_bound_above_the_cap(c: TestClient) -> None:
    r = c.post("/v2/rules", json=_bounded(bound=10_001))
    status, code, message = r.status_code, _code(r), r.json()["error"]["message"]
    assert (status, code) == (422, "max_run_events_above_cap") and "10000" in message
    assert r.json()["error"]["details"][0]["path"] == "pattern.steps.1.quantifier.max_run_events"
    es = c.post("/v2/rules", json=_bounded(bound=10_001), headers={"Accept-Language": "es"})
    assert "límite de este servidor: 10000" in es.json()["error"]["message"]
    valid = c.post("/v2/rules/validate", json=_bounded(bound=10_001)).json()
    assert valid["valid"] is False and "10000" in valid["errors"][0]["message"]
    assert c.post("/v2/rules", json=_bounded(bound=10_000)).status_code == 201
    put = c.put("/v2/rules/s1", json=_bounded(bound=20_000))
    assert (put.status_code, _code(put)) == (422, "max_run_events_above_cap")


def test_the_cap_is_a_setting() -> None:
    low, _ = mk(Settings(tokens=(TOKEN,), max_run_events_cap=50))
    r = low.post("/v2/rules", json=_bounded())  # the default 1000 is above it
    assert _code(r) == "max_run_events_above_cap" and "50" in r.json()["error"]["message"]
    assert low.post("/v2/rules", json=_bounded(bound=50)).status_code == 201


def test_validate_and_explain_state_the_bound(c: TestClient) -> None:
    explained = c.post("/v2/explain", json={"rule": _bounded()}).json()
    explain_text = " ".join([*explained["steps"], *explained["notes"]])
    body = c.post("/v2/rules/validate", json=_bounded()).json()
    assert "1000" in explain_text and body["memory_estimate_bytes"] > 0
    assert body["memory_estimate_bytes"] == (1 + 1000 + 1) * 1024
    assert c.post("/v2/rules/validate", json=v2("plain")).json()["memory_estimate_bytes"] is None


def test_a_rule_without_overflows_shows_none(c: TestClient) -> None:
    c.post("/v2/rules", json=_bounded())
    assert c.get("/v2/rules/s1").json()["overflow"] == {"count": 0, "last_ms": None}


def test_rule_shows_the_count_on_one_server(tmp_path: Any) -> None:
    settings = Settings(tokens=(TOKEN,), db_path=str(tmp_path / "one.db"))
    t = 1_700_000_000_004
    with TestClient(create_app(settings), headers=H) as c:
        assert c.post("/v2/rules", json=_bounded(bound=3)).status_code == 201
        events = [{"t": t_, "k": "k", "timestamp": t - 4 + i} for i, t_ in enumerate("ABBBB")]
        assert c.post("/v2/events", json={"events": events}).status_code == 202
        c.app.state.backend.flush()  # type: ignore[attr-defined]
        body = c.get("/v2/rules/s1").json()
        assert body["overflow"] == {"count": 1, "last_ms": t}
        assert c.get("/v2/alerts").json()["alerts"] == []  # an incident is no alert
        metrics = c.get("/v2/metrics").text
        assert 'patternstudio_run_overflow_total{rule="s1"} 1' in metrics
    c.app.state.close_database()  # type: ignore[attr-defined]
    with TestClient(create_app(settings), headers=H) as again:  # kept in the alert log
        assert again.get("/v2/rules/s1").json()["overflow"] == {"count": 1, "last_ms": t}
    again.app.state.close_database()  # type: ignore[attr-defined]


def test_rule_shows_the_count_from_the_dead_letter_topic() -> None:
    from patternstudio.api.incidents import IncidentReader
    from patternstudio.runtime.deadletter import encode_incident, incident_record

    reader = IncidentReader("b:9092", "dl", consumer_factory=lambda conf: None)
    reader.start = lambda: None  # type: ignore[method-assign]  # fed by hand below
    t = 1_700_000_000_004
    reader.take(*encode_incident(incident_record("overflow", "s1", "k", t)))
    app = create_app(Settings(tokens=(TOKEN,)), deployer=FakeDeployer(), incidents=reader)
    with TestClient(app, headers=H) as c:
        c.post("/v2/rules", json=_bounded())
        body = c.get("/v2/rules/s1").json()
    assert body["overflow"] == {"count": 1, "last_ms": t}

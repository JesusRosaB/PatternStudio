from __future__ import annotations

from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.settings import Settings

from .conftest import TOKEN
from .test_rules_api import mk, v2


@pytest.fixture
def c() -> TestClient:
    return mk()[0]


def _v1() -> dict[str, Any]:
    return {
        "id": "v1-rule",
        "name": "old",
        "window_type": "simple",
        "logic": {"field": "value", "operator": ">", "value": 10},
    }


def test_explain_endpoint_accepts_v1_payload(c: TestClient) -> None:
    r = c.post("/v2/explain", json={"rule": _v1()})
    assert r.status_code == 200
    body = r.json()
    assert set(body) == {"summary", "steps", "notes"}
    assert isinstance(body["steps"], list) and isinstance(body["notes"], list)
    assert "`value` is greater than 10" in body["steps"][0]


def test_explain_endpoint_v2_in_spanish(c: TestClient) -> None:
    r = c.post("/v2/explain", json={"rule": v2(), "lang": "es"})
    assert r.status_code == 200
    assert (
        r.json()["steps"][0] == "Evento: un evento del stream `default` donde `t` es mayor que 1."
    )


def test_unknown_lang_422(c: TestClient) -> None:
    r = c.post("/v2/explain", json={"rule": v2(), "lang": "fr"})
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "validation_error"
    r = c.get("/v2/rules/nope/explain", params={"lang": "fr"})
    assert r.status_code == 422


def test_explain_rejects_invalid_and_unsafe_rules(c: TestClient) -> None:
    assert c.post("/v2/explain", json={"rule": "x"}).status_code == 422
    assert c.post("/v2/explain", json={"rule": {"foo": 1}}).status_code == 422
    assert c.post("/v2/explain", json={"lang": "en"}).status_code == 422
    unsafe = v2()
    unsafe["pattern"]["where"] = {"kind": "cmp", "field": "t", "op": "regex", "value": "(a+)+$"}
    r = c.post("/v2/explain", json={"rule": unsafe})
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "unsafe_regex"


def test_explain_rejects_oversize_rule() -> None:
    client, _ = mk(Settings(tokens=(TOKEN,), max_rule_bytes=2000))
    big = v2(description="x" * 5000)
    assert client.post("/v2/explain", json={"rule": big}).status_code == 413


def test_explain_requires_auth(c: TestClient) -> None:
    anon = TestClient(c.app)
    assert anon.post("/v2/explain", json={"rule": v2()}).status_code == 401
    assert anon.get("/v2/rules/r1/explain").status_code == 401


def test_get_stored_rule_explanation(c: TestClient) -> None:
    c.post("/v2/rules", json=v2("r1"))
    en = c.get("/v2/rules/r1/explain")
    assert en.status_code == 200
    assert en.json() == c.post("/v2/explain", json={"rule": v2("r1")}).json()
    es = c.get("/v2/rules/r1/explain", params={"lang": "es"})
    assert es.json()["summary"].startswith("Genera una alerta informativa")
    assert c.get("/v2/rules/missing/explain").status_code == 404


def test_explain_is_read_only() -> None:
    client, deployer = mk()
    assert client.post("/v2/explain", json={"rule": v2("r2")}).status_code == 200
    assert client.get("/v2/rules").json()["rules"] == []
    assert deployer.applied == [] and deployer.removed == []

from __future__ import annotations

from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.embedded import EmbeddedBackend
from patternstudio.api.settings import Settings

from .conftest import TOKEN
from .live_rules import rule, threshold

H = {"Authorization": f"Bearer {TOKEN}"}


def mk(**kw: Any) -> tuple[TestClient, EmbeddedBackend]:
    backend = EmbeddedBackend(**kw)
    app = create_app(Settings(tokens=(TOKEN,)), backend=backend)
    return TestClient(app, raise_server_exceptions=False, headers=H), backend


def test_empty() -> None:
    c, _ = mk()
    assert c.get("/v2/alerts").json() == {
        "alerts": [],
        "latest_seq": 0,
        "latest_cursor": "0",
    }


def test_filters_order_and_latest_seq() -> None:
    c, b = mk()
    b.apply_rule(rule(threshold("a", 30)))
    b.apply_rule(rule(threshold("b", 100)))
    b.ingest("default", [{"t": 50, "timestamp": ts} for ts in (10, 20, 30)])
    b.ingest("default", [{"t": 500, "timestamp": 40}])

    def seqs(**params: Any) -> list[int]:
        body = c.get("/v2/alerts", params=params).json()
        assert body["latest_seq"] == 5 and body["latest_cursor"] == "5"
        assert all(a["cursor"] == str(a["seq"]) for a in body["alerts"])
        return [a["seq"] for a in body["alerts"]]

    assert seqs() == [1, 2, 3, 4, 5]
    assert seqs(rule_id="b") == [5]
    assert seqs(since_ms=30) == [3, 4, 5]
    assert seqs(limit=2) == [4, 5]
    assert seqs(rule_id="a", since_ms=20, limit=1) == [4]
    assert seqs(rule_id="unknown") == []


def test_default_limit_is_100() -> None:
    c, b = mk()
    b.apply_rule(rule(threshold()))
    b.ingest("default", [{"t": 50}] * 150)
    assert len(c.get("/v2/alerts").json()["alerts"]) == 100
    assert len(c.get("/v2/alerts?limit=1000").json()["alerts"]) == 150


@pytest.mark.parametrize(
    "query",
    ["limit=0", "limit=1001", "limit=x", "since_ms=x", f"since_ms={2**63}", "rule_id=a%20b"],
)
def test_invalid_params_422(query: str) -> None:
    c, _ = mk()
    r = c.get(f"/v2/alerts?{query}")
    assert r.status_code == 422 and r.json()["error"]["code"] == "validation_error"

"""A rule in the format of 1.x is refused by every way in: the API, NL generation, the import of a
database and the rule feed of the workers."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.config_transfer import import_db
from patternstudio.api.store import SqliteRuleStore
from patternstudio.ir import IR_VERSION, Rule
from patternstudio.runtime.kafka import RuleRecordError, parse_rule_document
from tests.rules import threshold

from .fakes import Fake, mk_ai
from .kafka_changes import META, Cluster

V1_BODIES: list[dict[str, Any]] = [
    {
        "id": "r1",
        "name": "x",
        "window_type": "tumbling",
        "pattern": {"field": "t", "window_seconds": 60, "aggregator": "avg"},
        "logic": {
            "field": "t",
            "window_seconds": 60,
            "aggregator": "avg",
            "operator": ">",
            "value": 1,
        },
    },
    {
        "id": "r1",
        "name": "x",
        "pattern": {"type": "AND", "conditions": [{"field": "t", "operator": ">", "value": 1}]},
    },
    {"id": "r1", "name": "x", "conditions": [{"field": "t", "operator": ">", "value": 1}]},
]
IDS = ["window_type", "and_conditions", "conditions"]
ENTRY = [
    "POST /v2/rules",
    "PUT /v2/rules/r1",
    "POST /v2/dry-run",
    "POST /v2/explain",
    "POST /v2/ai-generate",
]


def _send(c: TestClient, route: str, body: dict[str, Any]) -> Any:
    method, path = route.split(" ")
    wrapped = {
        "/v2/dry-run": {"rule": body, "events": []},
        "/v2/explain": {"rule": body},
        "/v2/ai-generate": {"text": "make it hotter", "rule": body},
    }
    return c.request(method, path, json=wrapped.get(path, body))


@pytest.fixture
def c() -> TestClient:
    return mk_ai(nl=Fake())[0]


@pytest.mark.parametrize("route", ENTRY)
@pytest.mark.parametrize("body", V1_BODIES, ids=IDS)
def test_v1_body_is_refused(c: TestClient, route: str, body: dict[str, Any]) -> None:
    assert c.post("/v2/rules", json=threshold("t", ">", 1)).status_code == 201
    r = _send(c, route, body)
    error = r.json()["error"]
    assert (r.status_code, error["code"]) == (422, "unknown_rule_format")
    assert f"ir_version: {IR_VERSION}" in error["message"]


@pytest.mark.parametrize("body", V1_BODIES, ids=IDS)
def test_validate_says_the_format_is_unknown(c: TestClient, body: dict[str, Any]) -> None:
    """Validation answers with its problems instead of failing (ruling of Task 5)."""
    r = c.post("/v2/rules/validate", json=body)
    j = r.json()
    assert (r.status_code, j["valid"], j["rule"]) == (200, False, None)
    assert [e["path"] for e in j["errors"]] == ["$"]
    assert f"ir_version: {IR_VERSION}" in j["errors"][0]["message"]


def test_the_message_is_translated(c: TestClient) -> None:
    r = c.post("/v2/rules", json=V1_BODIES[0], headers={"Accept-Language": "es"})
    assert r.json()["error"]["message"] == (
        "No se conoce este formato de regla: una regla lleva ir_version: 3."
    )


def test_nl_answer_in_v1_shape_is_refused() -> None:
    fake = Fake(json.dumps(V1_BODIES[0]))
    c, _ = mk_ai(nl=fake, ai_max_attempts=1)
    body = c.post("/v2/ai-generate", json={"text": "alert when t > 80"}).json()
    assert (body["valid"], body["rule"]) == (False, None)
    assert any(f"ir_version: {IR_VERSION}" in e for e in body["errors"])


def test_nl_answer_without_a_validator_is_refused_too() -> None:
    from patternstudio.nl.generate import generate_rule

    res = generate_rule(Fake(json.dumps(V1_BODIES[0])), "x", max_attempts=1)
    assert res.rule is None and any(f"ir_version: {IR_VERSION}" in e for e in res.errors)


@pytest.fixture
def cluster() -> Iterator[Cluster]:
    made = Cluster()
    yield made
    made.close()


def test_import_lists_a_v1_row(tmp_path: Path, cluster: Cluster) -> None:  # P11
    path = tmp_path / "rules.db"
    store = SqliteRuleStore(str(path))
    store.create(Rule.model_validate(threshold("t", ">", 1, id="r-ok")))
    store.close()
    with sqlite3.connect(path) as conn:  # a hand-made row: 2.x stored every rule as IR
        conn.execute(
            "INSERT INTO rules VALUES (?, ?, ?, 1, '[]', 1, 5, 6, 'deployed', NULL, 2)",
            ("r-v1", "x", json.dumps(V1_BODIES[0] | {"id": "r-v1"})),
        )
    conn.close()
    one = cluster.instance()
    report = import_db(path, one.changes, expected=META)
    assert report.invalid == [("r-v1", "unknown_rule_format")]
    assert "r-v1" in report.refused and report.rules == 1
    imported = [r for r in ("r-ok", "r-v1") if one.state.rule(r) is not None]
    assert imported == ["r-ok"]


@pytest.mark.parametrize("body", V1_BODIES, ids=IDS)
def test_rule_feed_has_no_v1_branch(body: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="ir_version"):
        parse_rule_document({k: v for k, v in body.items() if k != "pattern"})
    with pytest.raises(ValueError, match="ir_version"):
        parse_rule_document(body | {"ir_version": 1})
    with pytest.raises(RuleRecordError, match="ir_version") as raised:
        parse_rule_document(body)  # 1.x had no ir_version: no branch reads it as 2 (R4)
    assert raised.value.reason == "no_ir_version"

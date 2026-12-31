"""Writers write format 3, readers upgrade format 2 (design R6, R7, D1; plan P8, P9).

The data of 2.x come from ``tests/fixtures/v2_1``, written by ``scripts/make_2_1_fixtures.py`` with
the releases 2.1.0 and 2.0.0.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.config_reader import ConfigFollower
from patternstudio.api.config_transfer import KeepingState, export_db
from patternstudio.api.embedded import EmbeddedBackend
from patternstudio.api.openapi import build_openapi
from patternstudio.api.settings import Settings
from patternstudio.api.store import InvalidRule, InvalidVersion, SqliteRuleStore
from patternstudio.api.templates import build_templates
from patternstudio.ir.models import Rule
from patternstudio.ir.upgrade import upgrade
from patternstudio.nl.prompt import SYSTEM_PROMPT_REFINE, SYSTEM_PROMPT_V2
from patternstudio.runtime.kafka import parse_rule_document
from tests.rules import threshold, window

from .conftest import TOKEN
from .fake_log import BOOTSTRAP, Entry, FakeLog
from .fakes import mk
from .kafka_changes import CONFIG, RULES, Cluster, follower_options, replica

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "v2_1"
H = {"Authorization": f"Bearer {TOKEN}"}

ENABLED = {
    "r-hot", "r-text", "r-tumble", "r-slide", "r-session", "r-seq", "r-absence", "r-join",
    "r-any", "r-d", "r-out",
}  # fmt: skip
"""The rules of the fixtures that are switched on; ``r-off`` is off and ``r-gone`` deleted."""


def as_2(document: dict[str, Any]) -> dict[str, Any]:
    return document | {"ir_version": 2}


def tumbling_2() -> dict[str, Any]:
    return as_2(window("tumbling", "t", "count", ">=", 3, size_ms=60_000, id="w"))


@pytest.fixture
def c() -> TestClient:
    return mk()[0]


# --------------------------------------------------------------------------- the API takes 2
def test_2_body_is_upgraded_on_create(c: TestClient) -> None:
    r = c.post("/v2/rules", json=tumbling_2())
    body = r.json()
    rule = body["rule"]
    assert (r.status_code, rule["ir_version"], body["upgraded_from"]) == (201, 3, 2)
    assert rule["pattern"]["emit"] == "every_event"  # D2: the alerts of 2.1
    assert rule == upgrade(tumbling_2()).model_dump(mode="json")
    stored = c.get("/v2/rules/w").json()
    assert stored["rule"] == rule and "upgraded_from" not in stored


def test_3_body_has_no_upgraded_from(c: TestClient) -> None:
    r = c.post("/v2/rules", json=window("tumbling", "t", "count", ">=", 3, size_ms=60_000))
    body = r.json()
    assert r.status_code == 201 and "upgraded_from" not in body
    assert body["rule"]["pattern"]["emit"] == "on_close"
    r = c.put("/v2/rules/r1", json=window("tumbling", "t", "count", ">=", 4, size_ms=60_000))
    assert r.status_code == 200 and "upgraded_from" not in r.json()


def _call(c: TestClient, route: str, document: dict[str, Any]) -> Any:
    if route == "replace":
        assert (
            c.post("/v2/rules", json=upgrade(document).model_dump(mode="json")).status_code == 201
        )
        return c.put(f"/v2/rules/{document['id']}", json=document | {"description": "new"})
    if route == "validate":
        return c.post("/v2/rules/validate", json=document)
    if route == "dry-run":
        return c.post("/v2/dry-run", json={"rule": document, "events": [{"t": 1}] * 3})
    return c.post("/v2/explain", json={"rule": document})


@pytest.mark.parametrize("route", ["replace", "validate", "dry-run", "explain"])
def test_2_body_on_other_routes(c: TestClient, route: str) -> None:
    r = _call(c, route, tumbling_2())
    body = r.json()
    assert r.status_code == 200, body
    assert body["upgraded_from"] == 2  # P8
    if route in ("replace", "validate"):
        assert body["rule"]["ir_version"] == 3
    if route != "replace":  # the same rule in format 3: no upgraded_from
        again = _call(c, route, tumbling_2() | {"ir_version": 3, "id": "w3"})
        assert again.status_code == 200 and "upgraded_from" not in again.json()


@pytest.mark.parametrize("version", [2, 3])
def test_a_text_on_a_numeric_operator_is_invalid_literal(c: TestClient, version: int) -> None:
    document = threshold("temp", ">", "75") | {"ir_version": version}
    r = c.post("/v2/rules", json=document)
    error = r.json()["error"]
    assert (r.status_code, error["code"]) == (422, "invalid_literal")  # R10
    assert [d["path"] for d in error["details"]] == ["pattern.where.value"]
    validated = c.post("/v2/rules/validate", json=document).json()
    assert not validated["valid"] and validated["errors"][0]["path"] == "pattern.where.value"


def test_other_formats_are_still_unknown(c: TestClient) -> None:
    for version in (1, 4, "2", None):
        r = c.post("/v2/rules", json=threshold("t", ">", 1) | {"ir_version": version})
        assert (r.status_code, r.json()["error"]["code"]) == (422, "unknown_rule_format")


# --------------------------------------------------------------------------- stored rules of 2.1
def copied(name: str, tmp_path: Path) -> Path:
    target = tmp_path / name
    shutil.copyfile(FIXTURES / name, target)
    return target


def rows(path: Path) -> str:
    """The stored rule documents of a SQLite file, as a hash."""
    conn = sqlite3.connect(path)
    try:
        heads = conn.execute("SELECT id, rule_json FROM rules ORDER BY id").fetchall()
        versions = conn.execute(
            "SELECT rule_id, version, rule_json FROM rule_versions ORDER BY rule_id, version"
        ).fetchall()
    finally:
        conn.close()
    return hashlib.sha256(json.dumps([heads, versions]).encode()).hexdigest()


@pytest.mark.parametrize("name", ["store.sqlite", "store_2_0.sqlite"])
def test_2_1_sqlite_reads_as_3(tmp_path: Path, name: str) -> None:
    db = copied(name, tmp_path)
    rows_before = rows(db)
    store = SqliteRuleStore(str(db))
    try:
        listed = store.list()
        versions = [v for r in listed for v in store.versions(r.rule_id)]
        readable = [v for v in versions if not isinstance(v, InvalidVersion)]
        assert {v.rule.ir_version for v in readable} == {3}
        assert len(readable) == 13  # r-hot has 3, the other 10 readable rules 1
        broken = [(r.rule_id, r.code) for r in listed if isinstance(r, InvalidRule)]
        assert broken == [("r-text", "invalid_literal")]
        assert [(v.version, v.code) for v in store.versions("r-text")] == [(1, "invalid_literal")]
        session = store.get("r-session").rule.model_dump(mode="json")
        assert session["pattern"]["emit"] == "every_event"
        assert "output" not in store.get("r-out").rule.model_dump(mode="json")
        assert store.get("r-hot").rule.description == "third"
    finally:
        store.close()
    assert rows(db) == rows_before


def test_set_enabled_keeps_a_2_1_row_at_2(tmp_path: Path) -> None:
    """Switching a rule off or on patches ``enabled`` only: the row stays 2 and reads as 3."""
    db = copied("store.sqlite", tmp_path)

    def stored(rule_id: str) -> dict[str, Any]:
        with sqlite3.connect(db) as conn:
            (text,) = conn.execute(
                "SELECT rule_json FROM rules WHERE id = ?", (rule_id,)
            ).fetchone()
        conn.close()
        return dict(json.loads(text))

    assert (stored("r-hot")["ir_version"], stored("r-off")["ir_version"]) == (2, 2)
    store = SqliteRuleStore(str(db))
    try:
        off = store.set_enabled("r-hot", False)
        on = store.set_enabled("r-off", True)
        assert (off.rule.ir_version, off.rule.enabled) == (3, False)
        assert (on.rule.ir_version, on.rule.enabled) == (3, True)
        assert store.get("r-hot").rule.ir_version == 3
    finally:
        store.close()
    assert (stored("r-hot")["ir_version"], stored("r-hot")["enabled"]) == (2, False)
    assert (stored("r-off")["ir_version"], stored("r-off")["enabled"]) == (2, True)


class Applied(EmbeddedBackend):
    def __init__(self) -> None:
        super().__init__()
        self.applied: list[str] = []

    def apply_rule(self, rule: Rule) -> None:
        self.applied.append(rule.id)
        super().apply_rule(rule)


def test_start_with_a_refused_rule_goes_on(tmp_path: Path) -> None:
    """Review Focus 1: the fixture holds ``r-text``, ``temp > '75'``."""
    db = copied("store.sqlite", tmp_path)
    rows_before = rows(db)
    backend = Applied()
    app = create_app(Settings(tokens=(TOKEN,), db_path=str(db)), backend=backend)
    with TestClient(app, raise_server_exceptions=False, headers=H) as client:
        listed = client.get("/v2/rules").json()["rules"]
        refused = client.get("/v2/rules/r-text")
    broken = [(r["rule"]["id"], r["invalid"]) for r in listed if r["invalid"] is not None]
    assert [rule_id for rule_id, _ in broken] == ["r-text"]
    assert "needs a number, not text" in broken[0][1]
    assert set(backend.applied) == ENABLED - {"r-text"}
    assert (refused.status_code, refused.json()["error"]["code"]) == (409, "stored_rule_invalid")
    assert {r["rule"]["ir_version"] for r in listed if r["invalid"] is None} == {3}
    store = SqliteRuleStore(str(db))
    try:
        invalid = [(r.rule_id, r.code) for r in store.list() if isinstance(r, InvalidRule)]
    finally:
        store.close()
    assert invalid == [("r-text", "invalid_literal")]
    assert rows(db) == rows_before  # nothing stored was rewritten


# --------------------------------------------------------------------------- topics of 2.1
def records(name: str) -> list[tuple[int, bytes, bytes | None]]:
    found = []
    for line in (FIXTURES / name).read_text(encoding="utf-8").splitlines():
        data = json.loads(line)
        value = data["value"]
        found.append((data["offset"], data["key"].encode(), value and value.encode()))
    return found


@pytest.fixture
def cluster_2_1() -> Iterator[Cluster]:
    """A config topic and a rules topic as the replicated API of 2.1 left them, at the same
    offsets: the markers of its transactions took up the others."""
    made = Cluster()
    for topic, name in ((CONFIG, "config_records.jsonl"), (RULES, "rules_topic.jsonl")):
        log = made.log.topics[topic].logs[0]
        for offset, key, value in records(name):
            while len(log) < offset:
                made.log._append(topic, 0, Entry(None, None, gone=True))
            assert made.log.append(topic, key, value) == offset
    yield made
    made.close()


def test_config_topic_2_records_read_as_3(cluster_2_1: Cluster) -> None:
    one = cluster_2_1.instance()
    head = one.state.rule("r-hot")
    assert head is not None and head.document["ir_version"] == 2  # stored as it is
    assert one.rules.get("r-hot").rule.ir_version == 3  # read as 3
    listed = one.rules.list()
    assert {r.rule.ir_version for r in listed if not isinstance(r, InvalidRule)} == {3}
    assert [(r.rule_id, r.code) for r in listed if isinstance(r, InvalidRule)] == [
        ("r-text", "invalid_literal")
    ]
    versions = one.rules.versions("r-hot")
    assert [v.rule.description for v in versions if not isinstance(v, InvalidVersion)] == [
        "first",
        "second",
        "third",
    ]
    assert {v.rule.ir_version for v in versions if not isinstance(v, InvalidVersion)} == {3}


def test_2_1_bytes_on_the_rules_topic_read_as_the_upgraded_rules(cluster_2_1: Cluster) -> None:
    """Review Focus 5 of Task 7: the rules topic holds the bytes that 2.1 published. The start
    finds them equal to the upgraded rules and writes nothing, and a worker reads the rules that
    the API reads."""
    before = cluster_2_1.log.committed(RULES)
    made = replica(cluster_2_1.log)
    made.start()
    try:
        assert cluster_2_1.log.committed(RULES) == before  # nothing republished
        api = {
            r.rule_id: r.rule
            for r in cluster_2_1.instance().rules.list()
            if not isinstance(r, InvalidRule)
        }
    finally:
        made.stop()
    newest = {key.decode(): value for key, value in before if key is not None}
    sent = {k: v for k, v in newest.items() if v is not None}
    assert set(sent) == ENABLED
    for rule_id, value in sent.items():
        document = json.loads(value)
        assert document["ir_version"] == 2
        if rule_id == "r-text":
            with pytest.raises(ValueError, match="invalid_literal"):
                parse_rule_document(document)
            continue
        assert parse_rule_document(document) == api[rule_id], rule_id


def keeping(log: FakeLog) -> ConfigFollower:
    reader = ConfigFollower(BOOTSTRAP, CONFIG, KeepingState(), **follower_options(log))
    reader.start()
    assert reader.wait_loaded(20)
    return reader


def test_export_db_writes_3(cluster_2_1: Cluster, tmp_path: Path) -> None:
    """P9: the export holds upgraded documents; a broken version is copied as it is stored."""
    reader = keeping(cluster_2_1.log)
    try:
        report = export_db(tmp_path / "out.db", reader)
    finally:
        reader.stop()
    assert report.broken == [("r-text", "invalid_literal"), ("r-text v1", "invalid_literal")]
    conn = sqlite3.connect(tmp_path / "out.db")
    try:
        found = conn.execute("SELECT id, rule_json FROM rules").fetchall()
        found += conn.execute("SELECT rule_id || ' v' || version, rule_json FROM rule_versions")
    finally:
        conn.close()
    documents = {name: json.loads(text) for name, text in found}
    exported_ok = [d for name, d in documents.items() if not name.startswith("r-text")]
    exported_broken = {name: d for name, d in documents.items() if name.startswith("r-text")}
    assert {d["ir_version"] for d in exported_ok} == {3}
    assert all(upgrade(d).model_dump(mode="json") == d for d in exported_ok)
    stored = {key[1]: json.loads(v)["document"] for key, v in config_values()}  # newest version
    stored_broken = {"r-text": stored["r-text"], "r-text v1": stored["r-text"]}
    assert exported_broken == stored_broken
    store = SqliteRuleStore(str(tmp_path / "out.db"))
    try:
        assert store.get("r-hot").rule == upgrade(stored["r-hot"])
    finally:
        store.close()


def config_values() -> list[tuple[list[Any], str]]:
    """Key and value of the version records of the config topic of 2.1, in order."""
    return [
        (json.loads(key), value.decode())
        for _, key, value in records("config_records.jsonl")
        if value is not None and key.startswith(b'["version"')
    ]


# --------------------------------------------------------------------------- what is written
def test_openapi_rule_is_3() -> None:
    schema = build_openapi(create_app(Settings(db_path=":memory:")))
    rule = schema["components"]["schemas"]["Rule"]
    assert rule["properties"]["ir_version"]["const"] == 3
    assert "output" not in rule["properties"]
    body = schema["paths"]["/v2/rules"]["post"]["requestBody"]["content"]["application/json"]
    assert body["schema"] == {"$ref": "#/components/schemas/Rule"}
    window_node = schema["components"]["schemas"]["WindowNode"]
    assert window_node["properties"]["emit"]["enum"] == ["on_close", "every_event"]


def test_prompt_and_templates_are_3() -> None:
    for prompt in (SYSTEM_PROMPT_V2, SYSTEM_PROMPT_REFINE):
        assert '"ir_version":3' in prompt and "ir_version (always 3)" in prompt
        assert '"ir_version":2' not in prompt and '"output"' not in prompt
    templates = build_templates(())
    assert templates and all(t["ir_version"] == 3 for t in templates.values())
    assert all("output" not in t for t in templates.values())

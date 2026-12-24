"""App lifespan: backend start/stop and re-publication of the stored rules."""

from __future__ import annotations

import logging
import sqlite3
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.backend import BackendError
from patternstudio.api.embedded import EmbeddedBackend
from patternstudio.api.settings import Settings
from patternstudio.api.store import MemoryRuleStore, SqliteRuleStore
from patternstudio.ir.models import Rule

from .conftest import TOKEN
from .live_rules import rule, threshold

H = {"Authorization": f"Bearer {TOKEN}"}


class SpyBackend(EmbeddedBackend):
    def __init__(self) -> None:
        super().__init__()
        self.calls: list[str] = []
        self.failing: set[str] = set()
        self.error: Exception = BackendError(r"C:\secret\broker token=abc")

    def start(self) -> None:
        self.calls.append("start")
        super().start()

    def stop(self) -> None:
        self.calls.append("stop")
        super().stop()

    def apply_rule(self, rule: Rule) -> None:
        if rule.id in self.failing:
            raise self.error
        self.calls.append(f"apply {rule.id}")
        super().apply_rule(rule)

    def remove_rule(self, rule_id: str) -> None:
        if rule_id in self.failing:
            raise self.error
        self.calls.append(f"remove {rule_id}")
        super().remove_rule(rule_id)


def mk(store: Any = None, backend: Any = None, **kw: Any) -> TestClient:
    app = create_app(Settings(tokens=(TOKEN,), **kw), store=store, backend=backend)
    return TestClient(app, raise_server_exceptions=False, headers=H)


def fire(c: TestClient) -> list[str]:
    assert c.post("/v2/events/default", json={"t": 1000}).status_code == 202
    return [a["rule_id"] for a in c.get("/v2/alerts").json()["alerts"]]


def test_startup_republishes_enabled_rules_from_sqlite_store(tmp_path: Path) -> None:
    db = str(tmp_path / "rules.db")
    with mk(db_path=db) as c:
        for doc in (threshold("on"), threshold("off")):
            assert c.post("/v2/rules", json=doc).status_code == 201
        assert c.post("/v2/rules/off/disable").status_code == 200
    with mk(db_path=db) as c:  # a new app: new backend, same file
        assert fire(c) == ["on"]
        assert c.get("/v2/rules/on").json()["deploy_status"] == "deployed"


def test_rules_are_republished_before_start_and_backend_is_stopped() -> None:
    store = MemoryRuleStore()
    for rid in ("a", "b"):
        store.create(rule(threshold(rid)))
    backend = SpyBackend()
    with mk(store, backend):
        assert backend.calls == ["apply a", "apply b", "start"]
    assert backend.calls[-1] == "stop"


def test_republish_paginates_over_many_rules(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("patternstudio.api.startup.PAGE", 3)
    store = MemoryRuleStore()
    for i in range(10):
        store.create(rule(threshold(f"r{i}")))
    backend = SpyBackend()
    with mk(store, backend):
        assert backend.info()["rules_loaded"] == 10


def test_failed_apply_marks_deploy_failed_and_startup_repairs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    store = MemoryRuleStore()
    backend = SpyBackend()
    backend.failing = {"hot"}
    with mk(store, backend) as c:
        r = c.post("/v2/rules", json=threshold())
        assert r.status_code == 502 and r.json()["error"]["code"] == "deploy_failed"
        got = c.get("/v2/rules/hot").json()
        assert got["deploy_status"] == "failed"
        assert "BackendError" in got["deploy_error"] and "secret" not in got["deploy_error"]
        assert fire(c) == []
    store.create(rule(threshold("zz")))
    with mk(store, backend) as c:  # still failing: startup goes on with the other rules
        assert c.get("/v2/rules/hot").json()["deploy_status"] == "failed"
        assert c.get("/v2/rules/zz").json()["deploy_status"] == "deployed"
    backend.failing = set()
    with mk(store, backend) as c:
        got = c.get("/v2/rules/hot").json()
        assert (got["deploy_status"], got["deploy_error"]) == ("deployed", None)
        assert sorted(fire(c)) == ["hot", "zz"]
    assert "startup" in caplog.text and "secret" not in caplog.text


def test_unexpected_backend_exception_does_not_abort_startup() -> None:
    store = MemoryRuleStore()
    store.create(rule(threshold()))
    backend = SpyBackend()
    backend.failing, backend.error = {"hot"}, OSError(r"C:\secret")
    with mk(store, backend) as c:
        got = c.get("/v2/rules/hot").json()
        assert got["deploy_status"] == "failed" and "secret" not in got["deploy_error"]


def test_startup_repairs_a_disable_that_failed_to_reach_the_backend() -> None:
    store = MemoryRuleStore()
    backend = SpyBackend()
    with mk(store, backend) as c:
        assert c.post("/v2/rules", json=threshold()).status_code == 201
        backend.failing = {"hot"}
        assert c.post("/v2/rules/hot/disable").status_code == 502
    backend.failing = set()
    with mk(store, backend) as c:
        assert c.get("/v2/rules/hot").json()["deploy_status"] == "deployed"
        assert fire(c) == []


def test_failed_delete_is_retried_by_startup_and_by_a_second_delete(tmp_path: Path) -> None:
    db = str(tmp_path / "rules.db")
    backend = SpyBackend()
    with mk(backend=backend, db_path=db) as c:
        for rid in ("a", "b"):
            assert c.post("/v2/rules", json=threshold(rid)).status_code == 201
        backend.failing = {"a", "b"}
        r = c.delete("/v2/rules/a")
        assert r.status_code == 502 and "repeat the DELETE" in str(r.json()["error"]["details"])
        assert c.delete("/v2/rules/a").status_code == 502  # still pending, not a 404
        assert c.delete("/v2/rules/b").status_code == 502
        assert c.get("/v2/rules/a").status_code == 404
        backend.failing = {"b"}
        assert c.delete("/v2/rules/a").status_code == 204
        assert c.delete("/v2/rules/a").status_code == 404
    with mk(backend=backend, db_path=db):  # fails again: stays pending
        assert "remove b" not in backend.calls
    backend.failing = set()
    with mk(backend=backend, db_path=db) as c:
        assert backend.calls[-2:] == ["remove b", "start"]
        assert c.delete("/v2/rules/b").status_code == 404


def test_unreadable_stored_rule_does_not_hide_the_others(tmp_path: Path) -> None:
    db = str(tmp_path / "rules.db")
    store = SqliteRuleStore(db)
    for rid in ("a", "bad", "c"):
        store.create(rule(threshold(rid)))
    store.close()
    conn = sqlite3.connect(db)
    with conn:
        conn.execute("UPDATE rules SET rule_json = '{}' WHERE id = 'bad'")
    conn.close()
    with mk(db_path=db) as c:
        assert fire(c) == ["a", "c"]
    conn = sqlite3.connect(db)
    rows = dict(conn.execute("SELECT id, deploy_status FROM rules").fetchall())
    conn.close()
    assert rows == {"a": "deployed", "bad": "failed", "c": "deployed"}


def test_store_failure_does_not_abort_startup(caplog: pytest.LogCaptureFixture) -> None:
    class Broken(MemoryRuleStore):
        def ids(self, *, after: str | None = None, limit: int = 100) -> list[str]:
            raise sqlite3.OperationalError(r"C:\secret\rules.db is locked")

    with mk(Broken()) as c:
        assert c.get("/v2/health").status_code == 200
    assert "OperationalError" in caplog.text and "secret" not in caplog.text


def test_store_error_on_one_rule_does_not_skip_the_next_ones() -> None:
    class Locked(MemoryRuleStore):
        def mark_deploy(self, rule_id: str, *a: Any, **kw: Any) -> bool:
            if rule_id == "a":
                raise sqlite3.OperationalError("database is locked")
            return super().mark_deploy(rule_id, *a, **kw)

    store = Locked()
    for rid in ("a", "b"):
        store.create(rule(threshold(rid)))
    with mk(store) as c:
        assert fire(c) == ["a", "b"]
        assert c.get("/v2/rules/b").json()["deploy_status"] == "deployed"


def test_default_backend_uses_settings_and_works_without_lifespan() -> None:
    c = mk(alert_buffer=2)
    assert c.post("/v2/rules", json=threshold()).status_code == 201
    for _ in range(3):
        fire(c)
    body = c.get("/v2/alerts").json()
    assert [a["seq"] for a in body["alerts"]] == [2, 3] and body["latest_seq"] == 3

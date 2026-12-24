"""What the routes ask the backend about a rule: ``check_rule`` (409) and ``rule_warnings``."""

from __future__ import annotations

from typing import Any

from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.backend import PartitionKeyMismatch
from patternstudio.api.embedded import EmbeddedBackend
from patternstudio.api.settings import Settings
from patternstudio.ir.models import Rule

from .conftest import TOKEN
from .live_rules import threshold

H = {"Authorization": f"Bearer {TOKEN}"}


class KeyedBackend(EmbeddedBackend):
    """Takes only rules partitioned by ``k``; warns about every rule."""

    def check_rule(self, rule: Rule) -> None:
        if rule.partition_by != ["k"]:
            raise PartitionKeyMismatch(("k",), tuple(rule.partition_by))

    def rule_warnings(self, rule: Rule) -> list[str]:
        return [f"backend says {rule.id}"]


def mk(**kw: Any) -> TestClient:
    app = create_app(Settings(tokens=(TOKEN,)), backend=KeyedBackend(), **kw)
    return TestClient(app, raise_server_exceptions=False, headers=H)


def assert_mismatch(r: Any) -> None:
    assert r.status_code == 409, r.text
    error = r.json()["error"]
    assert error["code"] == "partition_key_mismatch"
    assert error["details"] == {"event_key_fields": ["k"], "partition_by": []}


def test_incompatible_partition_by_rejected_409() -> None:
    c = mk()
    bad, good = threshold("a"), threshold("a", partition_by=["k"])
    assert_mismatch(c.post("/v2/rules", json=bad))
    assert c.get("/v2/rules/a").status_code == 404  # nothing was stored
    assert c.post("/v2/rules", json=good).status_code == 201
    assert_mismatch(c.put("/v2/rules/a", json=bad))
    assert c.get("/v2/rules/a").json()["version"] == 1


def test_a_disabled_incompatible_rule_is_stored_but_cannot_be_enabled_or_restored() -> None:
    c = mk()
    bad, good = threshold("a", enabled=False), threshold("a", partition_by=["k"])
    assert c.post("/v2/rules", json=bad).status_code == 201
    assert_mismatch(c.post("/v2/rules/a/enable"))
    got = c.get("/v2/rules/a").json()
    assert got["rule"]["enabled"] is False and got["deploy_status"] == "deployed"
    assert c.put("/v2/rules/a", json=good).status_code == 200
    assert_mismatch(c.post("/v2/rules/a/versions/1/restore"))
    assert c.get("/v2/rules/a").json()["version"] == 2


def test_validate_reports_the_warnings_of_the_backend() -> None:
    j = mk().post("/v2/rules/validate", json=threshold("a", time_semantics="event")).json()
    assert j["valid"] is True and j["warnings"] == ["backend says a"]


def test_event_key_fields_setting() -> None:
    assert Settings().event_key_fields == ()
    env = {"PATTERNSTUDIO_API_EVENT_KEY_FIELDS": " plant, line ,"}
    assert Settings.from_env(env).event_key_fields == ("plant", "line")

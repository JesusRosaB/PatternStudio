"""What the routes ask the backend about a rule: ``check_rule`` (409) and ``rule_warnings``."""

from __future__ import annotations

from typing import Any

from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.backend import PartitionKeyMismatch
from patternstudio.api.embedded import EmbeddedBackend
from patternstudio.api.kafka_backend import KafkaBackend
from patternstudio.api.settings import Settings
from patternstudio.ir.models import Rule

from .conftest import TOKEN
from .fake_kafka import Cluster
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


def shared(cluster: Cluster) -> TestClient:
    backend = KafkaBackend(
        "k:9092",
        events_topic="ev",
        rules_topic="ru",
        alerts_topic="al",
        event_key_fields=("k",),
        shared=True,
        producer_factory=cluster.producer,
        consumer_factory=cluster.consumer,
    )
    app = create_app(Settings(tokens=(TOKEN,)), backend=backend)
    return TestClient(app, raise_server_exceptions=False, headers=H)


def join(*streams: str, **extra: Any) -> dict[str, Any]:
    steps = [{"event": {"kind": "event", "stream": s}} for s in streams]
    pattern = {"kind": "sequence", "within_ms": 60_000, "steps": steps}
    return threshold("j", partition_by=["k"]) | {"pattern": pattern} | extra


def test_a_shared_topic_takes_a_rule_that_joins_streams_by_the_key() -> None:
    cluster = Cluster()
    c = shared(cluster)
    assert c.post("/v2/rules/validate", json=join("a", "b", "default")).json()["warnings"] == []
    assert_mismatch(c.post("/v2/rules", json=join("a", "b", partition_by=[])))
    assert cluster.topic("ru") == []
    r = c.post("/v2/rules", json=join("a", "b", "default", partition_by=["j", "k"]))
    assert r.status_code == 201 and r.json()["deploy_status"] == "deployed", r.text
    assert [key for key, _ in cluster.topic("ru")] == [b"j"]


def test_a_stream_that_no_event_can_name_is_refused_on_a_shared_topic() -> None:
    """Its events could never arrive, so an absence of them would always alert."""
    cluster = Cluster()
    c = shared(cluster)
    doc = join("a", "bad name", "ñ")
    warnings = c.post("/v2/rules/validate", json=doc).json()["warnings"]
    assert ["'bad name'" in warnings[0], "'ñ'" in warnings[1], len(warnings)] == [True, True, 2]
    r = c.post("/v2/rules", json=doc)
    assert r.status_code == 409, r.text
    error = r.json()["error"]
    assert (error["code"], error["details"]) == (
        "stream_name_invalid",
        {"streams": ["bad name", "ñ"]},
    )
    spanish = c.post("/v2/rules", json=doc, headers={"Accept-Language": "es"}).json()["error"]
    assert spanish["message"] != error["message"]
    assert cluster.topic("ru") == [] and c.get("/v2/rules/j").status_code == 404
    assert c.post("/v2/rules", json=doc | {"enabled": False}).status_code == 201
    assert c.post("/v2/rules/j/enable").json()["error"]["code"] == "stream_name_invalid"


def test_event_key_fields_setting() -> None:
    assert Settings().event_key_fields == ()
    env = {"PATTERNSTUDIO_API_EVENT_KEY_FIELDS": " plant, line ,"}
    assert Settings.from_env(env).event_key_fields == ("plant", "line")

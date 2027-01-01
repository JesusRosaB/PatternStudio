"""App lifespan: backend start/stop and re-publication of the stored rules."""

from __future__ import annotations

import dataclasses
import json
import logging
import sqlite3
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.alert_log import AlertLog
from patternstudio.api.app import create_app
from patternstudio.api.backend import BackendError
from patternstudio.api.config_records import FORMAT, encode_key, encode_value
from patternstudio.api.config_repair import StartRefused
from patternstudio.api.embedded import EmbeddedBackend
from patternstudio.api.kafka_backend import KafkaBackend
from patternstudio.api.replica import Replica, StartStopped
from patternstudio.api.settings import Settings
from patternstudio.api.store import MemoryRuleStore, SqliteRuleStore
from patternstudio.api.webhook_delivery import WebhookDelivery
from patternstudio.ir.models import Rule
from patternstudio.runtime.kafka import KAFKA_ERROR_CODES
from patternstudio.runtime.streams import STREAM_HEADER

from . import fake_kafka
from .conftest import TOKEN
from .fake_alerts import AlertTopic
from .fake_log import FakeLog, kafka_error
from .fake_webhooks import WebhookTopic
from .kafka_changes import CONFIG, META, RULES, replica
from .live_rules import cmp, rule, threshold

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
    flush = getattr(c.app.state.backend, "flush", None)  # type: ignore[attr-defined]
    if flush is not None:  # with --db the alerts reach the buffer after the alert log
        flush()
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


# --------------------------------------------------------------------------- the state in Kafka
KEYED = {"partition_by": ["k"]}


class Instances:
    """Instances of the API on one fake log. They must be stopped with :meth:`close`."""

    def __init__(self) -> None:
        self.log = FakeLog()
        self.log.create(CONFIG)
        self.log.create(RULES)
        self.events = fake_kafka.Cluster()
        self.alerts = AlertTopic()
        self.webhooks: WebhookTopic | None = None  # None: they are not delivered
        self.received: list[str] = []
        self.running: list[TestClient] = []

    def receive(self, _url: str, headers: Any, _body: bytes, _timeout: float) -> int:
        self.received.append(headers["Idempotency-Key"])
        return 200

    def app(self, made: Replica) -> TestClient:
        backend = KafkaBackend(
            "broker-7:9092",
            events_topic="ev",
            rules_topic=RULES,
            alerts_topic="al",
            event_key_fields=("k",),
            start_timeout_s=2.0,
            producer_factory=self.events.producer,
            consumer_factory=self.alerts.consumer,
            look=self.alerts.look,
            rules_from=made.state,
            shared=made.expected.shared,
        )
        settings = Settings(tokens=(TOKEN,), event_key_fields=("k",), allow_private_webhooks=True)
        delivery = None
        if self.webhooks is not None:
            log = backend.alerts()
            assert isinstance(log, AlertLog)
            delivery = WebhookDelivery(
                *("broker-7:9092", "wh", log, made.state),
                config_topic="cfg",
                confirmed_age_s=made.confirmed_age_s,
                allow_private=True,
                consumer_factory=self.webhooks.consumer,
                producer_factory=self.webhooks.producer,
                sender=self.receive,
                poll_s=0.01,
                progress_every_s=0.02,
            )
        app = create_app(settings, backend=backend, replica=made, delivery=delivery)
        return TestClient(app, raise_server_exceptions=False, headers=H)

    def start(self, **kw: Any) -> TestClient:
        client = self.app(replica(self.log, **kw))
        client.__enter__()
        self.running.append(client)
        return client

    def refused(self, **kw: Any) -> None:
        """An instance that does not start."""
        with pytest.raises(Exception), self.app(replica(self.log, **kw)):  # noqa: B017
            pass

    def stop(self) -> None:
        while self.running:
            self.running.pop().__exit__(None, None, None)

    def values(self, topic: str) -> dict[str, Any]:
        found = {k.decode(): v for k, v in self.log.committed(topic) if k is not None}
        return {key: None if v is None else json.loads(v) for key, v in found.items()}


@pytest.fixture
def cluster() -> Iterator[Instances]:
    made = Instances()
    yield made
    made.log.release_all()
    made.stop()


def eventually(condition: Callable[[], bool]) -> None:
    deadline = time.monotonic() + 20
    while not condition():
        assert time.monotonic() < deadline
        time.sleep(0.01)


def metric(client: TestClient, name: str) -> int:
    lines = client.get("/v2/metrics").text.splitlines()
    [value] = [line.split()[1] for line in lines if line.startswith(f"patternstudio_{name} ")]
    return int(value)


def test_instances_share_everything_and_keep_it(cluster: Instances) -> None:
    one, two = cluster.start(), cluster.start()
    assert one.post("/v2/rules", json=threshold("a", **KEYED)).status_code == 201
    assert two.post("/v2/rules", json=threshold("b", **KEYED)).status_code == 201
    assert two.put("/v2/rules/a", json=threshold("a", 31, **KEYED)).json()["version"] == 2
    assert one.put("/v2/streams/s", json={"fields": {"t": "number"}}).status_code == 201
    hook = one.post("/v2/webhooks", json={"url": "http://127.0.0.1:9/x"})
    assert hook.status_code == 201, hook.text

    def seen(client: TestClient) -> Any:
        paths = ("/v2/rules", "/v2/rules/a/versions", "/v2/streams", "/v2/webhooks")
        return [client.get(path).json() for path in paths]

    eventually(lambda: seen(one) == seen(two))
    before = seen(one)
    assert [r["rule"]["id"] for r in before[0]["rules"]] == ["a", "b"]
    assert [v["version"] for v in before[1]["versions"]] == [2, 1]
    [stored] = before[3]["webhooks"]
    assert one.get(f"/v2/webhooks/{stored['id']}").json() == stored
    ends = cluster.log.end_of(RULES)
    cluster.stop()
    again = cluster.start()
    assert seen(again) == before
    assert cluster.log.end_of(RULES) == ends  # nothing was published again
    assert again.delete(f"/v2/webhooks/{stored['id']}").status_code == 204
    assert again.get("/v2/webhooks").json() == {"webhooks": []}


def test_the_first_instance_writes_the_settings(cluster: Instances) -> None:
    cluster.start()
    cluster.start()
    metas = [v for k, v in cluster.log.committed(CONFIG) if k == encode_key(("meta",))]
    assert metas == [encode_value(META)]


def test_a_regex_limits_the_events_on_every_instance(cluster: Instances) -> None:
    one, two = cluster.start(), cluster.start()
    doc = threshold("rx", **KEYED) | {
        "pattern": {"kind": "event", "where": cmp("s", "regex", "a+")}
    }
    too_long = {"k": 1, "s": "a" * 257, "t": 1}
    assert one.post("/v2/rules", json=doc).status_code == 201

    def fields(client: TestClient) -> list[str]:
        found: list[str] = client.app.state.backend.info()["regex_fields"]  # type: ignore[attr-defined]
        return found

    eventually(lambda: fields(two) == ["s"])
    assert two.app.state.backend.info()["rules_loaded"] == 1  # type: ignore[attr-defined]
    result = two.app.state.backend.ingest("default", [too_long])  # type: ignore[attr-defined]
    assert [r["reason"] for r in result.rejected] == ["regex field value too long"]
    assert two.post("/v2/rules/rx/disable").status_code == 200
    eventually(lambda: fields(one) == [])
    assert two.app.state.backend.info()["rules_loaded"] == 0  # type: ignore[attr-defined]


def test_the_backend_writes_no_rules(cluster: Instances) -> None:
    client = cluster.start()
    client.post("/v2/rules", json=threshold("a", **KEYED))
    backend = client.app.state.backend  # type: ignore[attr-defined]
    assert {topic for topic, _, _ in cluster.events.sent} <= {"ev"}
    assert len(cluster.events.producers) == 1
    for change in (lambda: backend.apply_rule(rule(threshold())), lambda: backend.remove_rule("a")):
        with pytest.raises(RuntimeError, match="config topic"):
            change()


@pytest.mark.parametrize(
    ("other", "values"),
    [
        ({"event_key_fields": ("u",)}, ("event key fields", "'k'", "'u'")),
        ({"events_topic": "other"}, ("events topic", "'ev'", "'other'")),
        ({"rules_topic": "other"}, ("rules topic", "'rules'", "'other'")),
        ({"default_stream": "main"}, ("default stream", "'default'", "'main'")),
    ],
)
def test_an_instance_with_other_settings_does_not_start(
    cluster: Instances,
    other: dict[str, Any],
    values: tuple[str, ...],
    caplog: pytest.LogCaptureFixture,
) -> None:
    cluster.start()
    producers = len(cluster.log.producers)
    cluster.refused(expected=dataclasses.replace(META, **other))
    assert all(value in caplog.text for value in values), caplog.text
    assert len(cluster.log.producers) == producers  # it did not disturb the others


def test_an_instance_that_runs_goes_on_when_another_one_shares_the_topic(
    cluster: Instances, caplog: pytest.LogCaptureFixture
) -> None:
    """The instances get the option one by one."""
    old = cluster.start()
    shared = dataclasses.replace(META, shared=True)
    new = cluster.start(expected=shared)
    eventually(lambda: "--shared-events-topic" in caplog.text)  # the old one says what to do
    steps = [{"event": {"kind": "event", "stream": s}} for s in ("a", "b")]
    join = threshold("j", **KEYED) | {
        "pattern": {"kind": "sequence", "within_ms": 60_000, "steps": steps}
    }
    assert old.post("/v2/rules", json=join).json()["error"]["code"] == "streams_not_joinable"
    assert new.post("/v2/rules", json=join).status_code == 201
    eventually(lambda: old.get("/v2/rules/j").status_code == 200)
    assert old.post("/v2/rules", json=threshold("hot", **KEYED)).status_code == 201

    assert old.post("/v2/rules/j/disable").status_code == 200  # but it can stop such a rule
    assert old.post("/v2/rules/j/enable").json()["error"]["code"] == "streams_not_joinable"
    assert old.delete("/v2/rules/j").status_code == 204

    event = {"k": 1, "t": 1}
    assert old.post("/v2/events/default", json=event).json()["accepted"] == 1
    assert new.post("/v2/events/default", json=event).json()["accepted"] == 1
    (plain, named), (first, second) = cluster.events.headers, cluster.events.sent
    assert first == second  # so both are of the default stream, in the same partition
    assert plain == () and named == ((STREAM_HEADER, b"default"),)
    refused = old.post("/v2/events/a", json=event).json()
    assert (refused["accepted"], refused["failed"]) == (0, [])
    assert caplog.text.count("Restart it with --shared-events-topic") == 1

    producers = len(cluster.log.producers)
    cluster.refused()  # nobody starts without the option any more
    assert "is True there and False here" in caplog.text
    assert len(cluster.log.producers) == producers
    cluster.start(expected=shared)


def test_an_instance_with_the_option_is_never_told_to_get_it(
    cluster: Instances, caplog: pytest.LogCaptureFixture
) -> None:
    """Not even if something else writes the old settings again."""
    client = cluster.start(expected=dataclasses.replace(META, shared=True))
    made: Replica = client.app.state.replica  # type: ignore[attr-defined]
    cluster.log.append(CONFIG, encode_key(("meta",)), encode_value(META))
    eventually(lambda: made.state.meta == META)
    assert made._check_shared() is False
    assert "Restart it" not in caplog.text


def newer(cluster: Instances) -> None:
    meta = dataclasses.replace(META, format=FORMAT + 1)
    cluster.log.append(CONFIG, encode_key(("meta",)), encode_value(meta))


def test_a_newer_format_refuses_the_start(
    cluster: Instances, caplog: pytest.LogCaptureFixture
) -> None:
    newer(cluster)
    cluster.refused()
    assert "cannot start" in caplog.text and f"format {FORMAT + 1}" in caplog.text


@pytest.mark.parametrize("what", ["newer", "deleted", "created again"])
def test_an_instance_that_runs_becomes_read_only(cluster: Instances, what: str) -> None:
    client = cluster.start(timeout_s=1.0)
    assert client.post("/v2/rules", json=threshold("a", **KEYED)).status_code == 201
    if what == "newer":
        newer(cluster)
    else:
        cluster.log.delete(CONFIG)
        if what == "created again":
            cluster.log.create(CONFIG)
    problem = client.app.state.replica._reader.problem  # type: ignore[attr-defined]
    if what != "deleted":
        eventually(lambda: problem() is not None)
    for _ in range(2):
        answer = client.post("/v2/rules", json=threshold("b", **KEYED))
        assert answer.status_code == 503, answer.text
        assert answer.json()["error"]["code"] == "backend_unavailable"
    assert client.get("/v2/rules/a").status_code == 200
    if what == "deleted":
        assert CONFIG not in cluster.log.topics
    elif what == "created again":
        assert cluster.log.committed(CONFIG) == []


def test_a_config_topic_that_was_emptied_is_not_filled_by_a_restart(
    cluster: Instances, caplog: pytest.LogCaptureFixture
) -> None:
    client = cluster.start()
    client.post("/v2/rules", json=threshold("a", **KEYED))
    cluster.stop()
    cluster.log.create(CONFIG)
    before = cluster.values(RULES)
    cluster.refused()
    assert "'cfg' holds no rule" in caplog.text
    assert cluster.values(RULES) == before and cluster.log.committed(CONFIG) == []


def test_rules_beside_a_config_topic_without_any_refuse_the_start(
    cluster: Instances, caplog: pytest.LogCaptureFixture
) -> None:
    """A first start on an empty rules topic, and the rules came later."""
    cluster.start()
    cluster.stop()
    for rule_id in (b"a", b"b"):
        cluster.log.append(RULES, rule_id, b"{}")
    before = cluster.values(RULES), cluster.log.committed(CONFIG)
    cluster.refused()
    assert "holds no rule" in caplog.text and "(a, b)" in caplog.text
    assert (cluster.values(RULES), cluster.log.committed(CONFIG)) == before


def come_and_go(
    made: Replica, other: TestClient, monkeypatch: pytest.MonkeyPatch, times: int
) -> list[str]:
    """While ``made`` compares, ``other`` creates a rule that is read as live, and deletes it."""
    gone: list[str] = []
    rules, confirmed = made._rules_reader, made._rules_reader.wait_confirmed
    newest = rules.state.newest

    def wait_confirmed(timeout_s: float) -> bool:
        if len(gone) < times:
            rule_id = f"n{len(gone)}"
            assert other.post("/v2/rules", json=threshold(rule_id, **KEYED)).status_code == 201
        return confirmed(timeout_s)

    def then_delete() -> dict[str, tuple[int, bytes | None]]:
        found = newest()
        if len(gone) < times:
            gone.append(f"n{len(gone)}")
            assert found[gone[-1]][1]
            assert other.delete(f"/v2/rules/{gone[-1]}").status_code == 204
            there = other.app.state.replica.state.position  # type: ignore[attr-defined]
            eventually(lambda: made.state.position >= there)
        return found

    monkeypatch.setattr(rules, "wait_confirmed", wait_confirmed)
    monkeypatch.setattr(rules.state, "newest", then_delete)
    return gone


@pytest.mark.parametrize("times", [1, 1000])
def test_rules_that_come_and_go_do_not_let_live_ones_be_taken_away(
    cluster: Instances,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    times: int,
) -> None:
    other = cluster.start()
    cluster.log.append(RULES, b"x", b"{}")
    made = replica(cluster.log)
    gone = come_and_go(made, other, monkeypatch, times)
    with pytest.raises(Exception), cluster.app(made):  # noqa: B017
        pass
    assert "cannot start" in caplog.text and "holds no rule" in caplog.text
    assert cluster.values(RULES)["x"] == {}
    assert 1 <= len(gone) <= 10  # it gives up


@pytest.mark.parametrize("kept", [False, True])
def test_a_rule_that_comes_and_goes_is_not_foreign(
    cluster: Instances, monkeypatch: pytest.MonkeyPatch, kept: bool
) -> None:
    other = cluster.start()
    if kept:
        other.post("/v2/rules", json=threshold("a", **KEYED))
    made = replica(cluster.log)
    assert come_and_go(made, other, monkeypatch, 1) == []
    with cluster.app(made) as client:
        assert metric(client, "config_foreign_rule_records_total") == 0


def test_a_start_among_many_changes_goes_on(
    cluster: Instances, monkeypatch: pytest.MonkeyPatch
) -> None:
    other = cluster.start()
    other.post("/v2/rules", json=threshold("a", **KEYED))
    made = replica(cluster.log)
    gone = come_and_go(made, other, monkeypatch, 1000)
    with cluster.app(made) as client:
        assert client.get("/v2/rules/a").status_code == 200
    assert 1 <= len(gone) <= 10


def test_a_wrong_config_topic_is_refused_before_anything_is_written(
    cluster: Instances, caplog: pytest.LogCaptureFixture
) -> None:
    cluster.log.append(CONFIG, b"o1", b"{}")
    end = cluster.log.end_of(CONFIG)
    cluster.refused()
    assert "right --config-topic" in caplog.text
    assert cluster.log.end_of(CONFIG) == end and not cluster.log.producers


@pytest.mark.parametrize("where", ["load", "settle", "topic"])
def test_a_stop_ends_a_start_that_waits(
    cluster: Instances, caplog: pytest.LogCaptureFixture, where: str
) -> None:
    made = replica(cluster.log, load_timeout_s=60.0)
    if where == "load":
        cluster.log.silent = True
    elif where == "topic":
        made._reader._fail_after_s = 60.0
        cluster.log.delete(CONFIG)
    else:
        for _ in range(1000):
            cluster.log.fail_at("init", kafka_error(KAFKA_ERROR_CODES["_TRANSPORT"], "_TRANSPORT"))
    ended: list[BaseException] = []

    def start() -> None:
        try:
            made.start()
        except BaseException as exc:  # noqa: BLE001 - looked at below
            ended.append(exc)

    thread = threading.Thread(target=start)
    thread.start()
    time.sleep(0.5)  # it is no fault if the start is elsewhere by then
    assert thread.is_alive()
    made.cancel()
    began = time.monotonic()
    thread.join(20)
    made.stop()
    assert not thread.is_alive() and time.monotonic() - began < 8
    assert [type(exc) for exc in ended] == [StartStopped]
    assert "cannot start" not in caplog.text


def test_a_reader_that_stopped_is_seen_in_the_metrics(cluster: Instances) -> None:
    client = cluster.start()
    client.post("/v2/rules", json=threshold("a", **KEYED))
    name = "config_reader_up"
    assert metric(client, f'{name}{{topic="config"}}') == 1
    assert metric(client, f'{name}{{topic="rules"}}') == 1
    cluster.log.delete(RULES)
    cluster.log.create(RULES)
    eventually(lambda: metric(client, f'{name}{{topic="rules"}}') == 0)
    assert metric(client, f'{name}{{topic="config"}}') == 1


def test_foreign_records_at_the_start_and_later(cluster: Instances) -> None:
    client = cluster.start()
    client.post("/v2/rules", json=threshold("a", **KEYED))
    good = cluster.values(RULES)
    cluster.stop()
    cluster.log.append(RULES, b"a", b"{}")
    cluster.log.append(RULES, b"x", b"{}")
    client = cluster.start()
    assert cluster.values(RULES) == {**good, "x": None}
    name = "config_foreign_rule_records_total"
    assert metric(client, name) == 2
    cluster.log.append(RULES, b"a", b"{}")
    eventually(lambda: metric(client, name) == 3)
    assert cluster.values(RULES)["a"] == {}
    eventually(lambda: metric(client, "rules_position") == cluster.log.end_of(RULES))


def test_config_records_that_are_skipped_are_counted_in_the_metrics(cluster: Instances) -> None:
    """A kind of a newer release, and a record that cannot be read: each is skipped and logged, and the
    metrics count them so that an operator can alert on them."""
    client = cluster.start()
    assert metric(client, "config_records_unknown_total") == 0
    assert metric(client, "config_records_unreadable_total") == 0
    cluster.log.append(CONFIG, b'["later","x",2]', b"anything")
    cluster.log.append(CONFIG, b'["rule","zz"]', b'{"not":"a rule"}')
    eventually(lambda: metric(client, "config_records_unknown_total") == 1)
    eventually(lambda: metric(client, "config_records_unreadable_total") == 1)


def test_the_start_compares_with_the_newest_records(
    cluster: Instances, monkeypatch: pytest.MonkeyPatch
) -> None:
    """What comes after the rules topic was loaded, and before it is compared, is repaired too."""
    cluster.start().post("/v2/rules", json=threshold("a", **KEYED))
    good = cluster.values(RULES)
    cluster.stop()
    made = replica(cluster.log)
    loaded = made._rules_reader.wait_loaded

    def then_a_foreign_record(timeout_s: float) -> bool:
        done = loaded(timeout_s)
        cluster.log.append(RULES, b"a", b"{}")
        return done

    monkeypatch.setattr(made._rules_reader, "wait_loaded", then_a_foreign_record)
    with cluster.app(made):
        assert cluster.values(RULES) == good


def test_no_metric_for_foreign_records_with_a_database() -> None:
    assert "foreign" not in mk().get("/v2/metrics").text


def denied(code: str) -> Exception:
    return kafka_error(KAFKA_ERROR_CODES[code], code)


@pytest.mark.parametrize("what", ["config", "transactional id", "rules", "read"])
def test_a_missing_permission_is_named(
    cluster: Instances, what: str, caplog: pytest.LogCaptureFixture
) -> None:
    who = "the user 'api'"
    made = replica(cluster.log, principal=who, load_timeout_s=0.5)
    made._writer._principal = made._reader._principal = who
    if what == "config":
        refuse = kafka_error(KAFKA_ERROR_CODES["TOPIC_AUTHORIZATION_FAILED"], "X", abort=True)
        for _ in range(20):
            cluster.log.refuse(refuse)
        expected = f"{who} needs Write on topic 'cfg'"
    elif what == "transactional id":
        for _ in range(20):
            cluster.log.fail_at("init", denied("TRANSACTIONAL_ID_AUTHORIZATION_FAILED"))
        expected = f"{who} needs Write on transactional id 'cfg-writer'"
    elif what == "rules":
        made._allowed = lambda topic: {"READ", "DESCRIBE"} if topic == RULES else None
        expected = f"{who} needs Write on topic 'rules'"
    else:
        made._load_timeout_s = 0.3
        code = KAFKA_ERROR_CODES["TOPIC_AUTHORIZATION_FAILED"]
        cluster.log.metadata = lambda topic: _refused_topic(topic, code)  # type: ignore[method-assign]
        expected = f"{who} needs Describe on topic 'cfg'"
    with pytest.raises(Exception), cluster.app(made):  # noqa: B017
        pass
    assert "this instance cannot start" in caplog.text and expected in caplog.text


def _refused_topic(topic: str, code: int) -> Any:
    from types import SimpleNamespace

    from .fake_log import LogError

    found = SimpleNamespace(error=LogError(code, "DENIED"), partitions={})
    return SimpleNamespace(topics={topic: found})


@pytest.mark.parametrize("topic", ["cfg", RULES])
@pytest.mark.parametrize("missing", ["Read", "Write"])
def test_what_this_user_may_not_do_with_a_topic_refuses_the_start_at_once(
    cluster: Instances, caplog: pytest.LogCaptureFixture, topic: str, missing: str
) -> None:
    """An empty topic gives nothing to read, so without this check an instance that may not read it
    started, and never saw a change. And a full one was refused only after a minute."""
    rest = {"READ", "WRITE"} - {missing.upper()}
    made = replica(cluster.log, principal="the user 'ana'")
    made._allowed = lambda asked: rest if asked == topic else {"READ", "WRITE"}
    with pytest.raises(Exception), cluster.app(made):  # noqa: B017
        pass
    assert f"cannot start: no permission: the user 'ana' needs {missing} on topic {topic!r}" in (
        caplog.text
    )
    assert cluster.log.end_of("cfg") == 0  # nothing was written


@pytest.mark.parametrize("allowed", [None, {"WRITE", "READ"}, {"ALL"}])
def test_a_permission_that_is_there_or_not_known_is_no_problem(
    cluster: Instances, allowed: set[str] | None
) -> None:
    cluster.start(allowed=lambda _: allowed)


def test_brokers_that_do_not_answer_refuse_the_start(
    cluster: Instances, caplog: pytest.LogCaptureFixture
) -> None:
    cluster.log.silent = True
    made = replica(cluster.log, load_timeout_s=0.3)
    with pytest.raises(StartRefused, match="more than half of the brokers"):
        made.start()
    made.stop()
    assert "config topic 'cfg'" in caplog.text


def test_stored_webhooks_are_said_not_to_be_delivered(
    cluster: Instances, caplog: pytest.LogCaptureFixture
) -> None:
    client = cluster.start()
    client.post("/v2/webhooks", json={"url": "http://127.0.0.1:9/x"})
    cluster.stop()
    assert "none is delivered" not in caplog.text
    cluster.start()
    assert "1 webhooks are stored" in caplog.text and "none is delivered" in caplog.text


def test_one_instance_delivers_a_webhook_and_says_so(cluster: Instances) -> None:
    cluster.webhooks = WebhookTopic(partitions=1)
    one, two = cluster.start(), cluster.start()
    cluster.alerts.fill(3)
    eventually(lambda: len(one.get("/v2/alerts").json()["alerts"]) == 3)
    made = one.post("/v2/webhooks", json={"url": "http://127.0.0.1:9/x"})
    assert made.status_code == 201
    path = made.headers["Location"]

    def owners() -> list[TestClient]:
        return [client for client in (one, two) if client.get(path).json()["owned"]]

    eventually(lambda: len(owners()) == 1)
    [owner] = owners()
    [other] = [client for client in (one, two) if client is not owner]
    new = cluster.alerts.add()
    eventually(lambda: cluster.received == [new])  # not those from before
    eventually(lambda: owner.get(path).json()["stats"]["queue_depth"] == 0)
    assert owner.get(path).json()["stats"]["sent"] == 1

    [listed] = other.get("/v2/webhooks").json()["webhooks"]
    assert (listed["stats"], listed["owned"]) == (None, False)
    assert "start" not in listed
    label = f'{{webhook="{listed["id"]}"}}'
    text = owner.get("/v2/metrics").text
    assert f"patternstudio_webhook_oldest_undelivered_seconds{label} 0" in text
    assert f"patternstudio_webhook_dropped_total{label} 0" in text
    assert f"patternstudio_webhook_lost_total{label} 0" in text
    assert "patternstudio_webhook_delivery_up 1\n" in text
    assert 'patternstudio_webhook_events{outcome="sent"} 1' in text
    assert listed["id"] not in other.get("/v2/metrics").text

    assert other.delete(path).status_code == 204
    eventually(lambda: cluster.webhooks is not None and cluster.webhooks.logs[0][-1][1] is None)
    cluster.alerts.add()
    assert owner.get(path).status_code == 404 and cluster.received == [new]


def test_no_webhook_is_made_before_the_alerts_are_read(cluster: Instances) -> None:
    """It could not be told where it begins."""
    cluster.webhooks = WebhookTopic()
    cluster.alerts.conclusive = False
    client = cluster.start()
    answer = client.post("/v2/webhooks", json={"url": "http://127.0.0.1:9/x"})
    assert answer.status_code == 503 and answer.json()["error"]["code"] == "alerts_unavailable"
    assert client.get("/v2/webhooks").json() == {"webhooks": []}

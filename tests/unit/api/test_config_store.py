"""Rules, streams and webhooks in the config topic, over a fake log with transactions."""

from __future__ import annotations

import dataclasses
import json
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.changes import Change
from patternstudio.api.config_reader import ConfigUnavailableError
from patternstudio.api.config_records import WebhookDefinition, encode_key
from patternstudio.api.config_store import KafkaChanges
from patternstudio.api.config_writer import (
    OutcomeUnknown,
    RecordTooLarge,
    RulesBusy,
    WriterUnavailable,
)
from patternstudio.api.errors import ApiError
from patternstudio.api.messages import translate
from patternstudio.api.settings import Settings
from patternstudio.api.store import (
    InvalidRule,
    RuleExists,
    RuleNotFound,
    StoredRule,
    UnreadableRule,
    VersionNotFound,
)
from patternstudio.api.streams import MAX_STREAMS, StreamLimitError, StreamSchema
from patternstudio.api.webhooks import (
    MAX_WEBHOOKS,
    WebhookLimit,
    WebhookNotFound,
    WebhookRegistry,
)

from .conftest import TOKEN
from .kafka_changes import CONFIG, RULES, Cluster, Instance
from .live_rules import rule, threshold
from .test_webhooks_api import Recorder, public


@pytest.fixture
def cluster() -> Iterator[Cluster]:
    made = Cluster()
    yield made
    made.close()


@pytest.fixture
def one(cluster: Cluster) -> Instance:
    return cluster.instance()


def records(cluster: Cluster, *kinds: str) -> dict[tuple[Any, ...], Any]:
    """The newest committed value of each key of these kinds."""
    found = {}
    for key, value in cluster.log.committed(CONFIG):
        assert key is not None
        name = tuple(json.loads(key))
        if name[0] in kinds:
            found[name] = None if value is None else json.loads(value)
    return found


def create(doc: dict[str, Any]) -> Callable[[Change], StoredRule]:
    return lambda change: change.publish(change.rules.create(rule(doc)))


def replace(doc: dict[str, Any]) -> Callable[[Change], StoredRule]:
    return lambda change: change.publish(change.rules.replace(rule(doc)))


def hook(webhook_id: str = "wh_1", at: int = 1, **headers: str) -> WebhookDefinition:
    return WebhookDefinition(webhook_id, "https://h.example.com/x", headers, ("a",), "d", at)


# --------------------------------------------------------------------------------- one change
def test_read_your_own_write_inside_a_change(cluster: Cluster, one: Instance) -> None:
    def work(change: Change) -> None:
        change.rules.create(rule(threshold("a")), note="first")
        assert change.rules.get("a").version == 1 and change.rules.count() == 1
        with pytest.raises(RuleExists):
            change.rules.create(rule(threshold("b") | {"name": "name-a"}))
        change.rules.replace(rule(threshold("a", 31)), note="second")
        assert [v.note for v in change.rules.versions("a")] == ["first", "second"]
        assert change.rules.get_version("a", 1).rule == rule(threshold("a"))
        change.rules.create(rule(threshold("b")))
        change.rules.delete("a")
        assert change.rules.ids() == ["b"]
        with pytest.raises(RuleNotFound):
            change.rules.versions("a")
        change.streams.put("s", StreamSchema({"t": "number"}))
        assert [n for n, _ in change.streams.list()] == ["s"]
        assert one.rules.count() == 0 and one.streams.list() == []  # nobody else sees it yet

    one.do(work)
    assert one.rules.ids() == ["b"] and one.streams.get("s") == StreamSchema({"t": "number"})
    assert [key for key, _ in cluster.log.committed(RULES)] == [b"a", b"b"]


def test_a_rule_that_is_deleted_and_created_in_one_change_starts_anew(one: Instance) -> None:
    one.do(create(threshold("a")))
    one.do(replace(threshold("a", 31)))

    def work(change: Change) -> None:
        change.rules.delete("a")
        change.rules.create(rule(threshold("a", 32)), note="new")

    one.do(work)
    assert [(v.version, v.note) for v in one.rules.versions("a")] == [(1, "new")]


def test_the_state_changes_only_inside_a_change(one: Instance) -> None:
    kept: list[Change] = []
    one.do(kept.append)
    for rules in (one.rules, kept[0].rules):
        for write in (
            lambda rules=rules: rules.create(rule(threshold())),
            lambda rules=rules: rules.replace(rule(threshold())),
            lambda rules=rules: rules.set_enabled("a", True),
            lambda rules=rules: rules.delete("a"),
            lambda rules=rules: rules.clear_removal("a"),
            lambda rules=rules: rules.mark_deploy("a", "deployed"),
        ):
            with pytest.raises(RuntimeError, match="inside a change"):
                write()
    for streams in (one.streams, kept[0].streams):
        with pytest.raises(RuntimeError, match="inside a change"):
            streams.put("s", StreamSchema())
        with pytest.raises(RuntimeError, match="inside a change"):
            streams.delete("s")
    for hooks in (one.webhooks, kept[0].webhooks):
        with pytest.raises(RuntimeError, match="inside a change"):
            hooks.add(hook())
        with pytest.raises(RuntimeError, match="inside a change"):
            hooks.remove("wh_1")


def test_an_error_of_work_is_raised_unchanged_and_nothing_is_written(
    cluster: Cluster, one: Instance
) -> None:
    error = ApiError(409, "version_conflict", "x")

    def work(change: Change) -> None:
        change.rules.create(rule(threshold("a")))
        raise error

    with pytest.raises(ApiError) as exc:
        one.do(work)
    assert exc.value is error
    assert one.rules.count() == 0 and cluster.log.committed(RULES) == []


def test_positions(cluster: Cluster, one: Instance) -> None:
    done = one.changes.run(create(threshold("a")))
    assert done.rules_position == cluster.log.end_of(RULES) - 1  # the marker follows
    assert done.config_position == cluster.log.end_of(CONFIG) - 1
    done_stream = one.changes.run(lambda c: c.streams.put("s", StreamSchema()), rules=False)
    assert done_stream.value is True and done_stream.rules_position is None


# ------------------------------------------------------------------------------------ versions
def test_oldest_version_gets_a_tombstone(cluster: Cluster, one: Instance) -> None:
    one.do(create(threshold("a", 0)))
    for n in range(1, 101):
        one.do(replace(threshold("a", n)))
    kept = records(cluster, "version")
    assert len(kept) == 101
    assert [key for key, value in kept.items() if value is None] == [("version", "a", 1)]
    assert [v.version for v in one.rules.versions("a")] == list(range(2, 102))
    with pytest.raises(VersionNotFound):
        one.rules.get_version("a", 1)


def test_a_lower_limit_prunes_at_the_next_version(cluster: Cluster, one: Instance) -> None:
    one.do(create(threshold("a", 0)))
    for n in range(1, 6):
        one.do(replace(threshold("a", n)))
    other = cluster.instance(max_versions=2)
    other.do(replace(threshold("a", 9)))
    assert [v.version for v in other.rules.versions("a")] == [6, 7]


def test_equal_content_makes_no_new_version(cluster: Cluster, one: Instance) -> None:
    before = one.do(create(threshold("a")))
    config, rules = cluster.log.committed(CONFIG), cluster.log.committed(RULES)
    done = one.changes.run(replace(threshold("a")))
    assert done.value == before and done.rules_position is None
    assert cluster.log.committed(CONFIG) == config and cluster.log.committed(RULES) == rules


def test_a_deleted_rule_leaves_only_tombstones(cluster: Cluster, one: Instance) -> None:
    one.do(create(threshold("a")))
    one.do(replace(threshold("a", 31)))
    one.do(lambda change: change.rules.delete("a"))
    assert records(cluster, "rule", "version") == {
        ("rule", "a"): None,
        ("version", "a", 1): None,
        ("version", "a", 2): None,
    }
    assert cluster.log.committed(RULES)[-1] == (b"a", None)


# -------------------------------------------------------------------------------- the runtime
def test_rule_head_holds_the_offset_of_the_rules_record(cluster: Cluster, one: Instance) -> None:
    def offset() -> int:
        head = one.state.rule("b")
        assert head is not None and head.rules_offset is not None
        return head.rules_offset

    one.do(create(threshold("a")))
    one.do(create(threshold("b")))
    log = cluster.log.topics[RULES].logs[0]
    assert (log[offset()].key, log[offset()].value) == (
        b"b",
        rule(threshold("b")).model_dump_json().encode(),
    )
    one.do(lambda change: change.rules.set_enabled("b", False))  # the workers drop it
    assert (log[offset()].key, log[offset()].value) == (b"b", None)
    head = one.state.rule("b")
    assert head is not None and head.enabled is False and head.document["enabled"] is False
    one.do(lambda change: change.rules.set_enabled("b", True))
    assert log[offset()].value == rule(threshold("b")).model_dump_json().encode()


def test_every_record_of_a_change_carries_its_operation(cluster: Cluster, one: Instance) -> None:
    one.do(create(threshold("a")))
    found = records(cluster, "barrier", "rule", "version")
    assert len(found) == 3 and len({v["operation"] for v in found.values()}) == 1
    assert found["barrier",]["operation"]


def test_deploy_status_is_always_deployed(one: Instance) -> None:
    assert one.do(create(threshold("a"))).deploy_status == "deployed"
    assert one.do(lambda c: c.rules.mark_deploy("a", "failed", "x")) is False  # has no place
    assert one.do(lambda c: c.rules.mark_deploy("a", "deployed", expected_generation=9)) is False
    assert one.do(lambda c: c.rules.mark_deploy("a", "deployed", expected_generation=1)) is True
    stored = one.rules.get("a")
    assert (stored.deploy_status, stored.deploy_error) == ("deployed", None)
    assert one.rules.deploy_status_counts() == {"pending": 0, "deployed": 1, "failed": 0}


def test_no_removal_is_ever_pending(one: Instance) -> None:
    one.do(create(threshold("a")))

    def work(change: Change) -> list[str]:
        change.rules.delete("a")
        change.unpublish("a")
        change.rules.clear_removal("a")
        return change.rules.pending_removals()

    assert one.do(work) == [] and one.rules.pending_removals() == []


def test_the_stamp_moves_on_although_the_clocks_differ(cluster: Cluster) -> None:
    """``expected_updated_at_ms`` is all that shows that a rule was switched off."""
    ahead, behind = cluster.instance(clock=lambda: 5_000), cluster.instance(clock=lambda: 1_000)
    ahead.do(create(threshold("a")))
    behind.do(lambda change: change.rules.set_enabled("a", False))
    assert behind.rules.stamp("a") == (1, 5_001)
    ahead.do(replace(threshold("a", 31)))
    assert ahead.rules.stamp("a") == (2, 5_002)


# ----------------------------------------------------------------------------- several instances
def test_another_instance_sees_everything(cluster: Cluster, one: Instance) -> None:
    one.do(create(threshold("a")))
    one.do(replace(threshold("a", 31)))
    one.do(lambda c: c.streams.put("s", StreamSchema({"t": "number"}, "d")))
    one.do(lambda c: c.webhooks.add(hook(Token="secret")))
    other = cluster.instance()  # as after a restart
    assert other.rules.get("a") == one.rules.get("a")
    assert other.rules.versions("a") == one.rules.versions("a")
    assert other.streams.list() == [("s", StreamSchema({"t": "number"}, "d"))]
    assert other.streams.names() == {"s"}
    assert other.webhooks.get("wh_1") == hook(Token="secret")


class Overtaken(KafkaChanges):
    """Another instance makes a change after the first run of ``work``, before its commit."""

    def __init__(self, inner: KafkaChanges, overtake: Callable[[], Any]) -> None:
        self._inner = inner
        self._overtake: Callable[[], Any] | None = overtake
        self.runs = 0

    def run(self, work: Callable[[Change], Any], **kw: Any) -> Any:
        def both(change: Change) -> Any:
            self.runs += 1
            value = work(change)
            if self._overtake is not None:
                overtake, self._overtake = self._overtake, None
                overtake()
            return value

        return self._inner.run(both, **kw)


def client(one: Instance, changes: Any, monkeypatch: pytest.MonkeyPatch) -> TestClient:
    monkeypatch.setattr("patternstudio.api.app.LocalChanges", lambda *a, **kw: changes)
    app = create_app(
        Settings(tokens=(TOKEN,)),
        store=one.rules,
        streams=one.streams,
        webhooks=WebhookRegistry(resolver=public, sender=Recorder()),
    )
    headers = {"Authorization": f"Bearer {TOKEN}"}
    return TestClient(app, raise_server_exceptions=False, headers=headers)


def test_expected_version_is_checked_against_the_newest_state(
    cluster: Cluster, one: Instance, monkeypatch: pytest.MonkeyPatch
) -> None:
    one.do(create(threshold("a")))
    other = cluster.instance()
    changes = Overtaken(one.changes, lambda: other.do(replace(threshold("a", 40))))
    c = client(one, changes, monkeypatch)
    r = c.put("/v2/rules/a?expected_version=1", json=threshold("a", 50))
    assert r.status_code == 409 and r.json()["error"]["code"] == "version_conflict"
    assert r.json()["error"]["details"]["version"] == 2
    assert changes.runs == 2
    assert one.rules.get("a").rule == rule(threshold("a", 40))


def test_a_rule_that_another_instance_created_meanwhile(
    cluster: Cluster, one: Instance, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The first run finds the name free, the second does not."""
    other = cluster.instance()
    changes = Overtaken(one.changes, lambda: other.do(create(threshold("a"))))
    r = client(one, changes, monkeypatch).post("/v2/rules", json=threshold("a", 50))
    assert r.status_code == 409 and r.json()["error"]["code"] == "rule_exists"
    assert changes.runs == 2


def test_the_routes_work_on_this_state(one: Instance, monkeypatch: pytest.MonkeyPatch) -> None:
    c = client(one, one.changes, monkeypatch)
    assert c.post("/v2/rules", json=threshold("a")).status_code == 201
    r = c.put("/v2/rules/a?expected_version=1", json=threshold("a", 31))
    assert (r.status_code, r.json()["version"], r.json()["deploy_status"]) == (200, 2, "deployed")
    assert c.post("/v2/rules/a/disable").json()["rule"]["enabled"] is False
    r = c.post("/v2/rules/a/versions/1/restore")
    assert (r.json()["version"], r.json()["rule"]["enabled"]) == (3, False)
    assert c.post("/v2/rules/a/enable").status_code == 200
    page = c.get("/v2/rules/a/versions?limit=2").json()
    assert [v["version"] for v in page["versions"]] == [3, 2] and page["next_before"] == 2
    assert c.delete("/v2/rules/a").status_code == 204
    assert c.delete("/v2/rules/a").status_code == 404
    assert c.put("/v2/streams/s", json={"fields": {}}).status_code == 201
    assert c.put("/v2/streams/s", json={"fields": {}}).status_code == 200
    assert c.delete("/v2/streams/s").status_code == 204
    assert c.delete("/v2/streams/s").status_code == 404
    url = "https://hooks.example.com/x"
    made = c.post("/v2/webhooks", json={"url": url, "headers": {"X-Key": "v"}})
    assert made.status_code == 201 and [w.url for w in one.webhooks.list()] == [url]
    bad = c.post("/v2/webhooks", json={"url": url, "headers": {"Host": "v"}})
    assert (bad.status_code, bad.json()["error"]["code"]) == (422, "invalid_webhook")
    assert c.delete(f"/v2/webhooks/{made.json()['id']}").status_code == 204
    assert c.delete(f"/v2/webhooks/{made.json()['id']}").status_code == 404


# ------------------------------------------------------------------------- streams and webhooks
def test_the_limit_of_streams(one: Instance) -> None:
    def fill(change: Change) -> None:
        for n in range(MAX_STREAMS):
            assert change.streams.put(f"s{n}", StreamSchema()) is True

    one.do(fill)
    with pytest.raises(StreamLimitError):
        one.do(lambda c: c.streams.put("more", StreamSchema()))
    assert one.do(lambda c: c.streams.put("s0", StreamSchema({}, "new"))) is False
    assert one.do(lambda c: c.streams.delete("s1")) is True
    assert one.do(lambda c: c.streams.delete("s1")) is False
    assert one.do(lambda c: c.streams.put("more", StreamSchema())) is True
    assert len(one.streams.list()) == MAX_STREAMS


def test_webhooks(one: Instance) -> None:
    with pytest.raises(ValueError, match="set by the sender"):
        one.do(lambda c: c.webhooks.add(hook(Host="x")))
    assert one.webhooks.list() == []

    def fill(change: Change) -> None:
        for n in range(MAX_WEBHOOKS):
            change.webhooks.add(hook(f"wh_{n}", at=100 - n))

    one.do(fill)
    assert [w.id for w in one.webhooks.list()][:2] == ["wh_19", "wh_18"]  # oldest first
    with pytest.raises(WebhookLimit):  # before the headers, as in 2.0
        one.do(lambda c: c.webhooks.add(hook("more", Host="x")))
    one.do(lambda c: c.webhooks.remove("wh_3"))
    with pytest.raises(WebhookNotFound):
        one.do(lambda c: c.webhooks.remove("wh_3"))
    with pytest.raises(WebhookNotFound):
        one.webhooks.get("wh_3")
    with pytest.raises(WebhookNotFound):
        one.do(lambda c: c.webhooks.rotate("wh_3", "whsec_x", 5))


def test_a_rotation_is_stored(one: Instance) -> None:
    one.do(lambda c: c.webhooks.add(dataclasses.replace(hook(), secret="whsec_a")))
    made = one.do(lambda c: c.webhooks.rotate("wh_1", "whsec_b", 1000))
    assert one.webhooks.get("wh_1") == made
    assert (made.secret, made.previous_secret) == ("whsec_b", "whsec_a")
    assert made.previous_valid_until_ms == 1000 + 86_400_000
    assert [w.id for w in one.webhooks.list()] == ["wh_1"]


# ------------------------------------------------------------------------------ the error answers
@pytest.mark.parametrize(
    ("error", "rules", "status", "code"),
    [
        (RecordTooLarge("x"), True, 413, "rule_too_large"),
        (RecordTooLarge("x"), False, 413, "payload_too_large"),
        (OutcomeUnknown("x"), True, 503, "outcome_unknown"),
        (RulesBusy("x"), True, 503, "rules_busy"),
        (WriterUnavailable("no Write on secret-topic"), True, 503, "backend_unavailable"),
    ],
)
def test_errors_of_the_writer(
    one: Instance,
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
    rules: bool,
    status: int,
    code: str,
) -> None:
    def fail(*_: Any) -> None:
        raise error

    monkeypatch.setattr(one.writer, "run", fail)
    with pytest.raises(ApiError) as exc:
        one.changes.run(lambda change: None, rules=rules)
    assert (exc.value.status, exc.value.code) == (status, code)
    assert "secret-topic" not in exc.value.message
    assert translate(exc.value.message, "es") != exc.value.message
    nothing_changed = code in ("rules_busy", "backend_unavailable")
    assert exc.value.headers == ({"Retry-After": "5"} if nothing_changed else None)


def test_a_rule_that_is_too_large_is_not_stored(cluster: Cluster, one: Instance) -> None:
    cluster.log.topics[RULES].config["max.message.bytes"] = "1000"
    with pytest.raises(ApiError) as exc:
        one.do(create(threshold("a", description="x" * 2000)))
    assert (exc.value.status, exc.value.code) == (413, "rule_too_large")
    assert one.rules.count() == 0 and one.do(create(threshold("a"))).version == 1


def test_the_start_does_not_give_up_while_others_are_busy(
    one: Instance, monkeypatch: pytest.MonkeyPatch
) -> None:
    run, tries = one.writer.run, []

    def busy_twice(*args: Any) -> Any:
        tries.append(1)
        if len(tries) < 3:
            raise RulesBusy("x")
        return run(*args)

    monkeypatch.setattr(one.writer, "run", busy_twice)
    assert one.changes.run(lambda change: change.rules.count(), wait_forever=True).value == 0
    assert len(tries) == 3


def test_versions_that_cannot_be_read_now(one: Instance, monkeypatch: pytest.MonkeyPatch) -> None:
    one.do(create(threshold("a")))
    limits: list[float] = []

    def fail(rule_id: str, version: int, timeout_s: float) -> dict[str, Any]:
        limits.append(timeout_s)
        raise ConfigUnavailableError("no answer from secret-topic")

    monkeypatch.setattr(one.reader, "read_version", fail)
    for read in (lambda: one.rules.versions("a"), lambda: one.rules.get_version("a", 1)):
        with pytest.raises(ApiError) as exc:
            read()
        assert (exc.value.status, exc.value.code) == (503, "backend_unavailable")
        assert "secret" not in exc.value.message
    assert max(limits) < 5  # less than a change may take


# ----------------------------------------------------------------------- records that are broken
def test_a_broken_rule_is_shown_and_left_alone(cluster: Cluster, one: Instance) -> None:
    one.do(create(threshold("a")))
    one.do(create(threshold("c")))
    end = cluster.log.append(CONFIG, encode_key(("rule", "a")), b"{broken")
    assert one.reader.wait_for(end + 1, 20)
    assert one.rules.ids() == ["a", "c"] and one.rules.count() == 2
    assert one.rules.ids(after="a") == ["c"]
    found = one.rules.list()
    assert isinstance(found[0], InvalidRule) and found[0].document == {"id": "a"}
    assert found[0].version == 1 and translate(found[0].reason, "es") != found[0].reason
    assert isinstance(found[1], StoredRule)
    assert [r.rule_id for r in one.rules.list(enabled=True)] == ["c"]
    before = cluster.log.committed(CONFIG), cluster.log.committed(RULES)
    works: list[Callable[[Change], Any]] = [
        lambda c: c.rules.get("a"),
        lambda c: c.rules.stamp("a"),
        lambda c: c.rules.replace(rule(threshold("a", 31))),
        lambda c: c.rules.set_enabled("a", False),
        lambda c: c.rules.delete("a"),
    ]
    for work in works:
        with pytest.raises(UnreadableRule):
            one.do(work)
    with pytest.raises(RuleExists):
        one.do(create(threshold("a")))
    assert (cluster.log.committed(CONFIG), cluster.log.committed(RULES)) == before


def test_a_broken_version_is_never_written(
    cluster: Cluster, one: Instance, caplog: pytest.LogCaptureFixture
) -> None:
    one.do(create(threshold("a")))
    for n in (1, 2):
        end = cluster.log.append(CONFIG, encode_key(("version", "a", n)), b"{broken")
    assert one.reader.wait_for(end + 1, 20)
    assert one.rules.versions("a") == []
    with pytest.raises(UnreadableRule):
        one.rules.get_version("a", 1)
    with pytest.raises(UnreadableRule):  # it would be version 2
        one.do(replace(threshold("a", 31)))
    one.do(lambda c: c.rules.delete("a"))
    assert one.state.broken == {("version", "a", 1), ("version", "a", 2)}
    with pytest.raises(ApiError) as info:  # not "already exists": nobody could find that rule
        one.do(create(threshold("a")))
    assert (info.value.status, info.value.code) == (409, "rule_exists")
    assert "a deleted rule had this id" in info.value.message
    assert translate(info.value.message, "es") != info.value.message
    assert "rule a was not created" in caplog.text


def test_broken_streams_and_webhooks_are_left_alone(cluster: Cluster, one: Instance) -> None:
    cluster.log.append(CONFIG, encode_key(("stream", "s")), b"{broken")
    end = cluster.log.append(CONFIG, encode_key(("webhook", "wh_1")), b"{broken")
    assert one.reader.wait_for(end + 1, 20)
    works: list[Callable[[Change], Any]] = [
        lambda c: c.streams.put("s", StreamSchema()),
        lambda c: c.streams.delete("s"),
        lambda c: c.webhooks.add(hook()),
        lambda c: c.webhooks.remove("wh_1"),
    ]
    for work in works:
        with pytest.raises(ApiError) as exc:
            one.do(work)
        assert (exc.value.status, exc.value.code) == (500, "store_corrupt")
    assert one.streams.get("s") is None and one.webhooks.list() == []

    def fill(change: Change) -> None:  # they count for the limits
        for n in range(MAX_WEBHOOKS):
            change.webhooks.add(hook(f"new_{n}"))

    with pytest.raises(WebhookLimit):
        one.do(fill)

    def fill_streams(change: Change) -> None:
        for n in range(MAX_STREAMS):
            change.streams.put(f"new_{n}", StreamSchema())

    with pytest.raises(StreamLimitError):
        one.do(fill_streams)


def test_a_rule_that_this_release_refuses(cluster: Cluster, one: Instance) -> None:
    """It can be replaced, deleted and listed, as in the other stores, but not switched on."""
    one.do(create(threshold("a")))
    key = encode_key(("rule", "a"))
    head = records(cluster, "rule")["rule", "a"]
    head["document"]["pattern"] = {"kind": "sequence", "steps": []}
    end = cluster.log.append(CONFIG, key, json.dumps(head).encode())
    assert one.reader.wait_for(end + 1, 20)
    assert isinstance(one.rules.list()[0], InvalidRule)
    assert one.rules.is_enabled("a") is True
    for work in (lambda c: c.rules.get("a"), lambda c: c.rules.set_enabled("a", False)):
        with pytest.raises(UnreadableRule) as exc:
            one.do(work)
        assert exc.value.refused
    assert one.do(replace(threshold("a"))).version == 2

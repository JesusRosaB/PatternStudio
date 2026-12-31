"""The rules topic compared with the config topic, over a fake log with transactions."""

from __future__ import annotations

import dataclasses
import json
import logging
import threading
import time
from collections.abc import Callable, Iterator
from typing import Any

import pytest

from patternstudio.api import config_repair
from patternstudio.api.config_records import (
    Barrier,
    RuleHead,
    VersionRecord,
    encode_key,
    encode_value,
)
from patternstudio.api.config_repair import (
    ForeignRules,
    LookAgain,
    RepairReport,
    RulesFollower,
    RulesTopic,
    StartRefused,
    repair,
    settle_meta,
)
from patternstudio.api.config_writer import WriterUnavailable
from patternstudio.api.streams import StreamSchema
from patternstudio.runtime.kafka import KAFKA_ERROR_CODES

from .fake_log import kafka_error
from .kafka_changes import CONFIG, META, RULES, Cluster, Instance, rules_follower
from .live_rules import rule, threshold

NOTHING = RepairReport([], [])


@pytest.fixture
def cluster() -> Iterator[Cluster]:
    made = Cluster()
    yield made
    made.close()


@pytest.fixture
def one(cluster: Cluster) -> Instance:
    return cluster.instance()


@pytest.fixture
def rules(cluster: Cluster, one: Instance) -> Iterator[RulesFollower]:
    follower = rules_follower(cluster.log)
    follower.start()
    assert follower.wait_loaded(20)
    yield follower
    cluster.log.release_all()
    follower.stop()


def create(one: Instance, rule_id: str, **extra: Any) -> None:
    one.do(lambda change: change.rules.create(rule(threshold(rule_id, **extra))))


def fix(one: Instance, rules: RulesFollower) -> RepairReport:
    """As the start does it."""
    known = one.state.rule_stamps()
    assert rules.wait_confirmed(20)
    end, newest = rules.state.position, rules.state.newest()
    return repair(one.writer, one.reader, newest, known=known, end=end, timeout_s=5)


def published(cluster: Cluster) -> dict[str, Any]:
    """The newest record of each rule in the rules topic."""
    newest = {key.decode(): value for key, value in cluster.log.committed(RULES) if key is not None}
    return {r: None if value is None else json.loads(value) for r, value in newest.items()}


def until(condition: Callable[[], bool]) -> None:
    deadline = time.monotonic() + 20
    while not condition():
        assert time.monotonic() < deadline
        time.sleep(0.005)


# --------------------------------------------------------------------------- the repair
def test_a_thousand_equal_rules_write_nothing(cluster: Cluster, one: Instance) -> None:
    offsets: dict[str, int] = {}
    for i in range(1000):
        doc = rule(threshold(f"r{i}")).model_dump(mode="json")
        value = rule(threshold(f"r{i}")).model_dump_json().encode()
        offsets[f"r{i}"] = cluster.log.append(RULES, f"r{i}".encode(), value)
        head = RuleHead(f"r{i}", f"name-r{i}", True, 1, 1, 1, 1, offsets[f"r{i}"], doc, "op")
        position = cluster.log.append(CONFIG, encode_key(("rule", f"r{i}")), encode_value(head))
    assert one.reader.wait_for(position + 1, 20)
    follower = rules_follower(cluster.log)
    follower.start()
    try:
        assert follower.wait_loaded(20)
        before = cluster.log.end_of(RULES), cluster.log.end_of(CONFIG)
        assert fix(one, follower) == NOTHING
        assert (cluster.log.end_of(RULES), cluster.log.end_of(CONFIG)) == before
    finally:
        follower.stop()


def test_a_missing_rule_is_published(cluster: Cluster, one: Instance) -> None:
    create(one, "a")
    create(one, "b")
    a = one.state.rule("a")
    b = one.state.rule("b")
    assert a is not None and a.rules_offset is not None and b is not None
    report = repair(
        one.writer, one.reader, {"a": (a.rules_offset, cluster.log.committed(RULES)[0][1])}
    )
    assert report == RepairReport(["b"], [])
    [*_, (key, value)] = cluster.log.committed(RULES)
    assert key == b"b" and json.loads(value or b"")["id"] == "b"
    after = one.state.rule("b")
    assert after is not None and after.rules_offset is not None and b.rules_offset is not None
    assert after.rules_offset > b.rules_offset
    # the rule itself did not change
    same = {"rules_offset": None, "operation": ""}
    assert dataclasses.replace(after, **same) == dataclasses.replace(b, **same)


@pytest.mark.parametrize("value", [b'{"id": "a"}', b"no json", None], ids=["other", "bad", "gone"])
def test_a_foreign_record_is_counted_logged_and_replaced(
    cluster: Cluster,
    one: Instance,
    rules: RulesFollower,
    value: bytes | None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    create(one, "a")
    good = published(cluster)
    cluster.log.append(RULES, b"a", value)
    assert fix(one, rules) == RepairReport(["a"], ["a"])
    assert published(cluster) == good
    assert "did not come through the config topic; they are replaced (1): a" in caplog.text
    assert fix(one, rules) == NOTHING


def test_an_equal_record_of_an_old_api_is_foreign_too(
    cluster: Cluster, one: Instance, rules: RulesFollower
) -> None:
    create(one, "a")
    cluster.log.append(RULES, b"a", cluster.log.committed(RULES)[0][1])
    assert fix(one, rules) == RepairReport(["a"], ["a"])
    assert fix(one, rules) == NOTHING


def test_a_rule_that_nobody_knows_is_taken_away(
    cluster: Cluster, one: Instance, rules: RulesFollower
) -> None:
    cluster.log.append(RULES, b"x", b"{}")
    assert fix(one, rules) == RepairReport(["x"], ["x"])
    assert published(cluster) == {"x": None}
    assert fix(one, rules) == NOTHING  # a tombstone without a rule is right


def test_a_rule_that_is_off(cluster: Cluster, one: Instance, rules: RulesFollower) -> None:
    create(one, "a")
    one.do(lambda change: change.rules.set_enabled("a", False))
    assert repair(one.writer, one.reader, {}) == NOTHING  # Kafka has removed the tombstone
    assert fix(one, rules) == NOTHING
    cluster.log.append(RULES, b"a", b"{}")
    assert fix(one, rules) == RepairReport(["a"], ["a"])
    assert published(cluster) == {"a": None}


def test_a_record_with_more_or_fewer_fields_is_equal(cluster: Cluster, one: Instance) -> None:
    """Another release wrote it."""
    create(one, "a")
    head = one.state.rule("a")
    assert head is not None and head.rules_offset is not None
    written = json.loads(cluster.log.committed(RULES)[0][1] or b"")
    assert len(written) > len(threshold("a"))
    short = json.dumps(threshold("a")).encode()
    assert repair(one.writer, one.reader, {"a": (head.rules_offset, short)}) == NOTHING
    other = json.dumps(threshold("a", value=31)).encode()
    assert repair(one.writer, one.reader, {"a": (head.rules_offset, other)}).published == ["a"]


def test_a_rule_that_was_changed_since_the_topic_was_read(cluster: Cluster, one: Instance) -> None:
    for rule_id in ("a", "b", "c"):
        create(one, rule_id)
    known = one.state.rule_stamps()
    other = cluster.instance()
    other.do(lambda change: change.rules.replace(rule(threshold("a", value=1))))
    other.do(lambda change: change.rules.delete("b"))
    create(other, "d")
    assert one.reader.wait_for(other.state.position, 20)
    c = known["c"].rules_offset
    assert c is not None
    old = {"a": (0, b"old"), "b": (1, b"old"), "c": (c, cluster.log.committed(RULES)[2][1])}
    assert repair(one.writer, one.reader, old, known=known) == NOTHING


def test_a_rule_that_changes_during_the_repair(
    cluster: Cluster, one: Instance, monkeypatch: pytest.MonkeyPatch
) -> None:
    for rule_id in ("a", "b"):
        create(one, rule_id)
    other = cluster.instance()
    batches = config_repair._batches

    def later(fixes: Any) -> Any:
        other.do(lambda change: change.rules.replace(rule(threshold("a", value=1))))
        return batches(fixes)

    monkeypatch.setattr(config_repair, "_batches", later)
    assert repair(one.writer, one.reader, {}).published == ["b"]
    assert published(cluster)["a"]["pattern"]["where"]["value"] == 1


def test_a_repair_of_many_rules_takes_several_transactions(
    cluster: Cluster, one: Instance, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(config_repair, "BATCH_RULES", 2)
    ids = [f"r{i}" for i in range(5)]
    for rule_id in ids:
        create(one, rule_id)
    commits = cluster.log.calls.count("commit")
    assert repair(one.writer, one.reader, {}).published == ids
    assert cluster.log.calls.count("commit") - commits == 3


def test_the_size_of_a_transaction_is_limited(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config_repair, "BATCH_BYTES", 10)
    fixes = [
        config_repair._Fix(name, None, b"x" * size) for name, size in zip("abcd", (9, 2, 2, 2))
    ]
    names = [[f.rule_id for f in batch] for batch in config_repair._batches(fixes)]
    assert names == [["a"], ["b", "c"], ["d"]]


def test_a_rules_topic_that_was_created_again_is_filled(cluster: Cluster, one: Instance) -> None:
    for rule_id in ("a", "b", "c"):
        create(one, rule_id)
    one.do(lambda change: change.rules.set_enabled("c", False))
    cluster.log.create(RULES)
    # refused by a normal change, for good
    with pytest.raises(Exception, match="nothing was changed"):
        create(one, "d")
    two = cluster.instance()  # a new process
    follower = rules_follower(cluster.log)
    follower.start()
    try:
        assert follower.wait_loaded(20)
        assert sorted(fix(two, follower).published) == ["a", "b", "c"]
        assert {r: v is not None for r, v in published(cluster).items()} == {
            "a": True, "b": True, "c": False,
        }  # fmt: skip
        create(two, "d")  # changes work again
        assert fix(two, follower) == NOTHING
    finally:
        follower.stop()


def test_a_rule_whose_record_cannot_be_read_is_left_alone(
    cluster: Cluster, one: Instance, rules: RulesFollower
) -> None:
    create(one, "a")
    position = cluster.log.append(CONFIG, encode_key(("rule", "a")), b"{}")
    assert one.reader.wait_for(position + 1, 20)
    cluster.log.append(RULES, b"a", b"{}")
    assert fix(one, rules) == NOTHING


def test_a_rule_that_this_release_refuses(
    cluster: Cluster, one: Instance, rules: RulesFollower
) -> None:
    document = threshold("a") | {"pattern": {"kind": "new"}}

    def store(offset: int | None) -> None:
        head = RuleHead("a", "a", True, 1, 1, 1, 1, offset, document, "op")
        at = cluster.log.append(CONFIG, encode_key(("rule", "a")), encode_value(head))
        assert one.reader.wait_for(at + 1, 20)

    store(None)
    assert fix(one, rules) == NOTHING  # it was never published
    store(cluster.log.append(RULES, b"a", json.dumps(document).encode()))
    assert fix(one, rules) == NOTHING
    cluster.log.append(RULES, b"a", None)
    assert fix(one, rules) == RepairReport(["a"], ["a"])
    assert published(cluster) == {"a": document}


def test_the_repair_names_the_rules_that_it_cannot_judge(
    cluster: Cluster, one: Instance, rules: RulesFollower, caplog: pytest.LogCaptureFixture
) -> None:
    for rule_id in ("a", "b"):
        create(one, rule_id)
    before = published(cluster)
    position = cluster.log.append(CONFIG, encode_key(("rule", "b")), b"{")
    assert one.reader.wait_for(position + 1, 20)
    caplog.clear()
    assert fix(one, rules) == NOTHING
    assert published(cluster) == before
    [line] = [m for m in caplog.messages if "cannot be read" in m]
    assert "(1): b" in line and "'cfg'" in line and "'rules'" in line


def test_the_repair_tries_again_and_gives_up(
    cluster: Cluster,
    one: Instance,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    create(one, "a")
    cluster.log.fail_at("commit", kafka_error(KAFKA_ERROR_CODES["_TRANSPORT"], "_TRANSPORT"))
    assert repair(one.writer, one.reader, {}).published == ["a"]
    denied = kafka_error(KAFKA_ERROR_CODES["TOPIC_AUTHORIZATION_FAILED"], "DENIED", abort=True)
    cluster.log.fail_at("commit", denied)  # so that each try gets a new producer
    real = one.writer._connected

    def refused(timeout_s: float) -> Any:
        producer = real(timeout_s)
        begin = producer.begin_transaction

        def then_refuse() -> None:
            begin()
            cluster.log.refuse(denied)

        producer.begin_transaction = then_refuse
        return producer

    monkeypatch.setattr(one.writer, "_connected", refused)
    caplog.clear()
    began = time.monotonic()
    with pytest.raises(WriterUnavailable, match="needs Write on topic"):
        repair(one.writer, one.reader, {}, timeout_s=1.8)
    assert time.monotonic() - began < 10
    assert caplog.text.count("trying again") == 2  # one for each kind of error


# --------------------------------------------------------------------------- the settings
def test_one_of_three_instances_writes_the_settings(cluster: Cluster) -> None:
    three = [cluster.instance() for _ in range(3)]
    failed: list[Exception] = []

    def settle(instance: Instance) -> None:
        try:
            settle_meta(instance.writer, META, {})
        except Exception as exc:  # noqa: BLE001 - looked at below
            failed.append(exc)

    threads = [threading.Thread(target=settle, args=(i,)) for i in three]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(60)
    assert not failed
    written = [
        value for key, value in cluster.log.committed(CONFIG) if key == encode_key(("meta",))
    ]
    assert written == [encode_value(META)]


@pytest.mark.parametrize(
    ("other", "name", "there", "here"),
    [
        ({"event_key_fields": ("k", "u")}, "PATTERNSTUDIO_API_EVENT_KEY_FIELDS", "'k,u'", "'k'"),
        ({"events_topic": "old"}, "--events-topic", "'old'", "'ev'"),
        ({"rules_topic": "old"}, "--rules-topic", "'old'", "'rules'"),
        ({"default_stream": "main"}, "default stream", "'main'", "'default'"),
        ({"shared": True}, "--shared-events-topic", "True", "False"),
    ],
)
def test_other_settings_are_refused(
    cluster: Cluster, one: Instance, other: dict[str, Any], name: str, there: str, here: str
) -> None:
    settle_meta(one.writer, dataclasses.replace(META, **other), {})
    with pytest.raises(StartRefused) as info:
        settle_meta(one.writer, META, {})
    text = str(info.value)
    assert name in text and f"is {there} there and {here} here" in text


SHARED = dataclasses.replace(META, shared=True)


def metas(cluster: Cluster) -> list[Any]:
    """Every ``["meta"]`` record that was written, oldest first."""
    return [v for k, v in cluster.log.committed(CONFIG) if k == encode_key(("meta",))]


@pytest.mark.parametrize("answer", ["", "lost, done", "lost, not done"])
def test_the_events_topic_can_become_a_shared_one(
    cluster: Cluster, one: Instance, caplog: pytest.LogCaptureFixture, answer: str
) -> None:
    before = dataclasses.replace(META, imported="2026-12-28")
    settle_meta(one.writer, before, {})
    create(one, "a")
    if answer:
        lost = kafka_error(KAFKA_ERROR_CODES["_TIMED_OUT"], "_TIMED_OUT")
        cluster.log.fail_at("commit", lost, done=answer == "lost, done")
    caplog.clear()
    settle_meta(one.writer, SHARED, {})
    after = dataclasses.replace(before, shared=True)  # the mark of the import stays
    assert metas(cluster) == [encode_value(before), encode_value(after)]
    [line] = [m for m in caplog.messages if "is now a shared one" in m]
    assert "'ev'" in line and "'cfg'" in line
    caplog.clear()
    settle_meta(one.writer, SHARED, {})  # the next start has nothing to change
    assert len(metas(cluster)) == 2 and "is now" not in caplog.text


@pytest.mark.parametrize(
    "other",
    [
        {"event_key_fields": ("u",)},
        {"events_topic": "all"},
        {"rules_topic": "old"},
        {"default_stream": "main"},
    ],
)
def test_nothing_else_may_change_with_it(
    cluster: Cluster, one: Instance, other: dict[str, Any]
) -> None:
    settle_meta(one.writer, META, {})
    with pytest.raises(StartRefused, match="other settings"):
        settle_meta(one.writer, dataclasses.replace(SHARED, **other), {})
    assert metas(cluster) == [encode_value(META)]


def test_a_start_that_is_refused_does_not_share_the_topic(cluster: Cluster, one: Instance) -> None:
    settle_meta(one.writer, META, {})
    with pytest.raises(StartRefused, match="holds no rule"):
        settle_meta(one.writer, SHARED, {"a": (0, b"{}")})
    assert metas(cluster) == [encode_value(META)]


def test_instances_that_start_together_share_the_topic_once(cluster: Cluster) -> None:
    """Whatever the order: those with the option go on, and one without it goes on only if it was
    first. It has the same settings then as one that was running."""
    settle_meta(cluster.instance().writer, META, {})
    options = [SHARED, META, SHARED, SHARED]
    instances = [cluster.instance() for _ in options]
    failed: list[tuple[bool, Exception]] = []

    def settle(instance: Instance, expected: Any) -> None:
        try:
            settle_meta(instance.writer, expected, {})
        except Exception as exc:  # noqa: BLE001 - looked at below
            failed.append((expected.shared, exc))

    threads = [
        threading.Thread(target=settle, args=pair) for pair in zip(instances, options, strict=True)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(60)
    assert all(not shared and isinstance(exc, StartRefused) for shared, exc in failed), failed
    assert metas(cluster) == [encode_value(META), encode_value(SHARED)]
    with pytest.raises(StartRefused, match="is True there and False here"):
        settle_meta(instances[1].writer, META, {})  # its next start


def test_the_import_mark_is_no_other_setting(one: Instance) -> None:
    settle_meta(one.writer, dataclasses.replace(META, imported="2026-12-28"), {})
    settle_meta(one.writer, META, {})
    assert one.state.meta is not None and one.state.meta.imported == "2026-12-28"


def test_an_empty_config_topic_does_not_take_rules_away(cluster: Cluster, one: Instance) -> None:
    """It was deleted, or the rules are those of an API with a database."""
    with pytest.raises(StartRefused, match=r"'cfg' holds no rule.*'rules' holds 2 \(a, b\)"):
        settle_meta(one.writer, META, {"b": (0, b"{}"), "a": (1, b"{}"), "c": (2, None)})
    assert cluster.log.committed(CONFIG) == []
    settle_meta(one.writer, META, {"c": (2, None)})
    assert one.state.meta == META


def test_a_config_topic_without_rules_does_not_take_them_away_later(
    cluster: Cluster, one: Instance
) -> None:
    """``["meta"]`` alone is no sign that the live rules are not wanted."""
    settle_meta(one.writer, META, {})
    one.do(lambda change: change.streams.put("s", StreamSchema({}, "")))
    live = {"a": (0, b"{}")}
    before = cluster.log.committed(CONFIG)
    with pytest.raises(StartRefused, match=r"'cfg' holds no rule.*'rules' holds 1 \(a\)"):
        settle_meta(one.writer, META, live)
    assert cluster.log.committed(CONFIG) == before
    create(one, "b")
    settle_meta(one.writer, META, live)  # it holds rules, so "a" is a foreign record


def test_a_rule_that_came_and_went_meanwhile_asks_for_another_look(
    cluster: Cluster, one: Instance
) -> None:
    """The live rule may be the one that went, or a foreign one: only newer records tell."""
    settle_meta(one.writer, META, {})
    changes = one.state.rules_changed
    create(one, "a")
    one.do(lambda change: change.rules.delete("a"))
    before = cluster.log.committed(CONFIG)
    with pytest.raises(LookAgain):
        settle_meta(one.writer, META, {"a": (0, b"{}")}, rules_changed=changes)
    with pytest.raises(StartRefused) as info:
        settle_meta(one.writer, META, {"a": (0, b"{}")}, rules_changed=one.state.rules_changed)
    assert not isinstance(info.value, LookAgain)
    assert cluster.log.committed(CONFIG) == before


def test_a_topic_of_something_else_is_not_empty(cluster: Cluster, one: Instance) -> None:
    position = cluster.log.append(CONFIG, b"o1", b"{}")
    assert one.reader.wait_for(position + 1, 20)
    with pytest.raises(StartRefused, match="right --config-topic"):
        settle_meta(one.writer, META, {})
    assert [k for k, _ in cluster.log.committed(CONFIG)] == [b"o1"]


def test_records_without_settings_are_refused(cluster: Cluster, one: Instance) -> None:
    cluster.log.append(CONFIG, encode_key(("barrier",)), encode_value(Barrier("x")))
    value = encode_value(StreamSchema({}, ""))
    position = cluster.log.append(CONFIG, encode_key(("stream", "s")), value)
    assert one.reader.wait_for(position + 1, 20)
    with pytest.raises(StartRefused, match="meta"):
        settle_meta(one.writer, META, {})


# --------------------------------------------------------------------------- while it runs
@pytest.fixture
def foreign(one: Instance, rules: RulesFollower) -> ForeignRules:
    return ForeignRules(one.reader, rules)


def look(foreign: ForeignRules, one: Instance, rules: RulesFollower, times: int = 3) -> int:
    for _ in range(times):
        assert one.reader.wait_confirmed(20) and rules.wait_confirmed(20)
        foreign.check()
    return foreign.count


def test_a_foreign_record_is_counted_once_and_not_replaced(
    cluster: Cluster,
    one: Instance,
    rules: RulesFollower,
    foreign: ForeignRules,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.ERROR)
    create(one, "a")
    create(one, "b")
    one.do(lambda change: change.rules.delete("b"))
    assert look(foreign, one, rules) == 0
    cluster.log.append(RULES, b"a", b"{}")
    assert look(foreign, one, rules, 6) == 1
    assert published(cluster)["a"] == {}
    [line] = caplog.messages
    assert "'rules'" in line and "a" in line
    cluster.log.append(RULES, b"a", None)
    cluster.log.append(RULES, b"new", b"{}")
    assert look(foreign, one, rules) == 3
    one.do(lambda change: change.rules.replace(rule(threshold("a", value=1))))
    assert look(foreign, one, rules) == 3


@pytest.mark.parametrize("late", ["config", "rules"])
def test_a_reader_that_is_behind_makes_no_record_foreign(
    cluster: Cluster, one: Instance, rules: RulesFollower, late: str
) -> None:
    create(one, "a")
    foreign = ForeignRules(one.reader, rules)
    look(foreign, one, rules)
    behind: Any = one.reader if late == "config" else rules
    real = behind.state
    if late == "config":
        old = real.rule_stamps()
        frozen: Any = type("Old", (), {"rule_stamps": lambda self: old, "broken": frozenset()})()
    else:
        frozen = RulesTopic()
        for rule_id, (offset, value) in real.newest().items():
            frozen.apply(offset, rule_id.encode(), value)
    other = cluster.instance()
    other.do(lambda change: change.rules.replace(rule(threshold("a", value=1))))
    until(lambda: one.state.position >= other.state.position)

    class Behind:
        topic = RULES
        state = frozen

        def confirmed_age_s(self) -> float:
            return 1000.0

    foreign = ForeignRules(
        *((Behind(), rules) if late == "config" else (one.reader, Behind()))  # type: ignore[arg-type]
    )
    for _ in range(5):
        foreign.check()
        time.sleep(0.02)
    assert foreign.count == 0 and foreign._seen


def test_a_key_that_is_no_text_is_skipped(caplog: pytest.LogCaptureFixture) -> None:
    topic = RulesTopic()
    topic.apply(4, b"\xff", b"{}")
    topic.apply(5, b"", b"{}")
    topic.apply(6, b"a", b"")
    assert topic.newest() == {"a": (6, None)} and topic.position == 7
    assert "offset 4" in caplog.text


def test_versions_are_not_touched(cluster: Cluster, one: Instance) -> None:
    create(one, "a")
    before = one.state.version_offsets("a")
    repair(one.writer, one.reader, {})
    assert one.state.version_offsets("a") == before
    assert VersionRecord(**one.reader.read_version("a", 1)).version == 1

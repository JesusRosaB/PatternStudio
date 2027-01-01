"""One major version in each tier (design D9, R36): client ids and the look at a group."""

from __future__ import annotations

import json
import logging
import types
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

import pytest

import patternstudio
from patternstudio.api import __main__ as api_main
from patternstudio.api.config_repair import StartRefused
from patternstudio.runtime import kafka, tier_guard
from patternstudio.runtime.__main__ import EXIT_FAILURE, EXIT_OK, build_parser, run
from patternstudio.runtime.tier_guard import (
    API,
    WORKER,
    WORKER_GROUP,
    ask_foreign,
    client_id,
    foreign_members,
    own_prefix,
)
from tests.unit.api.fake_log import FakeLog
from tests.unit.api.kafka_changes import CONFIG, META, RULES, replica
from tests.unit.api.test_config_secrets import format_1, hook
from tests.unit.runtime.fakes import FakeCluster, FakeConsumer, FakeError, FakeProducer, _rule_json


@pytest.fixture(autouse=True)
def no_tier() -> Iterator[None]:
    """Each test chooses its tier; none is left for the tests after it."""
    tier_guard.use(None)
    yield
    tier_guard.use(None)


def new_log() -> FakeLog:
    log = FakeLog()
    log.create(CONFIG)
    log.create(RULES)
    return log


def meta_format(log: FakeLog) -> int:
    """The format of the newest ``["meta"]`` of the config topic."""
    metas = [json.loads(v or b"") for k, v in log.committed(CONFIG) if k == b'["meta"]']
    return int(metas[-1]["format"])


def members(*ids: str) -> tier_guard.Describe:
    return lambda group: list(ids)


# ------------------------------------------------------------------------------ the names
def test_client_ids_carry_the_tier_and_the_version() -> None:
    assert client_id(WORKER, "3.0.0") == "patternstudio-worker/3.0.0"
    assert client_id(API, "3.0.0b1") == "patternstudio-api/3.0.0b1"
    assert client_id(WORKER) == f"patternstudio-worker/{patternstudio.__version__}"
    assert own_prefix(WORKER, "3.0.0b1") == "patternstudio-worker/3."
    assert own_prefix(API, "3.1.2") == "patternstudio-api/3."


@pytest.mark.parametrize(
    ("client", "foreign"),
    [
        ("patternstudio-worker/3.0.0", False),
        ("patternstudio-worker/3.0.0b1", False),
        ("patternstudio-worker/3.12.1", False),
        ("patternstudio-worker/30.0.0", True),  # the dot: 30 is not 3
        ("patternstudio-worker/3", True),
        ("patternstudio-worker/2.1.0", True),
        ("patternstudio-worker/4.0.0", True),
        ("patternstudio-api/3.0.0", True),  # another tier
        ("rdkafka", True),  # a worker of 2.1, which gives no client id
        ("", True),
    ],
)
def test_the_prefix_ends_with_the_dot(client: str, foreign: bool) -> None:
    prefix = own_prefix(WORKER, "3.0.0")
    assert foreign_members(members(client), WORKER_GROUP, prefix) == ([client] if foreign else [])


def test_foreign_members_are_sorted_one_per_member() -> None:
    describe = members(
        "rdkafka", "patternstudio-worker/3.0.0", "rdkafka", "patternstudio-worker/2.1.0"
    )
    asked: list[str] = []

    def spy(group: str) -> Sequence[str]:
        asked.append(group)
        return describe(group)

    found = foreign_members(spy, "g", "patternstudio-worker/3.")
    assert found == ["patternstudio-worker/2.1.0", "rdkafka", "rdkafka"]
    assert asked == ["g"]


def test_a_group_that_does_not_exist_has_no_members() -> None:
    assert foreign_members(members(), "new", "patternstudio-worker/3.") == []


# ------------------------------------------------------------------------------ not asked
class KafkaError(Exception):
    def __init__(self, name: str) -> None:
        super().__init__(FakeError(0, name))


def test_no_permission_is_a_warning_and_no_refusal(caplog: pytest.LogCaptureFixture) -> None:
    def refused(group: str) -> Sequence[str]:
        raise KafkaError("GROUP_AUTHORIZATION_FAILED")

    with caplog.at_level(logging.WARNING):
        assert ask_foreign(refused, "g", "p/3.", sleep=lambda s: None) is None
    assert "GROUP_AUTHORIZATION_FAILED" in caplog.text and "'g'" in caplog.text


def test_a_coordinator_that_is_not_ready_is_asked_again() -> None:
    answers: list[Any] = [KafkaError("COORDINATOR_NOT_AVAILABLE"), ["rdkafka"]]

    def describe(group: str) -> Sequence[str]:
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return list(answer)

    assert ask_foreign(describe, "g", "p/3.", sleep=lambda s: None) == ["rdkafka"]


def test_a_coordinator_that_stays_away_ends_the_look(caplog: pytest.LogCaptureFixture) -> None:
    now = [0.0]

    def describe(group: str) -> Sequence[str]:
        raise KafkaError("COORDINATOR_NOT_AVAILABLE")

    def sleep(seconds: float) -> None:
        now[0] += seconds

    found = ask_foreign(describe, "g", "p/3.", limit_s=5, sleep=sleep, monotonic=lambda: now[0])
    assert found is None and 5 <= now[0] <= 6
    assert "COORDINATOR_NOT_AVAILABLE" in caplog.text


# ------------------------------------------------------------------------------ the worker
def _worker(tmp_path: Path, group_members: tier_guard.Describe) -> int:
    cluster = FakeCluster()
    cluster.produce("rules", 0, b"a", _rule_json("a"))
    joined: list[str] = []

    def consumer_factory(conf: dict[str, Any]) -> FakeConsumer:
        consumer = FakeConsumer(conf, cluster)
        if conf["group.id"] == WORKER_GROUP:
            joined.append(conf["group.id"])
        return consumer

    steps = iter(range(20))
    args = build_parser().parse_args(
        ["worker", "--bootstrap", "b:1", "--state-dir", str(tmp_path), "--events", "t=default",
         "--rules-topic", "rules"]
    )  # fmt: skip
    code = run(
        args,
        lambda: next(steps) >= 10,
        consumer_factory=consumer_factory,
        producer_factory=lambda conf: FakeProducer(conf),
        idle_sleep=lambda s: None,
        group_members=group_members,
    )
    assert bool(joined) == (code == EXIT_OK)  # a refused worker never makes its consumer
    return code


def test_worker_refuses_a_group_with_2_1_members(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(patternstudio, "__version__", "3.0.0")
    found = members("patternstudio-worker/3.0.0", "patternstudio-worker/2.1.0", "rdkafka")
    exit_code = _worker(tmp_path, found)
    err = capsys.readouterr().err
    assert exit_code == 1 == EXIT_FAILURE and "patternstudio-worker/2.1.0" in err
    assert "rdkafka" in err and "'patternstudio-worker'" in err
    assert "patternstudio-worker/3.0.0" not in err


def test_3_0_members_are_fine(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(patternstudio, "__version__", "3.0.0")
    found = members("patternstudio-worker/3.0.0", "patternstudio-worker/3.1.0b2")
    assert _worker(tmp_path, found) == EXIT_OK


def test_a_worker_that_may_not_ask_starts(tmp_path: Path) -> None:
    def refused(group: str) -> Sequence[str]:
        raise KafkaError("GROUP_AUTHORIZATION_FAILED")

    assert _worker(tmp_path, refused) == EXIT_OK


# ------------------------------------------------------------------------------ the API
def test_api_refuses_format_1_with_2_1_webhook_members(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(patternstudio, "__version__", "3.0.0")
    log = new_log()
    format_1(log, hook())
    asked: list[str] = []

    def describe(group: str) -> Sequence[str]:
        asked.append(group)
        return ["rdkafka"] if group == "patternstudio-api-webhooks" else []

    one = replica(
        log, older_members=lambda: tier_guard.older_members(describe, tier_guard.api_tiers())
    )
    with pytest.raises(StartRefused) as info:
        one.start()
    one.stop()
    assert "patternstudio-api-webhooks: rdkafka" in str(info.value)
    assert sorted(asked) == ["patternstudio-api-webhooks", "patternstudio-worker"]
    # nothing was written: the topic keeps format 1 for the instances of 2.1
    assert meta_format(log) == 1


def test_api_refuses_format_1_with_2_1_workers(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(patternstudio, "__version__", "3.0.0")
    log = new_log()
    format_1(log, hook())

    def describe(group: str) -> Sequence[str]:
        return ["rdkafka"] if group == WORKER_GROUP else ["patternstudio-api/3.0.0"]

    one = replica(
        log, older_members=lambda: tier_guard.older_members(describe, tier_guard.api_tiers())
    )
    with pytest.raises(StartRefused, match="patternstudio-worker: rdkafka"):
        one.start()
    one.stop()


def test_api_moves_format_1_with_3_0_members(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(patternstudio, "__version__", "3.0.0")
    log = new_log()
    format_1(log, hook())

    def describe(group: str) -> Sequence[str]:
        return (
            ["patternstudio-worker/3.0.0"] if group == WORKER_GROUP else ["patternstudio-api/3.0.0"]
        )

    one = replica(
        log, older_members=lambda: tier_guard.older_members(describe, tier_guard.api_tiers())
    )
    one.start()
    one.stop()
    assert meta_format(log) == META.format


def test_api_of_format_2_does_not_ask(monkeypatch: pytest.MonkeyPatch) -> None:
    log = new_log()
    first = replica(log)
    first.start()
    first.stop()

    def never(group: str) -> Sequence[str]:
        raise AssertionError("asked")

    again = replica(
        log, older_members=lambda: tier_guard.older_members(never, tier_guard.api_tiers())
    )
    again.start()
    again.stop()


# ------------------------------------------------------------------------------ every client
class _Client:
    made: list[dict[str, Any]] = []  # noqa: RUF012 - the confs of the tests

    def __init__(self, conf: dict[str, Any]) -> None:
        _Client.made.append(conf)


def test_every_client_of_a_tier_says_its_name(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = types.SimpleNamespace(Consumer=_Client, Producer=_Client, TopicPartition=object)
    monkeypatch.setattr(kafka, "_confluent", lambda: fake)
    from confluent_kafka import admin as admin_module

    monkeypatch.setattr(admin_module, "AdminClient", _Client)
    _Client.made.clear()
    tier_guard.use(WORKER)
    consumer, _ = kafka._clients(None, None, "Consumer")
    consumer({"group.id": "g", "client.id": "chosen-by-hand"})
    producer, _ = kafka._clients(None, None, "Producer")
    producer({})
    kafka.admin_client("b:1", {})
    tier_guard.use(API)
    producer({})
    ids = [conf["client.id"] for conf in _Client.made]
    version = patternstudio.__version__
    assert ids == [f"patternstudio-worker/{version}"] * 3 + [f"patternstudio-api/{version}"]


def test_without_a_tier_no_client_id_is_given() -> None:
    assert "client.id" not in tier_guard.named({"group.id": "g"})


def test_the_command_lines_choose_their_tier(monkeypatch: pytest.MonkeyPatch) -> None:
    from patternstudio.runtime import __main__ as runtime_main

    monkeypatch.setattr(runtime_main, "run", lambda args, stop: tier_guard.tier())
    monkeypatch.setattr(runtime_main, "run_router", lambda args: tier_guard.tier())
    assert runtime_main.main(["worker", "--bootstrap", "b:1", "--state-dir", "s"]) == WORKER
    route = ["route", "--bootstrap", "b:1", "--config-topic", "c", "--instance-id", "r1"]
    assert runtime_main.main(route) == WORKER
    monkeypatch.setattr(api_main, "export", lambda args: tier_guard.tier())
    assert api_main.main(["export-db", "--bootstrap", "b:1", "--config-topic", "c", "f"]) == API


def test_the_webhooks_group_is_that_of_the_delivery() -> None:
    from patternstudio.api.webhook_delivery import GROUP

    assert tier_guard.WEBHOOKS_GROUP == GROUP

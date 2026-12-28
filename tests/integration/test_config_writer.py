"""``ConfigWriter`` against a real broker, with several writers at once.

Skipped unless ``PATTERNSTUDIO_KAFKA`` names a bootstrap server. With ``PATTERNSTUDIO_CLUSTER=1`` it
must be a cluster of three brokers: the topics get three replicas then, two of them in sync.

Run as a program it is one of the processes of ``test_two_processes``.
"""

from __future__ import annotations

import json
import os
import statistics
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

pytestmark = pytest.mark.integration

BOOTSTRAP = os.environ.get("PATTERNSTUDIO_KAFKA", "")
if not BOOTSTRAP:
    pytest.skip("PATTERNSTUDIO_KAFKA is not set", allow_module_level=True)
ck: Any = pytest.importorskip("confluent_kafka")
admin_mod: Any = pytest.importorskip("confluent_kafka.admin")

import shared_writer as sw
from cluster import CLUSTER, REPLICAS, wait_known

from patternstudio.api.config_reader import ConfigFollower
from patternstudio.api.config_records import ConfigState, RuleHead, VersionRecord, decode
from patternstudio.api.config_writer import (
    ConfigWriter,
    Draft,
    OutcomeUnknown,
    RecordTooLarge,
    RulesBusy,
    WriterUnavailable,
)
from patternstudio.api.streams import StreamSchema

CHANGES = 200
RULE = "counter"
LIMIT_S = 5.0  # rule_lock_timeout_s, the default of the API


class _Topics:
    def __init__(self) -> None:
        run = uuid.uuid4().hex[:8]
        self.config, self.rules = f"ps-cw-config-{run}", f"ps-cw-rules-{run}"
        self.admin = admin_mod.AdminClient({"bootstrap.servers": BOOTSTRAP})
        self.create(self.config, self.rules)

    def create(self, *names: str) -> None:
        settings = {"cleanup.policy": "compact", "max.message.bytes": "400000"}
        if CLUSTER:
            settings["min.insync.replicas"] = "2"
        new = [admin_mod.NewTopic(name, 1, REPLICAS, config=settings) for name in names]
        for future in self.admin.create_topics(new).values():
            future.result(timeout=30)
        wait_known(dict.fromkeys(names, 1))

    def exist(self) -> bool:
        """Whether both do. Asked without a name, which never creates one."""
        return {self.config, self.rules} <= set(self.admin.list_topics(timeout=30).topics)

    def delete(self) -> None:
        for future in self.admin.delete_topics([self.config, self.rules]).values():
            try:
                future.result(timeout=30)
            except ck.KafkaException as exc:
                print(f"topic cleanup failed: {exc}")


@pytest.fixture
def topics() -> Iterator[_Topics]:
    made = _Topics()
    yield made
    made.delete()


@contextmanager
def _instance(config: str, rules: str) -> Iterator[ConfigWriter]:
    """The reader and the writer of one instance of the API."""
    reader = ConfigFollower(BOOTSTRAP, config, ConfigState())
    reader.start()
    writer = ConfigWriter(BOOTSTRAP, config, rules, reader)
    try:
        assert reader.wait_loaded(60), reader.problem()
        yield writer
    finally:
        writer.close()
        reader.stop()


def _increment(state: ConfigState, operation: str) -> tuple[int, Draft]:
    """A new version of the rule, with the next number."""
    head = state.rule(RULE)
    n = 1 if head is None else head.version + 1
    document = {"id": RULE, "n": n}

    def config(offsets: Any) -> list[Any]:
        offset = offsets[RULE]
        return [
            (("version", RULE, n), VersionRecord(RULE, n, n, "", document, operation)),
            (("rule", RULE), RuleHead(RULE, "", True, n, 1, n, 1, offset, document, operation)),
        ]

    return n, Draft([(RULE, json.dumps(document).encode())], config)


def _numbers(topics: _Topics) -> list[int]:
    """The counter as the topics hold it, after checking that they agree."""
    versions: list[int] = []
    heads: list[tuple[int, int | None]] = []
    for topic in (topics.config, topics.rules):
        sw.wait_until_settled(BOOTSTRAP, topic)
    for key, value in _records(topics.config):
        found, record = decode(key, value)
        if found[0] == "version":
            versions.append(int(found[2]))
        elif found[0] == "rule":
            heads.append((record.version, record.rules_offset))
    rules = [json.loads(value)["n"] for _, value in _records(topics.rules)]
    assert versions == rules == [n for n, _ in heads]
    offsets = _offsets(topics.rules)
    assert [offset for _, offset in heads] == offsets
    return versions


def _records(topic: str) -> list[tuple[bytes, bytes]]:
    end = sw.high_watermark(BOOTSTRAP, topic)
    return sw.read_all(BOOTSTRAP, topic, "read_committed", upto=end)[0]


def _offsets(topic: str) -> list[int]:
    """The offsets of the committed records."""
    consumer = sw._reader(BOOTSTRAP, "read_committed")
    try:
        consumer.assign([ck.TopicPartition(topic, 0, ck.OFFSET_BEGINNING)])
        found: list[int] = []
        end = sw.high_watermark(BOOTSTRAP, topic)
        deadline = time.monotonic() + sw.WAIT_S
        while time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error() is None:
                found.append(message.offset())
            elif message.offset() >= end:
                return found
        raise AssertionError(f"{topic} was not read in time")
    finally:
        consumer.close()


def test_two_processes(topics: _Topics) -> None:
    command = [sys.executable, str(Path(__file__)), topics.config, topics.rules]
    began = time.monotonic()
    processes = [
        subprocess.Popen(command, stdout=subprocess.PIPE, text=True, env={**os.environ})
        for _ in range(2)
    ]
    try:
        printed = [p.communicate(timeout=900)[0] for p in processes]
    finally:
        for p in processes:
            p.kill()
    assert [p.returncode for p in processes] == [0, 0]
    told = [json.loads(text) for text in printed]
    took = [seconds for one in told for _, seconds in one]
    print(
        f"{len(took)} changes in {time.monotonic() - began:.0f} s; one took "
        f"{statistics.median(took):.3f} s (median), {max(took):.1f} s (longest)"
    )
    counts = [[n for n, _ in one] for one in told]
    everything = list(range(1, 2 * CHANGES + 1))
    assert [len(one) for one in counts] == [CHANGES, CHANGES]
    assert sorted(counts[0] + counts[1]) == everything  # what the callers were told
    assert _numbers(topics) == everything  # and what is there
    # each took over from the other at least now and then
    assert min(counts[0]) < max(counts[1]) and min(counts[1]) < max(counts[0])


@pytest.mark.parametrize("instances", [2, 3])
def test_the_limit_of_the_api(topics: _Topics, instances: int) -> None:
    """Instances that change without a pause, with the default limit. If the time is up, a change
    was not made, or after ``OutcomeUnknown`` perhaps."""
    done: list[tuple[int, float]] = []
    refused: list[float] = []
    unknown: list[float] = []
    failed: list[BaseException] = []

    def change(writer: ConfigWriter) -> None:
        for _ in range(20):
            began = time.monotonic()
            try:
                n = writer.run(_increment, LIMIT_S).value
            except (RulesBusy, WriterUnavailable):
                refused.append(time.monotonic() - began)
            except OutcomeUnknown:
                unknown.append(time.monotonic() - began)
            except BaseException as exc:  # noqa: BLE001
                failed.append(exc)
                return
            else:
                done.append((n, time.monotonic() - began))

    def instance() -> None:
        with _instance(topics.config, topics.rules) as writer:
            change(writer)

    threads = [threading.Thread(target=instance) for _ in range(instances)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(600)
    assert not failed
    took = sorted(seconds for _, seconds in done)
    print(
        f"{instances} instances: {len(done)} changes, {len(refused)} refused, "
        f"{len(unknown)} unknown; "
        f"median {statistics.median(took):.3f} s, longest {took[-1]:.1f} s"
    )
    numbers = _numbers(topics)
    assert numbers == list(range(1, len(numbers) + 1))
    told = [n for n, _ in done]
    assert len(set(told)) == len(told) and set(told) <= set(numbers)
    assert len(numbers) - len(told) <= len(unknown)
    # a broken writer would refuse everything
    assert len(done) >= 10 * instances
    assert all(seconds <= LIMIT_S + 1 for seconds in took + refused + unknown)


def test_taking_over(topics: _Topics) -> None:
    """Two instances that take turns: each change has to fence the other writer first."""
    with (
        _instance(topics.config, topics.rules) as a,
        _instance(topics.config, topics.rules) as b,
    ):
        a.run(_increment, 30)
        same: list[float] = []
        other: list[float] = []
        for writer in [b, a] * 10:
            for times in (other, same):
                began = time.monotonic()
                writer.run(_increment, 30)
                times.append(time.monotonic() - began)
    print(
        f"after another writer: median {statistics.median(other):.2f} s, longest "
        f"{max(other):.2f} s; after itself: median {statistics.median(same):.3f} s"
    )
    assert _numbers(topics) == list(range(1, 42))


def test_a_rules_topic_that_is_deleted(topics: _Topics) -> None:
    """Also with brokers that create topics by themselves, which is their default."""
    with _instance(topics.config, topics.rules) as writer:
        for _ in range(3):
            writer.run(_increment, 30)
        topics.admin.delete_topics([topics.rules])[topics.rules].result(timeout=30)
        deadline = time.monotonic() + sw.WAIT_S
        while topics.exist():
            assert time.monotonic() < deadline
            time.sleep(0.1)
        # The error is that of the last attempt. That one can begin some milliseconds before the time
        # is up, and then it only says that its first question, for the config topic, timed out.
        why = f"{topics.rules}|{topics.config}.*_TIMED_OUT"
        for _ in range(2):  # with the old producer, and with a new one
            with pytest.raises(WriterUnavailable, match=why):
                writer.run(_increment, LIMIT_S)
        assert not topics.exist()
        topics.create(topics.rules)
        for _ in range(8):  # more than the offsets that the old topic had
            with pytest.raises(WriterUnavailable, match="created again"):
                writer.run(_increment, 30)
        head = writer._reader.state.rule(RULE)
        assert head is not None and head.version == 3
    sw.wait_until_settled(BOOTSTRAP, topics.rules)
    assert _records(topics.rules) == []


def test_the_size_limit_of_the_topic(topics: _Topics) -> None:
    def streams(size: int, *names: str) -> Any:
        records = [(("stream", name), StreamSchema({}, "x" * size)) for name in names]
        return lambda state, operation: (None, Draft([], lambda _: records))

    with _instance(topics.config, topics.rules) as writer:
        # together they are more than the limit, but none of them is
        writer.run(streams(250_000, "a", "b", "c"), 30)
        began = time.monotonic()
        with pytest.raises(RecordTooLarge):  # the broker refuses it
            writer.run(streams(450_000, "d"), 30)
        with pytest.raises(RecordTooLarge):  # the client refuses it
            writer.run(streams(1_500_000, "e"), 30)
        assert time.monotonic() - began < 10
        written = writer.run(streams(1, "f"), 30)
        state = writer._reader.state
        assert set(state.streams()) == {"a", "b", "c", "f"}
        assert state.position >= written.config_position


def _process(config: str, rules: str) -> None:
    told: list[tuple[int, float]] = []
    with _instance(config, rules) as writer:
        for _ in range(CHANGES):
            began = time.monotonic()
            n = writer.run(_increment, 120).value
            told.append((n, time.monotonic() - began))
    print(json.dumps(told))


if __name__ == "__main__":
    _process(*sys.argv[1:])

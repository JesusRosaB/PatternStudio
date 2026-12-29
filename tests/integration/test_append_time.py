"""The timestamp type of a record is the one of the time it was written, and it stays.

The worker takes the type of each record, not the setting of the topic, to know whether its time is
the append time of the leader (design 4.1). These tests prove that this can be relied on.

Growing the one broker of ``docker-compose.runtime.yml`` to three (V5) is not tested here. It was
tried once by hand on 2026-12-29 with Kafka 3.8.0, in containers on one computer, with a copy of that
stack that held rules, events, alerts and snapshots. Brokers 2 and 3 got empty volumes, and all three
the new ``controller.quorum.voters``:

* All three started together: **everything was lost**. The two new controllers are a majority of the
  three. They elected a leader without the old one and started an empty log of metadata, so no topic
  was left, and broker 1 renamed its partitions to ``*-stray``. One try, not repeated.
* One after the other: broker 1 alone with the new voters, then broker 2, and broker 3 only when 2 had
  all of the log of metadata. Five of five runs kept every record, committed offset and snapshot, and
  alerts came from the restored state. Only the order of starting protects the data here: nothing in
  Kafka refuses the wrong one. The topics still had one replica each afterwards.

Skipped unless ``PATTERNSTUDIO_CLUSTER=1`` says that the brokers of ``docker-compose.three.yml`` run
on this machine.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Callable, Iterator
from typing import Any

import pytest

pytestmark = pytest.mark.integration

ck: Any = pytest.importorskip("confluent_kafka")
admin_mod: Any = pytest.importorskip("confluent_kafka.admin")

import cluster as cluster_module
from cluster import BROKERS, Cluster, make_topics

CREATE, APPEND = ck.TIMESTAMP_CREATE_TIME, ck.TIMESTAMP_LOG_APPEND_TIME
SETTING = "message.timestamp.type"
# A time that no broker would give. Not 0: the client takes that for "now".
LONG_AGO_MS = 1
# a new segment at almost every write, and a log cleaner that takes each closed one at once
ROLL = {"segment.ms": "100"}
COMPACT = {"cleanup.policy": "compact", "min.cleanable.dirty.ratio": "0.01", **ROLL}

Records = dict[int, tuple[str, int, int]]  # offset -> key, timestamp type, timestamp


def _admin(cluster: Cluster) -> Any:
    return admin_mod.AdminClient({"bootstrap.servers": cluster.bootstrap, "log_level": 0})


@pytest.fixture
def topics(cluster: Cluster) -> Iterator[Callable[..., str]]:
    """Makes a topic with one partition on all three brokers."""
    admin = _admin(cluster)
    made: list[str] = []

    def make(**config: str) -> str:
        name = f"ps-at-{uuid.uuid4().hex[:8]}"
        # or the records with a producer time of long ago are deleted as older than 7 days,
        # as soon as the segment that they are in is closed
        config = {"retention.ms": "-1", **config}
        make_topics(admin, [admin_mod.NewTopic(name, 1, 3, config=config)])
        made.append(name)
        return name

    try:
        yield make
    finally:
        cluster.heal_all()
        for name in made:
            admin.delete_topics([name])[name].result(timeout=30)


def _alter(cluster: Cluster, topic: str, config: dict[str, str]) -> None:
    entries = [
        admin_mod.ConfigEntry(k, v, incremental_operation=admin_mod.AlterConfigOpType.SET)
        for k, v in config.items()
    ]
    resource = admin_mod.ConfigResource(
        admin_mod.ResourceType.TOPIC, topic, incremental_configs=entries
    )
    admin = _admin(cluster)  # kept until the answer: a client that is gone ends the call
    admin.incremental_alter_configs([resource])[resource].result(timeout=30)


def _write(cluster: Cluster, topic: str, keys: list[str]) -> list[tuple[int, int]]:
    """One record per key, all sent together and with a producer time of long ago; the type and
    time that the broker confirmed for each."""
    producer = ck.Producer(
        {
            "bootstrap.servers": cluster.bootstrap,
            "acks": "all",
            "linger.ms": 1000,  # flush() does not wait for it, and all records are queued by then
            "log_level": 0,
        }
    )
    failed: list[Any] = []
    confirmed: list[tuple[int, int]] = []

    def done(error: Any, message: Any) -> None:
        if error:
            failed.append(error)
        else:
            confirmed.append(message.timestamp())

    for key in keys:
        producer.produce(topic, key=key, value="v", timestamp=LONG_AGO_MS, on_delivery=done)
    assert producer.flush(30) == 0 and not failed, failed
    return confirmed


def _switch_to_append_time(cluster: Cluster, topic: str) -> None:
    """The admin call returns before the leader uses the setting: write probes until it does."""
    _alter(cluster, topic, {SETTING: "LogAppendTime"})
    deadline = time.monotonic() + 30
    while _write(cluster, topic, ["probe"])[0][0] != APPEND:
        assert time.monotonic() < deadline, "the leader did not take the new setting"
        time.sleep(0.1)


def _read(cluster: Cluster, topic: str) -> Records:
    """Every record that the leader has now, from the start."""
    consumer = ck.Consumer(
        {
            "bootstrap.servers": cluster.bootstrap,
            "group.id": uuid.uuid4().hex,
            "enable.partition.eof": True,
            "log_level": 0,
        }
    )
    try:
        consumer.assign([ck.TopicPartition(topic, 0, ck.OFFSET_BEGINNING)])
        records: Records = {}
        deadline = time.monotonic() + 60
        while True:
            assert time.monotonic() < deadline, f"{topic} could not be read"
            message = consumer.poll(1.0)
            if message is None:
                continue
            if error := message.error():
                if error.code() == ck.KafkaError._PARTITION_EOF:
                    return records
                continue
            records[message.offset()] = (message.key().decode(), *message.timestamp())
    finally:
        consumer.close()


def _log_of(cluster: Cluster, broker: int, topic: str, command: str) -> str:
    """The output of a shell command in the directory of the partition on this broker."""
    where = f"cd /var/lib/kafka/data/{topic}-0 && {command}"
    return str(cluster_module._docker("exec", cluster._name(broker), "sh", "-c", where))


def test_type_follows_the_setting_of_the_time_of_writing(
    cluster: Cluster, topics: Callable[..., str]
) -> None:
    topic = topics()
    _write(cluster, topic, [f"before-{i}" for i in range(10)])
    _switch_to_append_time(cluster, topic)
    _write(cluster, topic, [f"after-{i}" for i in range(10)])

    records = [r for _, r in sorted(_read(cluster, topic).items())]
    written = [r for r in records if r[0] != "probe"]
    assert [kind for _, kind, _ in written] == [CREATE] * 10 + [APPEND] * 10
    assert {ts for _, _, ts in written[:10]} == {LONG_AGO_MS}  # not rewritten by the new setting
    kinds = [kind for _, kind, _ in records]
    assert kinds == sorted(kinds), "the type went back after the switch"


def test_type_survives(cluster: Cluster, topics: Callable[..., str]) -> None:
    """A new leader, a restart of each broker, a new segment and compaction, on every replica."""
    topic = topics()
    # "old-*" and every second "new-*" are written again later, so that compaction has to
    # rewrite batches of both types and keep a part of each
    _write(cluster, topic, [f"old-{i}" for i in range(5)] + [f"kept-{i}" for i in range(5)])
    _switch_to_append_time(cluster, topic)
    _write(cluster, topic, [f"new-{i}" for i in range(5)] + [f"same-{i}" for i in range(5)])
    _write(cluster, topic, [f"old-{i}" for i in range(5)] + [f"new-{i}" for i in range(5)])
    written = _read(cluster, topic)
    assert {kind for _, kind, _ in written.values()} == {CREATE, APPEND}
    latest = {key: offset for offset, (key, _, _) in written.items()}
    superseded = {offset for offset, (key, _, _) in written.items() if latest[key] != offset}
    assert {written[offset][1] for offset in superseded} == {CREATE, APPEND}

    for broker in BROKERS:  # leader moved
        cluster.move_leader(topic, 0, broker)
        assert _read(cluster, topic) == written, f"read from broker {broker}"

    for broker in BROKERS:  # broker restarted: it builds what it knows from its files
        cluster.kill(broker)
        cluster.start(broker)
        cluster.wait_in_sync(120, {topic: 1})
        cluster.wait_forwarding()
        cluster.move_leader(topic, 0, broker)
        assert _read(cluster, topic) == written, f"after a restart of broker {broker}"

    _alter(cluster, topic, ROLL)  # segment rolled
    deadline = time.monotonic() + 60
    while any(len(_log_of(cluster, broker, topic, "ls *.log").split()) < 2 for broker in BROKERS):
        assert time.monotonic() < deadline, "no new segment"
        time.sleep(0.5)
        _write(cluster, topic, ["roll"])
    now = _read(cluster, topic)
    assert {offset: now[offset] for offset in written} == written

    _alter(cluster, topic, COMPACT)  # topic compacted, by each replica for itself
    for broker in BROKERS:
        cluster.move_leader(topic, 0, broker)
        deadline = time.monotonic() + 120
        while superseded & (now := _read(cluster, topic)).keys():
            assert time.monotonic() < deadline, f"broker {broker} did not compact"
            time.sleep(1)
            _write(cluster, topic, ["roll"])  # closes the segment before
        kept = {offset: record for offset, record in written.items() if offset not in superseded}
        assert {offset: now[offset] for offset in written if offset in now} == kept


def test_one_batch_has_one_time(cluster: Cluster, topics: Callable[..., str]) -> None:
    topic = topics(**{SETTING: "LogAppendTime"})
    confirmed = _write(cluster, topic, [str(i) for i in range(10)])
    records = _read(cluster, topic)

    dump = "/opt/kafka/bin/kafka-dump-log.sh --files 00000000000000000000.log"
    said = _log_of(cluster, cluster.leader(topic), topic, dump)
    batches = [line for line in said.splitlines() if line.startswith("baseOffset:")]
    assert len(batches) == 1 and " count: 10 " in batches[0], said
    assert len({ts for _, _, ts in records.values()}) == 1
    assert {ts for _, ts in confirmed} == {ts for _, _, ts in records.values()}


def test_producer_time_is_ignored(cluster: Cluster, topics: Callable[..., str]) -> None:
    topic = topics(**{SETTING: "LogAppendTime"})
    before = time.time() * 1000
    _write(cluster, topic, ["a"])
    after = time.time() * 1000
    [(_, kind, append_ts)] = _read(cluster, topic).values()
    assert kind == APPEND
    # the brokers run on this computer, so its clock is theirs, but for the virtual machine of Docker
    assert before - 5_000 < append_ts < after + 5_000

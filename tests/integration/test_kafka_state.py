"""The snapshot store in a Kafka topic, against a real broker.

Skipped unless ``PATTERNSTUDIO_KAFKA`` names a bootstrap server, like ``test_kafka_worker.py``.
The workers that use this store run in the other tests of this directory.
"""

from __future__ import annotations

import os
import random
import threading
import time
import uuid
from collections.abc import Iterator
from typing import Any

import pytest

pytestmark = pytest.mark.integration

BOOTSTRAP = os.environ.get("PATTERNSTUDIO_KAFKA", "")
if not BOOTSTRAP:
    pytest.skip("PATTERNSTUDIO_KAFKA is not set", allow_module_level=True)
ck: Any = pytest.importorskip("confluent_kafka")

from cluster import wait_known
from test_kafka_worker import STATE_TOPIC, _create_topics, _delete_topics

from patternstudio.runtime import SourceError
from patternstudio.runtime.kafka import KafkaRuleFeed, KafkaSource
from patternstudio.runtime.kafka_state import (
    KafkaSnapshotStore,
    SnapshotNotSavedError,
    SnapshotUnavailableError,
)

COMPACT_NOW = {**STATE_TOPIC, "segment.ms": "100", "min.cleanable.dirty.ratio": "0.01"}


class _Env:
    def __init__(self) -> None:
        run = uuid.uuid4().hex[:8]
        self.events, self.state, self.group = (f"ps-st-{n}-{run}" for n in ("ev", "state", "g"))
        _create_topics({self.events: (2, {}), self.state: (1, COMPACT_NOW)})
        self.members: list[KafkaSource] = []
        self.stores: list[KafkaSnapshotStore] = []

    def member(self) -> KafkaSource:
        limits = {
            "session.timeout.ms": 6000,
            "heartbeat.interval.ms": 500,
            "max.poll.interval.ms": 6000,
        }
        source = KafkaSource(BOOTSTRAP, self.group, [self.events], config=limits)
        source.on_rebalance(lambda tps: None, lambda tps: None)
        self.members.append(source)
        return source

    def store(self, owner: KafkaSource | None = None, **kw: Any) -> KafkaSnapshotStore:
        store = KafkaSnapshotStore(BOOTSTRAP, self.state, self.group, **kw)
        if owner is not None:
            store.attach(owner)
        self.stores.append(store)
        return store

    def committed(self) -> int:
        c = ck.Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": self.group})
        try:
            offset: int = c.committed([ck.TopicPartition(self.events, 0)], timeout=20)[0].offset
            return offset
        finally:
            c.close()

    def close(self) -> None:
        for thing in (*self.stores, *self.members):
            thing.close()
        _delete_topics([self.events, self.state])

    def saves_in_the_log(self, partition: int) -> int:
        """How many snapshots of the partition compaction has left."""
        key = self.stores[0]._key(self.events, partition, 0)
        conf = {"bootstrap.servers": BOOTSTRAP, "group.id": "x", "enable.partition.eof": True}
        c = ck.Consumer(conf)
        try:
            c.assign([ck.TopicPartition(self.state, 0, 0)])
            n = 0
            while (msg := c.poll(20)) is not None and msg.error() is None:
                n += msg.key() == key
            assert msg is not None and msg.error().code() == ck.KafkaError._PARTITION_EOF
            return n
        finally:
            c.close()


@pytest.fixture
def env() -> Iterator[_Env]:
    e = _Env()
    try:
        yield e
    finally:
        e.close()


def _owning(source: KafkaSource, count: int) -> None:
    end = time.monotonic() + 40
    while len(source.assign()) != count:
        assert time.monotonic() < end, "no assignment"
        source.poll()


def _poll_for(source: KafkaSource, seconds: float) -> None:
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        source.poll()


def _doc(n: int, size: int = 0) -> dict[str, Any]:
    return {"next_offset": n, "engine": random.Random(n).randbytes(size).hex()}


def test_large_snapshots_survive_compaction(env: _Env) -> None:
    """About 3 MB compressed, more than a broker takes in one message, saved again and again."""
    owner = env.member()
    _owning(owner, 2)
    store = env.store(owner)
    assert store.ready() and store.load(env.events, 0) is None
    for n in range(8):
        store.save(env.events, 0, _doc(n, 3_000_000))
        store.save(env.events, 1, _doc(100 + n))
        _poll_for(owner, 0.3)
    store.save(env.events, 1, _doc(999, 600_000))
    store.save(env.events, 1, _doc(1000))  # one part again: the others are deleted
    _poll_for(owner, 20)  # the log cleaner looks every 15 s
    for n in range(20):
        store.save(env.events, 1, _doc(1001 + n))
    assert env.saves_in_the_log(0) < 8, "the log cleaner did not run"
    fresh = env.store()
    started = time.monotonic()
    assert fresh.load(env.events, 0) == _doc(7, 3_000_000)
    assert fresh.load(env.events, 1) == _doc(1020)
    print(f"both loads took {time.monotonic() - started:.2f} s")
    assert fresh.corrupt_count == 0 and env.committed() == 7


def test_a_frozen_owner_cannot_overwrite_the_state_of_the_new_one(env: _Env) -> None:
    frozen = env.member()
    _owning(frozen, 2)
    old = env.store(frozen)
    old.save(env.events, 0, _doc(1))
    # ``frozen`` does not poll for longer than max.poll.interval.ms: the group goes on without it
    other = env.member()
    _owning(other, 2)
    new = env.store(other)
    assert new.load(env.events, 0) == _doc(1)
    new.save(env.events, 0, _doc(9))
    assert (env.events, 0) in frozen.assign(), "it must still believe that it is the owner"
    for _ in range(3):
        with pytest.raises(SnapshotNotSavedError):
            old.save(env.events, 0, _doc(2))
        other.poll()
    assert env.store().load(env.events, 0) == _doc(9)
    assert env.committed() == 9
    new.save(env.events, 0, _doc(10))
    assert env.store().load(env.events, 0) == _doc(10)


def test_a_save_that_never_finished_is_not_loaded(env: _Env) -> None:
    """A worker dies after it sent the parts: the reader waits for the broker to end the
    transaction, and then finds the previous snapshot and what others saved since."""
    owner = env.member()
    _owning(owner, 2)
    store = env.store(owner)
    store.save(env.events, 0, _doc(1))
    dead = ck.Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "transactional.id": f"{env.group}-dead",
            "transaction.timeout.ms": 3000,
            "message.timeout.ms": 3000,
            "socket.timeout.ms": 3000,
        }
    )
    dead.init_transactions(20)
    dead.begin_transaction()
    headers = [("snapshot", b"x"), ("parts", b"2")]
    dead.produce(env.state, key=store._key(env.events, 0, 0), value=b"half", headers=headers)
    assert dead.flush(10) == 0
    store.save(env.events, 1, _doc(5))
    fresh = env.store()
    with pytest.raises(SnapshotUnavailableError, match="unfinished"):
        fresh.load(env.events, 1)
    started = time.monotonic()
    while True:
        try:
            loaded = [fresh.load(env.events, p) for p in (0, 1)]
            break
        except SnapshotUnavailableError:
            assert time.monotonic() - started < 30
    print(f"the broker ended the transaction after {time.monotonic() - started:.1f} s")
    assert loaded == [_doc(1), _doc(5)] and fresh.corrupt_count == 0


def test_the_save_of_a_moving_partition_is_there_for_the_next_owner(env: _Env) -> None:
    """The first owner saves in its revoke callback, as the worker does; the second one loads in
    its assignment callback and must always see that."""
    stores: dict[int, KafkaSnapshotStore] = {}
    seen: list[tuple[int, int]] = []
    last = {0: 0, 1: 0}

    def join() -> KafkaSource:
        source = env.member()
        store = stores[id(source)] = env.store(source)

        def revoked(tps: set[tuple[str, int]]) -> None:
            for topic, p in tps:
                last[p] += 1
                store.save(topic, p, _doc(last[p]))

        def assigned(tps: set[tuple[str, int]]) -> None:
            for topic, p in tps:
                found = store.load(topic, p)
                seen.append((last[p], 0 if found is None else found["next_offset"]))

        source.on_rebalance(revoked, assigned)
        return source

    steady = join()
    _owning(steady, 2)
    for _ in range(4):
        guest = join()
        end = time.monotonic() + 40
        while not (len(steady.assign()) == len(guest.assign()) == 1):
            assert time.monotonic() < end
            steady.poll()
            guest.poll()
        # close() waits for the revocation; the other member must go on meanwhile
        closing = threading.Thread(target=guest.close)
        closing.start()
        while len(steady.assign()) != 2 or closing.is_alive():
            assert time.monotonic() < end
            steady.poll()
        closing.join()
    assert len(seen) >= 14 and all(expected == found for expected, found in seen), seen


def test_topics_that_forget_are_refused(env: _Env) -> None:
    """``cleanup.policy=delete`` is what a topic gets if nobody says otherwise."""
    forgets = f"{env.state}-delete"
    _create_topics({forgets: (1, {})})
    try:
        store = KafkaSnapshotStore(BOOTSTRAP, forgets, env.group)
        env.stores.append(store)
        with pytest.raises(SourceError, match="cleanup.policy=delete with retention.ms="):
            store.ready()
        feed = KafkaRuleFeed(BOOTSTRAP, forgets)
        try:
            with pytest.raises(SourceError, match="cleanup.policy=delete with retention.ms="):
                feed.poll()
        finally:
            feed.close()
    finally:
        _delete_topics([forgets])


def _add_partitions(topic: str, total: int) -> None:
    from confluent_kafka import admin

    client = admin.AdminClient({"bootstrap.servers": BOOTSTRAP})
    client.create_partitions([admin.NewPartitions(topic, total)])[topic].result(30)
    end = time.monotonic() + 30
    while len(client.list_topics(topic, timeout=10).topics[topic].partitions) != total:
        assert time.monotonic() < end
        time.sleep(0.2)
    wait_known({topic: total})


def test_partitions_added_to_the_state_topic_hide_nothing(env: _Env) -> None:
    owner = env.member()
    _owning(owner, 2)
    store = env.store(owner)
    for p in range(2):
        store.save(env.events, p, _doc(p + 1))
    _add_partitions(env.state, 5)
    fresh = env.store(owner)
    assert fresh.ready()
    assert [fresh.load(env.events, p) for p in range(2)] == [_doc(1), _doc(2)]
    fresh.save(env.events, 1, _doc(3))
    assert store.load(env.events, 1) == _doc(3)


def test_partitions_added_to_the_rules_topic_stop_the_worker(env: _Env) -> None:
    now = [0.0]
    feed = KafkaRuleFeed(BOOTSTRAP, env.state, monotonic=lambda: now[0])
    try:
        end = time.monotonic() + 30  # not every broker request sees a new topic at once
        while not feed.caught_up():
            assert feed.poll() == [] and time.monotonic() < end
            now[0] += 1
            time.sleep(0.1)
        _add_partitions(env.state, 2)
        now[0] += 61
        with pytest.raises(SourceError, match="from 1 to 2 partitions"):
            feed.poll()
    finally:
        feed.close()

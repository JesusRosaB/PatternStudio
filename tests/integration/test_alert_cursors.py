"""Clients follow the alerts over several instances of the API and a real broker.

Skipped unless ``PATTERNSTUDIO_KAFKA`` names a bootstrap server; see ``replicated.py``. The test with
traffic takes ``PATTERNSTUDIO_CURSOR_TEST_S`` seconds (300).
"""

from __future__ import annotations

import http.client
import json
import os
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from tests.skips import skip_for

pytestmark = pytest.mark.integration

if not os.environ.get("PATTERNSTUDIO_KAFKA"):
    skip_for("docker", "PATTERNSTUDIO_KAFKA is not set")

from replicated import BOOTSTRAP, DEADLINE_S, TOKEN, Api, ThreeApis, Topics, documents, wait

TRAFFIC_S = float(os.environ.get("PATTERNSTUDIO_CURSOR_TEST_S", "300"))
STAY_S = 3.0


class NotWritten(Exception):
    """The reports of the producer name records that it did not write."""


class Alerts:
    """Writes alerts, as a worker does, or in transactions, which leave offsets without a record."""

    def __init__(self, topics: Topics, *, transactions: bool = False) -> None:
        from confluent_kafka import Producer

        conf = {"bootstrap.servers": BOOTSTRAP, "acks": "all", "linger.ms": 5}
        if transactions:
            conf["transactional.id"] = f"{topics['alerts']}-writer"
        self.conf = conf
        self.producer: Any = Producer(conf)
        if transactions:
            self.producer.init_transactions(30)
        self.transactions = transactions
        self.topic = topics["alerts"]
        self.count = 0

    def write(self, n: int, partition: int | None = None) -> list[str]:
        """Raises ``NotWritten`` if a record is not written: ``flush`` does not tell."""
        from confluent_kafka import KafkaException

        names = []
        failed: list[str] = []

        def report(err: Any, _: Any) -> None:
            if err is not None:
                failed.append(err.name())

        if self.transactions:
            self.producer.begin_transaction()
        for _ in range(n):
            self.count += 1
            names.append(f"m{self.count}")
            doc = {"match_id": names[-1], "rule_id": "r", "ts_ms": time.time_ns() // 1_000_000}
            where = self.count % 3 if partition is None else partition
            value = json.dumps(doc).encode()
            try:
                self.producer.produce(self.topic, value=value, partition=where, on_delivery=report)
            except KafkaException as exc:
                failed.append(exc.args[0].name())
        if self.transactions:
            self.producer.commit_transaction(30)
        assert self.producer.flush(30) == 0
        if failed:
            raise NotWritten(f"{len(failed)} of {n}: {failed[0]}")
        return names

    def write_new(self, partition: int) -> str:
        """One alert to a partition that was just added. A producer can learn the partitions from a
        broker that does not know it yet: then the record fails, and is written again by a new
        producer. The same one would fail it again: it keeps the partitions it learnt for
        ``topic.metadata.refresh.interval.ms`` (5 min), and a record to a partition it does not know
        asks nothing of the brokers."""
        from confluent_kafka import Producer

        assert not self.transactions
        until = time.monotonic() + DEADLINE_S
        while True:
            try:
                [name] = self.write(1, partition=partition)
                return name
            except NotWritten as exc:
                if "_UNKNOWN_PARTITION" not in str(exc) or time.monotonic() >= until:
                    raise
            time.sleep(0.5)
            self.producer = Producer(self.conf)


class Stream:
    """One connection to the stream of an instance."""

    def __init__(self, api: Api, last: str | None) -> None:
        self.conn = http.client.HTTPConnection("127.0.0.1", api.port, timeout=30)
        headers = {"Authorization": f"Bearer {TOKEN}"}
        if last is not None:
            headers["Last-Event-ID"] = last
        self.conn.request("GET", "/v2/alerts/stream", headers=headers)
        self.response = self.conn.getresponse()
        assert self.response.status == 200, self.response.read()

    def frames(self) -> Iterator[dict[str, str]]:
        frame: dict[str, str] = {}
        while line := self.response.readline():
            text = line.decode().rstrip("\n")
            if text:
                name, _, value = text.partition(": ")
                frame[name] = value
            else:
                yield frame
                frame = {}

    def close(self) -> None:
        self.response.close()
        self.conn.close()


class Client:
    """Goes from one instance to the next with the last id it got."""

    def __init__(self) -> None:
        self.last: str | None = None
        self.got: list[str] = []
        self.gaps: list[str] = []

    def visit(self, api: Api, done: Callable[[], bool]) -> None:
        """Read until ``done``, which is asked after each frame."""
        stream = Stream(api, self.last)
        limit = time.monotonic() + DEADLINE_S
        try:
            for frame in stream.frames():
                if frame.get("event") == "alert":
                    self.got.append(json.loads(frame["data"])["match_id"])
                elif frame.get("event") == "gap":
                    self.gaps.append(json.loads(frame["data"])["cursor"])
                self.last = frame.get("id", self.last)
                if self.last is not None and done():
                    return
                if time.monotonic() >= limit:
                    raise AssertionError(_stuck(api, self))
        finally:
            stream.close()


def _stuck(api: Api, client: Client) -> str:
    """Once failed in CI after a partition was added, with no log of the instance to say why."""
    try:
        lines = api.log.read_text(encoding="utf-8", errors="replace").splitlines()[-40:]
    except OSError as exc:
        lines = [f"no log: {exc}"]
    head = f"{DEADLINE_S} s: last {client.last}, {len(client.got)} alerts, gaps {client.gaps}"
    return "\n".join([head, f"last lines of {api.log.name}:", *lines])


@pytest.fixture
def small_memory(monkeypatch: pytest.MonkeyPatch) -> None:
    """For the processes of ``three_apis``: a client that was away needs the topic."""
    monkeypatch.setenv("PATTERNSTUDIO_API_ALERT_BUFFER", "30")
    monkeypatch.setenv("PATTERNSTUDIO_API_SSE_HEARTBEAT_S", "1")


@pytest.mark.parametrize("transactions", [False, True])
def test_client_moves_between_instances_every_3_s(
    small_memory: None, three_apis: ThreeApis, transactions: bool
) -> None:
    alerts = Alerts(three_apis.topics, transactions=transactions)
    client = Client()
    client.visit(three_apis[0], lambda: True)  # a position, before the first alert
    stop = threading.Event()
    failed: list[Exception] = []

    def write() -> None:
        try:
            while not stop.wait(0.05):
                alerts.write(3)
        except Exception as exc:  # noqa: BLE001 - shown by the test
            failed.append(exc)

    writer = threading.Thread(target=write)
    writer.start()
    moves = 0
    try:
        end = time.monotonic() + (TRAFFIC_S if not transactions else TRAFFIC_S / 5)
        while time.monotonic() < end:
            moves += 1
            if moves % 5 == 0:
                time.sleep(STAY_S)  # away: more alerts than an instance keeps
            leave = time.monotonic() + STAY_S
            client.visit(three_apis[moves % 3], lambda until=leave: time.monotonic() >= until)
    finally:
        stop.set()
        writer.join()
    assert not failed
    if len(client.got) < alerts.count:
        client.visit(three_apis[moves % 3], lambda: len(client.got) >= alerts.count)
    assert client.gaps == []
    assert len(client.got) == len(set(client.got)) == alerts.count
    print(f"{alerts.count} alerts, {moves} moves")


def test_gaps_and_restarts(three_apis: ThreeApis, tmp_path: Path) -> None:
    from confluent_kafka import TopicPartition
    from confluent_kafka.admin import NewPartitions

    topics = three_apis.topics
    alerts = Alerts(topics)
    client = Client()
    client.visit(three_apis[0], lambda: True)
    start = client.last
    old = alerts.write(9)

    def listed(api: Api) -> set[str]:
        answer = documents(api.http.get("/v2/alerts"))
        assert "latest_seq" not in answer and all("seq" not in a for a in answer["alerts"])
        return {a["match_id"] for a in answer["alerts"]}

    for api in three_apis:
        wait(lambda api=api: listed(api) == set(old), "every instance has the alerts")
    three_apis.stop()
    three_apis.start()
    assert [listed(api) for api in three_apis] == [set(old)] * 3  # not empty after a restart

    client.visit(three_apis[1], lambda: len(client.got) >= 9)
    assert sorted(client.got) == sorted(old) and client.gaps == []

    # a client of 2.0
    old_client = Client()
    old_client.last = "57"
    old_client.visit(three_apis[2], lambda: old_client.last != "57")
    assert old_client.gaps == [client.last]

    # retention
    gone = [TopicPartition(topics["alerts"], p, 2) for p in range(3)]
    for future in topics.admin.delete_records(gone).values():
        future.result(timeout=30)
    late = Api("late", topics, tmp_path)
    try:
        late.start()
        late.wait_started()
        behind = Client()
        behind.last = start
        behind.visit(late, lambda: len(behind.got) >= 3)
        assert len(behind.gaps) == 1 and behind.gaps[0].endswith(".2-2-2")
    finally:
        late.kill()
        late.http.close()

    # a partition more
    more = [NewPartitions(topics["alerts"], 4)]
    for future in topics.admin.create_partitions(more).values():
        future.result(timeout=30)
    wait(lambda: 4 in _partitions(topics), "the partition is there")
    fresh = Alerts(topics)  # the other does not know the partition yet
    fresh.count = 50
    new = fresh.write_new(3)
    client.visit(three_apis[0], lambda: new in client.got)
    assert client.gaps == [] and client.got[9:] == [new]

    # the topic is another one
    topics.delete("alerts")
    topics.create("alerts")
    again = Alerts(topics)
    again.count = 100
    newest = again.write(6)

    def filled(api: Api) -> bool:
        answer = api.http.get("/v2/alerts")
        return answer.status_code == 200 and {
            a["match_id"] for a in answer.json()["alerts"]
        } == set(newest)

    for api in three_apis:
        wait(lambda api=api: filled(api), "every instance reads the new topic")
    before = len(client.got)
    client.visit(three_apis[2], lambda: len(client.got) >= before + 6)
    assert len(client.gaps) == 1 and sorted(client.got[before:]) == sorted(newest)


def test_an_alert_that_is_not_written_fails_the_writer() -> None:
    """A partition that the producer does not know: the record fails only in its report."""
    topics = Topics()
    try:
        with pytest.raises(NotWritten, match="_UNKNOWN_PARTITION"):
            Alerts(topics).write(1, partition=3)
    finally:
        topics.delete("config", "rules", "events", "alerts", "webhooks")


def _partitions(topics: Topics) -> set[int]:
    found = topics.admin.list_topics(topics["alerts"], timeout=30).topics[topics["alerts"]]
    return {len(found.partitions)}

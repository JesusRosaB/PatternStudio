"""A reader of the API that joined its group and got no partition, while the topic has some."""

from __future__ import annotations

import logging
import time
from typing import Any

import pytest

from patternstudio.api.alert_log import AlertLog
from patternstudio.api.kafka_backend import KafkaBackend

from .fake_alerts import AlertTopic
from .fake_kafka import Cluster
from .serving import wait_until
from .test_alert_log import backend


def single(cluster: Cluster, **kw: Any) -> KafkaBackend:
    return KafkaBackend(
        "broker-7:9092",
        events_topic="ev",
        rules_topic="ru",
        alerts_topic="al",
        producer_factory=cluster.producer,
        consumer_factory=cluster.consumer,
        retry_s=0.01,
        start_timeout_s=0.05,
        **kw,
    )


def test_one_instance_without_partitions_is_not_ready_and_joins_again(
    caplog: pytest.LogCaptureFixture,
) -> None:
    cluster = Cluster()
    cluster.empty_assignments = 1
    b = single(cluster, empty_s=0.3)
    b.start()
    try:
        wait_until(lambda: cluster.consumers and cluster.consumers[0].told_empty)
        time.sleep(0.1)
        assert not b.info()["alert_consumer_ready"] and len(cluster.consumers) == 1
        wait_until(lambda: b.info()["alert_consumer_ready"])
        assert cluster.consumers[0].closed and len(cluster.consumers) == 2
        cluster.alert("new")
        wait_until(lambda: [a["match_id"] for a in b.alerts().query()] == ["new"])
    finally:
        b.stop()
    text = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any("'al'" in t and "patternstudio-api-" in t for t in text)


def test_a_topic_without_partitions_is_no_reason_to_join_again() -> None:
    cluster = Cluster()
    cluster.empty_assignments = 1
    cluster.partitions = 0
    b = single(cluster, empty_s=0.05)
    b.start()
    try:
        time.sleep(0.4)
        assert len(cluster.consumers) == 1 and not b.info()["alert_consumer_ready"]
    finally:
        b.stop()


def test_several_instances_without_partitions_are_not_ready_and_join_again() -> None:
    topic = AlertTopic()
    topic.fill(6)
    topic.empty_assignments = 1
    made = backend(topic, start_timeout_s=0.05, empty_s=0.3)
    made.start()
    try:
        readers = lambda: [c for c in topic.consumers if c.on_assign is not None]
        wait_until(lambda: readers() and readers()[0].assigned)
        time.sleep(0.1)
        assert not made.info()["alert_consumer_ready"]
        wait_until(lambda: made.info()["alert_consumer_ready"])
        assert readers()[0].closed and len(readers()) == 2
        log = made.alerts()
        assert isinstance(log, AlertLog)
        assert len(log.query()) == 6
    finally:
        made.stop()


def test_a_reader_that_loses_its_partitions_is_not_ready() -> None:
    cluster = Cluster()
    b = single(cluster, empty_s=60.0)
    b.start()
    try:
        wait_until(lambda: b.info()["alert_consumer_ready"])
        consumer = cluster.consumers[0]
        consumer.on_assign(consumer, [])  # a rebalance that leaves it nothing
        assert not b.info()["alert_consumer_ready"]
    finally:
        b.stop()

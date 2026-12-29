"""An open transaction on one partition of the alerts topic does not stop the webhooks.

No reader gets the records of an open transaction, so the brokers' ends that include them say
nothing about the reader. Skipped unless ``PATTERNSTUDIO_KAFKA`` names a bootstrap server.
"""

from __future__ import annotations

import json
import os
import threading
import time
import uuid
from collections.abc import Iterator, Mapping
from typing import Any

import pytest

pytestmark = pytest.mark.integration

if not os.environ.get("PATTERNSTUDIO_KAFKA"):
    pytest.skip("PATTERNSTUDIO_KAFKA is not set", allow_module_level=True)
pytest.importorskip("confluent_kafka")

from cluster import REPLICAS, make_topics

from patternstudio.api.alert_log import AlertLog
from patternstudio.api.config_records import (
    ConfigState,
    WebhookDefinition,
    encode_key,
    encode_value,
)
from patternstudio.api.kafka_backend import KafkaBackend
from patternstudio.api.webhook_delivery import Retry, WebhookDelivery

BOOTSTRAP = os.environ.get("PATTERNSTUDIO_KAFKA", "")
UNFIT_S = 6.0


def wait(condition: Any, what: str, limit_s: float = 60.0) -> None:
    deadline = time.monotonic() + limit_s
    while not condition():
        assert time.monotonic() < deadline, f"timed out: {what}"
        time.sleep(0.1)


@pytest.fixture
def topics() -> Iterator[dict[str, str]]:
    from confluent_kafka.admin import AdminClient, NewTopic

    run = uuid.uuid4().hex[:8]
    names = {"alerts": f"ps-ot-alerts-{run}", "webhooks": f"ps-ot-webhooks-{run}"}
    admin: Any = AdminClient({"bootstrap.servers": BOOTSTRAP})
    make_topics(
        admin,
        [
            NewTopic(names["alerts"], 3, REPLICAS),
            NewTopic(names["webhooks"], 4, REPLICAS, config={"cleanup.policy": "compact"}),
        ],
    )
    yield names
    for future in admin.delete_topics(list(names.values())).values():
        future.result(timeout=30)


class Receiver:
    def __init__(self) -> None:
        self.got: list[str] = []
        self.lock = threading.Lock()

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes, timeout: float) -> int:
        with self.lock:
            self.got.append(json.loads(body)["match_id"])
        return 200


def alert(name: str) -> bytes:
    return json.dumps({"match_id": name, "rule_id": "r", "ts_ms": 1}).encode()


def test_an_open_transaction_on_one_partition_does_not_stop_the_webhooks(
    topics: dict[str, str],
) -> None:
    from confluent_kafka import Producer

    backend = KafkaBackend(
        BOOTSTRAP,
        events_topic="unused",
        rules_topic="unused",
        alerts_topic=topics["alerts"],
        rules_from=ConfigState(),
        look_every_s=1.0,
    )
    backend.start()
    state = ConfigState()
    receiver = Receiver()
    log = backend.alerts()
    assert isinstance(log, AlertLog)
    delivery = WebhookDelivery(
        BOOTSTRAP,
        topics["webhooks"],
        log,
        state,
        config_topic="cfg",
        sender=receiver,
        allow_private=True,
        resolver=lambda *_a, **_kw: [(2, 1, 6, "", ("127.0.0.1", 80))],
        unfit_s=UNFIT_S,
        retry_s=0.5,
        retry=Retry(0.1, 0.5, 30.0),
    )
    hung: Any = Producer(
        {"bootstrap.servers": BOOTSTRAP, "transactional.id": f"{topics['alerts']}-hung"}
    )
    plain: Any = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all"})
    try:
        wait(lambda: log.topic_id is not None, "the alerts are read")
        hook = WebhookDefinition("a", "http://receiver.test/a", {}, (), "", 1, log.latest())
        state.apply(0, encode_key(("webhook", "a")), encode_value(hook))
        delivery.start()
        wait(lambda: "a" in delivery.stats(), "the webhook is owned")
        # a transaction that is never ended, as one of a worker that hangs
        hung.init_transactions(30)
        hung.begin_transaction()
        hung.produce(topics["alerts"], value=alert("hidden"), partition=0)
        assert hung.flush(30) == 0
        sent: list[str] = []
        end = time.monotonic() + 3 * UNFIT_S
        while time.monotonic() < end:
            sent.append(f"m{len(sent)}")
            plain.produce(topics["alerts"], value=alert(sent[-1]), partition=1)
            assert plain.flush(30) == 0
            time.sleep(0.5)
            assert log.stalled_s() < UNFIT_S, "the open transaction counts as not read"
        wait(lambda: sorted(receiver.got) == sorted(sent), "the other partitions deliver", 20)
        assert delivery.active()
    finally:
        hung.abort_transaction(30)
        delivery.stop(5)
        backend.stop()

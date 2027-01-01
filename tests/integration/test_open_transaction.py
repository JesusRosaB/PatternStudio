"""An open transaction on one partition of the alerts topic does not stop the webhooks; one held
open for 90 s on the events, config and rules topics leaves the worker and the API healthy (R31).

No reader gets the records of an open transaction, so the brokers' ends that include them say
nothing about the reader. Skipped unless ``PATTERNSTUDIO_KAFKA`` names a bootstrap server::

    docker compose -p ps3-t34-three -f tests/integration/docker-compose.three.yml up -d
    COMPOSE_PROJECT_NAME=ps3-t34-three python tests/integration/cluster.py
    COMPOSE_PROJECT_NAME=ps3-t34-three PATTERNSTUDIO_CLUSTER=1 \\
      PATTERNSTUDIO_KAFKA=127.0.0.1:27092,127.0.0.1:27093,127.0.0.1:27094 \\
      python -m pytest -m integration tests/integration/test_open_transaction.py
"""

from __future__ import annotations

import json
import os
import threading
import time
import uuid
from collections.abc import Iterator, Mapping
from pathlib import Path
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


# ----------------------------------------------------------------------------- R31
HOLD_S = 90.0
"""How long the transaction stays open: more than the 60 s after which a judge of the high
watermark said "no progress" in 2.1, and than the 30 s after which the readers of the config and
rules topics said that changes are missing."""
TRANSACTION_TIMEOUT_MS = 180_000  # the brokers would abort it after 60 s, the default


def _ends(admin: Any, parts: list[tuple[str, int]], committed: bool) -> dict[tuple[str, int], int]:
    """The ends of ``parts``: the last stable offsets (``committed``) or the high watermarks."""
    from confluent_kafka import IsolationLevel, TopicPartition
    from confluent_kafka.admin import OffsetSpec

    level = IsolationLevel.READ_COMMITTED if committed else IsolationLevel.READ_UNCOMMITTED
    asked = admin.list_offsets(
        {TopicPartition(t, p): OffsetSpec.latest() for t, p in parts},
        request_timeout=10,
        isolation_level=level,
    )
    return {(tp.topic, tp.partition): f.result(15).offset for tp, f in asked.items()}


def _status(url: str) -> tuple[int, str]:
    import urllib.error
    import urllib.request

    try:
        with urllib.request.urlopen(url, timeout=10) as answer:
            return answer.status, answer.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", "replace")
    except OSError as exc:
        return 0, str(exc)


def test_a_transaction_held_open_on_the_events_and_config_topics_is_no_missing_progress(
    tmp_path: Path,
) -> None:
    """A transaction of another writer stays open for 90 s on the events, config and rules topics
    (R31); records written without a transaction meanwhile pile up behind it. The worker
    (``/healthz``) and the API (``/v2/ready``) stay healthy the whole time."""
    from confluent_kafka import Consumer, Producer, TopicPartition
    from confluent_kafka.admin import AdminClient
    from replicated import Api, Topics, free_port, wait
    from test_kafka_worker import _worker

    topics = Topics("ps3-t34")
    names = {
        "events": topics["events"],
        "rules": topics["rules"],
        "alerts": topics["alerts"],
        "group": topics["group"],
    }
    api = Api("api", topics, tmp_path)
    port = free_port()
    healthz = f"http://127.0.0.1:{port}/healthz"
    worker: Any = None
    admin: Any = AdminClient({"bootstrap.servers": BOOTSTRAP})
    hung: Any = Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "transactional.id": f"{topics['config']}-hung",
            "transaction.timeout.ms": TRANSACTION_TIMEOUT_MS,
        }
    )
    plain: Any = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all"})
    opened = False
    try:
        api.start()
        api.wait_started()
        wait(lambda: api.http.get("/v2/ready").status_code == 200, "the API is ready")
        worker = _worker("worker", names, tmp_path / "state", tmp_path, "--metrics-port", str(port))
        wait(lambda: _status(healthz)[0] == 200, "the worker is healthy", 120)
        for i in range(30):
            plain.produce(topics["events"], key=f"k{i}".encode(), value=b'{"t": "X"}')
        assert plain.flush(30) == 0

        hung.init_transactions(30)
        hung.begin_transaction()
        opened = True
        for p in range(3):
            hung.produce(topics["events"], key=b"h", value=b'{"t": "X"}', partition=p)
        hung.produce(topics["config"], key=b'["hung"]', value=b"{}")
        hung.produce(topics["rules"], key=b"hung", value=b"{}")
        assert hung.flush(30) == 0
        began = time.monotonic()

        # what the judges rely on, asked of the real brokers: the ends for a read_committed
        # reader leave the open transaction out, the high watermarks count it
        parts = [(topics["events"], p) for p in range(3)]
        parts += [(topics["config"], 0), (topics["rules"], 0)]
        stable, high = _ends(admin, parts, True), _ends(admin, parts, False)
        assert all(stable[tp] < high[tp] for tp in parts), (stable, high)
        reader: Any = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP,
                "group.id": f"{topics['group']}-look",
                "isolation.level": "read_committed",
            }
        )
        try:
            config = TopicPartition(topics["config"], 0)
            assert (
                reader.get_watermark_offsets(config, timeout=10, cached=False)[1]
                == (stable[topics["config"], 0])
            )
        finally:
            reader.close()

        bad: list[str] = []
        n = 0
        while time.monotonic() - began < HOLD_S:
            n += 1
            plain.produce(topics["events"], key=f"k{n % 12}".encode(), value=b'{"t": "X"}')
            plain.poll(0)
            code, body = _status(healthz)
            if code != 200:
                bad.append(f"worker {time.monotonic() - began:.0f} s: {code} {body}")
            ready = api.http.get("/v2/ready")
            if ready.status_code != 200:
                bad.append(f"api {time.monotonic() - began:.0f} s: {ready.status_code}")
            time.sleep(1)
        assert plain.flush(30) == 0
        still = _ends(admin, parts, True)
        assert all(still[tp] == stable[tp] for tp in parts), "the transaction ended too soon"
        assert bad == [], "\n".join(bad[:20])

        hung.abort_transaction(30)
        opened = False
        wait(lambda: _status(healthz)[0] == 200, "the worker is healthy afterwards")
        wait(lambda: api.http.get("/v2/ready").status_code == 200, "the API is ready afterwards")
    finally:
        if opened:
            hung.abort_transaction(30)
        if worker is not None and worker.poll() is None:
            worker.kill()
            worker.wait(30)
        api.kill()
        api.http.close()
        topics.delete("config", "rules", "events", "alerts", "webhooks")

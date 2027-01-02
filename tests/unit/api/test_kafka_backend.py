"""``KafkaBackend`` over fake clients (no broker)."""

from __future__ import annotations

import logging
import subprocess
import sys
import threading
import time
import zlib
from collections.abc import Iterator
from typing import Any, Self

import pytest
from fastapi.testclient import TestClient

from patternstudio.api import kafka_backend
from patternstudio.api.alert_log import MAX_ALERT_DEPTH
from patternstudio.api.app import create_app
from patternstudio.api.backend import (
    BackendError,
    InvalidStreamName,
    PartitionKeyMismatch,
    RouteTopicCollides,
    RouteTopicLimit,
    RouteTopicMissing,
    SplitStreams,
)
from patternstudio.api.config_records import ConfigState
from patternstudio.api.embedded import EmbeddedBackend
from patternstudio.api.kafka_backend import (
    BackendStopped,
    KafkaBackend,
    event_key,
)
from patternstudio.api.metrics import Metrics
from patternstudio.api.settings import Settings
from patternstudio.api.store import MemoryRuleStore
from patternstudio.runtime.decode import MAX_DEPTH
from patternstudio.runtime.streams import STREAM_HEADER

from ..runtime.fakes import FakeError, FakeKafkaException
from ..timing import within
from .conftest import TOKEN
from .fake_kafka import FATAL, MSG_TIMED_OUT, TOO_LARGE, Cluster, Err, Msg
from .live_rules import absence, rule, threshold
from .serving import wait_until

H = {"Authorization": f"Bearer {TOKEN}"}
SECRETS = ("broker-7", "hunter2")


@pytest.fixture
def cluster() -> Cluster:
    return Cluster()


def mk(cluster: Cluster, **kw: Any) -> KafkaBackend:
    kw.setdefault("delivery_timeout_s", 0.1)
    kw.setdefault("cooldown_s", 0.0)
    kw.setdefault("start_timeout_s", 2.0)
    kw.setdefault("retry_s", 0.01)
    return KafkaBackend(
        "broker-7:9092",
        events_topic="ev",
        rules_topic="ru",
        alerts_topic="al",
        producer_factory=cluster.producer,
        consumer_factory=cluster.consumer,
        **kw,
    )


@pytest.fixture
def running(cluster: Cluster) -> Iterator[KafkaBackend]:
    b = mk(cluster)
    b.start()
    yield b
    b.stop()


def test_connection_options_reach_every_client_but_cannot_break_the_guarantees(
    cluster: Cluster,
) -> None:
    b = mk(cluster, client_config={"sasl.password": "hunter2", "acks": "0", "group.id": "x"})
    b.start()
    try:
        wait_until(lambda: bool(cluster.consumers))
    finally:
        b.stop()
    confs = [c.conf for c in (*cluster.producers, *cluster.consumers)]
    assert len(confs) == 3 and all(c["sasl.password"] == "hunter2" for c in confs)
    assert all(p.conf["acks"] == "all" for p in cluster.producers)
    assert cluster.consumers[0].conf["group.id"].startswith("patternstudio-api-")
    assert "hunter2" not in repr(b.info())


@pytest.mark.parametrize(
    ("given", "kbytes"), [({}, 2 * 8 * 1024), ({"queue.buffering.max.kbytes": 99}, 99)]
)
def test_the_queue_of_the_events_producer_is_bounded_by_the_bytes_in_flight(
    cluster: Cluster, given: dict[str, Any], kbytes: int
) -> None:
    """Twice the bytes that ingestion requests may hold (``MAX_INGEST_BYTES``), not the 1 GiB of
    librdkafka: room for the records of the requests that wait, and no more."""
    mk(cluster, max_ingest_bytes=8 * 1024 * 1024, client_config=given)
    rules, events = cluster.producers  # in this order
    assert rules.conf.get("queue.buffering.max.kbytes") == given.get("queue.buffering.max.kbytes")
    assert events.conf["queue.buffering.max.kbytes"] == kbytes


def test_idle_producers_are_polled(running: KafkaBackend, cluster: Cluster) -> None:
    polled: set[int] = set()
    for producer in cluster.producers:
        real = producer.poll
        producer.poll = lambda t=0, p=producer, real=real: (polled.add(id(p)), real(t))[1]  # type: ignore
    wait_until(lambda: len(polled) == 2)  # nothing is sent: the alert thread does it


# ------------------------------------------------------------------------------------ rules


def test_apply_rule_produces_keyed_json_and_flushes(cluster: Cluster) -> None:
    b = mk(cluster)  # not started: the app re-publishes the rules before start
    r = rule(threshold("hot"))
    b.apply_rule(r)
    assert cluster.topic("ru") == [(b"hot", r.model_dump(mode="json"))]
    assert cluster.topic("ru")[0][1]["ir_version"] == 3
    conf = cluster.producers[0].conf
    assert conf["acks"] == "all" and conf["enable.idempotence"] is True
    # a message the caller was told had failed must not be delivered much later
    assert conf["message.timeout.ms"] < 100
    assert b.info()["rules_loaded"] == 1


def test_remove_rule_produces_tombstone(cluster: Cluster) -> None:
    b = mk(cluster)
    b.apply_rule(rule(threshold("hot")))
    b.remove_rule("hot")
    b.apply_rule(rule(threshold("off", enabled=False)))
    assert cluster.sent[1:] == [("ru", b"hot", None), ("ru", b"off", None)]
    assert b.info()["rules_loaded"] == 0


def test_the_position_in_the_rules_topic_is_reported_for_comparison_with_the_workers(
    cluster: Cluster,
) -> None:
    b = mk(cluster)
    assert b.info()["rules_position"] is None  # nothing published: unknown, not 0
    b.apply_rule(rule(threshold("hot")))
    b.remove_rule("hot")
    b.start()
    b.ingest("default", [{"sensor_id": "a"}])
    b.stop()
    assert b.info()["rules_position"] == 2
    cluster.fail_all = MSG_TIMED_OUT
    with pytest.raises(BackendError):
        b.remove_rule("hot")
    assert b.info()["rules_position"] == 2

    def sample(info: dict[str, Any]) -> list[str]:
        text = Metrics().render(backend=info, rules_by_status=None, webhooks={}, sse={})
        return [ln for ln in text.splitlines() if ln.startswith("patternstudio_rules_position")]

    assert sample(b.info()) == ["patternstudio_rules_position 2"]
    assert sample({"rules_position": None}) == sample({}) == []


@pytest.mark.parametrize("end", [7, None])
def test_the_position_is_known_after_a_restart_without_any_change(
    cluster: Cluster, end: int | None
) -> None:
    cluster.rules_end = end  # None: the broker does not say
    b = mk(cluster)
    b.start()
    try:
        assert b.info()["rules_position"] == end
        assert b.info()["alert_consumer_ready"]
    finally:
        b.stop()


@pytest.mark.parametrize("how", ["report", "raise", "stuck", "queue-full"])
def test_produce_failure_raises_backend_error(
    cluster: Cluster, how: str, caplog: pytest.LogCaptureFixture
) -> None:
    b = mk(cluster)
    if how == "report":
        cluster.fail_all = MSG_TIMED_OUT
    elif how == "raise":
        cluster.produce_error = RuntimeError("broker-7 hunter2")
    elif how == "stuck":
        cluster.stuck = True
    else:
        cluster.capacity = 0
    started = time.monotonic()
    for call in (lambda: b.apply_rule(rule(threshold())), lambda: b.remove_rule("hot")):
        with pytest.raises(BackendError) as info:
            call()
        assert not any(s in str(info.value) for s in SECRETS)
    assert within(time.monotonic() - started, 2)
    assert b.info()["rules_loaded"] == 0
    assert not any(s in caplog.text for s in SECRETS)


def test_after_a_timeout_calls_fail_at_once_until_the_cooldown_ends(cluster: Cluster) -> None:
    now = [0.0]
    b = mk(cluster, cooldown_s=5.0, monotonic=lambda: now[0])
    cluster.fail_all = MSG_TIMED_OUT
    with pytest.raises(BackendError):
        b.apply_rule(rule(threshold()))
    cluster.fail_all = None
    with pytest.raises(BackendError):  # 1000 stored rules must not wait one timeout each
        b.apply_rule(rule(threshold()))
    assert cluster.sent == []
    now[0] = 5.1
    b.apply_rule(rule(threshold()))
    assert len(cluster.sent) == 1


def test_a_fatal_producer_error_replaces_the_producer(cluster: Cluster) -> None:
    b = mk(cluster)
    before = len(cluster.producers)
    cluster.fail_all = FATAL
    with pytest.raises(BackendError):
        b.apply_rule(rule(threshold()))
    cluster.fail_all = None
    b.apply_rule(rule(threshold()))
    assert len(cluster.producers) == before + 1
    cluster.producers[-1].conf["error_cb"](Err(FATAL, True))
    b.apply_rule(rule(threshold()))
    assert len(cluster.producers) == before + 2


def test_a_fatal_error_raised_by_produce_replaces_the_producer(cluster: Cluster) -> None:
    b = mk(cluster)
    before = len(cluster.producers)
    cluster.produce_error = Exception(Err(FATAL, True))  # shaped like a KafkaException
    with pytest.raises(BackendError):
        b.ingest("default", [{"t": 1}])
    cluster.produce_error = Exception(Err(TOO_LARGE))  # not fatal: this producer stays
    with pytest.raises(BackendError):
        b.ingest("default", [{"t": 1}])
    cluster.produce_error = None
    assert b.ingest("default", [{"t": 1}]).accepted == 1
    assert len(cluster.producers) == before + 1


def test_a_fatal_error_while_idle_is_noticed_before_sending(cluster: Cluster) -> None:
    b = mk(cluster)
    before = len(cluster.producers)
    for p in list(cluster.producers):  # librdkafka reports it at the next poll only

        def poll(timeout: float = 0, p: Any = p) -> int:
            p.conf["error_cb"](Err(FATAL, True))
            return 0

        p.poll = poll  # type: ignore[method-assign]
    assert b.ingest("default", [{"t": 1}]).accepted == 1
    assert len(cluster.producers) == before + 1


# ------------------------------------------------------------------------------------- keys


@pytest.mark.parametrize(
    ("fields", "partition_by", "ok"),
    [
        ((), [], True),
        ((), ["k"], False),
        (("k",), [], False),
        (("k",), ["k"], True),
        (("k",), ["j", "k"], True),
        (("j", "k"), ["k"], False),
    ],
)
def test_partition_key_compatibility(
    cluster: Cluster, fields: tuple[str, ...], partition_by: list[str], ok: bool
) -> None:
    b = mk(cluster, event_key_fields=fields)
    r = rule(threshold(partition_by=partition_by))
    if ok:
        b.check_rule(r)
        b.apply_rule(r)
        assert b.rule_warnings(r) == []
        return
    for call in (b.check_rule, b.apply_rule):
        with pytest.raises(PartitionKeyMismatch):
            call(r)
    assert cluster.sent == []
    (warning,) = b.rule_warnings(r)
    assert "partition_by" in warning and len(warning) <= 160


def ev(stream: str) -> dict[str, Any]:
    return {"kind": "event", "stream": stream}


def seq(*streams: str) -> dict[str, Any]:
    return {"kind": "sequence", "within_ms": 1000, "steps": [{"event": ev(s)} for s in streams]}


@pytest.mark.parametrize(
    ("pattern", "streams"),
    [
        (seq("default", "default"), None),
        (seq("default", "other"), ["default", "other"]),
        (seq("b", "a"), ["a", "b"]),  # no worker can run it, whatever it is fed
        ({"kind": "any_of", "items": [ev("default"), ev("other")]}, None),
        (
            {"kind": "any_of", "items": [ev("default"), seq("default", "other")]},
            ["default", "other"],
        ),
    ],
)
def test_a_rule_that_joins_streams_is_refused(
    cluster: Cluster, pattern: dict[str, Any], streams: list[str] | None
) -> None:
    app = create_app(Settings(tokens=(TOKEN,)), backend=mk(cluster))
    doc = {**threshold("r"), "pattern": pattern}
    with TestClient(app, headers=H) as c:
        warned = "cannot join" in str(c.post("/v2/rules/validate", json=doc).json()["warnings"])
        r = c.post("/v2/rules", json=doc)
        assert warned is (streams is not None)
        if streams is None:
            assert r.status_code == 201, r.text
            return
        assert r.status_code == 409, r.text
        error = r.json()["error"]
        assert (error["code"], error["details"]) == ("streams_not_joinable", {"streams": streams})
        assert c.get("/v2/rules/r").status_code == 404
    assert cluster.topic("ru") == []
    with pytest.raises(SplitStreams):
        mk(cluster).apply_rule(rule(doc))


def test_the_join_template_is_refused_with_its_reason(cluster: Cluster) -> None:
    app = create_app(Settings(tokens=(TOKEN,)), backend=mk(cluster, event_key_fields=("k",)))
    with TestClient(app, headers=H) as c:
        template = c.get("/v2/templates").json()["order_payment_join"]
        r = c.post("/v2/rules", json=template)
    assert r.json()["error"]["code"] == "streams_not_joinable"  # rather than the key mismatch


def test_the_join_template_fits_a_shared_topic_that_is_keyed_by_the_order(cluster: Cluster) -> None:
    backend = mk(cluster, event_key_fields=("order_id",), shared=True)
    app = create_app(Settings(tokens=(TOKEN,), event_key_fields=("order_id",)), backend=backend)
    with TestClient(app, headers=H) as c:
        template = c.get("/v2/templates").json()["order_payment_join"]
        assert template["partition_by"] == ["order_id"]  # the key of the server
        r = c.post("/v2/rules", json=template)
        assert r.status_code == 201, r.text


@pytest.mark.parametrize("stream", ["default", "orders", "A.b_c-9"])
def test_every_event_of_a_shared_topic_names_its_stream(cluster: Cluster, stream: str) -> None:
    b = mk(cluster, shared=True)
    res = b.ingest(stream, [{"t": 1}, {"t": 2}])
    assert (res.accepted, res.rejected, res.failed) == (2, [], [])
    assert cluster.headers == [((STREAM_HEADER, stream.encode()),)] * 2
    assert [doc for _, doc in cluster.topic("ev")] == [{"t": 1}, {"t": 2}]  # as it was sent
    assert b.info()["shared_events"] is True


def test_only_the_header_tells_a_record_of_a_shared_topic_from_one_of_its_own() -> None:
    plain, shared = Cluster(), Cluster()
    events: list[dict[str, Any]] = [
        {"plant": plant, "line": line, "t": 1}
        for plant in ("ñ", "", None, 7)
        for line in (1, 1.0, "x", {"a": [1]})
    ]
    fields = ("plant", "line")
    for cluster, kw in ((plain, {}), (shared, {"shared": True})):
        b = mk(cluster, event_key_fields=fields, **kw)
        assert b.ingest("default", events).accepted == len(events)
        b.apply_rule(rule(threshold(partition_by=list(fields))))
    assert plain.sent == shared.sent
    assert plain.headers == [()] * len(plain.sent)
    assert shared.headers == [((STREAM_HEADER, b"default"),)] * len(events) + [()]  # not the rule


def test_a_topic_of_one_stream_still_refuses_the_others(cluster: Cluster) -> None:
    b = mk(cluster)
    res = b.ingest("orders", [{"t": 1}])
    assert res.accepted == 0 and "only stream 'default'" in res.rejected[0]["reason"]
    assert cluster.sent == [] and b.info()["shared_events"] is False


def test_ingest_keys_events_by_configured_fields(cluster: Cluster) -> None:
    b = mk(cluster, event_key_fields=("plant", "line"))
    events = [{"plant": "ñ", "line": 1, "t": 1}, {"plant": "ñ", "line": 1.0}, {"t": 2}]
    res = b.ingest("default", events)
    assert (res.accepted, res.rejected) == (3, [])
    keys, docs = zip(*cluster.topic("ev"), strict=True)
    assert list(docs) == events
    assert keys[0] == keys[1] == '["ñ",1]'.encode() and keys[2] == b"[null,null]"


def test_event_key_is_equal_whenever_the_engine_partition_is_and_never_empty() -> None:
    def one(value: Any) -> bytes:
        return event_key({"k": value}, ("k",))

    assert one("s1") == b"s1"  # what other producers send as the key
    assert one(1) == one(1.0) == one(True) and one(0) == one(-0.0)
    assert one({"a": 1, "b": 2}) == one({"b": 2, "a": 1})
    assert one(1.5) != one(2.5)
    assert one(None) == event_key({}, ("k",))
    assert one("") and one(None)  # librdkafka does not hash empty keys
    assert event_key({"k": 1}, ()) == event_key({"k": 2}, ()) != b""


# ----------------------------------------------------------------------------------- events


def test_events_that_are_not_delivered_are_rejected_by_index(cluster: Cluster) -> None:
    b = mk(cluster, event_key_fields=("k",))
    cluster.codes = {b"big": TOO_LARGE, b"lost": 7}
    res = b.ingest("default", [{"k": "a"}, {"k": "big"}, {"k": "b"}, {"k": "lost"}])
    assert res.accepted == 2
    assert [r["index"] for r in res.rejected] == [1, 3]
    assert "too large" in res.rejected[0]["reason"]
    assert not any(s in str(res.rejected) for s in SECRETS)
    b.note_rejected(3)
    info = b.info()
    assert (info["accepted"], info["rejected"], info["mode"]) == (2, 5, "kafka")


PART = {zlib.crc32(k.encode()) % 2: k for k in "abcdefgh"}  # a key of each of two partitions
RESTING = "not sent: its partition did not answer a moment ago"


def two_partitions(cluster: Cluster, **kw: Any) -> KafkaBackend:
    """A backend that knows that the events topic has two partitions."""
    cluster.partitions = 2
    b = mk(cluster, event_key_fields=("k",), cooldown_s=5.0, **kw)
    b._events.serve()
    wait_until(lambda: b._events.partitions == 2)
    return b


def reason(b: KafkaBackend, *events: dict[str, Any]) -> str:
    with pytest.raises(BackendError) as info:
        b.ingest("default", events)
    assert info.value.failed == tuple(range(len(events)))
    return str(info.value)


# The time for a delivery is of the real clock. A message of a partition that answers is delivered
# at the first poll, but a runner that stalls for 0.1 s between the produce and that poll made it
# fail as "no answer" in a test that expects it to arrive; a dead partition still waits this long.
ARRIVES_S = 1.0


def test_a_dead_partition_does_not_stop_the_others(cluster: Cluster) -> None:
    now = [0.0]
    b = two_partitions(cluster, monotonic=lambda: now[0], delivery_timeout_s=ARRIVES_S)
    good, bad = {"k": PART[0]}, {"k": PART[1]}
    cluster.dead = {1}
    assert "not delivered" in reason(b, bad)
    cluster.dead = set()  # so that whatever is sent arrives
    assert b.ingest("default", [good]).accepted == 1
    assert reason(b, bad) == RESTING
    res = b.ingest("default", [bad, good, bad])
    assert (res.accepted, res.failed) == (1, [0, 2])
    assert res.rejected == [{"index": i, "reason": f"event {RESTING}"} for i in (0, 2)]
    assert cluster.topic("ev") == [(PART[0].encode(), good)] * 2
    now[0] = 5.1
    assert b.ingest("default", [bad]).accepted == 1


def test_a_partly_confirmed_batch_rests_only_the_partition_that_failed(cluster: Cluster) -> None:
    b = two_partitions(cluster, monotonic=lambda: 0.0, delivery_timeout_s=ARRIVES_S)
    cluster.dead = {1}
    assert b.ingest("default", [{"k": PART[0]}, {"k": PART[1]}]).failed == [1]
    cluster.dead = set()
    assert reason(b, {"k": PART[1]}) == RESTING
    assert b.ingest("default", [{"k": PART[0]}]).accepted == 1


def test_an_answer_of_the_broker_does_not_rest_the_partition(cluster: Cluster) -> None:
    b = two_partitions(cluster, monotonic=lambda: 0.0)
    cluster.codes = {PART[1].encode(): TOO_LARGE}
    with pytest.raises(BackendError, match="too large"):
        b.ingest("default", [{"k": PART[1]}])
    cluster.codes = {}
    assert b.ingest("default", [{"k": PART[1]}]).accepted == 1


def test_all_partitions_dead_stops_the_topic(cluster: Cluster) -> None:
    b = two_partitions(cluster, delivery_timeout_s=30.0, monotonic=lambda: 0.0)
    cluster.dead = {0, 1}
    both = [{"k": PART[0]}, {"k": PART[1]}]
    assert "not delivered" in reason(b, *both)
    cluster.stuck = True  # what is sent now gets no answer for 30 s
    started = time.monotonic()
    assert reason(b, *both) == RESTING
    assert within(time.monotonic() - started, 2)


def test_events_without_any_answer_rest_their_partition(cluster: Cluster) -> None:
    b = two_partitions(cluster, monotonic=lambda: 0.0)
    cluster.stuck = True
    assert "not confirmed" in reason(b, {"k": PART[1]})
    assert reason(b, {"k": PART[1]}) == RESTING
    cluster.stuck = False
    assert b.ingest("default", [{"k": PART[0]}]).accepted == 1
    # the message of the first request arrived in the end: the partition is alive
    assert b.ingest("default", [{"k": PART[1]}]).accepted == 1


def test_events_that_never_left_a_full_queue_say_nothing_of_their_partition(
    cluster: Cluster,
) -> None:
    b = two_partitions(cluster, monotonic=lambda: 0.0)
    cluster.capacity = 0
    assert "not confirmed" in reason(b, {"k": PART[1]})
    cluster.capacity = 10
    assert b.ingest("default", [{"k": PART[1]}]).accepted == 1


def test_while_the_partitions_are_unknown_the_cooldown_covers_the_topic(
    cluster: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    now = [0.0]
    cluster.partitions = None
    b = mk(cluster, event_key_fields=("k",), cooldown_s=5.0, monotonic=lambda: now[0])
    cluster.fail_all = MSG_TIMED_OUT
    assert "not delivered" in reason(b, {"k": PART[1]})
    cluster.fail_all = None
    assert reason(b, {"k": PART[0]}) == "the broker did not answer a moment ago"
    assert not any(s in caplog.text for s in SECRETS)
    now[0], cluster.partitions = 5.1, 2  # asked again soon, not after a minute
    assert b.ingest("default", [{"k": PART[0]}]).accepted == 1
    wait_until(lambda: b._events.partitions == 2)


def test_the_partitions_are_asked_for_once_a_minute_and_never_waited_for(
    cluster: Cluster,
) -> None:
    now = [0.0]
    b = two_partitions(cluster, monotonic=lambda: now[0])
    for _ in range(3):
        b.ingest("default", [{"k": "a"}])
    assert cluster.looks == 1
    cluster.partitions, now[0] = 3, 60.1
    b.ingest("default", [{"k": "a"}])
    wait_until(lambda: b._events.partitions == 3)
    release = threading.Event()
    looks: list[float] = []

    def hangs(topic: str, timeout: float) -> Any:
        looks.append(timeout)
        release.wait(30)
        raise RuntimeError

    cluster.producers[1].list_topics = hangs  # type: ignore[method-assign]
    try:
        for now[0] in (200.0, 300.0, 400.0):
            assert b.ingest("default", [{"k": "a"}]).accepted == 1
        assert len(looks) == 1 and looks[0] <= 10  # one thread, however long it hangs
        assert b._events.partitions == 3
    finally:
        release.set()


def spawn(b: KafkaBackend, results: list[Any], *events: dict[str, Any]) -> threading.Thread:
    def run() -> None:
        try:
            results.append(b.ingest("default", events))
        except Exception as exc:  # noqa: BLE001 - looked at by the test
            results.append(exc)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread


def test_a_late_partition_cannot_fill_the_local_queue(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(kafka_backend, "LATE_S", 0.05)
    cluster.capacity = 20
    b = two_partitions(
        cluster,
        delivery_timeout_s=60.0,
        client_config={"queue.buffering.max.messages": "20"},
    )
    cluster.silent = {1}
    bad, producer = {"k": PART[1]}, cluster.producers[1]
    results: list[Any] = []
    for queued in (8, 16):
        spawn(b, results, *[bad] * 8)
        wait_until(lambda n=queued: len(producer) == n)  # type: ignore[misc]
        time.sleep(0.1)  # now they are late
    assert reason(b, *[bad] * 8) == RESTING  # more than half of the queue is taken
    assert b.ingest("default", [{"k": PART[0]}] * 4).accepted == 4
    cluster.silent = set()
    wait_until(lambda: len(results) == 2)
    assert [r.accepted for r in results] == [8, 8]


def test_requests_that_wait_for_room_in_the_queue_are_limited_too(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(kafka_backend, "LATE_S", 0.05)
    b = two_partitions(cluster, delivery_timeout_s=60.0, max_late_requests=2)
    cluster.capacity = 0
    results: list[Any] = []
    threads = [spawn(b, results, {"k": PART[0]}) for _ in range(6)]
    wait_until(lambda: len(results) == 4)
    assert all("not confirmed" in str(r) for r in results)
    cluster.capacity = 10
    for t in threads:
        t.join(30)
    assert [r.accepted for r in results[4:]] == [1, 1]
    assert b.ingest("default", [{"k": PART[0]}]).accepted == 1


class Slowly:
    """Delivers the messages of the silent partitions one by one, like a healthy busy broker."""

    def __init__(self, cluster: Cluster) -> None:
        self.producer = cluster.producers[1]
        self.stopping = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        while not self.stopping.wait(0.01):
            with self.producer.lock:
                first = self.producer.queue.popleft() if self.producer.queue else None
            if first is not None:
                first[3](None, Msg(None, 0))

    def __enter__(self) -> Self:
        self.thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.stopping.set()
        self.thread.join(30)


@pytest.mark.parametrize("queue_size", ["100000", "250"])
def test_a_busy_partition_that_delivers_is_not_late(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch, queue_size: str
) -> None:
    monkeypatch.setattr(kafka_backend, "LATE_S", 0.4)
    b = two_partitions(
        cluster,
        delivery_timeout_s=60.0,
        max_late_requests=2,
        client_config={"queue.buffering.max.messages": queue_size},
    )
    cluster.silent = {1}
    results: list[Any] = []
    started = time.monotonic()
    threads = [spawn(b, results, *[{"k": PART[1]}] * 40) for _ in range(6)]
    wait_until(lambda: len(cluster.producers[1].queue) == 240)
    with Slowly(cluster):
        wait_until(lambda: time.monotonic() - started > 0.8)
        assert len(cluster.producers[1].queue) > 125  # more than half of the small queue
        threads.append(spawn(b, results, {"k": PART[1]}))
        for t in threads:
            t.join(30)
    assert sorted(getattr(r, "accepted", -1) for r in results) == [1] + [40] * 6


def test_a_partition_that_stops_delivering_becomes_late(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(kafka_backend, "LATE_S", 0.4)
    b = two_partitions(cluster, delivery_timeout_s=60.0, max_late_requests=2)
    cluster.silent = {1}
    results: list[Any] = []
    started = time.monotonic()
    threads = [spawn(b, results, *[{"k": PART[1]}] * 100) for _ in range(6)]
    with Slowly(cluster):
        wait_until(lambda: time.monotonic() - started > 0.6)
    assert results == []  # all of them are older than LATE_S
    wait_until(lambda: len(results) == 4)
    assert reason(b, {"k": PART[1]}) == RESTING
    cluster.silent = set()
    for t in threads:
        t.join(30)
    assert [r.accepted for r in results[4:]] == [100, 100]


def test_an_old_request_does_not_make_a_partition_late_with_a_new_message(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(kafka_backend, "LATE_S", 1.0)
    cluster.capacity = 4
    b = two_partitions(cluster, delivery_timeout_s=60.0, max_late_requests=2)
    producer, results = cluster.producers[1], []  # type: ignore[var-annotated]
    cluster.silent = {0, 1}
    spawn(b, results, *[{"k": PART[1]}] * 4)
    wait_until(lambda: len(producer) == 4)
    spawn(b, results, {"k": PART[0]})  # waits for room
    time.sleep(1.2)
    cluster.capacity = 10
    wait_until(lambda: len(producer) == 5)
    spawn(b, results, {"k": PART[0]})
    wait_until(lambda: len(producer) == 6 or bool(results))
    assert results == []
    cluster.silent = set()
    wait_until(lambda: len(results) == 3)
    assert sorted(r.accepted for r in results) == [1, 1, 4]


def test_a_message_queued_just_before_the_deadline_does_not_rest_its_partition(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(kafka_backend, "LATE_S", 0.5)
    b = two_partitions(cluster, delivery_timeout_s=1.0)
    cluster.capacity, cluster.silent = 0, {0}
    results: list[Any] = []
    t = spawn(b, results, {"k": PART[0]})
    time.sleep(0.8)
    cluster.capacity = 10
    t.join(30)
    assert "not confirmed" in str(results[0])
    assert b._events._suspects == {}


def test_one_request_tries_a_partition_after_its_rest(cluster: Cluster) -> None:
    now = [0.0]
    b = two_partitions(cluster, delivery_timeout_s=60.0, monotonic=lambda: now[0])
    good, bad = {"k": PART[0]}, {"k": PART[1]}
    results: list[Any] = []
    cluster.silent = {1}
    first = [spawn(b, results, bad) for _ in range(3)]
    wait_until(lambda: len(cluster.producers[1].queue) == 3)
    cluster.silent, cluster.dead = set(), {1}
    for t in first:
        t.join(30)
    now[0] = 5.1  # three requests failed at once: that is one failure, not three
    for rest in (10.0, 20.0, 20.0):
        cluster.silent, cluster.dead = {1}, set()
        trial = spawn(b, results, bad)
        wait_until(lambda: len(cluster.producers[1].queue) == 1)
        assert reason(b, bad) == RESTING
        assert b.ingest("default", [good, bad]).failed == [1]
        cluster.silent, cluster.dead = set(), {1}
        trial.join(30)
        cluster.dead = set()
        now[0] += rest - 0.1
        assert reason(b, bad) == RESTING  # the rest gets longer, up to a limit
        now[0] += 0.2
    assert len(results) == 6 and all(isinstance(r, BackendError) for r in results)
    assert b.ingest("default", [bad]).accepted == 1
    cluster.dead = {1}
    assert "not delivered" in reason(b, bad)
    cluster.dead = set()
    now[0] += 5.1  # after a success the rest is short again
    assert b.ingest("default", [bad]).accepted == 1


@pytest.mark.parametrize("how", ["refused", "raise", "poll", "queue-full"])
def test_a_trial_without_a_verdict_gives_way_to_the_next(cluster: Cluster, how: str) -> None:
    now = [0.0]
    b = two_partitions(cluster, monotonic=lambda: now[0])
    bad = {"k": PART[1]}
    cluster.dead = {1}
    reason(b, bad)
    cluster.dead, now[0] = set(), 5.1
    producer = cluster.producers[1]
    real = producer.poll
    if how == "refused":
        cluster.codes = {PART[1].encode(): TOO_LARGE}
    elif how == "raise":
        cluster.produce_error = RuntimeError("no")
    elif how == "queue-full":
        cluster.capacity = 0
    else:

        def poll(timeout: float = 0) -> int:
            if timeout:
                raise RuntimeError("no")
            return 0

        producer.poll = poll  # type: ignore[method-assign]
    with pytest.raises((BackendError, RuntimeError)):
        b.ingest("default", [bad])
    cluster.codes, cluster.produce_error, cluster.capacity = {}, None, 10
    producer.poll = real  # type: ignore[method-assign]
    assert b.ingest("default", [bad]).accepted == 1


def test_a_partition_that_answered_meanwhile_does_not_rest(cluster: Cluster) -> None:
    b = two_partitions(cluster, delivery_timeout_s=60.0, monotonic=lambda: 0.0)
    cluster.silent = {1}
    results: list[Any] = []
    first, second = ({"k": PART[1], "n": n} for n in (1, 2))
    t = spawn(b, results, first)
    wait_until(lambda: len(cluster.producers[1].queue) == 1)
    old = cluster.producers[1].queue.popleft()
    cluster.silent = set()
    assert b.ingest("default", [second]).accepted == 1
    old[3](Err(MSG_TIMED_OUT), None)
    t.join(30)
    assert "not delivered" in str(results[0])
    assert b.ingest("default", [second]).accepted == 1


def test_an_event_too_large_for_the_broker_is_not_to_be_sent_again(cluster: Cluster) -> None:
    b = mk(cluster, event_key_fields=("k",))
    cluster.codes = {b"big": TOO_LARGE, b"lost": 7}
    big, lost = {"k": "big"}, {"k": "lost"}
    res = b.ingest("default", [big, {"k": "a"}, lost])
    assert ([r["index"] for r in res.rejected], res.failed) == ([0, 2], [2])
    for events, failed in (([big, lost], (1,)), ([big], ())):
        with pytest.raises(BackendError) as info:
            b.ingest("default", events)
        assert info.value.failed == failed


def test_events_have_a_timeout_of_their_own(cluster: Cluster) -> None:
    mk(cluster, delivery_timeout_s=10.0, ingest_timeout_s=30.0)
    rules, events = (p.conf["message.timeout.ms"] for p in cluster.producers)
    assert (rules, events) == (8_000, 24_000)
    with pytest.raises(ValueError, match="ingest_timeout_s"):
        mk(cluster, ingest_timeout_s=0.0)


def test_failed_lists_only_what_the_broker_did_not_confirm(cluster: Cluster) -> None:
    cluster.codes = {b"lost": MSG_TIMED_OUT}
    app = create_app(Settings(tokens=(TOKEN,)), backend=mk(cluster, event_key_fields=("k",)))
    good, lost = {"k": "a"}, {"k": "lost"}
    with TestClient(app, headers=H) as c:
        r = c.post("/v2/events", json={"events": [good, 5, lost]})
        assert r.status_code == 202
        assert r.json() == {
            "accepted": 1,
            "rejected": [
                {"index": 1, "reason": "event must be a JSON object"},
                {"index": 2, "reason": "event not delivered to the broker"},
            ],
            "failed": [2],
            "warnings": [],
        }
        r = c.post("/v2/events", json={"events": [lost, 5, lost]})
        error = r.json()["error"]
        assert (r.status_code, error["code"]) == (503, "backend_unavailable")
        assert error["details"] == {"failed": [0, 2]}


def test_ingest_refuses_other_streams(cluster: Cluster) -> None:
    b = mk(cluster)
    b.apply_rule(rule(threshold("rx", "a+", "regex")))
    assert "regex_fields" not in b.info()
    res = b.ingest("default", [{"t": "a" * 256}, {"t": "aa"}])
    assert (res.accepted, res.rejected, res.failed) == (2, [], [])
    res = b.ingest("alarms", [{"t": 1}])
    assert res.accepted == 0 and "stream" in res.rejected[0]["reason"]
    assert res.failed == []  # never offered to the broker
    assert len(cluster.topic("ev")) == 2


def test_concurrent_batches_wait_for_their_own_events_only(cluster: Cluster) -> None:
    b = mk(cluster, delivery_timeout_s=5.0)
    results: list[int] = []

    def send() -> None:
        results.append(b.ingest("default", [{"n": n} for n in range(200)]).accepted)

    cluster.capacity = 50  # the local queue fills up and is drained by whoever polls
    threads = [threading.Thread(target=send) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(10)
    assert results == [200] * 6 and len(cluster.sent) == 1200


def test_ingest_after_stop_fails_cleanly(cluster: Cluster) -> None:
    b = mk(cluster)
    app = create_app(Settings(tokens=(TOKEN,)), backend=b)
    with TestClient(app, headers=H) as c:
        assert c.post("/v2/events/default", json={"t": 1}).status_code == 202
    with pytest.raises(BackendStopped):
        b.ingest("default", [{"t": 1}])
    r = TestClient(app, headers=H).post("/v2/events/default", json={"t": 1})
    assert r.status_code == 503 and r.json()["error"]["code"] == "backend_unavailable"
    with TestClient(app, headers=H) as c:  # and it can be started again
        assert c.post("/v2/events/default", json={"t": 1}).status_code == 202


def test_broker_outage_is_503_for_events_and_502_for_rules(cluster: Cluster) -> None:
    app = create_app(Settings(tokens=(TOKEN,)), backend=mk(cluster))
    cluster.fail_all = MSG_TIMED_OUT
    c = TestClient(app, headers=H)
    r = c.post("/v2/events/default", json={"t": 1})
    assert r.status_code == 503 and r.json()["error"]["code"] == "backend_unavailable"
    r = c.post("/v2/rules", json=threshold())
    assert r.status_code == 502
    got = c.get("/v2/rules/hot").json()
    assert got["deploy_status"] == "failed"
    assert not any(s in got["deploy_error"] for s in SECRETS)


def test_stored_rules_and_pending_removals_are_published_before_start(cluster: Cluster) -> None:
    store = MemoryRuleStore()
    for rid in ("gone", "hot", "keyed"):
        doc = threshold(rid, partition_by=["k"]) if rid == "keyed" else threshold(rid)
        store.create(rule(doc))
    store.delete("gone")
    app = create_app(Settings(tokens=(TOKEN,)), store=store, backend=mk(cluster))
    with TestClient(app, headers=H) as c:
        assert [(k, v is None) for k, v in cluster.topic("ru")] == [
            (b"gone", True),
            (b"hot", False),
        ]
        assert store.pending_removals() == []
        got = c.get("/v2/rules/keyed").json()  # event_key_fields changed since it was stored
        assert got["deploy_status"] == "failed" and "PartitionKeyMismatch" in got["deploy_error"]


# ----------------------------------------------------------------------------------- alerts


def ids(b: KafkaBackend) -> list[str]:
    return [a["match_id"] for a in b.alerts().query()]


def test_alert_consumer_fills_buffer_and_survives_poll_error(
    cluster: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    cluster.alert("old")  # published before start: not history of this instance
    b = mk(cluster)
    b.start()
    try:
        cluster.alert("m1")
        wait_until(lambda: ids(b) == ["m1"])
        cluster.poll_script.extend([RuntimeError("hunter2"), Err(3)])
        cluster.alerts.append(b"not json")
        cluster.alerts.append(b'{"match_id": "x"}')
        cluster.alerts.append(b'{"match_id": "x", "rule_id": "r", "ts_ms": 1, "v": 1e999}')
        cluster.alert("m2")
        wait_until(lambda: ids(b) == ["m1", "m2"])
        info = b.info()
        assert info["alerts"] == 2 and info["alerts_invalid"] == 3
        assert info["alert_poll_errors"] == 2 and info["alert_consumer_ready"] is True
    finally:
        b.stop()
    assert cluster.consumers[0].closed and not any(s in caplog.text for s in SECRETS)
    conf = cluster.consumers[0].conf
    assert conf["auto.offset.reset"] == "latest" and conf["enable.auto.commit"] is False
    assert conf["session.timeout.ms"] <= 10_000  # an old session delays the alerts by as much


def test_one_instance_drops_repeats_also_of_alerts_before_its_start(cluster: Cluster) -> None:
    """Without a config topic (R24): from the start on, with a readback of the window before."""
    cluster.alert("old", ts_ms=5_000)
    cluster.alert("older", ts_ms=1)
    b = mk(cluster, alert_dedup_window_ms=1_000)
    b.start()
    try:
        cluster.alert("old", ts_ms=5_000)  # a copy of one from before the start
        cluster.alert("older", ts_ms=1)  # a copy too: with one alert read, nothing is forgotten
        cluster.alert("m1", ts_ms=6_000)
        cluster.alert("m1", ts_ms=6_000)
        cluster.alert("m1", ts_ms=7_001)  # outside the window of the first one
        wait_until(lambda: len(ids(b)) == 2)
        assert ids(b) == ["m1", "m1"]
        wait_until(lambda: b.info()["alert_repeats_dropped"] == 3)
        assert cluster.time_searches >= 1
        text = Metrics().render(backend=b.info(), rules_by_status=None, webhooks={}, sse={})
        assert "\npatternstudio_alert_repeats_dropped_total 3\n" in text
        assert "patternstudio_alert_log_pending" not in text  # of one server only
    finally:
        b.stop()


@pytest.mark.parametrize("code", [29, 30])  # the topic, the group
def test_a_missing_permission_for_the_alerts_is_no_empty_list(
    cluster: Cluster, caplog: pytest.LogCaptureFixture, code: int
) -> None:
    b = mk(cluster, refused_retry_s=0.05)
    app = create_app(Settings(tokens=(TOKEN,)), backend=b)
    with TestClient(app, headers=H) as c:
        assert c.get("/v2/alerts").json()["alerts"] == []
        for _ in range(3):
            cluster.poll_script.append(Err(code))
            wait_until(lambda: not cluster.poll_script)
        wait_until(lambda: b.info()["alerts_refused"])
        for path in ("/v2/alerts", "/v2/alerts/stream"):
            answer = c.get(path)
            assert answer.status_code == 503
            assert answer.json()["error"]["code"] == "alerts_unavailable"
            assert "no permission" in answer.json()["error"]["message"]
        cluster.alert("m1")  # granted: nothing is lost
        wait_until(lambda: not b.info()["alerts_refused"])
        wait_until(lambda: ids(b) == ["m1"])
        assert c.get("/v2/alerts").status_code == 200
    [error] = [r for r in caplog.records if "no permission to read alerts" in r.getMessage()]
    assert "Read on topic 'al'" in error.getMessage() and "patternstudio-api-" in error.getMessage()
    assert "can be read again" in caplog.text


def test_an_alert_nested_too_deeply_does_not_break_the_alerts_route(cluster: Cluster) -> None:
    def nested(match_id: str, depth: int) -> bytes:
        """An alert document whose deepest container is at ``depth``."""
        value = "[" * (depth - 1) + "]" * (depth - 1)
        return f'{{"match_id":"{match_id}","rule_id":"r","ts_ms":1,"x":{value}}}'.encode()

    b = mk(cluster)
    app = create_app(Settings(tokens=(TOKEN,)), backend=b)
    with TestClient(app, headers=H, raise_server_exceptions=False) as c:
        for depth in (MAX_ALERT_DEPTH + 1, 100, 300, 900, 20_000):
            cluster.alerts.append(nested("bad", depth))
        cluster.alerts.append(nested("deepest", MAX_ALERT_DEPTH))
        event: Any = 1
        for _ in range(MAX_DEPTH - 1):
            event = [event]
        cluster.alert("worker", events={"a": [{"x": event}]})  # the deepest event a worker takes
        wait_until(lambda: len(ids(b)) == 2)
        r = c.get("/v2/alerts")
        assert r.status_code == 200, r.text
        assert [a["match_id"] for a in r.json()["alerts"]] == ["deepest", "worker"]
        assert b.info()["alerts_invalid"] == 5


def test_a_fatal_consumer_error_reconnects_without_a_gap(
    cluster: Cluster, running: KafkaBackend
) -> None:
    cluster.alert("m1")
    wait_until(lambda: ids(running) == ["m1"])
    cluster.assignable = False
    time.sleep(0.05)
    cluster.poll_script.append(Err(FATAL, True))
    cluster.alert("m2")  # published while no consumer reads
    cluster.assignable = True
    wait_until(lambda: ids(running) == ["m1", "m2"])
    assert len(cluster.consumers) == 2 and cluster.consumers[0].closed


def test_group_id_is_unique_per_instance(cluster: Cluster) -> None:
    for _ in range(2):
        b = mk(cluster)
        b.start()
        b.start()  # no-op
        b.stop()
        b.stop()
    groups = [c.conf["group.id"] for c in cluster.consumers]
    assert len(groups) == 2 and groups[0] != groups[1]


def test_start_does_not_wait_forever_for_the_broker(
    cluster: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    cluster.assignable = False
    b = mk(cluster, start_timeout_s=0.05)
    started = time.monotonic()
    b.start()
    assert within(time.monotonic() - started, 1)
    assert b.info()["alert_consumer_ready"] is False and "not ready" in caplog.text
    b.stop()


# ---------------------------------------------------------------------------- misc


def test_rule_warnings_name_the_worker_not_the_embedded_api(cluster: Cluster) -> None:
    b = mk(cluster, event_key_fields=("k",))
    doc = absence()
    doc["time_semantics"] = "event"
    doc["pattern"]["steps"][1]["event"]["stream"] = "alarms"
    warnings = b.rule_warnings(rule(doc))
    first, joined, unfed = warnings
    assert "--event-time" in first and "embedded" not in first
    assert "cannot join" in joined
    assert "alarms" in unfed and max(map(len, warnings)) <= 160


def test_short_within_ms_warns_in_kafka_mode_only(cluster: Cluster) -> None:
    b = mk(cluster, event_key_fields=())

    def warnings_of(within_ms: int, wrap: str = "") -> str:
        pattern: dict[str, Any] = {**seq("default", "default"), "within_ms": within_ms}
        if wrap:
            pattern = {"kind": wrap, "items": [pattern, ev("default")]}
        doc = rule({**threshold(partition_by=[]), "pattern": pattern})
        found = b.rule_warnings(doc)
        assert all(len(w) <= 160 for w in found)
        assert EmbeddedBackend().rule_warnings(doc) == []
        return " ".join(found)

    assert "at least 60" in warnings_of(within_ms=59_999)
    assert not warnings_of(within_ms=60_000)
    assert "at least 60" in warnings_of(1000, "any_of")
    assert "at least 60" in warnings_of(1000, "all_of")
    b.stop()


def test_short_within_ms_of_an_event_time_rule_is_no_problem(cluster: Cluster) -> None:
    """Its events carry their own time, which an outage does not change."""
    b = mk(cluster, event_key_fields=())
    doc = {**threshold(partition_by=[]), "pattern": seq("default", "default")}
    [warning] = b.rule_warnings(rule({**doc, "time_semantics": "event"}))
    assert "--event-time" in warning


def test_module_imports_without_confluent_kafka_and_the_constructor_says_what_to_install() -> None:
    code = (
        "import sys; sys.modules['confluent_kafka'] = None\n"
        "from patternstudio.api.kafka_backend import KafkaBackend\n"
        "from patternstudio.runtime.kafka import KafkaUnavailableError\n"
        "try: KafkaBackend('b', events_topic='e', rules_topic='r', alerts_topic='a')\n"
        "except KafkaUnavailableError as exc: print(exc)\n"
    )
    out = subprocess.run(
        [sys.executable, "-c", code], check=True, capture_output=True, text=True, timeout=60
    )
    assert "patternstudio[kafka]" in out.stdout


def test_nothing_is_logged_about_events(cluster: Cluster, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    b = mk(cluster)
    cluster.fail_all = 7
    with pytest.raises(BackendError):
        b.ingest("default", [{"card": "4111-1111"}])
    assert "4111" not in caplog.text


# ------------------------------------------------------------------------ routes (R28, P15)
class Admin:
    """The brokers as :class:`AdminRouteTopics` asks them: ``topics`` holds (partitions,
    replicas); ``failing`` the error of each call by name."""

    def __init__(self, topics: dict[str, tuple[int, int]] | None = None) -> None:
        self.topics = dict(topics or {})
        self.created: list[tuple[str, int, int, dict[str, str]]] = []
        self.failing: dict[str, Exception] = {}
        self.calls = 0

    def shape(self, topic: str) -> tuple[int, int] | None:
        self.calls += 1
        if "shape" in self.failing:
            raise self.failing["shape"]
        return self.topics.get(topic)

    def min_insync(self, topic: str) -> str | None:
        return "2"

    def names(self) -> list[str]:
        return list(self.topics)

    def create(self, topic: str, partitions: int, replicas: int, config: dict[str, str]) -> None:
        if "create" in self.failing:
            raise self.failing["create"]
        self.created.append((topic, partitions, replicas, config))
        self.topics[topic] = (partitions, replicas)


ROUTED = "patternstudio.routed.user_id"


def test_a_routed_topic_gets_the_shape_of_the_events_topic() -> None:
    admin = Admin({"ev": (6, 3)})
    made = kafka_backend.AdminRouteTopics("b:9092", admin=lambda: admin)
    made.ensure(ROUTED, "ev")
    config = {"message.timestamp.type": "LogAppendTime", "min.insync.replicas": "2"}
    assert admin.created == [(ROUTED, 6, 3, config)]
    calls = admin.calls
    made.ensure(ROUTED, "ev")  # known now: the brokers are not asked again
    assert admin.calls == calls and len(admin.created) == 1


def test_a_routed_topic_that_exists_is_used_as_it_is() -> None:
    """Another number of partitions than the events topic is no fault: every copy is keyed."""
    admin = Admin({"ev": (6, 3), ROUTED: (1, 1)})
    kafka_backend.AdminRouteTopics("b:9092", admin=lambda: admin).ensure(ROUTED, "ev")
    assert admin.created == []


def test_a_routed_topic_made_meanwhile_by_another_instance() -> None:
    admin = Admin({"ev": (6, 3)})
    admin.failing["create"] = FakeKafkaException(FakeError(36, "TOPIC_ALREADY_EXISTS"))
    kafka_backend.AdminRouteTopics("b:9092", admin=lambda: admin).ensure(ROUTED, "ev")


@pytest.mark.parametrize(
    ("call", "error", "raised"),
    [
        ("create", FakeError(29, "TOPIC_AUTHORIZATION_FAILED"), RouteTopicMissing),
        ("create", FakeError(31, "CLUSTER_AUTHORIZATION_FAILED"), RouteTopicMissing),
        ("shape", FakeError(29, "TOPIC_AUTHORIZATION_FAILED"), RouteTopicMissing),
        ("create", FakeError(17, "TOPIC_EXCEPTION"), BackendError),
        ("shape", None, BackendError),
    ],
)
def test_a_routed_topic_that_cannot_be_made(
    call: str, error: FakeError | None, raised: type[BackendError]
) -> None:
    admin = Admin({"ev": (6, 3)})
    admin.failing[call] = TimeoutError() if error is None else FakeKafkaException(error)
    made = kafka_backend.AdminRouteTopics("b:9092", admin=lambda: admin)
    with pytest.raises(raised) as found:
        made.ensure(ROUTED, "ev")
    assert ROUTED in str(found.value)
    if raised is RouteTopicMissing:
        assert found.value.topic == ROUTED  # type: ignore[attr-defined]


def test_a_routed_topic_needs_the_events_topic() -> None:
    with pytest.raises(BackendError, match="events topic 'ev' is missing"):
        kafka_backend.AdminRouteTopics("b:9092", admin=Admin).ensure(ROUTED, "ev")


def test_a_routed_topic_that_kafka_takes_for_another_is_not_made() -> None:
    """``user.id`` and ``user_id`` are one name for Kafka."""
    other = "patternstudio.routed.user.id"
    admin = Admin({"ev": (6, 3), other: (6, 3)})
    made = kafka_backend.AdminRouteTopics("b:9092", admin=lambda: admin)
    with pytest.raises(RouteTopicCollides) as found:
        made.ensure(ROUTED, "ev")
    assert (found.value.topic, found.value.other, admin.created) == (ROUTED, other, [])


def test_one_admin_client_serves_every_routed_topic() -> None:
    admin, clients = Admin({"ev": (6, 3)}), []
    made = kafka_backend.AdminRouteTopics("b:9092", admin=lambda: clients.append(1) or admin)
    made.ensure(ROUTED, "ev")
    made.ensure("patternstudio.routed.k", "ev")
    assert len(clients) == 1 and len(admin.created) == 2


def routing(cluster: Cluster, **kw: Any) -> KafkaBackend:
    """With the state in the config topic, which records the routes."""
    return mk(cluster, rules_from=ConfigState(), look=lambda parts: None, **kw)


def seq_of(*streams: str, partition_by: list[str]) -> Any:
    return rule({**threshold("r"), "partition_by": partition_by, "pattern": seq(*streams)})


def test_with_the_config_topic_a_rule_over_two_topics_is_routed(cluster: Cluster) -> None:
    b = routing(cluster, event_key_fields=("k",))
    joined = seq_of("orders", "payments", partition_by=["k"])
    b.check_rule(joined)  # refused without the config topic, see above
    assert b.route_of(joined) == ("patternstudio.routed.k", ("orders", "payments"), ("k",))
    other_key = rule(threshold(partition_by=["user_id"]))
    b.check_rule(other_key)
    assert b.route_of(other_key) == (ROUTED, ("ev",), ("user_id",))
    assert b.rule_warnings(other_key) == [kafka_backend.ROUTED_WARNING]
    fits = rule(threshold(partition_by=["k", "user_id"]))
    assert b.route_of(fits) is None and b.rule_warnings(fits) == []
    for bad in (
        seq_of("orders", "pay ments", partition_by=["k"]),
        seq_of("orders", "..", partition_by=["k"]),
    ):
        with pytest.raises(InvalidStreamName):
            b.check_rule(bad)
    assert mk(cluster, event_key_fields=("k",)).route_of(joined) is None


def test_the_routed_topic_is_made_before_the_change(cluster: Cluster) -> None:
    made: list[tuple[str, str]] = []

    class Topics:
        def ensure(self, topic: str, like: str) -> None:
            made.append((topic, like))

    b = routing(cluster, event_key_fields=("k",), route_topics=Topics())
    assert b.ensure_route_topic(rule(threshold(partition_by=["k"]))) is None
    assert b.ensure_route_topic(rule(threshold(partition_by=["user_id"]))) == ROUTED
    assert made == [(ROUTED, "ev")]
    assert mk(cluster).ensure_route_topic(rule(threshold(partition_by=["user_id"]))) is None


def test_routed_topics_are_made_up_to_a_limit() -> None:
    """A ``write`` token must not make topics without end (security review of 3.0, I2): past the
    limit no topic is made, and one that exists is still used."""
    admin = Admin({"ev": (6, 3)})
    made = kafka_backend.AdminRouteTopics("b:9092", admin=lambda: admin, max_topics=3)
    for n in range(3):
        made.ensure(f"patternstudio.routed.a{n}", "ev")
    with pytest.raises(RouteTopicLimit) as found:
        made.ensure("patternstudio.routed.a3", "ev")
    assert (found.value.topic, found.value.limit) == ("patternstudio.routed.a3", 3)
    assert len(admin.created) == 3
    made.ensure("patternstudio.routed.a1", "ev")
    again = kafka_backend.AdminRouteTopics("b:9092", admin=lambda: admin, max_topics=3)
    again.ensure("patternstudio.routed.a2", "ev")  # exists: no new topic
    assert len(admin.created) == 3

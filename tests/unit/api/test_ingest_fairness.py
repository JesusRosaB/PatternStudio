"""A slow batch must not starve rule changes and reads (chunks, fair lock, time budget)."""

from __future__ import annotations

import threading
import time
import zlib
from collections.abc import Callable
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.embedded import INGEST_CHUNK, EmbeddedBackend
from patternstudio.api.fairlock import FairLock
from patternstudio.api.kafka_backend import KafkaBackend
from patternstudio.api.settings import Settings

from ..timing import within
from .conftest import TOKEN
from .fake_kafka import Cluster
from .live_rules import rule, threshold

H = {"Authorization": f"Bearer {TOKEN}"}


def until(cond: Callable[[], bool], timeout_s: float = 30) -> None:
    end = time.monotonic() + timeout_s
    while not cond():
        assert time.monotonic() < end, "condition not reached"
        time.sleep(0.001)


def hook(b: EmbeddedBackend, before: Callable[[int], None]) -> None:
    """Call ``before(n)`` ahead of the n-th (from 0) ``engine.on_event``, engine lock held."""
    real = b._engine.on_event
    n = 0

    def on_event(*a: Any) -> Any:
        nonlocal n
        before(n)
        n += 1
        return real(*a)

    b._engine.on_event = on_event  # type: ignore[method-assign]


def spawn(fn: Callable[[], Any]) -> threading.Thread:
    t = threading.Thread(target=fn, daemon=True)
    t.start()
    return t


def test_fair_lock_hands_over_in_arrival_order() -> None:
    lock = FairLock()
    order: list[int] = []

    def take(i: int) -> None:
        with lock:
            order.append(i)

    threads = []
    with lock:
        for i in range(5):
            threads.append(spawn(lambda i=i: take(i)))
            until(lambda i=i: lock.waiting == i + 1)
    with lock:  # asks last, although this thread never left the CPU
        assert order == [0, 1, 2, 3, 4]
    for t in threads:
        t.join(5)
    assert lock.waiting == 0


def test_fair_lock_with_a_time_limit() -> None:
    lock = FairLock()
    assert lock.acquire(timeout=0) is True
    assert lock.acquire(timeout=0) is False
    assert lock.acquire(timeout=0.02) is False
    assert lock.waiting == 0  # who gave up is not in the way of the next one
    got: list[bool] = []
    waiter = spawn(lambda: got.append(lock.acquire(timeout=30)))
    until(lambda: lock.waiting == 1)
    lock.release()
    waiter.join(5)
    assert got == [True] and lock.acquire(timeout=0) is False


def test_fair_lock_is_never_lost_when_the_time_is_up() -> None:
    """The lock can be handed to a thread at the moment in which it gives up."""
    lock = FairLock()
    inside = 0

    def work() -> None:
        nonlocal inside
        for _ in range(300):
            if lock.acquire(timeout=0.0005):
                inside += 1
                assert inside == 1
                time.sleep(0.0005)
                inside -= 1
                lock.release()

    threads = [spawn(work) for _ in range(6)]
    for thread in threads:
        thread.join(30)
    assert lock.waiting == 0 and lock.acquire(timeout=0)


def test_fair_lock_excludes_and_releases_on_error() -> None:
    lock = FairLock()
    with pytest.raises(RuntimeError), lock:
        raise RuntimeError
    total = 0

    def add() -> None:
        nonlocal total
        for _ in range(500):
            with lock:
                seen = total
                time.sleep(0)
                total = seen + 1

    threads = [spawn(add) for _ in range(6)]
    for t in threads:
        t.join(20)
    assert total == 3000


@pytest.mark.parametrize("change", ["remove", "apply"])
def test_rule_change_runs_after_the_current_chunk(change: str) -> None:
    b = EmbeddedBackend()
    b.apply_rule(rule(threshold()))
    other: list[threading.Thread] = []

    def act() -> None:
        if change == "remove":
            b.remove_rule("hot")
        else:
            b.apply_rule(rule(threshold(value=10**6)))

    def before(n: int) -> None:
        if n == 3:  # someone asks for the lock in the middle of the first chunk
            other.append(spawn(act))
            until(lambda: b._lock.waiting == 1)

    hook(b, before)
    assert b.ingest("default", [{"t": 50}] * 200).accepted == 200
    other[0].join(5)
    # the change took effect right after the chunk it interrupted, not after the batch
    assert b.info()["alerts"] == INGEST_CHUNK == 16


def test_api_stays_responsive_while_a_batch_runs() -> None:
    backend = EmbeddedBackend()
    app = create_app(Settings(tokens=(TOKEN,)), backend=backend)
    entered, resume = threading.Event(), threading.Event()
    responses: dict[str, Any] = {}

    def before(n: int) -> None:
        if n == 3:
            entered.set()
            assert resume.wait(10)
            until(lambda: backend._lock.waiting >= 1)

    with TestClient(app, headers=H) as c:
        assert c.post("/v2/rules", json=threshold()).status_code == 201
        hook(backend, before)

        def post() -> None:
            responses["batch"] = c.post("/v2/events", json={"events": [{"t": 50}] * 200})

        batch = spawn(post)
        assert entered.wait(10)
        # the engine lock is held here: none of these may need it
        started = time.monotonic()
        assert c.get("/v2/health").status_code == 200
        assert len(c.get("/v2/alerts").json()["alerts"]) == 3
        assert c.post("/v2/events", json={"events": [1]}).json()["accepted"] == 0
        assert backend.info()["rules_loaded"] == 1
        assert within(time.monotonic() - started, 5)
        assert batch.is_alive()
        deleted = spawn(lambda: responses.update(delete=c.delete("/v2/rules/hot")))
        resume.set()
        deleted.join(10)
        batch.join(10)
    assert responses["delete"].status_code == 204
    assert responses["batch"].json() == {
        "accepted": 200,
        "rejected": [],
        "failed": [],
        "warnings": [],
    }
    assert backend.info()["alerts"] == INGEST_CHUNK


def test_requests_that_wait_for_a_dead_broker_leave_the_other_routes_alone() -> None:
    cluster = Cluster()
    backend = KafkaBackend(
        "broker-7:9092",
        events_topic="ev",
        rules_topic="ru",
        alerts_topic="al",
        ingest_timeout_s=60.0,
        max_late_requests=128,  # all of them wait: this test is about the places
        producer_factory=cluster.producer,
        consumer_factory=cluster.consumer,
    )
    app = create_app(Settings(tokens=(TOKEN,)), backend=backend)
    answers: list[Any] = []
    with TestClient(app, headers=H) as c:
        cluster.stuck = True
        try:
            waiting = [
                spawn(lambda: answers.append(c.post("/v2/events/default", json={"t": 1})))
                for _ in range(128)
            ]
            until(lambda: len(cluster.producers[1].queue) == 128)
            started = time.monotonic()
            assert c.get("/v2/rules").status_code == 200
            assert within(time.monotonic() - started, 1)
            for url, body in (("/v2/events/default", {"t": 1}), ("/v2/events", {"events": [{}]})):
                started = time.monotonic()
                r = c.post(url, json=body, headers={"Accept-Language": "es"})
                assert within(time.monotonic() - started, 1)
                error = r.json()["error"]
                assert (r.status_code, error["code"]) == (503, "ingest_busy")
                assert r.headers["Retry-After"] == "1" and "espera" in error["message"]
            assert answers == []
        finally:
            cluster.stuck = False
        for t in waiting:
            t.join(30)
        assert [r.status_code for r in answers] == [202] * 128
        assert c.post("/v2/events/default", json={"t": 1}).status_code == 202  # places are free


def test_more_requests_than_places_for_a_dead_partition_leave_room_for_the_others() -> None:
    cluster, now = Cluster(), [0.0]
    cluster.partitions = 2
    backend = KafkaBackend(
        "broker-7:9092",
        events_topic="ev",
        rules_topic="ru",
        alerts_topic="al",
        event_key_fields=("k",),
        ingest_timeout_s=60.0,
        max_late_requests=4,
        producer_factory=cluster.producer,
        consumer_factory=cluster.consumer,
        monotonic=lambda: now[0],
    )
    key = {zlib.crc32(k.encode()) % 2: k for k in "abcdefgh"}
    app = create_app(Settings(tokens=(TOKEN,), max_connections=16), backend=backend)  # 8 places
    with TestClient(app, headers=H) as c:

        def post(partition: int) -> Any:
            return c.post("/v2/events/default", json={"k": key[partition]})

        def flood(answers: list[Any]) -> None:
            for _ in range(20):
                spawn(lambda: answers.append(post(1)))

        until(lambda: backend._events.partitions == 2)
        cluster.silent = {1}
        try:
            first: list[Any] = []
            flood(first)
            until(lambda: post(0).status_code == 202)  # long before the first timeout
            until(lambda: len(first) == 16)
            for _ in range(20):
                assert post(0).status_code == 202
                r = post(1)
                assert r.json()["error"]["code"] == "backend_unavailable"
                assert r.json()["error"]["details"] == {"failed": [0]}
            assert len(first) == 16
            cluster.silent, cluster.dead = set(), {1}  # the first timeout
            until(lambda: len(first) == 20)
            now[0], cluster.silent, cluster.dead = 5.1, {1}, set()  # after the rest
            second: list[Any] = []
            flood(second)
            until(lambda: len(second) == 19)  # one of them tries
            for _ in range(20):
                assert post(0).status_code == 202
            assert len(second) == 19
            assert {r.status_code for r in first + second} == {503}
        finally:
            cluster.silent, cluster.dead = set(), set()
        until(lambda: len(second) == 20)
        assert second[-1].status_code == 202
        assert post(1).status_code == 202


def test_one_connection_is_enough_to_ingest() -> None:
    app = create_app(Settings(tokens=(TOKEN,), max_connections=1))
    with TestClient(app, headers=H) as c:
        for _ in range(3):
            assert c.post("/v2/events/default", json={"t": 1}).status_code == 202


@pytest.mark.parametrize("bad", [0, -1, 120.5, float("nan"), float("inf")])
def test_invalid_ingest_timeout(bad: float) -> None:
    with pytest.raises(ValueError, match="ingest_timeout_s"):
        Settings(ingest_timeout_s=bad)
    with pytest.raises(ValueError, match="(?i)ingest_timeout_s"):
        Settings.from_env({"PATTERNSTUDIO_API_INGEST_TIMEOUT_S": str(bad)})


def test_ingest_timeout_from_env() -> None:
    assert Settings.from_env({}).ingest_timeout_s == 10.0
    assert Settings.from_env({"PATTERNSTUDIO_API_INGEST_TIMEOUT_S": "120"}).ingest_timeout_s == 120


def test_batch_over_its_time_budget_rejects_the_rest_by_index() -> None:
    now = 100.0

    def spend(_: int) -> None:
        nonlocal now
        now += 1.0

    b = EmbeddedBackend(ingest_budget_s=20.0, monotonic=lambda: now)
    b.apply_rule(rule(threshold()))
    hook(b, spend)
    res = b.ingest("default", [{"t": 50}] * 50)
    assert res.accepted == 21  # the 21st starts at exactly 20 s: not exceeded yet
    assert [r["index"] for r in res.rejected] == list(range(21, 50))
    assert {r["reason"] for r in res.rejected} == {"ingest time budget exceeded"}
    assert res.failed == list(range(21, 50))  # not processed: to be sent again
    info = b.info()
    assert (info["accepted"], info["rejected"], info["alerts"]) == (21, 29, 21)
    assert b.ingest("default", [{"t": 50}]).accepted == 1  # the budget is per batch


@pytest.mark.parametrize("bad", [0, -1, float("nan"), float("inf")])
def test_invalid_budget(bad: float) -> None:
    with pytest.raises(ValueError, match="ingest_budget_s"):
        EmbeddedBackend(ingest_budget_s=bad)
    with pytest.raises(ValueError, match="ingest_batch_budget_s"):
        Settings(ingest_batch_budget_s=bad)
    with pytest.raises(ValueError, match="PATTERNSTUDIO_API_INGEST_BATCH_BUDGET_S"):
        Settings.from_env({"PATTERNSTUDIO_API_INGEST_BATCH_BUDGET_S": str(bad)})


def test_live_path_settings_from_env_and_defaults() -> None:
    d = Settings.from_env({})
    assert d.ingest_batch_budget_s == 5.0
    assert d.state_ttl_ms is None and d.alert_buffer_bytes == 64 * 1024 * 1024
    p = "PATTERNSTUDIO_API_"
    s = Settings.from_env(
        {
            p + "INGEST_BATCH_BUDGET_S": "1.5",
            p + "STATE_TTL_MS": "60000",
            p + "MAX_FUTURE_SKEW_MS": "0",
            p + "ALERT_BUFFER_BYTES": "2097152",
        }
    )
    assert (s.ingest_batch_budget_s, s.state_ttl_ms, s.alert_buffer_bytes) == (1.5, 60_000, 2**21)
    assert (d.max_future_skew_ms, s.max_future_skew_ms) == (3_600_000, 0)


@pytest.mark.parametrize(
    ("field", "bad"),
    [("state_ttl_ms", 0), ("max_future_skew_ms", -1), ("alert_buffer_bytes", 1000)],
)
def test_invalid_live_path_settings(field: str, bad: int) -> None:
    with pytest.raises(ValueError, match=field):
        Settings(**{field: bad})  # type: ignore[arg-type]
    name = f"PATTERNSTUDIO_API_{field.upper()}"
    with pytest.raises(ValueError, match=name):
        Settings.from_env({name: str(bad)})


def test_settings_reach_the_default_backend() -> None:
    app = create_app(Settings(ingest_batch_budget_s=2.5, state_ttl_ms=7, alert_buffer_bytes=2**20))
    backend = app.state.backend
    assert backend._budget_s == 2.5 and backend._engine.state_ttl_ms == 7
    assert backend.alerts().max_bytes == 2**20

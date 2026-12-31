"""``/v2/ready``, the positions of changes, and the answers of an instance that cannot confirm its
state (design 6.4)."""

from __future__ import annotations

import asyncio
import signal
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest
import uvicorn
from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.embedded import EmbeddedBackend
from patternstudio.api.replica import Replica, _Positions
from patternstudio.api.server import ApiServer
from patternstudio.api.settings import Settings
from patternstudio.api.streams import StreamSchema

from ..timing import join_all, within
from .conftest import TOKEN
from .fake_log import FakeLog
from .kafka_changes import CONFIG, RULES, Instance, replica
from .live_rules import threshold

H = {"Authorization": f"Bearer {TOKEN}"}
POSITION = "PatternStudio-Config-Position"


class Clock:
    """The clock of a config reader, which a test puts forward."""

    def __init__(self) -> None:
        self.ahead = 0.0

    def __call__(self) -> float:
        return time.monotonic() + self.ahead


class Cluster:
    def __init__(self) -> None:
        self.log = FakeLog()
        self.log.create(CONFIG)
        self.log.create(RULES)
        self.running: list[TestClient] = []
        self.others: list[Instance] = []

    def app(self, made: Replica, backend: EmbeddedBackend | None = None) -> TestClient:
        app = create_app(
            Settings(tokens=(TOKEN,), allow_private_webhooks=True), replica=made, backend=backend
        )
        return TestClient(app, raise_server_exceptions=False, headers=H)

    def start(self, clock: Clock | None = None, **kw: Any) -> TestClient:
        client = self.app(replica(self.log, monotonic=clock), **kw)
        client.__enter__()
        self.running.append(client)
        return client

    def writer(self) -> Instance:
        """An instance without an API, which makes changes."""
        self.others.append(Instance(self.log))
        return self.others[-1]

    def close(self) -> None:
        self.log.silent = False
        self.log.release_all()
        while self.running:
            self.running.pop().__exit__(None, None, None)
        for other in self.others:
            other.writer.close()
            other.reader.stop()


@pytest.fixture
def cluster() -> Iterator[Cluster]:
    made = Cluster()
    yield made
    made.close()


def position(client: TestClient) -> int:
    made = client.app.state.replica  # type: ignore[attr-defined]
    assert isinstance(made, Replica)
    return made.position


def put_stream(other: Instance, name: str) -> None:
    other.do(lambda change: change.streams.put(name, StreamSchema({"t": "number"})))


class Refused(EmbeddedBackend):
    """Kafka refuses the alerts."""

    def info(self) -> dict[str, Any]:
        return super().info() | {"alerts_refused": True}


class SlowStop(EmbeddedBackend):
    def __init__(self) -> None:
        super().__init__()
        self.stopping = threading.Event()
        self.go_on = threading.Event()

    def stop(self) -> None:
        self.stopping.set()
        self.go_on.wait(10)
        super().stop()


# -- /v2/ready ---------------------------------------------------------------------------------


def test_ready_needs_no_token_and_says_nothing_more(cluster: Cluster) -> None:
    client = cluster.start()
    r = client.get("/v2/ready", headers={"Authorization": ""})
    assert (r.status_code, r.json()) == (200, {"ready": True})


def test_not_ready_before_the_start_without_details(cluster: Cluster) -> None:
    client = cluster.app(replica(cluster.log))  # the lifespan has not run
    r = client.get("/v2/ready", headers={"Authorization": ""})
    assert r.status_code == 503
    assert r.json()["error"]["code"] == "not_ready"
    assert r.json()["error"]["details"] is None


@pytest.mark.parametrize("db", ["memory", "sqlite"])
def test_single_server_is_ready_once_started(db: str, tmp_path: Path) -> None:
    path = ":memory:" if db == "memory" else str(tmp_path / "rules.db")
    client = TestClient(create_app(Settings(tokens=(TOKEN,), db_path=path)))
    assert client.get("/v2/ready").status_code == 503
    with client:
        assert client.get("/v2/ready").json() == {"ready": True}


def test_not_ready_while_stopping() -> None:
    backend = SlowStop()
    client = TestClient(create_app(Settings(tokens=(TOKEN,)), backend=backend))
    client.__enter__()
    stop = threading.Thread(target=client.__exit__, args=(None, None, None))
    stop.start()
    try:
        assert backend.stopping.wait(10)
        r = client.get("/v2/ready")
        assert (r.status_code, r.json()["error"]["code"]) == (503, "not_ready")
    finally:
        backend.go_on.set()
        join_all([stop])


def test_not_ready_once_a_stop_signal_came() -> None:
    app = create_app(Settings(tokens=(TOKEN,)))
    with TestClient(app) as client:
        assert client.get("/v2/ready").status_code == 200
        ApiServer(uvicorn.Config(app)).handle_exit(signal.SIGTERM, None)
        assert client.get("/v2/ready").status_code == 503


def test_not_ready_31_s_after_the_last_confirmation(cluster: Cluster) -> None:
    clock = Clock()
    client = cluster.start(clock)
    cluster.log.silent = True  # no broker says how far the topic reaches
    time.sleep(0.2)
    clock.ahead = 29
    assert client.get("/v2/ready").status_code == 200
    clock.ahead = 31
    assert client.get("/v2/ready").status_code == 503
    cluster.log.silent = False
    deadline = time.monotonic() + 20
    while client.get("/v2/ready").status_code != 200:
        assert time.monotonic() < deadline
        time.sleep(0.02)


def test_ready_although_the_alerts_cannot_be_read(cluster: Cluster) -> None:
    client = cluster.start(backend=Refused())
    assert client.get("/v2/alerts").status_code == 503
    assert client.get("/v2/ready").status_code == 200


# -- positions ---------------------------------------------------------------------------------


def test_every_change_answers_its_positions(cluster: Cluster) -> None:
    client = cluster.start()
    positions: list[int] = []

    def changed(r: httpx.Response) -> httpx.Response:
        assert r.status_code in (200, 201, 204), r.text
        positions.append(int(r.headers[POSITION]))
        # the instance has read it: the commit marker of the change comes after
        assert positions[-1] <= position(client)
        return r

    created = changed(client.post("/v2/rules", json=threshold("a")))
    rules = [created.json()["rules_position"]]
    for r in (
        client.put("/v2/rules/a", json=threshold("a", 31)),
        client.post("/v2/rules/a/disable"),
        client.post("/v2/rules/a/enable"),
        client.post("/v2/rules/a/versions/1/restore"),
    ):
        rules.append(changed(r).json()["rules_position"])
    assert "rules_position" not in client.get("/v2/rules/a").json()
    deleted = changed(client.delete("/v2/rules/a"))
    rules.append(int(deleted.headers["PatternStudio-Rules-Position"]))
    assert all(isinstance(n, int) for n in rules)
    assert rules == sorted(set(rules))
    for r in (
        client.put("/v2/streams/s", json={"fields": {}}),
        client.delete("/v2/streams/s"),
        client.post("/v2/webhooks", json={"url": "http://127.0.0.1:9/x"}),
    ):
        changed(r)
        assert "PatternStudio-Rules-Position" not in r.headers
    hook = client.get("/v2/webhooks").json()["webhooks"][0]["id"]
    changed(client.delete(f"/v2/webhooks/{hook}"))
    assert positions == sorted(set(positions))


def test_a_rule_written_again_as_it_is_has_no_rules_position(cluster: Cluster) -> None:
    client = cluster.start()
    client.post("/v2/rules", json=threshold("a"))
    again = client.put("/v2/rules/a", json=threshold("a"))
    assert (again.status_code, again.json()["rules_position"]) == (200, None)
    assert int(again.headers[POSITION]) <= position(client)


def test_single_server_answers_no_positions() -> None:
    with TestClient(create_app(Settings(tokens=(TOKEN,))), headers=H) as client:
        created = client.post("/v2/rules", json=threshold("a"))
        assert created.json()["rules_position"] is None
        assert POSITION not in created.headers
        deleted = client.delete("/v2/rules/a")
        assert POSITION not in deleted.headers
        assert "PatternStudio-Rules-Position" not in deleted.headers
        # a position sent here is not waited for
        assert client.get("/v2/rules", headers={POSITION: "1000"}).status_code == 200


def test_a_read_waits_for_the_position_and_answers_when_it_arrives(cluster: Cluster) -> None:
    client, other = cluster.start(), cluster.writer()
    answers: list[httpx.Response] = []
    ahead = str(position(client) + 1)
    waits = threading.Thread(
        target=lambda: answers.append(client.get("/v2/streams", headers={POSITION: ahead}))
    )
    waits.start()
    time.sleep(0.5)
    assert waits.is_alive()
    put_stream(other, "new")
    join_all([waits], 5)
    assert answers[0].status_code == 200
    assert [s["name"] for s in answers[0].json()["streams"]] == ["new"]


def test_a_change_on_one_instance_is_seen_on_another(cluster: Cluster) -> None:
    one, two = cluster.start(), cluster.start()
    made = one.post("/v2/rules", json=threshold("a"))
    seen = two.get("/v2/rules/a", headers={POSITION: made.headers[POSITION]})
    assert seen.status_code == 200
    assert seen.json()["version"] == 1


def test_a_position_that_does_not_arrive_gives_503_after_2_s(cluster: Cluster) -> None:
    client = cluster.start()
    began = time.monotonic()
    r = client.get("/v2/rules", headers={POSITION: str(position(client) + 1000)})
    took = time.monotonic() - began
    assert (r.status_code, r.json()["error"]["code"]) == (503, "not_caught_up")
    assert r.headers["Retry-After"] == "1"
    # never early, although the timers of the loop may fire a tick (16 ms on Windows) before
    assert took >= 2.0
    assert within(took, 4.0)


def test_the_wait_for_a_position_is_never_shorter_than_asked() -> None:
    """The loop may run a timer up to its clock resolution early; the wait goes on until then."""

    async def main() -> tuple[bool, float]:
        loop = asyncio.get_running_loop()
        loop._clock_resolution = 0.2  # type: ignore[attr-defined]  # timers fire up to 0.2 s early
        positions = _Positions(lambda: 0)
        began = time.monotonic()
        reached = await positions.reached(1, 0.5)
        return reached, time.monotonic() - began

    reached, took = asyncio.run(main())
    assert reached is False
    assert took >= 0.5


def test_a_failing_look_at_the_position_does_not_end_the_wait_of_others(
    caplog: pytest.LogCaptureFixture,
) -> None:
    looks = iter([0, RuntimeError("broken"), 5])

    def current() -> int:
        found = next(looks, 5)
        if isinstance(found, Exception):
            raise found
        return found

    async def main() -> bool:
        return await _Positions(current).reached(5, 2.0)

    assert asyncio.run(main()) is True
    assert "RuntimeError" in caplog.text


@pytest.mark.parametrize("sent", ["abc", "-1", "1.5", ""])
def test_a_position_that_is_not_a_number_is_422(cluster: Cluster, sent: str) -> None:
    client = cluster.start()
    r = client.get("/v2/rules", headers={POSITION: sent})
    assert (r.status_code, r.json()["error"]["code"]) == (422, "validation_error")


def test_ready_and_other_reads_answer_while_40_requests_wait(cluster: Cluster) -> None:
    client = cluster.start()
    ahead = {POSITION: str(position(client) + 1)}
    answers: list[int] = []
    waiting = [
        threading.Thread(
            target=lambda: answers.append(client.get("/v2/rules", headers=ahead).status_code)
        )
        for _ in range(40)
    ]
    for thread in waiting:
        thread.start()
    time.sleep(0.5)
    for path in ("/v2/ready", "/v2/streams"):
        began = time.monotonic()
        assert client.get(path).status_code == 200
        assert within(time.monotonic() - began, 0.1), path
    put_stream(cluster.writer(), "s")
    join_all(waiting, 10)
    assert answers == [200] * 40


# -- an instance that cannot confirm its state ------------------------------------------------


def test_an_unconfirmed_instance_answers_reads_as_stale_and_refuses_changes(
    cluster: Cluster,
) -> None:
    clock = Clock()
    client = cluster.start(clock)
    assert client.post("/v2/rules", json=threshold("a")).status_code == 201
    assert client.put("/v2/streams/s", json={"fields": {}}).status_code == 201
    hook = client.post("/v2/webhooks", json={"url": "http://127.0.0.1:9/x"}).json()["id"]
    assert "PatternStudio-Stale" not in client.get("/v2/rules").headers
    assert "PatternStudio-Stale" not in client.get("/v2/rules/zzz").headers
    cluster.log.silent = True
    time.sleep(0.2)
    clock.ahead = 31
    assert client.get("/v2/ready").status_code == 503
    reads = [
        "/v2/rules",
        "/v2/rules/a",
        "/v2/rules/a/explain",
        "/v2/rules/a/versions",
        "/v2/rules/a/versions/1",
        "/v2/streams",
        "/v2/streams/s",
        "/v2/webhooks",
        f"/v2/webhooks/{hook}",
    ]
    for path in reads:
        r = client.get(path)
        assert r.status_code == 200, path
        assert int(r.headers["PatternStudio-Stale"]) >= 31, path
    for path in ("/v2/rules/zzz", "/v2/streams/none", "/v2/webhooks/none"):  # errors are stale too
        r = client.get(path)
        assert r.status_code == 404, path
        assert int(r.headers["PatternStudio-Stale"]) >= 31, path
    changes = [
        ("post", "/v2/rules", threshold("b")),
        ("put", "/v2/rules/a", threshold("a", 31)),
        ("delete", "/v2/rules/a", None),
        ("post", "/v2/rules/a/disable", None),
        ("post", "/v2/rules/a/enable", None),
        ("post", "/v2/rules/a/versions/1/restore", None),
        ("put", "/v2/streams/t", {"fields": {}}),
        ("delete", "/v2/streams/s", None),
        ("post", "/v2/webhooks", {"url": "http://127.0.0.1:9/y"}),
        ("delete", f"/v2/webhooks/{hook}", None),
    ]
    for method, path, body in changes:
        r = client.request(method, path, json=body)
        assert (r.status_code, r.json()["error"]["code"]) == (503, "not_ready"), (method, path)
        assert r.headers["Retry-After"] == "5", (method, path)
    assert [r["rule"]["id"] for r in client.get("/v2/rules").json()["rules"]] == ["a"]
    assert client.get("/v2/ready").status_code == 503


def test_a_rules_topic_created_again_takes_no_change_on_any_instance(
    cluster: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    """No instance writes into it, not even a record that is aborted: that would make the new topic
    longer than the old one, and the offsets of the others would look right. Within seconds the
    instances are not ready, and say what to do."""
    one, two = cluster.start(), cluster.start()
    made = one.post("/v2/rules", json=threshold("a"))
    assert made.status_code == 201
    assert two.get("/v2/rules/a", headers={POSITION: made.headers[POSITION]}).status_code == 200
    cluster.log.delete(RULES)
    cluster.log.create(RULES)
    for n, client in enumerate((one, two, one, two)):
        answer = client.post("/v2/rules", json=threshold(f"b{n}"))
        assert answer.status_code == 503, answer.text
    assert cluster.log.end_of(RULES) == 0
    for client in (one, two):
        deadline = time.monotonic() + 10
        while client.get("/v2/ready").status_code != 503:
            assert time.monotonic() < deadline
            time.sleep(0.02)
        answer = client.post("/v2/rules", json=threshold("c"))
        assert (answer.status_code, answer.json()["error"]["code"]) == (503, "not_ready")
        assert client.get("/v2/rules/a").status_code == 200  # reads go on
    deadline = time.monotonic() + 10
    while "needs a restart of all API instances" not in caplog.text:
        assert time.monotonic() < deadline, caplog.text
        time.sleep(0.02)
    assert f"rules topic {RULES!r}" in caplog.text


@pytest.mark.parametrize("method", ["HEAD", "OPTIONS"])
def test_ready_answers_head_and_options_without_a_token(cluster: Cluster, method: str) -> None:
    """The checks of some load balancers (HAProxy's default is OPTIONS)."""
    clock = Clock()
    client = cluster.start(clock)
    r = client.request(method, "/v2/ready", headers={"Authorization": ""})
    assert r.status_code == 200
    cluster.log.silent = True
    time.sleep(0.2)
    clock.ahead = 31
    r = client.request(method, "/v2/ready", headers={"Authorization": ""})
    assert r.status_code == 503
    if method == "HEAD":
        assert r.content == b""
    else:
        assert r.json() == {
            "error": {"code": "not_ready", "message": "this instance is not ready", "details": None}
        }

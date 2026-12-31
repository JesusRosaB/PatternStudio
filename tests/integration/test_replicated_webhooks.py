"""Webhooks of three instances of the API and a real broker, while instances and receivers fail.

Skipped unless ``PATTERNSTUDIO_KAFKA`` names a bootstrap server; see ``replicated.py``. The instance
that is cut off reaches each broker through a proxy of this test, at the address that the broker
advertises on a listener of its own. ``docker-compose.three.yml`` has these listeners. For another
broker: ``PATTERNSTUDIO_PROXIED=ADVERTISED=REAL``, for example ``127.0.0.1:28195=127.0.0.1:28095``
(more, with commas). Without either that test is skipped.
"""

from __future__ import annotations

import itertools
import json
import os
import re
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import suppress
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

pytestmark = pytest.mark.integration

if not os.environ.get("PATTERNSTUDIO_KAFKA"):
    pytest.skip("PATTERNSTUDIO_KAFKA is not set", allow_module_level=True)
pytest.importorskip("confluent_kafka")
pytest.importorskip("fastapi")

import processes
from cluster import CLUSTER
from replicated import Api, ThreeApis, Topics, documents, wait
from test_alert_cursors import Alerts

from patternstudio.sdk import WebhookVerificationError, verify_webhook

OF_THE_THREE = ",".join(f"127.0.0.1:2819{n}=127.0.0.1:2809{n}" for n in (2, 3, 4))
PROXIED = os.environ.get("PATTERNSTUDIO_PROXIED") or (OF_THE_THREE if CLUSTER else "")
GOES_ON_S = 60.0
EVERY_S = 0.05  # between two alerts
MOST_REPEATS = 2 / EVERY_S
ON_THEIR_WAY = 2  # when an owner stops, or was stopped, there can be a request without an answer
NOTICED_S = 5.0  # the group waits 10 s for an instance: a shorter silence means another one failed
AWAY_S = 60.0


class Receiver:
    """Records every request: its arrival, ``match_id`` and ``Idempotency-Key``. It verifies the
    signature of each one with ``secrets`` (R16) and keeps what it refused."""

    def __init__(self) -> None:
        self.got: list[tuple[float, str, str]] = []
        self.status = 200
        self.takes_s = 0.0
        self.secrets: list[str] = []
        self.refused: list[str] = []
        self.signatures: list[int] = []  # how many each request had
        self.lock = threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers["Content-Length"]))
                try:
                    with outer.lock:
                        secrets = list(outer.secrets)
                    match_id = verify_webhook(secrets, dict(self.headers), body)
                except (WebhookVerificationError, ValueError) as exc:
                    reason = getattr(exc, "reason", "no secret")
                    with outer.lock:
                        outer.refused.append(f"{reason}: {self.headers.get('Idempotency-Key')}")
                    self.send_response(400)
                    self.end_headers()
                    return
                status = outer.status
                if status == 200:
                    entry = (time.monotonic(), match_id, self.headers["Idempotency-Key"])
                    assert json.loads(body)["match_id"] == match_id
                    signed = self.headers["PatternStudio-Signature"].count("sha256=")
                    with outer.lock:
                        outer.got.append(entry)
                        outer.signatures.append(signed)
                    time.sleep(outer.takes_s)
                self.send_response(status)
                self.end_headers()

            def log_message(self, *args: Any) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/hook"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def names(self) -> list[str]:
        with self.lock:
            return [match_id for _, match_id, _ in self.got]

    def longest_silence_s(self) -> float:
        with self.lock:
            times = [at for at, _, _ in self.got]
        return max((b - a for a, b in itertools.pairwise(times)), default=0.0)

    def repeats_after(self, before: int) -> int:
        """Of the requests after the first ``before``, those for an alert that had come already."""
        names = self.names()
        return sum(name in names[: before + i] for i, name in enumerate(names[before:]))

    def check(self, count: int) -> None:
        """Every alert came, and each request names its alert. Repeated are at most those of the
        last second before a fault, whose progress was not written yet, and what was on its way."""
        names = self.names()
        assert self.refused == []
        assert len(names) - count <= MOST_REPEATS
        assert set(names) == {f"m{n}" for n in range(1, count + 1)}
        assert all(key == match_id for _, match_id, key in self.got)
        print(f"{count} alerts, {len(names) - count} repeats, ", end="")
        print(f"longest silence {self.longest_silence_s():.1f} s")


class Traffic:
    """Alerts all the time, until :meth:`stop`."""

    def __init__(self, topics: Topics) -> None:
        self.alerts = Alerts(topics)
        self._stop = threading.Event()
        self._failed: list[Exception] = []
        self._thread = threading.Thread(target=self._write)
        self._thread.start()

    def _write(self) -> None:
        try:
            while not self._stop.wait(EVERY_S):
                self.alerts.write(1)
        except Exception as exc:  # noqa: BLE001 - shown by the test
            self._failed.append(exc)

    def stop(self) -> int:
        self._stop.set()
        self._thread.join()
        assert not self._failed
        return self.alerts.count


@pytest.fixture
def receiver() -> Iterator[Receiver]:
    made = Receiver()
    yield made
    made.server.shutdown()
    made.server.server_close()


def add_webhook(api: Api, receiver: Receiver) -> str:
    answer: list[Any] = []

    def added() -> bool:  # 503 until the alerts are read
        answer[:] = [api.http.post("/v2/webhooks", json={"url": receiver.url})]
        return answer[0].status_code != 503

    wait(added, "the webhook is added")
    assert answer[0].status_code == 201, answer[0].text
    with receiver.lock:
        receiver.secrets = [answer[0].json()["secret"]]
    return str(answer[0].headers["Location"])


def owner_of(path: str, apis: list[Api]) -> Api:
    found: list[Api] = []

    def look() -> bool:
        answers = [api.http.get(path) for api in apis]
        found[:] = [
            api
            for api, answer in zip(apis, answers, strict=True)
            if answer.status_code == 200 and answer.json()["owned"]
        ]
        return len(found) == 1

    wait(look, "one instance delivers the webhook")
    return found[0]


def settled_owner(path: str, apis: ThreeApis) -> Api:
    """The owner once each instance has its third. Before, the first to join has everything."""

    def shared_out() -> bool:
        found = [re.findall(r"this instance has (\d+) of 12", api.logged()) for api in apis]
        return all(counts and counts[-1] == "4" for counts in found)

    wait(shared_out, "the partitions are shared out")
    return owner_of(path, apis)


def all_there(receiver: Receiver, count: int) -> Callable[[], bool]:
    return lambda: len(set(receiver.names())) >= count


def suspend(api: Api, *, resume: bool = False) -> None:
    assert api.process is not None
    processes.suspend(api.process, resume=resume)


def kill_all(api: Api) -> None:
    """Without a chance to say goodbye, the real process too."""
    assert api.process is not None
    if sys.platform == "win32":
        subprocess.run(
            ["taskkill", "/F", "/T", "/PID", str(api.process.pid)], capture_output=True, check=True
        )
    api.kill()


class Proxy:
    """Passes on what comes to ``listen``. While ``cut`` is set nothing gets through, and no
    connection is closed, as when a cable is unplugged."""

    def __init__(self, listen: str, to: str, cut: threading.Event) -> None:
        self.to = _address(to)
        self.cut = cut
        self.closed = threading.Event()
        try:
            self.server = socket.create_server(_address(listen))
        except OSError as exc:
            raise OSError(f"{exc}; {_holders(listen)}") from None
        self._accepting = threading.Thread(target=self._accept, daemon=True)
        self._accepting.start()

    def _accept(self) -> None:
        with suppress(OSError):
            while True:
                client, _ = self.server.accept()
                broker = socket.create_connection(self.to)
                for a, b in ((client, broker), (broker, client)):
                    threading.Thread(target=self._pass, args=(a, b), daemon=True).start()

    def _pass(self, a: socket.socket, b: socket.socket) -> None:
        with suppress(OSError):
            while data := a.recv(65536):
                while self.cut.is_set() and not self.closed.is_set():
                    time.sleep(0.05)
                b.sendall(data)
        for side in (a, b):
            with suppress(OSError):
                side.shutdown(socket.SHUT_RDWR)
            side.close()

    def close(self) -> None:
        """On Linux a socket that a thread waits on in ``accept`` stays open, and listening, after
        ``close``: ``shutdown`` ends the wait first."""
        self.closed.set()
        with suppress(OSError):
            self.server.shutdown(socket.SHUT_RDWR)
        self.server.close()
        self._accepting.join(10)


def _address(text: str) -> tuple[str, int]:
    host, _, port = text.rpartition(":")
    return host, int(port)


def _holders(listen: str) -> str:
    """The sockets that have the port of ``listen``, where ``ss`` tells them."""
    port = _address(listen)[1]
    try:
        done = subprocess.run(
            ["ss", "-Htanp", f"( sport = :{port} )"],
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError):
        return "who has it is not known"
    return f"sockets with port {port}: {done.stdout.strip() or done.stderr.strip() or 'none'}"


def test_a_closed_proxy_gives_its_port_back() -> None:
    """The proxies of one test listen at the ports of the next one (test_replicated_faults.py)."""
    with socket.create_server(("127.0.0.1", 0)) as free:
        listen = f"127.0.0.1:{free.getsockname()[1]}"
    proxy = Proxy(listen, "127.0.0.1:9", threading.Event())
    time.sleep(0.2)  # its thread waits in accept
    proxy.close()
    Proxy(listen, "127.0.0.1:9", threading.Event()).close()


def test_the_owner_is_killed(three_apis: ThreeApis, receiver: Receiver) -> None:
    path = add_webhook(three_apis[0], receiver)
    owner = settled_owner(path, three_apis)
    traffic = Traffic(three_apis.topics)
    try:
        wait(lambda: len(receiver.names()) > 50, "alerts arrive")
        kill_all(owner)
        others = [api for api in three_apis if api is not owner]
        before = len(receiver.names())
        assert owner_of(path, others) in others
        wait(lambda: len(receiver.names()) > before + 100, "alerts arrive again")
    finally:
        count = traffic.stop()
    wait(all_there(receiver, count), "every alert arrives")
    receiver.check(count)
    assert NOTICED_S < receiver.longest_silence_s() < GOES_ON_S


def test_the_owner_is_paused(three_apis: ThreeApis, receiver: Receiver) -> None:
    path = add_webhook(three_apis[0], receiver)
    owner = settled_owner(path, three_apis)
    others = [api for api in three_apis if api is not owner]
    traffic = Traffic(three_apis.topics)
    try:
        wait(lambda: len(receiver.names()) > 50, "alerts arrive")
        suspend(owner)
        try:
            began = time.monotonic()
            assert owner_of(path, others) in others
            wait(lambda: time.monotonic() - began >= AWAY_S, "the pause is over", AWAY_S + 30)
        finally:
            back = len(receiver.names())
            suspend(owner, resume=True)
        owner_of(path, three_apis)  # one, not two
        before = len(receiver.names())
        wait(lambda: len(receiver.names()) > before + 100, "alerts arrive again")
        assert receiver.repeats_after(back) <= ON_THEIR_WAY  # the old owner sent nothing more
    finally:
        count = traffic.stop()
    wait(all_there(receiver, count), "every alert arrives")
    receiver.check(count)
    assert NOTICED_S < receiver.longest_silence_s() < GOES_ON_S


@pytest.fixture
def cut() -> threading.Event:
    """While it is set, nothing passes between ``alone`` and the brokers."""
    return threading.Event()


@pytest.fixture
def alone(three_apis: ThreeApis, tmp_path: Path, cut: threading.Event) -> Iterator[Api]:
    """The only instance that runs. It reaches the brokers through proxies."""
    pairs = [pair.split("=") for pair in PROXIED.split(",")]
    proxies = [Proxy(listen, to, cut) for listen, to in pairs]
    api = Api("alone", three_apis.topics, tmp_path)
    api.bootstrap = ",".join(listen for listen, _ in pairs)
    try:
        for other in three_apis:
            other.stop()
        api.start()
        api.wait_started()
        yield api
    finally:
        kill_all(api)
        api.http.close()
        for proxy in proxies:
            proxy.close()


needs_proxy = pytest.mark.skipif(not PROXIED, reason="PATTERNSTUDIO_PROXIED is not set")


@needs_proxy
def test_the_owner_is_cut_off(
    three_apis: ThreeApis, receiver: Receiver, alone: Api, cut: threading.Event
) -> None:
    path = add_webhook(alone, receiver)
    assert owner_of(path, [alone]) is alone
    traffic = Traffic(three_apis.topics)
    try:
        wait(lambda: len(receiver.names()) > 50, "alerts arrive")
        cut.set()
        began = time.monotonic()
        three_apis.start()  # they join while the owner is cut off
        assert owner_of(path, three_apis) in three_apis
        wait(lambda: time.monotonic() - began >= AWAY_S, "the time is over", AWAY_S + 30)
        back = len(receiver.names())
        cut.clear()
        owner_of(path, [alone, *three_apis])
        before = len(receiver.names())
        wait(lambda: len(receiver.names()) > before + 100, "alerts arrive again")
        assert receiver.repeats_after(back) <= ON_THEIR_WAY
    finally:
        count = traffic.stop()
    wait(all_there(receiver, count), "every alert arrives")
    receiver.check(count)
    assert NOTICED_S < receiver.longest_silence_s() < GOES_ON_S


@needs_proxy
def test_an_owner_that_is_cut_off_with_work_left_stops_sending(
    three_apis: ThreeApis, receiver: Receiver, alone: Api, cut: threading.Event
) -> None:
    """It has all alerts in memory, and the receiver answers it. Two things stop it: it asks for the
    contact with the group, and the client says that the partitions are lost. (The unit tests show
    that the first is enough.)"""
    receiver.takes_s = 0.05
    path = add_webhook(alone, receiver)
    assert owner_of(path, [alone]) is alone
    count = 800
    Alerts(three_apis.topics).write(count)
    wait(
        lambda: documents(alone.http.get(path))["stats"]["queue_depth"] > count - 100,
        "they are in memory",
    )
    cut.set()
    began = time.monotonic()
    three_apis.start()
    wait(all_there(receiver, count), "every alert arrives", 120)
    wait(lambda: time.monotonic() - began > count * receiver.takes_s + 5, "it had time for all")
    names = receiver.names()
    print(f"{count} alerts, {len(names) - count} repeats")
    assert set(names) == {f"m{n}" for n in range(1, count + 1)}
    # what it sent in the 10 s in which it could still be the owner, and the last second before
    assert len(names) - count <= 13 / receiver.takes_s


def test_a_receiver_that_is_down_for_longer_than_the_memory_reaches(
    monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest, receiver: Receiver
) -> None:
    monkeypatch.setenv("PATTERNSTUDIO_API_ALERT_BUFFER", "30")
    apis: ThreeApis = request.getfixturevalue("three_apis")
    path = add_webhook(apis[0], receiver)
    owner = settled_owner(path, apis)
    traffic = Traffic(apis.topics)
    try:
        wait(lambda: len(receiver.names()) > 20, "alerts arrive")
        receiver.status = 503
        down = traffic.alerts.count
        wait(lambda: traffic.alerts.count > down + 400, "far more alerts than the memory holds")
        receiver.status = 200
        before = len(receiver.names())
        wait(lambda: len(receiver.names()) > before, "delivery goes on", GOES_ON_S)
    finally:
        count = traffic.stop()
    wait(all_there(receiver, count), "every alert arrives")
    receiver.check(count)
    stats = documents(owner.http.get(path))["stats"]
    assert stats["lost"] == stats["dropped_failed"] == 0


def test_a_rotation_during_traffic(three_apis: ThreeApis, receiver: Receiver) -> None:
    """The receiver verifies every request: with the old secret, then with both, then with the new
    one only, once the requests carry its signature."""
    path = add_webhook(three_apis[0], receiver)
    [old] = receiver.secrets
    owner = settled_owner(path, three_apis)
    other = next(api for api in three_apis if api is not owner)
    traffic = Traffic(three_apis.topics)
    try:
        wait(lambda: len(receiver.names()) > 50, "alerts arrive")
        with receiver.lock:
            rotated = len(receiver.signatures)
        answer = other.http.post(f"{path}/secret")
        assert answer.status_code == 200, answer.text
        new = answer.json()["secret"]
        assert answer.json()["previous_valid_until_ms"] > time.time() * 1000 + 86_000_000
        with receiver.lock:
            receiver.secrets = [new, old]
        wait(lambda: 2 in receiver.signatures[rotated:], "both secrets sign")
        with receiver.lock:
            receiver.secrets = [new]
            only_new = len(receiver.got)  # names() takes the lock as well
        wait(lambda: len(receiver.names()) > only_new + 50, "alerts arrive with the new secret")
    finally:
        count = traffic.stop()
    wait(all_there(receiver, count), "every alert arrives")
    receiver.check(count)
    assert receiver.signatures[:rotated] == [1] * rotated
    assert set(receiver.signatures[only_new:]) == {2}  # the old one signs for 24 h
    assert "secret" not in documents(owner.http.get(path))
    for api in three_apis:
        assert old not in api.logged() and new not in api.logged()


def test_all_instances_are_restarted(three_apis: ThreeApis, receiver: Receiver) -> None:
    alerts = Alerts(three_apis.topics)
    path = add_webhook(three_apis[0], receiver)
    alerts.write(10)
    wait(all_there(receiver, 10), "the first alerts arrive")
    three_apis.stop()
    alerts.write(10)
    three_apis.start()
    wait(all_there(receiver, 20), "those written meanwhile arrive")
    receiver.check(20)
    assert len(receiver.names()) == 20  # after a clean stop nothing is repeated
    other = next(api for api in three_apis if api is not owner_of(path, three_apis))
    assert other.http.delete(path).status_code == 204
    wait(
        lambda: all(
            documents(api.http.get("/v2/webhooks"))["webhooks"] == [] for api in three_apis
        ),
        "every instance has forgotten the webhook",
    )
    alerts.write(5)
    time.sleep(3)
    assert len(receiver.names()) == 20

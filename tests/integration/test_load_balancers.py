"""The load balancers of ``deploy/ha`` (HAProxy and nginx, in Docker) in front of APIs that serve TLS.

Skipped unless ``PATTERNSTUDIO_KAFKA`` names a bootstrap server. Docker must answer, and the images
``LB_IMAGES`` are pulled if missing. The example files are used as they are, with the names and ports
of the servers changed: the APIs run on this computer, on 127.0.0.1, and the load balancer reaches
them by the name ``apis.test``, which their certificate holds. On Linux it runs in the network of
the host; on Docker Desktop that name leads to the host's gateway. Servers 1 and 2 of each example
are APIs, server 3 a stand-in that answers ``/v2/ready`` with 503 and counts what else it gets.
"""

from __future__ import annotations

import http.client
import json
import os
import shutil
import socket
import ssl
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

pytestmark = pytest.mark.integration

if not os.environ.get("PATTERNSTUDIO_KAFKA"):
    pytest.skip("PATTERNSTUDIO_KAFKA is not set", allow_module_level=True)
pytest.importorskip("confluent_kafka")
pytest.importorskip("fastapi")

import httpx
from replicated import BOOTSTRAP, REPO, TOKEN, Api, Topics, wait

from patternstudio.sdk.client import Client
from patternstudio.sdk.errors import ApiClientError
from scripts.lab.labels import with_label
from tests.unit.certs import TestCerts, make_test_certs

HA = REPO / "deploy" / "ha"
LB_IMAGES = {
    "haproxy": "haproxy:3.0.7-alpine@sha256:7965ed622cc3be1311e9fc52c70a3f509b6bdcd9601f2b83e4eac05c3f8d829b",
    "nginx": "nginx:1.27.3-alpine@sha256:814a8e88df978ade80e584cc5b333144b9372a8e3c98872d07137dbf3b44d0e4",
}
NAME = "apis.test"
PREFIX = os.environ.get("PATTERNSTUDIO_LB_PREFIX", "t35")
HOST_NETWORK = sys.platform.startswith("linux")  # Docker Desktop reaches the host by its gateway
CHECK_S = 2.0  # how often the examples ask /v2/ready


def docker(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["docker", *with_label(args)], capture_output=True, text=True, timeout=180, check=check
    )  # labelled only under the lab runner


def free_port() -> int:
    with socket.create_server(("127.0.0.1", 0)) as s:
        return int(s.getsockname()[1])


@pytest.fixture(scope="module")
def certs(tmp_path_factory: pytest.TempPathFactory) -> TestCerts:
    if shutil.which("docker") is None or docker("version", check=False).returncode != 0:
        pytest.skip("Docker does not answer")
    for image in LB_IMAGES.values():
        if docker("image", "inspect", image, check=False).returncode != 0:
            docker("pull", "-q", image)
    return make_test_certs(tmp_path_factory.mktemp("certs"), ["127.0.0.1", NAME])


class NeverReady:
    """An HTTPS server that is not ready, as an API that is starting or cut off from Kafka."""

    def __init__(self, certs: TestCerts) -> None:
        self.asked_ready = 0
        self.other: list[str] = []
        stand_in = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def _answer(self) -> None:
                if self.path == "/v2/ready":
                    stand_in.asked_ready += 1
                    status, body = 503, b'{"error": {"code": "not_ready"}}'
                else:
                    stand_in.other.append(f"{self.command} {self.path}")
                    status, body = 200, b"{}"
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            do_GET = do_HEAD = do_POST = do_PUT = do_DELETE = _answer

            def log_message(self, *args: Any) -> None:
                pass

        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(str(certs.cert), str(certs.key))
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.server.socket = context.wrap_socket(
            self.server.socket, server_side=True, do_handshake_on_connect=False
        )
        self.port = int(self.server.server_address[1])
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


def tls_api(name: str, topics: Topics, logs: Path, certs: TestCerts) -> Api:
    api = Api(name, topics, logs)
    api.extra = ["--tls-cert", str(certs.cert), "--tls-key", str(certs.key)]
    api.http.close()
    api.http = httpx.Client(
        base_url=f"https://127.0.0.1:{api.port}",
        headers={"Authorization": f"Bearer {TOKEN}"},
        verify=ssl.create_default_context(cafile=str(certs.ca)),
        timeout=30,
    )
    return api


class Backends:
    def __init__(self, apis: list[Api], stand_in: NeverReady) -> None:
        self.apis = apis
        self.stand_in = stand_in
        self.topics = apis[0].topics

    @property
    def ports(self) -> list[int]:
        return [self.apis[0].port, self.apis[1].port, self.stand_in.port]


@pytest.fixture
def backends(certs: TestCerts, tmp_path: Path) -> Iterator[Backends]:
    topics = Topics("ps-lb")
    apis = [tls_api(f"api{i}", topics, tmp_path, certs) for i in (1, 2)]
    stand_in = NeverReady(certs)
    try:
        for api in apis:
            api.start()
        for api in apis:
            api.wait_started()
        yield Backends(apis, stand_in)
    finally:
        stand_in.close()
        for api in apis:
            api.kill()
            api.http.close()
        topics.delete("config", "rules", "events", "alerts", "webhooks")


class Balancer:
    """One load balancer in a container, with the example file of ``kind``."""

    def __init__(self, kind: str, backends: Backends, certs: TestCerts, directory: Path) -> None:
        self.kind = kind
        self.name = f"{PREFIX}-{kind}-{uuid.uuid4().hex[:8]}"
        self.port = free_port()
        self.context = ssl.create_default_context(cafile=str(certs.ca))
        files = directory / "lb"
        (files / "certs").mkdir(parents=True)
        shutil.copyfile(certs.ca, files / "certs" / "ca.pem")
        shutil.copyfile(certs.cert, files / "certs" / "lb.crt")
        shutil.copyfile(certs.key, files / "certs" / "lb.key")
        (files / "certs" / "lb.pem").write_bytes(certs.cert.read_bytes() + certs.key.read_bytes())
        for path in (files / "certs").iterdir():
            path.chmod(0o644)  # read by the user of the image
        config = (HA / f"{kind}.cfg" if kind == "haproxy" else HA / "nginx.conf").read_text("utf-8")
        for n, port in enumerate(backends.ports, start=1):
            config = config.replace(f"node{n}.example.org:8000", f"{NAME}:{port}")
            config = config.replace(f"node{n}.example.org", NAME)
        assert "example.org" not in config
        config = config.replace(":8443", f":{self.port}").replace(
            "listen 8443", f"listen {self.port}"
        )
        if HOST_NETWORK:  # the port of the checks of nginx must be free on the host too
            config = config.replace("8081", str(free_port()))  # listen and $ready_port
        shutil.copyfile(HA / "nginx-ready.js", files / "ready.js")
        (files / "config").write_text(config, encoding="utf-8", newline="\n")
        if kind == "haproxy":
            mounts = [
                f"{files / 'config'}:/usr/local/etc/haproxy/haproxy.cfg:ro",
                f"{files / 'certs'}:/usr/local/etc/haproxy/certs:ro",
            ]
        else:
            mounts = [
                f"{files / 'config'}:/etc/nginx/nginx.conf:ro",
                f"{files / 'ready.js'}:/etc/nginx/ready.js:ro",
                f"{files / 'certs'}:/etc/nginx/certs:ro",
            ]
        if HOST_NETWORK:
            network = ["--network", "host", "--add-host", f"{NAME}:127.0.0.1"]
        else:
            network = [
                "-p",
                f"127.0.0.1:{self.port}:{self.port}",
                "--add-host",
                f"{NAME}:host-gateway",
            ]
        volumes = [arg for mount in mounts for arg in ("-v", mount)]
        docker("run", "-d", "--name", self.name, *network, *volumes, LB_IMAGES[kind])
        try:
            wait(self._answers, f"{kind} answers", 60)
        except BaseException:
            self.close()
            raise

    def _answers(self) -> bool:
        running = docker("inspect", "-f", "{{.State.Running}}", self.name).stdout.strip()
        assert running == "true", self.logs()
        try:
            return self.request("GET", "/v2/health")[0] == 200
        except OSError:
            return False

    def request(self, method: str, path: str) -> tuple[int, bytes]:
        conn = self.https()
        try:
            conn.request(method, path, headers={"Authorization": f"Bearer {TOKEN}"})
            response = conn.getresponse()
            return response.status, response.read()
        finally:
            conn.close()

    def https(self, timeout_s: float = 10) -> http.client.HTTPSConnection:
        return http.client.HTTPSConnection(
            "127.0.0.1", self.port, timeout=timeout_s, context=self.context
        )

    def sdk(self) -> Client:
        http_client = httpx.Client(verify=self.context, timeout=10)
        return Client(f"https://127.0.0.1:{self.port}", TOKEN, http=http_client)

    def logs(self) -> str:
        done = docker("logs", "--tail", "50", self.name, check=False)
        return done.stdout + done.stderr

    def close(self) -> None:
        docker("rm", "-f", self.name, check=False)


@pytest.fixture(params=sorted(LB_IMAGES))
def balancer(
    request: pytest.FixtureRequest, backends: Backends, certs: TestCerts, tmp_path: Path
) -> Iterator[Balancer]:
    lb = Balancer(request.param, backends, certs, tmp_path)
    try:
        # both have asked the stand-in, so that they know it is not ready
        start = backends.stand_in.asked_ready
        wait(lambda: backends.stand_in.asked_ready >= start + 2, "two checks", 30)
        yield lb
    finally:
        lb.close()


def _write_alert(producer: Any, topics: Topics, match_id: str) -> float:
    """When the broker has it: the time from there on is that of the API and the load balancer."""
    doc = {"match_id": match_id, "rule_id": "r", "ts_ms": time.time_ns() // 1_000_000}
    producer.produce(topics["alerts"], value=json.dumps(doc).encode(), partition=0)
    assert producer.flush(30) == 0
    return time.monotonic()


def test_a_server_that_is_not_ready_gets_nothing(balancer: Balancer, backends: Backends) -> None:
    answers = [balancer.request("GET", "/v2/rules")[0] for _ in range(30)]
    assert answers == [200] * 30
    assert backends.stand_in.other == []


def test_the_frames_of_an_alert_stream_pass_at_once(balancer: Balancer, backends: Backends) -> None:
    """The heartbeat is 15 s: a frame in less than a second is not one that waited in a buffer."""
    from confluent_kafka import Producer

    producer: Any = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all"})
    assert producer.list_topics(
        backends.topics["alerts"], timeout=30
    )  # connected before the clock runs
    conn = balancer.https(timeout_s=30)
    try:
        conn.request("GET", "/v2/alerts/stream", headers={"Authorization": f"Bearer {TOKEN}"})
        response = conn.getresponse()
        assert response.status == 200
        assert response.readline() == b": open\n"  # sent at once by the API, before any alert
        for n in range(3):
            sent = _write_alert(producer, backends.topics, f"m{n}")
            frame: dict[str, str] = {}
            while frame.get("event") != "alert":
                frame = {}
                while line := response.readline().decode().rstrip("\n"):
                    name, _, value = line.partition(": ")
                    frame[name] = value
            assert json.loads(frame["data"])["match_id"] == f"m{n}"
            assert time.monotonic() - sent < 1.0
    finally:
        conn.close()


def test_sdk_calls_succeed_again_soon_after_an_api_is_killed(
    balancer: Balancer, backends: Backends
) -> None:
    calls: list[tuple[float, bool]] = []
    with balancer.sdk() as client:
        end = time.monotonic() + 4
        while time.monotonic() < end:  # all go well before
            client.rules.list()
        killed = time.monotonic()
        backends.apis[0].kill()
        while time.monotonic() < killed + 12:
            started = time.monotonic()
            try:
                client.rules.list()
                calls.append((started, True))
            except ApiClientError:
                calls.append((started, False))
            time.sleep(0.05)
    failed = [at - killed for at, ok in calls if not ok]
    assert not failed or max(failed) < 5.0, failed
    late = [ok for at, ok in calls if at - killed >= 5.0]
    assert len(late) > 20 and all(late)
    assert backends.stand_in.other == []

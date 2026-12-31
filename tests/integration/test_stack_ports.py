"""Every published port of both stacks refuses a stranger (design R21 of 3.0): Kafka without TLS, Kafka with TLS
but without a password or with a wrong one, the API and the metrics of the workers without a token.

Skipped unless ``PATTERNSTUDIO_STACK=1``; the stack of three machines also needs ``PATTERNSTUDIO_HA=1`` and
about 5 GB of memory for Docker::

    PATTERNSTUDIO_STACK=1 PATTERNSTUDIO_HA=1 python -m pytest -m integration tests/integration/test_stack_ports.py

``runtime`` starts ``docker-compose.runtime.yml`` from a fresh copy of this tree (``runtime_stack.py``), with
its ports moved to free ones of 127.0.0.1 so that it can run beside a stack of your own: Kafka by
``PATTERNSTUDIO_KAFKA_PORT``, the others by an override file. Every port that Docker then publishes is probed, by
the service behind it. ``ha`` takes three nodes of ``docker-compose.ha.yml`` (``ha.HaStack``), which publish only
their APIs: their Kafka listeners are probed from a container in the network of the nodes.
"""

from __future__ import annotations

import json
import os
import random
import socket
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

pytestmark = pytest.mark.integration

if os.environ.get("PATTERNSTUDIO_STACK") != "1":
    pytest.skip("PATTERNSTUDIO_STACK is not 1", allow_module_level=True)
pytest.importorskip("httpx")

import probes
from runtime_stack import RuntimeStack, fresh_clone, new_name

REFUSED = {"closed", "tls_required", "sasl_failed", 401}
OVERRIDE = """\
services:
  worker-1:
    ports: !override ["127.0.0.1:{metrics1}:9100"]
  worker-2:
    ports: !override ["127.0.0.1:{metrics2}:9100"]
  api:
    ports: !override ["127.0.0.1:{api}:8000"]
"""


def _free_ports(count: int) -> list[int]:
    """Ports below 32768: above it, Linux and Docker Desktop take ports for outgoing connections."""
    found: list[int] = []
    while len(found) < count:
        port = random.randint(20000, 32000)
        with socket.socket() as sock:
            try:
                sock.bind(("127.0.0.1", port))
            except OSError:
                continue
        if port not in found:
            found.append(port)
    return found


def _probe_kafka(host: str, port: int) -> list[Any]:
    return [probes.kafka_without_tls(host, port), probes.kafka_without_password(host, port)]


@pytest.fixture(scope="module")
def runtime(tmp_path_factory: pytest.TempPathFactory) -> Iterator[RuntimeStack]:
    kafka, api, metrics1, metrics2 = _free_ports(4)
    clone = fresh_clone(tmp_path_factory.mktemp("runtime"))
    override = "ports.override.yml"
    (clone / override).write_text(
        OVERRIDE.format(api=api, metrics1=metrics1, metrics2=metrics2), encoding="utf-8"
    )
    files = ("docker-compose.runtime.yml", override)
    stack = RuntimeStack(clone, new_name(), {"PATTERNSTUDIO_KAFKA_PORT": str(kafka)}, files)
    try:
        stack.compose("up", "-d", "--build", "--wait", "--wait-timeout", "300")
        yield stack
    finally:
        stack.close()


def _runtime_results(stack: RuntimeStack) -> dict[str, list[Any]]:
    """Each port that Docker publishes, probed by the service behind it."""
    published = sorted(
        {
            (row["Service"], int(publisher["PublishedPort"]))
            for row in stack.services()
            for publisher in row.get("Publishers") or []
            if publisher.get("PublishedPort")
        }
    )
    assert {service for service, _ in published} == {"kafka", "api", "worker-1", "worker-2"}, (
        published
    )
    results: dict[str, list[Any]] = {}
    for service, port in published:
        if service == "kafka":
            results[f"kafka 127.0.0.1:{port}"] = _probe_kafka("127.0.0.1", port)
        elif service == "api":
            results[f"api 127.0.0.1:{port}"] = [
                probes.http_without_token(f"https://127.0.0.1:{port}/v2/rules"),
                probes.http_without_token(f"https://127.0.0.1:{port}/v2/alerts"),
            ]
        else:
            results[f"metrics of {service} 127.0.0.1:{port}"] = [
                probes.http_without_token(f"http://127.0.0.1:{port}/metrics")
            ]
    return results


# Run in the container for clients of the HA stack: probes.py, then the Kafka listeners of the three nodes
HA_PROBES = """
import json
results = {}
for node in (1, 2, 3):
    for port in (9094, 9093):
        host = f"node{node}.test"
        results[f"kafka {host}:{port}"] = [kafka_without_tls(host, port), kafka_without_password(host, port)]
print("said:", json.dumps(results))
"""


def _ha_results(stack: Any) -> dict[str, list[Any]]:
    from ha import docker

    code = Path(probes.__file__).read_text(encoding="utf-8") + HA_PROBES
    done = docker("exec", "-i", stack.client, "python", "-", stdin=code)
    [line] = [ln for ln in done.stdout.splitlines() if ln.startswith("said: ")]
    results: dict[str, list[Any]] = json.loads(line.removeprefix("said: "))
    for node in (1, 2, 3):
        port = stack.compose(node, "port", "api", "8000").stdout.strip().rpartition(":")[2]
        results[f"api of node {node} 127.0.0.1:{port}"] = [
            probes.http_without_token(f"https://127.0.0.1:{port}/v2/rules"),
        ]
    return results


@pytest.mark.parametrize("name", ["runtime", "ha"])
def test_every_published_port_refuses_strangers(name: str, request: pytest.FixtureRequest) -> None:
    if name == "ha" and os.environ.get("PATTERNSTUDIO_HA") != "1":
        pytest.skip("PATTERNSTUDIO_HA is not 1")
    if name == "runtime":
        results = _runtime_results(request.getfixturevalue("runtime"))
    else:
        results = _ha_results(request.getfixturevalue("ha_stack"))
    assert results and all(result in REFUSED for got in results.values() for result in got), results
    # each kind of stranger was turned away where it should be: not by a port that is closed
    kafka = {where: got for where, got in results.items() if where.startswith("kafka ")}
    assert kafka and all(got == ["tls_required", "sasl_failed"] for got in kafka.values()), results
    http = {where: got for where, got in results.items() if where not in kafka}
    assert http and all(got == [401] * len(got) for got in http.values()), results


def test_the_runtime_stack_that_refuses_strangers_works(runtime: RuntimeStack) -> None:
    """The probes above met a stack that works, not one that refuses everybody: every service is healthy, and
    the two that only run once ended well."""
    rows = {row["Service"]: row for row in runtime.services()}
    assert {rows[s].get("Health") for s in ("kafka", "worker-1", "worker-2", "api")} == {
        "healthy"
    }, rows
    assert [rows[s]["ExitCode"] for s in ("init", "kafka-init")] == [0, 0], rows

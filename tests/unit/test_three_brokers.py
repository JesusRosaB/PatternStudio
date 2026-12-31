"""The addresses of the three brokers of the integration tests."""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
INTEGRATION = ROOT / "tests" / "integration"
FIRST_OUTGOING_PORT = 32768  # of Linux, net.ipv4.ip_local_port_range
ADVERTISE = "KAFKA_ADVERTISE_CONTROLLERS"  # Kafka 3.8 refuses a controller among the advertised
# where a fixed port of 127.0.0.1 is published for a test, or named for one
PUBLISHED = [
    *sorted(INTEGRATION.glob("*.py")),
    *sorted(INTEGRATION.glob("*.yml")),
    ROOT / ".github" / "workflows" / "ci.yml",
    ROOT / "CONTRIBUTING.md",
    ROOT / "scripts" / "lab" / "remote.py",
]


def test_no_outgoing_connection_can_take_the_ports_of_the_proxy() -> None:
    compose = (INTEGRATION / "docker-compose.three.yml").read_text(encoding="utf-8")
    ports = [int(p) for p in re.findall(r"PROXIED://127\.0\.0\.1:(\d+)", compose)]
    assert len(ports) == 3 and max(ports) < FIRST_OUTGOING_PORT
    source = (INTEGRATION / "test_replicated_webhooks.py").read_text(encoding="utf-8")
    assert re.findall(r"127\.0\.0\.1:(\d+)\{n\}=", source) == [str(ports[0])[:-1]]


def test_no_outgoing_connection_can_take_a_fixed_port_of_a_test() -> None:
    """A broker that a test stops and starts again needs its published port once more. Linux
    gives ports from 32768 up to outgoing connections, and one of them can hold the port
    meanwhile: then ``docker start`` fails with "address already in use"."""
    high = []
    for path in PUBLISHED:
        text = path.read_text(encoding="utf-8")
        for port in re.findall(r"(?:127\.0\.0\.1|localhost):(\d{4,5})\b", text):
            if int(port) >= FIRST_OUTGOING_PORT:
                high.append(f"{path.relative_to(ROOT).as_posix()}: {port}")
        for port in re.findall(r"""\bport\b[^\n]*=[^\n]*["'](\d{4,5})["']""", text):
            if int(port) >= FIRST_OUTGOING_PORT:
                high.append(f"{path.relative_to(ROOT).as_posix()}: {port}")
    assert high == []


def test_a_controller_is_advertised_only_by_its_name_on_the_brokers_network() -> None:
    """Kafka 3.9 and later tell the other controllers an address for the controller listener.
    Without one in the advertised listeners it is the host name of the container, which Docker
    resolves on "clients" too: a follower then still reached a leader that was cut off, voted
    against a new one, and the controller stayed on the side that the test had cut off."""
    compose = (INTEGRATION / "docker-compose.three.yml").read_text(encoding="utf-8")
    lines = [line for line in compose.splitlines() if "ADVERTISED_LISTENERS:" in line]
    assert len(lines) == 3
    for line in lines:
        (name,) = re.findall(r"BROKERS://(broker\d):9092", line)
        assert line.endswith(f"${{{ADVERTISE}:+,CONTROLLER://{name}:9093}}"), line
    workflow = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    jobs = re.split(r"\n  (?=[\w-]+:\n)", workflow)
    for job in jobs:
        for major, minor in re.findall(r"KAFKA_IMAGE: apache/kafka:(\d+)\.(\d+)", job):
            if (int(major), int(minor)) >= (3, 9):
                assert f'{ADVERTISE}: "1"' in job, job.split(":", 1)[0]


def test_the_three_brokers_are_named_alike_everywhere() -> None:
    compose = (INTEGRATION / "docker-compose.three.yml").read_text(encoding="utf-8")
    clients = ",".join(re.findall(r"CLIENTS://(127\.0\.0\.1:\d+)", compose))
    assert clients.count(",") == 2
    for path in PUBLISHED:
        text = path.read_text(encoding="utf-8")
        for named in re.findall(r"127\.0\.0\.1:\d+,127\.0\.0\.1:\d+,127\.0\.0\.1:\d+", text):
            assert named == clients, path

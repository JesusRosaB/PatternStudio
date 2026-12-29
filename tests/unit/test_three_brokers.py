"""The addresses of the three brokers of the integration tests."""

from __future__ import annotations

import re
from pathlib import Path

INTEGRATION = Path(__file__).resolve().parents[1] / "integration"
FIRST_OUTGOING_PORT = 32768  # of Linux, net.ipv4.ip_local_port_range


def test_no_outgoing_connection_can_take_the_ports_of_the_proxy() -> None:
    compose = (INTEGRATION / "docker-compose.three.yml").read_text(encoding="utf-8")
    ports = [int(p) for p in re.findall(r"PROXIED://127\.0\.0\.1:(\d+)", compose)]
    assert len(ports) == 3 and max(ports) < FIRST_OUTGOING_PORT
    source = (INTEGRATION / "test_replicated_webhooks.py").read_text(encoding="utf-8")
    assert re.findall(r"127\.0\.0\.1:(\d+)\{n\}=", source) == [str(ports[0])[:-1]]

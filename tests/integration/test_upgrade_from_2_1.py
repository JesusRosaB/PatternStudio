"""The upgrade from 2.1.0, step by step, as docs/high-availability.md, "Upgrade from 2.1", says (design 11, R37, R38),
and the one server of 2.1.0 upgraded in place (docs/api.md, "One server").

Skipped unless ``PATTERNSTUDIO_UPGRADE=1``. It needs Docker and git with the tag ``v2.1.0``::

    PATTERNSTUDIO_UPGRADE=1 python -m pytest -m integration tests/integration/test_upgrade_from_2_1.py -s

**Three machines.** Three nodes of the ``docker-compose.ha.yml`` of the tag, with its ``deploy/ha`` scripts (TLS,
passwords, the permissions of its ``init.sh``) and the images of the tag (``scripts/upgrade_images.sh``: 2.1.0 was not
published to a registry), then of this tree, on one computer, as ``tests/integration/ha.py`` runs them: the nodes
reach each other as ``node1.test`` to ``node3.test`` over a network of Docker. Node 1 runs two workers
(``--scale worker=2``). Through the API of 2.1: rules of every kind (filters, sequences, a join of two streams of the
shared events topic, an absence, sliding, tumbling and session windows, ``any_of``, ``all_of``), one with three versions,
two switched off, one deleted, two streams, and two webhooks with a secret header to a receiver. A producer without the
API (user ``producer``) writes 10 events a second into Kafka from then to the end.

After each step the alerts topic is compared with a replay of the events topic up to its end at that moment
(``upgrade_tools.py``, ``check``): nothing missing, nothing false, nothing different. Events and alerts are read
at one moment, and read again together while something is missing; every rule binds its events under their own
aliases, so an alert that binds an event after that moment is judged later, never against too few events. Copies of an alert may be in the
topic (counted), but ``GET /v2/alerts`` of each API gives each once, and the receiver gets each alert of its webhooks
once, with the secret header (and, after step 4, a valid signature). The replay runs the rules of 2.1 upgraded to
format 3, so its windows keep ``emit: every_event``: the alerts of 2.1 before the upgrade and those of 3.0 after it are
judged by one replay (D2). Pins (:class:`Pins`) are sequences and windows that are open across each step and close
after it: they must alert (R37), but across the way back.

Steps 0 to 6 of the guide, with its commands (the code blocks of the guide that the test reads are marked there);
after step 3 the way back to 2.1 once (a new config topic and rules topic, imported from the export of step 0, and the workers of
2.1), then steps 2 and 3 again. 2.1 cannot read the snapshots of 3.0: the workers of 2.1 log that the open runs are
lost, the pins across the way back give no alert, and the replay starts each partition afresh where they began. What differs
from three machines: one computer and one Docker network, so the firewall, the published ports and the clocks are not
under test; no machine without a broker runs 2.1 (one of 3.0 starts in step 6); the steps follow each other in
minutes, not days.

**One server.** The wheel of 2.1.0 (``old_releases.py``) serves a SQLite file with rules; then this tree serves the
same file: a backup ``FILE.2.1-backup`` byte for byte, the rules and versions upgraded, and a window of 2.1 alerts as it
did (a new window of 3.0 alerts at its close). Going back: 2.1 serves the backup, and refuses the moved file.

Names begin with ``PATTERNSTUDIO_UPGRADE_PREFIX`` (``ps-upgrade``); ports are free ones of 127.0.0.1 below 32768.
The test builds its images and removes them at the end, unless ``PATTERNSTUDIO_UPGRADE_IMAGES=PREFIX`` names images
that ``scripts/upgrade_images.sh PREFIX 2.1.0 tree`` built before; those stay. ``PATTERNSTUDIO_UPGRADE_LOGS=DIRECTORY``
gets the logs of every container and ``upgrade-2-1-report.json``.
"""

from __future__ import annotations

import filecmp
import json
import os
import re
import shutil
import ssl
import subprocess
import sys
import time
import uuid
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from tests.skips import skip_for

pytestmark = pytest.mark.integration

if os.environ.get("PATTERNSTUDIO_UPGRADE") != "1":
    skip_for("docker", "PATTERNSTUDIO_UPGRADE is not 1")

import httpx
import yaml
from ha import METRICS, REPO, docker
from old_releases import Server, environment, listing, run_env, same_rules, source
from runtime_stack import free_ports

PREFIX = os.environ.get("PATTERNSTUDIO_UPGRADE_PREFIX", "ps-upgrade")
IMAGES = os.environ.get("PATTERNSTUDIO_UPGRADE_IMAGES", "")
LOGS = os.environ.get("PATTERNSTUDIO_UPGRADE_LOGS", "")
GUIDE = REPO / "docs" / "high-availability.md"
NODES = (1, 2, 3)
HOSTS = {node: f"node{node}.test" for node in NODES}
BOOTSTRAP = ",".join(f"{host}:9094" for host in HOSTS.values())
WORKERS = {1: 2, 2: 1, 3: 1}  # workers of each node
EVENT_PARTITIONS = 3
EVENTS, ALERTS, CONFIG = "patternstudio.events", "patternstudio.alerts", "patternstudio.config"
GROUP = "patternstudio-worker"
TOOLS = "/tmp/tools"
RATE = 10  # events a second
SEQ_MS = 600_000  # far beyond any gap of the generator's events: no alert depends on the clock
LONG_MS = 3_600_000  # beyond the whole test
DAY_MS = 86_400_000  # a tumbling window that the test crosses only at midnight (UTC)
STEP_MARGIN_S = 900  # far more than one step takes (the whole test took under 10 minutes)
ABSENCE_MS = 30_000
SETTLED_MS = 20_000  # a worker fires an absence by its clock within this after it is due
HEADER, SECRET_TEXT = "X-Receiver-Token", f"receiver-secret-{uuid.uuid4().hex}"
LOST_RUNS = "restarting from the committed offset, open runs are lost"
INIT = ["--profile", "init", "run", "--rm", "init"]

# ------------------------------------------------------------------------------------------- rules of 2.1


def _is(value: str) -> dict[str, Any]:
    return {"kind": "cmp", "field": "type", "op": "==", "value": value}


def _amount(op: str, value: Any) -> dict[str, Any]:
    return {"kind": "cmp", "field": "amount", "op": op, "value": value}


def _rule(rule_id: str, pattern: dict[str, Any], **more: Any) -> dict[str, Any]:
    return {
        "ir_version": 2,
        "id": rule_id,
        "name": rule_id,
        "partition_by": ["sensor_id"],
        "pattern": pattern,
        **more,
    }


def _event(
    *where: dict[str, Any], stream: str = "default", alias: str | None = None
) -> dict[str, Any]:
    test = where[0] if len(where) == 1 else {"kind": "and", "items": list(where)}
    return {"kind": "event", "stream": stream, "where": test, **({"alias": alias} if alias else {})}


def _single(rule_id: str, *where: dict[str, Any]) -> dict[str, Any]:
    return _rule(rule_id, _event(*where))


def _sequence(rule_id: str, steps: list[dict[str, Any]], within_ms: int) -> dict[str, Any]:
    return _rule(rule_id, {"kind": "sequence", "within_ms": within_ms, "steps": steps})


def _types(*types: str) -> list[dict[str, Any]]:
    return [{"event": _event(_is(t))} for t in types]


def _window(
    rule_id: str, kind: str, of: str, agg: str, op: str, value: int, **spec: int
) -> dict[str, Any]:
    return _rule(
        rule_id,
        {
            "kind": "window",
            "where": _is(of),
            "window": {"type": kind, **spec},
            "field": "amount",
            "agg": agg,
            "op": op,
            "value": value,
        },
    )


ENABLED = [
    _single("big-order", _is("order"), _amount(">", 900)),
    _single("lucky", _amount("in", [7, 77, 777])),
    _sequence("login-logout", _types("login", "logout"), SEQ_MS),
    _sequence("order-pay", _types("order", "pay"), SEQ_MS),
    _sequence("login-order-pay", _types("login", "order", "pay"), SEQ_MS),
    # a join of two streams of the shared events topic
    _sequence(
        "order-then-card",
        [{"event": _event(_is("order"))}, {"event": _event(_is("pay"), stream="payments")}],
        SEQ_MS,
    ),
    _sequence(
        "transfer-no-logout",
        [{"event": _event(_is("transfer"))}, {"mode": "not", "event": _event(_is("logout"))}],
        ABSENCE_MS,
    ),
    _window("logins-sliding", "sliding", "login", "count", ">=", 3, size_ms=60_000),
    # tumbling and session windows alerted at every event in 2.1; upgraded, they still do (D2)
    _window("pays-tumbling", "tumbling", "pay", "sum", ">", 900, size_ms=60_000),
    _window("orders-session", "session", "order", "count", ">=", 2, gap_ms=30_000),
    _rule(
        "big-or-tiny",
        {
            "kind": "any_of",
            "items": [
                _event(_is("transfer"), _amount(">", 990)),
                _event(_is("pay"), _amount("<", 10)),
            ],
        },
    ),
    _rule(
        "login-and-pay",
        {
            "kind": "all_of",
            "within_ms": 120_000,
            # each part under its own alias, so that ``event_ids`` of an alert name both records
            "items": [_event(_is("login"), alias="login"), _event(_is("pay"), alias="pay")],
        },
    ),
    # the pins: open across a step, closed after it
    _sequence("pin-seq", _types("pin-open", "pin-close"), LONG_MS),
    _sequence("pin-chain", _types("pin-open", "pin-tick", "pin-close"), LONG_MS),
    _window("pin-window", "sliding", "pin-tick", "count", ">=", 3, size_ms=LONG_MS),
    _window("pin-tumbling", "tumbling", "pin-tick", "count", ">=", 3, size_ms=DAY_MS),
]
WINDOWS = ("logins-sliding", "pays-tumbling", "orders-session", "pin-window", "pin-tumbling")
DISABLED = [
    _single("off-login", _is("login")),
    _sequence("off-order-order", _types("order", "order"), SEQ_MS),
]
GONE = _single("gone", _is("logout"))
EARLIER = {  # the versions before the final one
    "big-order": [_single("big-order", _is("order"), _amount(">", v)) for v in (500, 800)],
    "login-logout": [_sequence("login-logout", _types("login", "logout"), 300_000)],
    "off-login": [_single("off-login", _is("pay"))],
}
STREAMS = {
    "default": {
        "fields": {"sensor_id": "string", "type": "string", "amount": "number"},
        "description": "shop",
    },
    "payments": {
        "fields": {"sensor_id": "string", "type": "string", "amount": "number"},
        "description": "cards",
    },
}
HOOKS = {
    "all": [],
    "seq": ["login-logout", "order-then-card"],
}  # name -> rule_ids (none: every rule)
# step 6: a rule keyed by another field than the key of the events: the routers copy its events (R28)
ROUTED = {
    "ir_version": 3,
    "id": "routed-probe",
    "name": "routed-probe",
    "partition_by": ["type"],
    "pattern": {"kind": "event", "where": _is("route-probe")},
}


def _judged_rules() -> list[dict[str, Any]]:
    """What the replay runs: the enabled rules as 2.1 stored them (upgraded by the replay), and the routed one,
    whose alerts only have to carry its name (its events are on a routed topic)."""
    return [*ENABLED, {"rule_id": ROUTED["id"], "rule": ROUTED, "version_only": True}]


# ------------------------------------------------------------------------------------------- Compose files
OVERRIDE_21 = """\
services:
  kafka:
    ports: !reset []
    volumes: ["certs:/certs:ro"]
    networks:
      default: {{aliases: [{host}]}}
  worker:
    image: {images}-runtime:2.1.0
    ports: !reset []
    volumes: !override ["certs:/certs:ro"]
  api:
    image: {images}-api:2.1.0
    ports: !override ["127.0.0.1:{api_port}:8000"]
    volumes: !override ["certs:/certs:ro"]
    environment:
      PATTERNSTUDIO_API_ALLOW_PRIVATE_WEBHOOKS: "1"  # the receiver is in the network of Docker
networks:
  default: !override {{external: true, name: {network}}}
volumes:
  certs: {{external: true, name: {network}-certs{node}}}
"""
OVERRIDE_30 = """\
services:
  kafka:
    ports: !reset []
    volumes:  # in place of the three files of the broker, by their target
      - {{type: volume, source: certs, target: /certs/ca.pem, read_only: true, volume: {{subpath: ca.pem}}}}
      - {{type: volume, source: certs, target: /certs/node.crt, read_only: true, volume: {{subpath: node.crt}}}}
      - {{type: volume, source: certs, target: /certs/node.key, read_only: true, volume: {{subpath: node.key}}}}
    networks:
      default: {{aliases: [{host}]}}
  worker:
    image: {images}-runtime:tree
    ports: !reset []
    volumes: !override ["certs:/certs:ro"]
  router:
    image: {images}-runtime:tree
    ports: !reset []
    volumes: !override ["certs:/certs:ro"]
  api:
    image: {images}-api:tree
    ports: !override ["127.0.0.1:{api_port}:8000"]
    volumes: !override ["certs:/certs:ro"]
    environment:
      PATTERNSTUDIO_API_ALLOW_PRIVATE_WEBHOOKS: "1"
      PATTERNSTUDIO_API_WEBHOOK_ALLOW_HTTP: "true"  # the receiver of the webhooks of 2.1 has http:// (D5)
networks:
  default: !override {{external: true, name: {network}}}
volumes:
  certs: {{external: true, name: {network}-certs{node}}}
"""
# the workers of a machine without a broker (profile "worker"), with the files of node 1
OVERRIDE_EXTRA = """\
services:
  worker-extra:
    image: {images}-runtime:tree
    ports: !reset []
    volumes: !override ["certs:/certs:ro"]
networks:
  default: !override {{external: true, name: {network}}}
volumes:
  certs: {{external: true, name: {network}-certs1}}
"""

# 2.1: the secrets of docker-compose.ha.yml of the tag, by its scripts (as its tests/integration/ha.py made them)
MAKE_CERTS_21 = """
set -e
{
/ha/make-certs.sh ca /tmp/ca
for n in 1 2 3; do
  /ha/make-certs.sh node /tmp/ca node$n node$n.test
  cp /tmp/ca/node$n/* /certs$n/
  chown -R 10001 /certs$n
done
} >&2
cat /tmp/ca/ca.pem
"""
# step 1 of the guide: "From 2.1: the certificates of the APIs", with the scripts of this tree
PREPARE_30 = """
set -e
{
/ha/make-certs.sh api-ca /tmp/api-ca
openssl rand -hex 24 > /tmp/metrics.token
openssl rand 32 > /tmp/api-secret.key
(umask 077; openssl genpkey -algorithm ed25519 -out /tmp/rules-signing.key 2> /dev/null)
openssl pkey -in /tmp/rules-signing.key -pubout -out /tmp/rules-signing.pub
for n in 1 2 3; do
  /ha/make-certs.sh api /tmp/api-ca node$n node$n.test
  cp /tmp/api-ca/node$n/api.* /tmp/metrics.token /tmp/api-secret.key /tmp/rules-signing.key /tmp/rules-signing.pub /certs$n/
  chown -R 10001 /certs$n
done
} >&2
"""
RECEIVER = r"""
import hashlib, hmac, json, re, sys, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HEADER, VALUE = sys.argv[1], sys.argv[2]
secrets, log, lock = {}, [], threading.Lock()


def signed(keys, header, body):
    parts = [p.partition("=")[::2] for p in header.split(",")]
    times = [v for k, v in parts if k == "t" and v.isdigit()]
    hexes = [v for k, v in parts if k == "sha256" and re.fullmatch(r"[0-9a-f]{64}", v)]
    if len(times) != 1 or abs(time.time() - int(times[0])) > 300:
        return False
    macs = [hmac.new(k.encode(), times[0].encode() + b"." + body, hashlib.sha256).hexdigest() for k in keys]
    return any(hmac.compare_digest(h, m) for h in hexes for m in macs)


class Receiver(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        kind, _, hook = self.path.strip("/").partition("/")
        if kind == "secret":  # the secret of a webhook, given to the receiver (step 4)
            with lock:
                secrets.setdefault(hook, []).insert(0, body.decode())
            self.send_response(204)
            self.end_headers()
            return
        try:
            match_id = json.loads(body)["match_id"]
        except Exception:
            match_id = None
        with lock:
            keys = list(secrets.get(hook, []))
        signature = self.headers.get("PatternStudio-Signature")
        ok = bool(signature) and bool(keys) and signed(keys, signature, body)
        entry = {"hook": hook, "match_id": match_id, "idempotency_key": self.headers.get("Idempotency-Key"),
                 "header_ok": self.headers.get(HEADER) == VALUE, "signed": ok, "accepted": ok or not keys,
                 "at": time.time()}
        with lock:
            log.append(entry)
        self.send_response(204 if entry["accepted"] else 401)
        self.end_headers()

    def do_GET(self):
        with lock:
            data = json.dumps(log).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


ThreadingHTTPServer(("0.0.0.0", 8080), Receiver).serve_forever()
"""


def _wait(condition: Callable[[], Any], what: str, limit_s: float = 180) -> Any:
    deadline = time.monotonic() + limit_s
    while True:
        found = condition()
        if found:
            return found
        assert time.monotonic() < deadline, f"not in {limit_s:.0f} s: {what}"
        time.sleep(2)


def _ok(answer: Any, *codes: int) -> Any:
    assert answer.status_code in (codes or (200, 201, 204)), answer.text
    return answer.json() if answer.content else None


def guide_block(marker: str, language: str = "yaml") -> str:
    """The code block of the guide that follows the line ``marker`` (the test runs what the guide shows)."""
    text = GUIDE.read_text("utf-8")
    start = text.index(marker)
    found = re.search(rf"```{language}\n(.*?)```", text[start:], re.DOTALL)
    assert found, marker
    return found.group(1)


def guide_lines(marker: str) -> list[tuple[str, list[str]]]:
    """The lines of a bash block of the guide, each ``ha[21] --profile init run --rm init [TOOL ...]``: the version
    of its Compose file, and the rest of the line."""
    out = []
    for line in guide_block(marker, "bash").strip().splitlines():
        words = line.split()
        assert words[0] in ("ha", "ha21") and words[1:6] == INIT, line
        out.append(("2.1" if words[0] == "ha21" else "3.0", words[6:]))
    return out


class Cluster:
    """Three nodes, of 2.1.0 first and of this tree later, with one Compose project each."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.name = f"{PREFIX}-{uuid.uuid4().hex[:8]}"
        self.images = IMAGES or self.name
        self.built = not IMAGES
        self.old = directory / "old"  # the Compose file and the scripts of the tag
        self.volumes = [f"{self.name}-certs{n}" for n in NODES] + [f"{self.name}-backup"]
        self.backup = self.volumes[-1]
        self.client = f"{self.name}-client"
        self.receiver = f"{self.name}-receiver"
        self.generator = f"{self.name}-generator"
        self.containers: list[str] = []
        self.env: dict[str, str] = {}
        ports = free_ports(len(NODES) + 1)
        self.api_ports = dict(zip(NODES, ports, strict=False))
        self.receiver_port = ports[-1]
        self.upgrade = directory / "upgrade.yml"

    # ------------------------------------------------------------ life
    def start(self) -> None:
        if self.built:
            done = subprocess.run(
                [
                    shutil.which("bash") or "bash",
                    "scripts/upgrade_images.sh",
                    self.images,
                    "2.1.0",
                    "tree",
                ],
                cwd=REPO,
                capture_output=True,
                text=True,
                timeout=1800,
                check=False,
            )
            assert done.returncode == 0, done.stdout + done.stderr
        source("v2.1.0", self.old, "docker-compose.ha.yml", "deploy/ha")
        docker("network", "create", self.name)
        for volume in self.volumes:
            docker("volume", "create", volume)
        self._secrets_21()
        for node in NODES:
            for version, text in (("2.1", OVERRIDE_21), ("3.0", OVERRIDE_30)):
                override = text.format(
                    host=HOSTS[node],
                    images=self.images,
                    api_port=self.api_ports[node],
                    network=self.name,
                    node=node,
                )
                (self.directory / f"override{version}-{node}.yml").write_text(
                    override, encoding="utf-8"
                )
        # the first start of the guide of 2.1
        for node in NODES:
            self.compose(node, "2.1", "up", "-d", "kafka")
        out = self.init("2.1")
        assert out.returncode == 0, out.stdout[-3000:]
        image = f"{self.images}-runtime:tree"
        docker(
            "run",
            "-d",
            "--init",
            "--name",
            self.client,
            "--network",
            self.name,
            "-v",
            f"{self.volumes[0]}:/certs:ro",
            "--entrypoint",
            "sleep",
            image,
            "infinity",
        )
        self.containers.append(self.client)
        docker("exec", "-u", "0", self.client, "mkdir", "-p", TOOLS)
        docker("cp", str(REPO / "scripts"), f"{self.client}:{TOOLS}/scripts")
        docker(
            "cp",
            str(Path(__file__).with_name("upgrade_tools.py")),
            f"{self.client}:{TOOLS}/upgrade_tools.py",
        )
        docker(
            "run",
            "-d",
            "--name",
            self.receiver,
            "--network",
            self.name,
            "--network-alias",
            "receiver.test",
            "-p",
            f"127.0.0.1:{self.receiver_port}:8080",
            "--entrypoint",
            "python",
            image,
            "-c",
            RECEIVER,
            HEADER,
            SECRET_TEXT,
        )
        self.containers.append(self.receiver)
        for node in NODES:
            self.compose(
                node,
                "2.1",
                "up",
                "-d",
                "--no-build",
                "--scale",
                f"worker={WORKERS[node]}",
                "worker",
                "api",
            )
        _wait(self.all_serve, "every API of 2.1 answers", 240)

    def close(self) -> None:
        """Removes what this run made, and nothing else."""
        self.keep_logs()
        for name in self.containers:
            docker("rm", "-f", "-v", name, check=False)
        for node in NODES:
            for version in ("3.0", "2.1"):
                if (self.directory / f"override{version}-{node}.yml").exists():
                    self.compose(
                        node,
                        version,
                        "--profile",
                        "init",
                        "--profile",
                        "worker",
                        "down",
                        "-v",
                        "-t",
                        "10",
                        check=False,
                    )
        if (self.directory / "override-extra.yml").exists():
            self.extra("down", "-v", "-t", "10", check=False)
        for volume in self.volumes:
            docker("volume", "rm", volume, check=False)
        docker("network", "rm", self.name, check=False)
        if self.built:
            for kind in ("runtime", "api"):
                docker(
                    "image",
                    "rm",
                    f"{self.images}-{kind}:2.1.0",
                    f"{self.images}-{kind}:tree",
                    check=False,
                )

    def keep_logs(self) -> None:
        if not LOGS:
            return
        where = Path(LOGS)
        where.mkdir(parents=True, exist_ok=True)
        for node in NODES:
            if (self.directory / f"override3.0-{node}.yml").exists():
                text = self.compose(node, "3.0", "logs", "--timestamps", check=False).stdout
                (where / f"node{node}.log").write_text(text, encoding="utf-8")
        if (self.directory / "override-extra.yml").exists():
            (where / "extra.log").write_text(
                self.extra("logs", "--timestamps", check=False).stdout, encoding="utf-8"
            )
        for name in self.containers:
            (where / f"{name}.log").write_text(self.logs(name), encoding="utf-8")

    # ------------------------------------------------------------ Compose
    def compose(
        self,
        node: int,
        version: str,
        *args: str,
        check: bool = True,
        upgrade: bool = False,
        limit_s: float = 600,
        env: dict[str, str] | None = None,
    ) -> Any:
        """``ha21 ...`` or ``ha ...`` of the guide on node ``node``; ``upgrade``: with ``upgrade.yml`` too."""
        base = (
            self.old / "docker-compose.ha.yml"
            if version == "2.1"
            else REPO / "docker-compose.ha.yml"
        )
        files = ["-f", str(base), "-f", str(self.directory / f"override{version}-{node}.yml")]
        if upgrade:
            files += ["-f", str(self.upgrade)]
        return docker(
            "compose",
            "-p",
            f"{self.name}-{node}",
            "--env-file",
            str(self.directory / f"node{node}.env"),
            *files,
            *args,
            check=check,
            limit_s=limit_s,
            env=env,
        )

    def extra(self, *args: str, check: bool = True) -> Any:
        """The profile ``worker`` with ``worker.env``, as a machine without a broker runs it."""
        files = [
            "-f",
            str(REPO / "docker-compose.ha.yml"),
            "-f",
            str(self.directory / "override-extra.yml"),
        ]
        return docker(
            "compose",
            "-p",
            f"{self.name}-extra",
            "--env-file",
            str(self.directory / "worker.env"),
            *files,
            "--profile",
            "worker",
            *args,
            check=check,
            limit_s=600,
        )

    def init(self, version: str) -> Any:
        """``ha[21] --profile init run --rm init`` on node 1."""
        return self.compose(
            1,
            version,
            *INIT[:4],
            "-T",
            "-e",
            f"EVENT_PARTITIONS={EVENT_PARTITIONS}",
            "init",
            check=False,
        )

    def kafka_tool(self, version: str, *tool: str) -> str:
        """``ha[21] --profile init run --rm init TOOL ...`` on node 1: a tool of Kafka as the user broker."""
        lines = str(self.compose(1, version, *INIT[:4], "-T", "init", *tool).stdout).splitlines(
            keepends=True
        )
        return "".join(line for line in lines if not line.startswith(" Container "))

    def guide(self, marker: str, between: Callable[[int], None] | None = None) -> None:
        """Runs the lines of a block of the guide; ``between(n)`` after line ``n``."""
        for n, (version, tool) in enumerate(guide_lines(marker)):
            if tool:
                self.kafka_tool(version, *tool)
            else:
                out = self.init(version)
                assert out.returncode == 0, out.stdout[-3000:]
            if between:
                between(n)

    def container(self, node: int, service: str, index: int = 1) -> str:
        return f"{self.name}-{node}-{service}-{index}"

    def logs(self, name: str) -> str:
        return str(docker("logs", name, check=False).stdout)

    def wait_in_sync(self) -> None:
        _wait(
            lambda: (
                self.kafka_tool(
                    "3.0", "kafka-topics.sh", "--describe", "--under-replicated-partitions"
                ).strip()
                == ""
            ),
            "every partition has its three replicas in sync",
            300,
        )

    # ------------------------------------------------------------ tools in the network
    def tool(self, user: str, **args: Any) -> Any:
        """``upgrade_tools.py`` in the client container, logged in as ``user``."""
        settings = {
            "PATTERNSTUDIO_KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
            "PATTERNSTUDIO_KAFKA_SASL_MECHANISM": "PLAIN",
            "PATTERNSTUDIO_KAFKA_SASL_USERNAME": user,
            "PATTERNSTUDIO_KAFKA_SASL_PASSWORD": self.env[f"PATTERNSTUDIO_{user.upper()}_PASSWORD"],
            "PATTERNSTUDIO_KAFKA_SSL_CA_LOCATION": "/certs/ca.pem",
        }
        env = [f"--env={k}={v}" for k, v in settings.items()]
        done = docker(
            "exec",
            "-i",
            *env,
            self.client,
            "python",
            f"{TOOLS}/upgrade_tools.py",
            stdin=json.dumps({"bootstrap": BOOTSTRAP, **args}),
            check=False,
            limit_s=900,
        )
        found = re.findall(r"^said: (.*?)\r?$", done.stdout, re.MULTILINE)
        assert done.returncode == 0 and found, done.stdout[-3000:]
        return json.loads(found[-1])

    def ends(self, topic: str) -> dict[str, int]:
        return {str(p): o for p, o in self.tool("broker", command="ends", topic=topic).items()}

    def committed(self) -> dict[str, int]:
        return {
            str(p): o
            for p, o in self.tool("broker", command="committed", group=GROUP, topic=EVENTS).items()
        }

    # ------------------------------------------------------------ the APIs
    def http(self, node: int) -> httpx.Client:
        tls = (
            ssl.create_default_context()
        )  # 127.0.0.1: neither the name nor the CA is under test here
        tls.check_hostname, tls.verify_mode = False, ssl.CERT_NONE
        return httpx.Client(
            base_url=f"https://127.0.0.1:{self.api_ports[node]}",
            verify=tls,
            timeout=60,
            headers={"Authorization": f"Bearer {self.env['PATTERNSTUDIO_API_TOKENS']}"},
        )

    def serves(self, node: int) -> bool:
        try:
            with self.http(node) as client:
                return bool(client.get("/v2/ready").status_code == 200)
        except httpx.HTTPError:
            return False

    def all_serve(self) -> bool:
        return all(self.serves(node) for node in NODES)

    def api_metric(self, node: int, name: str) -> float:
        with self.http(node) as client:
            text = client.get("/v2/metrics").text
        found = re.search(rf"^patternstudio_{name} (\S+)$", text, re.MULTILINE)
        assert found, (name, text[-2000:])
        return float(found.group(1))

    # ------------------------------------------------------------ secrets
    def _script(self, image: str, scripts: Path, code: str) -> str:
        mounts = [f"--volume={v}:/certs{n}" for n, v in zip(NODES, self.volumes, strict=False)]
        done = docker(
            "run",
            "--rm",
            "-u",
            "0",
            "-v",
            f"{scripts}:/ha:ro",
            *mounts,
            "--entrypoint",
            "bash",
            image,
            "-c",
            code,
        )
        return str(done.stdout)

    def _secrets_21(self) -> None:
        image = f"{self.images}-runtime:2.1.0"
        scripts = self.old / "deploy" / "ha"
        out = self._script(image, scripts, MAKE_CERTS_21)
        (self.directory / "ca.pem").write_text(
            out[out.index("-----BEGIN") :], encoding="utf-8", newline="\n"
        )
        make = f"/ha/new-cluster.sh /tmp/env {','.join(HOSTS.values())} >&2 && cd /tmp/env && "
        files = self._script(
            image, scripts, make + 'for n in 1 2 3; do echo "==== $n"; cat node$n.env; done'
        )
        extra = (
            f"PATTERNSTUDIO_CERTS={self.directory.as_posix()}\n"
            "PATTERNSTUDIO_CLOCK_CHECK=warn\n"  # the clock of this computer is not under test
            "PATTERNSTUDIO_API_EVENT_KEY_FIELDS=sensor_id\n"
        )
        for part in files.split("==== ")[1:]:
            node, _, text = part.partition("\n")
            text = text.replace("BIND_ADDRESS=\n", "BIND_ADDRESS=127.0.0.1\n") + extra
            (self.directory / f"node{node}.env").write_text(text, encoding="utf-8")
        self._read_env()

    def _read_env(self) -> None:
        text = (self.directory / "node1.env").read_text("utf-8")
        pairs = (
            line.split("=", 1)
            for line in text.splitlines()
            if "=" in line and not line.startswith("#")
        )
        self.env = dict(pairs)

    def add_passwords(self) -> None:
        """Step 0: the passwords of the users worker-extra and router in each env file, the same on all three."""
        extra, router = os.urandom(24).hex(), os.urandom(24).hex()
        for node in NODES:
            path = self.directory / f"node{node}.env"
            text = path.read_text("utf-8")
            text += f"PATTERNSTUDIO_WORKER_EXTRA_PASSWORD={extra}\nPATTERNSTUDIO_ROUTER_PASSWORD={router}\n"
            path.write_text(text, encoding="utf-8")
        self._read_env()

    def prepare_30(self) -> None:
        """Step 1: the files of 3.0 in the certificates of each node."""
        self._script(f"{self.images}-runtime:tree", REPO / "deploy" / "ha", PREPARE_30)

    # ------------------------------------------------------------ the workers of 3.0
    def worker_metric(self, container: str, name: str, labels: str = "") -> float:
        text = docker("exec", container, "python", "-c", METRICS, check=False).stdout
        total = 0.0
        for line in text.splitlines():
            if line.startswith(f"patternstudio_{name}") and labels in line:
                total += float(line.rsplit(" ", 1)[1])
        return total

    def workers(self) -> list[str]:
        return [
            self.container(node, "worker", i) for node in NODES for i in range(1, WORKERS[node] + 1)
        ]

    def workers_up(self, version: str, says: str, upgrade: bool = False) -> None:
        """The workers of every node, as many as before; each one logs ``says``."""
        for node in NODES:
            self.compose(
                node,
                version,
                "up",
                "-d",
                "--no-deps",
                "--scale",
                f"worker={WORKERS[node]}",
                "worker",
                upgrade=upgrade,
            )
        for worker in self.workers():
            _wait(lambda w=worker: says in self.logs(w), f"{worker} says {says!r}")


# ------------------------------------------------------------------------------------------- traffic and pins
class Pins:
    """Events of their own, each for a key of its own, sent before a step (:meth:`begin`) and after it
    (:meth:`end`). Each key gives one alert of ``pin-seq``, ``pin-chain``, ``pin-window`` and ``pin-tumbling`` that binds
    its closing events, if the runs stayed open across the step."""

    RULES = ("pin-seq", "pin-chain", "pin-window", "pin-tumbling")

    def __init__(self, cluster: Cluster) -> None:
        self.cluster = cluster
        self.number = 10**9  # far from the numbers of the generator
        self.sent: dict[str, dict[str, list[str]]] = {}  # key -> type -> event ids

    def _send(self, kinds: list[tuple[str, str]]) -> None:
        events = []
        for user, kind in kinds:
            self.number += 1
            events.append(
                {
                    "run": "pins",
                    "number": self.number,
                    "sensor_id": user,
                    "type": kind,
                    "amount": 500,
                }
            )
        ids = self.cluster.tool(
            "producer", command="send", topic=EVENTS, events=events, key_field="sensor_id"
        )
        for (user, kind), event_id in zip(kinds, ids, strict=True):
            assert event_id.startswith(f"{EVENTS}:"), event_id
            self.sent.setdefault(user, {}).setdefault(kind, []).append(event_id)

    def begin(self, label: str, keys: int = 6) -> list[str]:
        users = [f"pin-{label.replace(' ', '-')}-{i}" for i in range(keys)]
        self._send([(u, k) for u in users for k in ("pin-open", "pin-tick", "pin-tick")])
        need: dict[str, int] = {}
        for user in users:
            for ids in self.sent[user].values():
                for event_id in ids:
                    _, partition, offset = event_id.rsplit(":", 2)
                    need[partition] = max(need.get(partition, 0), int(offset) + 1)
        _wait(
            lambda: all(self.cluster.committed().get(p, -1) >= o for p, o in need.items()),
            f"the workers have read the pins of {label}",
            300,
        )
        return users

    def end(self, users: list[str]) -> None:
        self._send([(u, k) for u in users for k in ("pin-close", "pin-tick")])

    def alerts(self, users: list[str]) -> dict[str, list[str]]:
        """For each rule of the pins, the keys whose alert binds their closing event."""
        got: dict[str, list[str]] = {rule: [] for rule in self.RULES}
        found = self.cluster.tool("broker", command="pins", topic=ALERTS, users=users)
        for user in users:
            sent = self.sent[user]
            [close], last = sent["pin-close"], sent["pin-tick"][-1]
            wanted = {
                "pin-seq": close,
                "pin-chain": close,
                "pin-window": last,
                "pin-tumbling": last,
            }
            for rule, event_id in wanted.items():
                if event_id in found.get(f"{rule} {user}", []):
                    got[rule].append(user)
        return got


class Report:
    def __init__(self) -> None:
        self.doc: dict[str, Any] = {"steps": {}, "checks": []}

    def save(self) -> None:
        if LOGS:
            Path(LOGS).mkdir(parents=True, exist_ok=True)
            (Path(LOGS) / "upgrade-2-1-report.json").write_text(
                json.dumps(self.doc, indent=2), encoding="utf-8"
            )


class Judge:
    """The checks of the module doc, after each step."""

    def __init__(self, cluster: Cluster, report: Report) -> None:
        self.cluster = cluster
        self.report = report
        self.resets: dict[str, list[int]] = {}
        self.hooks: list[dict[str, Any]] = []  # name, rule_ids, from, until

    def check(
        self,
        what: str,
        windows: bool = True,
        until: dict[str, int] | None = None,
        settled_ms: int | None = None,
    ) -> dict[str, Any]:
        """``until``: the offsets of the events topic to judge up to (no worker reads on: those committed).
        ``settled_ms``: the alerts due by the clock so long ago must have come, though no event passed them."""
        said = self.cluster.tool(
            "broker",
            command="check",
            events=EVENTS,
            alerts=ALERTS,
            rules=_judged_rules(),
            resets=self.resets,
            webhooks=self.hooks,
            receiver="http://receiver.test:8080/log",
            limit_s=300,
            until=until,
            overdue_settled_ms=settled_ms,
        )
        consumers = {node: self._consumers(node) for node in NODES if self.cluster.serves(node)}
        summary = {k: v for k, v in said.items() if k != "ends"}
        summary["api_consumers"] = consumers
        print(f"{what}: {json.dumps(summary)}")
        self.report.doc["checks"].append({"check": what, **summary})
        self.report.save()
        assert said["expected"] > 0 and said["events"] > 0, said
        assert said["missing"] == said["false"] == said["differs"] == [], (what, said)
        assert said["junk"] == 0, (what, said)
        for name, hook in said["webhooks"].items():
            assert hook["missing"] == hook["false"] == [], (what, name, hook)
            assert hook["repeats"] == hook["without_header"] == hook["key_differs"] == 0, (
                what,
                name,
                hook,
            )
        for node, (count, repeats) in consumers.items():
            assert count > 0 and repeats == 0, (what, node, consumers)
        # the windows of 2.1 alert as they did: the replay, with every_event, expects alerts of each (a minute in)
        assert not windows or all(said["expected_by_rule"].get(r, 0) > 0 for r in WINDOWS[:3]), (
            said["expected_by_rule"]
        )
        return said

    def _consumers(self, node: int) -> tuple[int, int]:
        """``GET /v2/alerts`` of an API, as a client reads it: how many, and how many came twice."""
        with self.cluster.http(node) as client:
            alerts = _ok(client.get("/v2/alerts", params={"limit": 1000}))["alerts"]
        ids = Counter(str(a["match_id"]) for a in alerts)
        return len(ids), sum(ids.values()) - len(ids)

    def add_hooks(self, api: httpx.Client, suffix: str) -> None:
        """The webhooks of ``HOOKS`` through ``api``; they must get the alerts written from a moment after."""
        made = []
        for name, rule_ids in HOOKS.items():
            body = {
                "url": f"http://receiver.test:8080/hook/{name}{suffix}",
                "rule_ids": rule_ids,
                "headers": {HEADER: SECRET_TEXT},
                "description": f"{name}{suffix}",
            }
            _ok(api.post("/v2/webhooks", json=body), 201)
            made.append((f"{name}{suffix}", rule_ids))
        time.sleep(5)  # every API has them
        start = self.cluster.ends(ALERTS)
        self.hooks += [
            {"name": name, "rule_ids": rule_ids, "from": start} for name, rule_ids in made
        ]

    def end_hooks(self) -> None:
        until = self.cluster.ends(ALERTS)
        for hook in self.hooks:
            hook.setdefault("until", until)


# ------------------------------------------------------------------------------------------- the steps
def _setup_21(api: httpx.Client) -> None:
    """Streams, rules with their versions, switched off, deleted: through the API of 2.1."""
    for name, body in STREAMS.items():
        _ok(api.put(f"/v2/streams/{name}", json=body), 200, 201)
    for rule in [*ENABLED, *DISABLED, GONE]:
        versions = [*EARLIER.get(rule["id"], []), rule]
        _ok(api.post("/v2/rules", json=versions[0]), 201)
        for later in versions[1:]:
            _ok(api.put(f"/v2/rules/{rule['id']}", json=later))
    for rule in DISABLED:
        _ok(api.post(f"/v2/rules/{rule['id']}/disable"))
    _ok(api.delete("/v2/rules/gone"), 204)


def _generator(cluster: Cluster) -> None:
    """``scripts/event_generator.py`` to Kafka as the user ``producer``, until the test stops it."""
    settings = {
        "PATTERNSTUDIO_KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
        "PATTERNSTUDIO_KAFKA_SASL_MECHANISM": "PLAIN",
        "PATTERNSTUDIO_KAFKA_SASL_USERNAME": "producer",
        "PATTERNSTUDIO_KAFKA_SASL_PASSWORD": cluster.env["PATTERNSTUDIO_PRODUCER_PASSWORD"],
        "PATTERNSTUDIO_KAFKA_SSL_CA_LOCATION": "/certs/ca.pem",
    }
    env = [part for k, v in settings.items() for part in ("-e", f"{k}={v}")]
    docker(
        "create",
        "--init",
        "--name",
        cluster.generator,
        "--network",
        cluster.name,
        "-v",
        f"{cluster.volumes[0]}:/certs:ro",
        *env,
        "--entrypoint",
        "python",
        f"{cluster.images}-runtime:tree",
        "/tmp/scripts/event_generator.py",
        "--target",
        "kafka",
        "--bootstrap",
        BOOTSTRAP,
        "--events-topic",
        EVENTS,
        "--rate",
        str(RATE),
        "--seconds",
        "1000000",
        "--streams",
        "default,payments",
        "--journal",
        "/tmp/journal.jsonl",
        "--key-field",
        "sensor_id",
        "--keys",
        "60",
    )
    cluster.containers.append(cluster.generator)
    docker("cp", str(REPO / "scripts"), f"{cluster.generator}:/tmp/scripts")
    docker("start", cluster.generator)


def _upgrade_check(cluster: Cluster) -> dict[str, Any]:
    """Step 0 of the guide: the passwords, the export of 2.1, the records of the config topic, and upgrade-check of
    3.0 on both."""
    cluster.add_passwords()
    volume = f"{cluster.backup}:/backup"
    image_21 = f"{cluster.images}-api:2.1.0"
    docker(
        "run",
        "--rm",
        "-u",
        "0",
        "-v",
        volume,
        "--entrypoint",
        "chown",
        image_21,
        "10001",
        "/backup",
    )
    cluster.compose(
        1,
        "2.1",
        "run",
        "--rm",
        "--no-deps",
        "-T",
        "-v",
        volume,
        "api",
        "export-db",
        f"--bootstrap={BOOTSTRAP}",
        f"--config-topic={CONFIG}",
        "/backup/rules-2.1.db",
    )
    records = cluster.kafka_tool(
        "3.0",
        "kafka-console-consumer.sh",
        "--topic",
        CONFIG,
        "--from-beginning",
        "--isolation-level",
        "read_committed",
        "--property",
        "print.key=true",
        "--property",
        "key.separator=\t",
        "--timeout-ms",
        "20000",
    )
    lines = "".join(line for line in records.splitlines(keepends=True) if "\t" in line)
    assert lines.count("\n") >= len(ENABLED), records[-2000:]
    docker(
        "run",
        "--rm",
        "-i",
        "-v",
        volume,
        "--entrypoint",
        "sh",
        image_21,
        "-c",
        "cat > /backup/config.tsv",
        stdin=lines,
    )
    found = {}
    for name in ("rules-2.1.db", "config.tsv"):
        done = docker(
            "run",
            "--rm",
            "-v",
            f"{cluster.backup}:/backup:ro",
            "-e",
            f"PATTERNSTUDIO_API_TOKENS={cluster.env['PATTERNSTUDIO_API_TOKENS']}",
            f"{cluster.images}-api:tree",
            "upgrade-check",
            f"/backup/{name}",
            "--json",
            check=False,
        )
        assert done.returncode == 1, done.stdout  # something is listed
        found[name] = json.loads(done.stdout[done.stdout.index("{") :])
    return found


def test_upgrade_from_2_1_0_step_by_step(tmp_path: Path) -> None:
    cluster = Cluster(tmp_path)
    report = Report()
    report.doc["images"] = {"prefix": cluster.images, "built": cluster.built}
    began = time.monotonic()
    try:
        cluster.start()
        report.doc["steps"]["2.1 running"] = round(time.monotonic() - began, 1)
        _run_steps(cluster, report)
    finally:
        cluster.close()
        report.doc["total_s"] = round(time.monotonic() - began, 1)
        report.save()
        print(json.dumps(report.doc["steps"], indent=2))


def _day() -> int:
    return int(time.time() * 1000) // DAY_MS


def _clear_of_midnight(label: str) -> None:
    """Waits past 00:00 UTC if a step could reach it: the window of ``pin-tumbling`` is one day."""
    left_s = (DAY_MS - int(time.time() * 1000) % DAY_MS) / 1000
    if left_s < STEP_MARGIN_S:
        print(f"{label}: {left_s:.0f} s before midnight (UTC), waiting until it has passed")
        time.sleep(left_s + 60)  # the clocks of the containers may be a little off


def _run_steps(cluster: Cluster, report: Report) -> None:
    judge, pins = Judge(cluster, report), Pins(cluster)
    with cluster.http(1) as api:
        _setup_21(api)
        before = listing(api)
        judge.add_hooks(api, "")
    assert (
        len(before["rules"]) == len(ENABLED) + len(DISABLED)
        and before["rules"]["big-order"]["version"] == 3
    )
    _generator(cluster)
    time.sleep(30)
    judge.check("2.1.0 before the upgrade", windows=False)

    def step(label: str, work: Callable[[], None], lost: bool = False) -> None:
        """``work`` between pins that are open across it; their alerts come after it, or, ``lost``, never."""
        _clear_of_midnight(label)
        day = _day()
        users = pins.begin(label)
        start = time.monotonic()
        work()
        report.doc["steps"][label] = round(time.monotonic() - start, 1)
        pins.end(users)
        # pin-tumbling counts in days of UTC: across 00:00 its window closes, and its alert would be false
        assert _day() == day, (
            f"{label} took longer than {STEP_MARGIN_S} s and crossed midnight (UTC)"
        )
        judge.check(f"after {label}")
        got = pins.alerts(users)
        report.doc["steps"][f"{label}: pins that alerted"] = {
            rule: len(keys) for rule, keys in got.items()
        }
        report.save()
        if lost:
            assert got == {rule: [] for rule in Pins.RULES}, (label, got)
        else:
            assert got == {rule: users for rule in Pins.RULES}, (label, got)

    # 0. upgrade-check of 3.0 on the export of 2.1 and on the records of the config topic; nothing changes
    checked: dict[str, Any] = {}
    step("step 0", lambda: checked.update(_upgrade_check(cluster)))
    db, records = checked["rules-2.1.db"], checked["config.tsv"]
    windows = {entry["rule"] for entry in db["windows_every_event"]}
    assert {"pays-tumbling", "orders-session", "pin-tumbling"} <= windows, db
    assert db["bare_tokens"], db  # the token of new-cluster.sh of 2.1 has no name and no scopes
    hosts = [entry["host"] for entry in records["http_webhooks"]]
    assert hosts == ["receiver.test:8080"] * len(HOOKS), records
    report.doc["upgrade-check"] = {
        name: {k: len(v) for k, v in found.items()} for name, found in checked.items()
    }

    # 1. prepare: the files of 3.0, the brokers one by one, the new permissions of the API
    def step1() -> None:
        cluster.prepare_30()
        for node in NODES:
            cluster.compose(
                node, "3.0", "up", "-d", "--no-deps", "--wait", "--wait-timeout", "300", "kafka"
            )
            cluster.wait_in_sync()
        cluster.guide("<!-- upgrade: permissions of step 1 -->")

    step("step 1", step1)

    # 2. every worker of 2.1 stops; those of 3.0 start without the public key, with upgrade.yml of the guide
    cluster.upgrade.write_text(guide_block("<!-- upgrade: upgrade.yml -->"), encoding="utf-8")
    command = yaml.safe_load(cluster.upgrade.read_text("utf-8"))["services"]["worker"]["command"]
    assert not any(a.startswith(("--rules-public-key", "--routed-events")) for a in command), (
        command
    )

    def step2() -> None:
        for node in NODES:
            cluster.compose(node, "2.1", "stop", "worker")
        cluster.workers_up("3.0", "rules are not verified", upgrade=True)

    step("step 2", step2)

    # 3. every API of 2.1 stops; one of 3.0 moves the config topic to format 2 and signs the rules, as the setting of
    # the guide asks, and starts again without it; then the others
    lines = guide_block("<!-- upgrade: step 3 -->", "bash").strip().splitlines()
    assert [line.split()[:4] for line in lines] == [
        ["PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once", "ha", "up", "-d"],
        ["until", "ha", "logs", "api"],
        ["ha", "up", "-d", "--no-deps"],
    ], lines
    once = dict([lines[0].split()[0].split("=", 1)])
    # line 2: until "ha logs api | grep -E 'PATTERN'" finds a line; then the last line, not before
    found = re.fullmatch(r"until ha logs api \| grep -E '([^']+)'; do sleep 5; done", lines[1])
    assert found, lines[1]
    done_or_not = re.compile(found.group(1))
    again = [w for w in lines[2].split()[1:] if w != "--build"]

    def step3() -> None:
        for node in NODES:
            cluster.compose(node, "2.1", "stop", "api")
        first = NODES[0]
        cluster.compose(first, "3.0", "up", "-d", "--no-deps", "api", env=once)
        container = cluster.container(first, "api")
        _wait(
            lambda: done_or_not.search(cluster.logs(container)),
            "line 2 of step 3 of the guide",
            300,
        )
        said = cluster.logs(container)
        assert "cannot start" not in said, said[-3000:]
        assert "they are written again, signed" in said, said[-3000:]
        cluster.compose(first, "3.0", *again)  # at once, as the guide
        for node in NODES:
            if node != first:
                cluster.compose(node, "3.0", "up", "-d", "--no-deps", "api")
            _wait(lambda n=node: cluster.serves(n), f"the API of 3.0 on node {node} is ready", 240)
        said = "".join(cluster.logs(cluster.container(node, "api")) for node in NODES)
        assert "cannot start" not in said, said[-3000:]
        assert "NOT signed" not in said, said[-3000:]

    step("step 3", step3)
    with cluster.http(2) as api:
        same_rules(before, listing(api))
        webhooks = _ok(api.get("/v2/webhooks"))["webhooks"]
        assert sorted(w["description"] for w in webhooks) == sorted(HOOKS), webhooks
        assert not any(w["signed"] for w in webhooks), webhooks
    _old_api_is_refused(cluster)

    # the way back to 2.1, once: a new config topic from the export of step 0; the open state is lost once
    step("back to 2.1", lambda: _way_back(cluster, judge), lost=True)
    lost = [w for w in cluster.workers() if LOST_RUNS in cluster.logs(w)]
    assert lost, "no worker of 2.1 says that the open runs are lost"
    report.doc["back: workers that lost open runs"] = len(lost)
    step("step 2 again", step2)
    step("step 3 again", step3)

    # 4. a signing secret for each webhook, given to the receiver
    def step4() -> None:
        with cluster.http(1) as api:
            for hook in _ok(api.get("/v2/webhooks"))["webhooks"]:
                secret = _ok(api.post(f"/v2/webhooks/{hook['id']}/secret"))["secret"]
                httpx.post(
                    f"http://127.0.0.1:{cluster.receiver_port}/secret/{hook['description']}",
                    content=secret,
                    timeout=10,
                ).raise_for_status()
            assert all(w["signed"] for w in _ok(api.get("/v2/webhooks"))["webhooks"])
        _wait(
            lambda: all(cluster.api_metric(n, "webhooks_unsigned") == 0 for n in NODES),
            "no webhook unsigned",
            60,
        )

    step("step 4", step4)

    # 5. the workers again, one node after the other, with the public key
    def step5() -> None:
        line = guide_block("<!-- upgrade: the line of step 5 -->").rstrip("\n")
        assert line.strip() == "- --rules-public-key=/certs/rules-signing.pub", line
        cluster.upgrade.write_text(
            cluster.upgrade.read_text("utf-8") + line + "\n", encoding="utf-8"
        )
        cluster.workers_up("3.0", "rules are verified with the public key", upgrade=True)

    step("step 5", step5)
    invalid = {
        w: cluster.worker_metric(w, "rule_records_invalid", 'reason="signature"')
        for w in cluster.workers()
    }
    time.sleep(20)
    again = {
        w: cluster.worker_metric(w, "rule_records_invalid", 'reason="signature"')
        for w in cluster.workers()
    }
    assert again == invalid, (invalid, again)  # counted once at the start, never rising
    report.doc["step 5: unsigned records counted at the start"] = invalid

    # 6. compaction of the config topic, then init, then routers and routed workers
    step("step 6", lambda: _routers(cluster, report))
    with cluster.http(3) as api:
        answer = _ok(api.post("/v2/rules", json=ROUTED), 201)
        assert answer["routed"] is True, answer
    probes = [
        {"run": "probe", "number": n, "sensor_id": f"probe-{n}", "type": "route-probe", "amount": 1}
        for n in range(6)
    ]

    def routed() -> bool:
        cluster.tool("producer", command="send", topic=EVENTS, events=probes, key_field="sensor_id")
        with cluster.http(1) as api:
            return bool(
                _ok(api.get("/v2/alerts", params={"rule_id": ROUTED["id"], "limit": 10}))["alerts"]
            )

    _wait(routed, "the routed rule alerts", 240)
    docker("stop", "-t", "30", cluster.generator)
    # no event passes the absences that began last: the workers must fire them by their clock
    time.sleep((ABSENCE_MS + SETTLED_MS) / 1000)  # all of them are settled now
    said = judge.check("after the traffic stopped", settled_ms=SETTLED_MS)
    report.doc["overdue expected at the end"] = said["overdue_expected"]
    journal = cluster.directory / "journal.jsonl"
    docker("cp", f"{cluster.generator}:/tmp/journal.jsonl", str(journal))
    docker("cp", str(journal), f"{cluster.client}:/tmp/journal.jsonl")
    events = cluster.tool("broker", command="lost", topic=EVENTS, journal="/tmp/journal.jsonl")
    report.doc["events"] = events
    assert events["stored"] > RATE * 60 and events["lost"] == [], events


# a webhook through the API of 2.1 that was started after step 3, from inside its container; prints the status
OLD_API_WRITE = """
import json, os, ssl, urllib.error, urllib.request as u
body = json.dumps({"url": "http://receiver.test:8080/hook/late", "rule_ids": []}).encode()
request = u.Request("https://127.0.0.1:8000/v2/webhooks", data=body, method="POST", headers={
    "Authorization": "Bearer " + os.environ["PATTERNSTUDIO_API_TOKENS"], "Content-Type": "application/json"})
try:
    print("said:", u.urlopen(request, context=ssl._create_unverified_context(), timeout=30).status)
except urllib.error.HTTPError as exc:
    print("said:", exc.code)
except OSError as exc:
    print("said:", type(exc).__name__)
"""


def _old_api_is_refused(cluster: Cluster) -> None:
    """An API of 2.1 started after step 3 does not read the config topic of format 2, and writes no webhook into it
    (in plain text, Task 36): it ends, or it refuses the change."""
    before = cluster.tool("broker", command="config", topic=CONFIG, text="/hook/late")
    name = f"{cluster.name}-old-api"
    cluster.compose(3, "2.1", "run", "-d", "--no-deps", "--name", name, "api")
    try:
        said = "the config topic has format 2"
        _wait(
            lambda: said in cluster.logs(name),
            "the API of 2.1 says that it cannot read the topic",
            120,
        )
        running = docker("inspect", "-f", "{{.State.Running}}", name).stdout.strip() == "true"
        if running:
            done = docker("exec", name, "python", "-c", OLD_API_WRITE, check=False)
            status = re.findall(r"^said: (\S+)", done.stdout, re.MULTILINE)
            if status:
                assert status[-1] != "201", done.stdout
            else:
                # it was ending when the exec began, and the exec ended with it (run 53291690386: no output
                # at all): then it ends, with the code of an error. "docker wait" gives that code; a container
                # that goes on running makes it time out, and the test fails
                code = docker("wait", name, limit_s=60).stdout.strip()
                assert code not in ("", "0"), (code, done.returncode, done.stdout)
    finally:
        docker("rm", "-f", name, check=False)
    after = cluster.tool("broker", command="config", topic=CONFIG, text="/hook/late")
    assert after["holding_text"] == before["holding_text"] == 0, (before, after)


def _way_back(cluster: Cluster, judge: Judge) -> None:
    """The guide, "Going back after step 3": the workers of 3.0 stop, the webhooks deliver what is left, the APIs
    stop; a new config topic and rules topic; an API of 2.1 imports the export of step 0; the webhooks again; 2.1 everywhere."""
    for node in NODES:
        cluster.compose(node, "3.0", "stop", "worker")
    _wait(
        lambda: all(cluster.api_metric(n, "webhook_queue_depth") == 0 for n in NODES),
        "the webhooks sent all",
        120,
    )
    judge.end_hooks()
    # the generator goes on: what came after the commits of the workers is for the workers of 2.1
    judge.check("back: the workers of 3.0 stopped", until=cluster.committed())
    for node in NODES:
        cluster.compose(node, "3.0", "stop", "api")
    for partition, offset in cluster.committed().items():
        judge.resets.setdefault(partition, []).append(offset)

    def gone(line: int) -> None:
        topic = {0: CONFIG, 1: "patternstudio.rules"}.get(line)
        if topic is not None:
            _wait(
                lambda: topic not in cluster.kafka_tool("3.0", "kafka-topics.sh", "--list").split(),
                f"topic {topic} is deleted",
                120,
            )

    cluster.guide("<!-- upgrade: a new config topic -->", gone)
    name = f"{cluster.name}-import"
    cluster.compose(
        1,
        "2.1",
        "run",
        "-d",
        "--no-deps",
        "--name",
        name,
        "-v",
        f"{cluster.backup}:/import:ro",
        "api",
        "serve",
        "--host=0.0.0.0",
        "--port=8000",
        "--tls-cert=/certs/node.crt",
        "--tls-key=/certs/node.key",
        f"--bootstrap={BOOTSTRAP}",
        f"--config-topic={CONFIG}",
        "--shared-events-topic=patternstudio.events=default",
        "--rules-topic=patternstudio.rules",
        f"--alerts-topic={ALERTS}",
        "--import-db=/import/rules-2.1.db",
    )
    try:
        _wait(
            lambda: "rules-2.1.db was imported into config topic" in cluster.logs(name),
            "the import",
            240,
        )
    finally:
        docker("stop", "-t", "60", name, check=False)
        docker("rm", "-f", name, check=False)
    for node in NODES:
        cluster.compose(node, "2.1", "up", "-d", "--no-deps", "api")
    _wait(cluster.all_serve, "every API of 2.1 answers", 240)
    with cluster.http(1) as api:
        judge.add_hooks(api, "2")
    for node in NODES:
        cluster.compose(
            node, "2.1", "up", "-d", "--no-deps", "--scale", f"worker={WORKERS[node]}", "worker"
        )
    _wait(
        lambda: (
            sum(LOST_RUNS in cluster.logs(w) for w in cluster.workers()) > 0
            and all(
                f"('{EVENTS}', {p}) takes the time from the log from offset"
                in "".join(cluster.logs(w) for w in cluster.workers())
                for p in range(EVENT_PARTITIONS)
            )
        ),
        "the workers of 2.1 own every partition again",
        240,
    )


def _routers(cluster: Cluster, report: Report) -> None:
    """Step 6: the records of 2.1 with secrets in plain text leave the config topic; then ``init`` gives the
    routers and the workers Read on it, and ``ha up -d`` starts the routers and the workers with --routed-events."""
    cluster.guide("<!-- upgrade: compaction -->")
    start = time.monotonic()

    def compacted() -> bool:
        with cluster.http(1) as api:  # a record after a minute begins a new segment
            _ok(api.put("/v2/streams/payments", json=STREAMS["payments"]))
        found = cluster.tool("broker", command="config", topic=CONFIG, text=SECRET_TEXT)
        return found["plain_webhooks"] == 0 and found["holding_text"] == 0

    _wait(compacted, "the config topic holds no secret in plain text", 900)
    report.doc["steps"]["step 6: compaction took"] = round(time.monotonic() - start, 1)
    cluster.kafka_tool(
        "3.0",
        "kafka-configs.sh",
        "--alter",
        "--entity-type",
        "topics",
        "--entity-name",
        CONFIG,
        "--delete-config",
        "segment.ms,min.cleanable.dirty.ratio,min.compaction.lag.ms",
    )
    out = cluster.init("3.0")
    assert out.returncode == 0 and "permissions: added" in out.stdout, out.stdout[-3000:]
    cluster.upgrade.unlink()  # from here on the Compose file as it is
    for node in NODES:
        cluster.compose(node, "3.0", "up", "-d", "--no-build", "--scale", f"worker={WORKERS[node]}")
    for node in NODES:
        router = cluster.container(node, "router")
        _wait(
            lambda r=router: (
                "running" in docker("inspect", "-f", "{{.State.Status}}", r, check=False).stdout
            ),
            f"the router of node {node}",
        )
    for worker in cluster.workers():
        _wait(lambda w=worker: "rules are verified with the public key" in cluster.logs(w), worker)
    # a machine without a broker: worker.env as new-cluster.sh of 3.0 writes it, first without the router's line
    env = [
        *(f"PATTERNSTUDIO_HOST_{n}={HOSTS[n]}" for n in NODES),
        f"PATTERNSTUDIO_WORKER_EXTRA_PASSWORD={cluster.env['PATTERNSTUDIO_WORKER_EXTRA_PASSWORD']}",
        "PATTERNSTUDIO_NODE=0",
        "PATTERNSTUDIO_HOST=none",
        "PATTERNSTUDIO_BIND_ADDRESS=127.0.0.1",
        "PATTERNSTUDIO_CLUSTER_ID=none",
        "PATTERNSTUDIO_BROKER_PASSWORD=none",
        "PATTERNSTUDIO_WORKER_PASSWORD=none",
        "PATTERNSTUDIO_API_PASSWORD=none",
        "PATTERNSTUDIO_PRODUCER_PASSWORD=none",
        "PATTERNSTUDIO_API_TOKENS=none:none:none",
    ]
    (cluster.directory / "worker.env").write_text("\n".join(env) + "\n", encoding="utf-8")
    (cluster.directory / "override-extra.yml").write_text(
        OVERRIDE_EXTRA.format(images=cluster.images, network=cluster.name), encoding="utf-8"
    )
    refused = cluster.extra("config", "--quiet", check=False)
    assert refused.returncode != 0 and "PATTERNSTUDIO_ROUTER_PASSWORD" in refused.stdout, (
        refused.stdout
    )
    with (cluster.directory / "worker.env").open("a", encoding="utf-8") as more:
        more.write("PATTERNSTUDIO_ROUTER_PASSWORD=none\n")
    cluster.extra("up", "-d", "--no-build", "worker-extra")
    extra = f"{cluster.name}-extra-worker-extra-1"
    _wait(
        lambda: "rules are verified with the public key" in cluster.logs(extra),
        "the worker of another machine",
    )


# ------------------------------------------------------------------------------------------- one server
ONE_TOKEN = "one-server-upgrade-token-of-the-test"
SESSION = _window("logins-session", "session", "login", "count", ">=", 2, gap_ms=600_000)
ONE_RULES = [
    SESSION,
    _single("big-order", _is("order"), _amount(">", 900)),
    _single("off", _is("pay")),
]


def _alerts_of(server: Server, sensor: str) -> list[tuple[str, Any, Any]]:
    """Four logins and an order of one key; the alerts that they raised: rule, count and value."""
    events = [
        {"sensor_id": sensor, "type": t, "amount": a}
        for t, a in (("login", 1), ("login", 2), ("order", 950), ("login", 3), ("login", 4))
    ]
    with server.client(ONE_TOKEN) as api:
        _ok(api.post("/v2/events", json={"events": events}), 202)

        def alerts() -> list[Any]:
            found = _ok(api.get("/v2/alerts", params={"limit": 1000}))["alerts"]
            return [a for a in found if sensor in json.dumps(a.get("partition_key"))]

        _wait(lambda: len(alerts()) >= 4, f"the alerts of {sensor}", 60)
        time.sleep(2)  # nothing more comes
        mine = alerts()
    return sorted(
        (a["rule_id"], a["details"].get("count"), a["details"].get("value")) for a in mine
    )


def test_one_server_from_2_1_0(tmp_path: Path) -> None:
    """docs/api.md, "One server": stop 2.1, start 3.0 with the same ``--db``."""
    python = environment("2.1.0", tmp_path)
    db = tmp_path / "data" / "rules.db"
    db.parent.mkdir()
    ports = free_ports(4)
    old = Server(
        python,
        ports[0],
        ["--embedded", f"--db={db}"],
        tmp_path,
        tmp_path / "2.1.log",
        run_env(PATTERNSTUDIO_API_TOKENS=ONE_TOKEN),
    )
    try:
        old.wait_ready(ONE_TOKEN)
        with old.client(ONE_TOKEN) as api:
            _ok(api.put("/v2/streams/default", json=STREAMS["default"]), 200, 201)
            for rule in ONE_RULES:
                _ok(api.post("/v2/rules", json=rule), 201)
            _ok(api.put("/v2/rules/big-order", json=ONE_RULES[1] | {"description": "second"}))
            _ok(api.post("/v2/rules/off/disable"))
            before = listing(api)
            # a session open at the stop of 2.1: one login now, one after the upgrade
            _ok(
                api.post(
                    "/v2/events",
                    json={"events": [{"sensor_id": "s-open", "type": "login", "amount": 1}]},
                ),
                202,
            )
        alerts_21 = _alerts_of(old, "s-2-1")
    finally:
        assert old.stop() == 0, old.text()[-3000:]
    copy = tmp_path / "before.db"
    shutil.copyfile(db, copy)
    mine = run_env(PATTERNSTUDIO_API_TOKENS=ONE_TOKEN, PYTHONPATH=str(REPO))
    new = Server(
        sys.executable, ports[1], ["--embedded", f"--db={db}"], tmp_path, tmp_path / "3.0.log", mine
    )
    try:
        new.wait_ready(ONE_TOKEN)
        with new.client(ONE_TOKEN) as api:
            same_rules(before, listing(api))
            # the same window, new in 3.0: it alerts once, when its session closes
            fresh = SESSION | {"ir_version": 3, "id": "fresh-session", "name": "fresh-session"}
            _ok(api.post("/v2/rules", json=fresh), 201)
        alerts_30 = _alerts_of(new, "s-3-0")
        with new.client(ONE_TOKEN) as api:
            fresh_alerts = _ok(api.get("/v2/alerts", params={"rule_id": "fresh-session"}))["alerts"]
            _ok(
                api.post(
                    "/v2/events",
                    json={"events": [{"sensor_id": "s-open", "type": "login", "amount": 2}]},
                ),
                202,
            )

            time.sleep(3)
            found = _ok(api.get("/v2/alerts", params={"rule_id": "logins-session"}))["alerts"]
            # 2.1 kept the open session in memory only: it ended with the stop, as at any stop of 2.1
            assert [a for a in found if "s-open" in json.dumps(a.get("partition_key"))] == []
    finally:
        assert new.stop() == 0, new.text()[-3000:]
    # the upgraded window raises the alerts of 2.1, the new one none while its session is open
    assert alerts_30 == alerts_21 and len(alerts_21) == 4, (alerts_21, alerts_30)
    assert fresh_alerts == []
    backup = db.with_name("rules.db.2.1-backup")
    assert filecmp.cmp(backup, copy, shallow=False), "the backup is not the file of 2.1"
    assert db.with_name("rules.db.key").is_file()
    # going back: 2.1 refuses the moved file, and serves the backup
    refused = subprocess.run(
        [
            str(python),
            "-m",
            "patternstudio.api",
            "serve",
            "--embedded",
            f"--db={db}",
            f"--port={ports[2]}",
        ],
        cwd=tmp_path,
        env=run_env(PATTERNSTUDIO_API_TOKENS=ONE_TOKEN),
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert refused.returncode != 0, refused.stdout + refused.stderr
    back = tmp_path / "back" / "rules.db"
    back.parent.mkdir()
    shutil.copyfile(backup, back)
    old = Server(
        python,
        ports[3],
        ["--embedded", f"--db={back}"],
        tmp_path,
        tmp_path / "back.log",
        run_env(PATTERNSTUDIO_API_TOKENS=ONE_TOKEN),
    )
    try:
        old.wait_ready(ONE_TOKEN)
        with old.client(ONE_TOKEN) as api:
            assert listing(api) == before
    finally:
        assert old.stop() == 0, old.text()[-3000:]

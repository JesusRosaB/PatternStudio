"""New certificates for docker-compose.ha.yml while events arrive, by the steps of docs/high-availability.md,
"Renewing the certificates": a new CA beside the old one everywhere, new certificates broker by broker, the old CA
out. Nothing confirmed is lost. At the end a broker with its old certificate does not start while its trust file
holds only the new CA, and when it holds both, so that it starts, a client that trusts only the new CA refuses
the handshake. Then the way out of "Already expired": certificates that expire while events arrive, and new ones
on all three machines at once.

Skipped unless ``PATTERNSTUDIO_HA=1``; it takes about 20 minutes::

    PATTERNSTUDIO_HA=1 python -m pytest -m integration tests/integration/test_certificate_renewal.py

It uses the stack of ``test_ha_stack.py`` and leaves it with the new CA. The events go to Kafka directly
(``scripts/event_generator.py`` as the user ``producer``), so that a restart of an API loses no request, and
``scripts/compare_alerts.py`` compares the events topic with the journal and the alerts with a replay.
"""

from __future__ import annotations

import calendar
import json
import os
import re
import ssl
import threading
import time
from functools import partial
from typing import Any, Self

import pytest

from tests.skips import skip_for

pytestmark = pytest.mark.integration

if os.environ.get("PATTERNSTUDIO_HA") != "1":
    skip_for("docker", "PATTERNSTUDIO_HA is not 1")

from ha import BOOTSTRAP, CERT_FILES, METRICS, NODES, REPO, HaStack, docker, wait
from test_ha_stack import HOT, _is_back

DAY_S = 86_400
JOURNAL = "/tmp/renewal.jsonl"
TOOLS = "/tmp/tools"
RULE = {
    "ir_version": 3,
    "id": "renewal",
    "name": "renewal",
    "partition_by": ["sensor_id"],
    "pattern": {
        "kind": "event",
        "where": {"kind": "cmp", "field": "type", "op": "==", "value": "pay"},
    },
}
PROBE = {**HOT, "id": "renewal-probe", "name": "renewal-probe"}


# ------------------------------------------------------------ the files
def _pki(stack: HaStack, script: str) -> str:
    """Bash as root with the certificates of the three nodes in /certs1 to /certs3, and /pki that stays."""
    volumes = [f"--volume={stack.name}-certs{n}:/certs{n}" for n in NODES]
    return stack._script(*volumes, f"--volume={stack.name}-pki:/pki", "set -e\n" + script)


def _trust(stack: HaStack, *cas: str) -> None:
    """The trust file of every node, and of the client container, holds these CAs (directories of /pki)."""
    files = " ".join(f"/pki/{ca}/ca.pem" for ca in cas)
    _pki(stack, f"for n in 1 2 3; do cat {files} > /certs$n/ca.pem; done")
    text = _pki(stack, f"cat {files}")
    # written in place: the client container mounts this file, not its directory
    with (stack.directory / "ca.pem").open("w", encoding="utf-8", newline="\n") as file:
        file.write(text[text.index("-----BEGIN") :])


def _node_certificate(stack: HaStack, node: int, source: str) -> None:
    _pki(
        stack,
        f"cp /pki/{source}/node.crt /pki/{source}/node.key /certs{node}/ && chown 10001 /certs{node}/*",
    )


def _end_s(stack: HaStack, path: str) -> float:
    """The end of the certificate as openssl reads it, not as the code under test does."""
    said = _pki(stack, f"openssl x509 -in {path} -noout -enddate -dateopt iso_8601")
    end = re.findall(r"notAfter=(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)Z", said)[-1]
    return float(calendar.timegm(time.strptime(end, "%Y-%m-%d %H:%M:%S")))


def _short_certificates(stack: HaStack, ca: str, directory: str, end_s: float) -> None:
    """Node certificates like those of make-certs.sh, signed by /pki/CA, that end at END_S."""
    end = time.strftime("%Y%m%d%H%M%SZ", time.gmtime(end_s))
    start = time.strftime("%Y%m%d%H%M%SZ", time.gmtime(time.time() - 600))
    script = f"""
for n in 1 2 3; do
  out=/pki/{directory}/node$n && mkdir -p $out && cd $out
  printf '%s\\n' basicConstraints=critical,CA:false keyUsage=critical,digitalSignature \\
    extendedKeyUsage=serverAuth,clientAuth subjectKeyIdentifier=hash authorityKeyIdentifier=keyid \\
    subjectAltName=DNS:node$n.test > node.ext
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out node.key 2>/dev/null
  openssl req -new -sha256 -key node.key -subj /CN=node$n -out node.csr 2>/dev/null
  openssl x509 -req -sha256 -in node.csr -CA /pki/{ca}/ca.pem -CAkey /pki/{ca}/ca.key \\
    -set_serial 0x$(openssl rand -hex 15) -not_before {start} -not_after {end} -extfile node.ext \\
    -out node.crt 2>/dev/null
  rm node.csr node.ext
done
"""
    _pki(stack, script)


def _served(stack: HaStack, node: int) -> bytes:
    """The certificate that the API of the node shows, as DER."""
    port = stack.compose(node, "port", "api", "8000").stdout.strip().rpartition(":")[2]
    return ssl.PEM_cert_to_DER_cert(
        ssl.get_server_certificate(("127.0.0.1", int(port)), timeout=10)
    )


def _file(stack: HaStack, path: str) -> bytes:
    text = _pki(stack, f"cat {path}")
    return ssl.PEM_cert_to_DER_cert(text[text.index("-----BEGIN") :])


# ------------------------------------------------------------ the services
def _healthy(stack: HaStack, node: int, service: str) -> bool:
    return bool(
        stack.container(node, service)["State"].get("Health", {}).get("Status") == "healthy"
    )


def _restart_in_turn(stack: HaStack) -> None:
    """Each broker, then each worker and API, one after the other: the others go on meanwhile."""
    for node in NODES:
        stack.compose(node, "restart", "kafka")
        _is_back(stack, node)
    _restart_clients_in_turn(stack)


def _restart_clients_in_turn(stack: HaStack) -> None:
    for node in NODES:
        for service in ("worker", "api"):
            stack.compose(node, "restart", service)
            healthy = partial(_healthy, stack, node, service)
            wait(healthy, f"{service} of node {node} is healthy", 240)


def _days_left_of_the_broker(stack: HaStack, node: int) -> float:
    text = stack.compose(node, "exec", "-T", "worker", "python", "-c", METRICS).stdout
    line = r'^patternstudio_certificate_days_left\{file="/certs/node\.crt"\} (\S+)$'
    return float(re.findall(line, text, re.MULTILINE)[0])


def _arrive(stack: HaStack, rule_id: str, name: str) -> None:
    """Events through the API of node 1 give an alert of this rule for each of 30 sensors, on every partition."""
    missing = {f"{name}-{n:02}" for n in range(30)}
    with stack.http(1) as http:

        def seen() -> bool:
            events = {"events": [{"sensor_id": sensor, "temp": 95} for sensor in sorted(missing)]}
            assert http.post("/v2/events", json=events).status_code in (202, 503)
            answer = http.get("/v2/alerts", params={"rule_id": rule_id, "limit": 1000})
            if answer.status_code == 200:
                missing.difference_update([sensor for sensor in missing if sensor in answer.text])
            return not missing

        wait(seen, f"an alert of {rule_id} for each sensor of {name}", 180)


class Traffic:
    """Twenty events a second, straight to Kafka, in runs of 20 s until it is stopped."""

    def __init__(self, stack: HaStack) -> None:
        self.stack = stack
        self.stopped = threading.Event()
        self.runs: list[str] = []
        self.thread = threading.Thread(target=self._loop, daemon=True)

    def _loop(self) -> None:
        user, password = "producer", self.stack.env["PATTERNSTUDIO_PRODUCER_PASSWORD"]
        settings = [f"--env={k}={v}" for k, v in self.stack.connection(user, password).items()]
        while not self.stopped.is_set():
            done = docker(
                "exec", *settings, self.stack.client, "python", f"{TOOLS}/scripts/event_generator.py",
                "--target", "kafka", "--bootstrap", BOOTSTRAP, "--rate", "20", "--seconds", "20",
                "--journal", JOURNAL, "--key-field", "sensor_id", "--keys", "30",
                check=False, limit_s=300,
            )  # fmt: skip
            self.runs.append(f"{done.returncode}: {done.stdout.strip()[-300:]}")

    def __enter__(self) -> Self:
        self.thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.stopped.set()
        self.thread.join(timeout=400)


def _compare(stack: HaStack) -> dict[str, Any]:
    rules = [
        RULE,
        {"rule_id": "renewal-probe", "rule": PROBE, "version_only": True},
        {"rule_id": "hot", "rule": HOT, "version_only": True},  # of the other tests
    ]
    docker("exec", "-i", stack.client, "sh", "-c", "cat > /tmp/rules.json", stdin=json.dumps(rules))
    user, password = "broker", stack.env["PATTERNSTUDIO_BROKER_PASSWORD"]
    settings = [f"--env={k}={v}" for k, v in stack.connection(user, password).items()]
    done = docker(
        "exec", *settings, stack.client, "python", f"{TOOLS}/scripts/compare_alerts.py",
        "--bootstrap", BOOTSTRAP, "--events-topic", "patternstudio.events", "--rules", "/tmp/rules.json",
        "--alerts-topic", "patternstudio.alerts", "--journal", JOURNAL,
        check=False, limit_s=600,
    )  # fmt: skip
    text = done.stdout
    start = text.find("{\n")
    assert start >= 0, text[-3000:]
    summary: dict[str, Any] = json.JSONDecoder().raw_decode(text[start:])[0]
    return summary


# ------------------------------------------------------------ the test
def test_new_certificates_while_events_arrive(ha_stack: HaStack) -> None:
    stack = ha_stack
    # a test before that failed may have left a node that is still starting
    for node in NODES:
        _is_back(stack, node)
    wait(stack.all_serve, "every API answers", 180)
    stack.volumes += [f"{stack.name}-pki", f"{stack.name}-expired"]  # removed with the stack
    docker("exec", stack.client, "mkdir", "-p", TOOLS)
    docker("cp", str(REPO / "scripts"), f"{stack.client}:{TOOLS}/scripts")
    # what the guide does on your own computer: a new CA, and the files of now as "old"
    _pki(
        stack,
        "/ha/make-certs.sh ca /pki/new >&2\nfor n in 1 2 3; do mkdir -p /pki/old$n && cp /certs$n/* /pki/old$n/; done",
    )
    _pki(stack, "mkdir -p /pki/old && cp /certs1/ca.pem /pki/old/ca.pem")
    old_end_s = _end_s(stack, "/pki/old1/node.crt")
    assert abs(_days_left_of_the_broker(stack, 1) - (old_end_s - time.time()) / DAY_S) < 0.001

    with stack.http(1) as http:
        for rule in (
            RULE,
            PROBE,
        ):  # in this order: once the probe alerts, every worker has the rule
            http.delete(f"/v2/rules/{rule['id']}")
            assert http.post("/v2/rules", json=rule).status_code == 201
    _arrive(stack, "renewal-probe", "before")

    with Traffic(stack) as traffic:
        # 1. the new CA beside the old one, in every trust file; each service reads it at its start
        _trust(stack, "old", "new")
        _restart_in_turn(stack)
        # 2. new certificates, broker by broker
        _pki(
            stack, "for n in 1 2 3; do /ha/make-certs.sh node /pki/new node$n node$n.test >&2; done"
        )
        for node in NODES:
            _node_certificate(stack, node, f"new/node{node}")
            new_end_s = _end_s(stack, f"/pki/new/node{node}/node.crt")
            assert new_end_s - old_end_s > 120  # else the metric could not tell them apart
            # the worker reads the file again: its metric changes before any restart
            expected = (new_end_s - time.time()) / DAY_S
            assert abs(_days_left_of_the_broker(stack, node) - expected) < 0.0005
            stack.compose(node, "restart", "kafka")
            _is_back(stack, node)
            # the API has a certificate of its own CA, which the renewal of the brokers leaves alone
            assert _served(stack, node) == _file(stack, f"/pki/old{node}/api.crt")
        # 3. clients with a certificate of their own would get theirs now; those here have only passwords
        # 4. the old CA out of every trust file
        _trust(stack, "new")
        _restart_in_turn(stack)
        time.sleep(20)  # traffic after the last restart too
    assert sum(run.startswith("0:") for run in traffic.runs) >= len(traffic.runs) - 2, traffic.runs

    # the APIs, workers and brokers work with the new files
    _arrive(stack, "renewal-probe", "after")
    for attempt in range(6):
        summary = _compare(stack)
        if not summary["sources"]["alerts"]["missing"]:
            break
        time.sleep(20)  # workers that were restarted last may still catch up
    print(json.dumps(summary, indent=1)[:4000], traffic.runs[-3:])
    assert summary["lost_events"] == []
    # about 20 events a second for four minutes, a fifth of them for the rule
    assert summary["journal"]["stored"] > 2000 and summary["expected"] > 300, summary
    alerts = summary["sources"]["alerts"]
    assert alerts["missing"] == [] and alerts["false"] == [] and alerts["differs"] == [], alerts

    _old_certificate_does_not_start(stack)
    _old_certificate_is_refused_by_clients(stack)
    _expired_certificate_is_named(stack)


def _since() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 1))


def _logged(stack: HaStack, node: int, since: str, *texts: str) -> bool:
    log = stack.compose(node, "logs", "--since", since, "kafka", check=False).stdout
    return all(text in log for text in texts)


def _old_certificate_does_not_start(stack: HaStack) -> None:
    """A broker that kept its old certificate while its trust file holds only the new CA: Kafka itself does not
    start, as its certificate does not chain to a CA of that file, so nobody reaches it with that certificate."""
    stack.compose(3, "stop", "kafka")
    since = _since()
    try:
        _node_certificate(stack, 3, "old3")
        stack.compose(3, "start", "kafka")
        refused = partial(_logged, stack, 3, since, "PKIX path validation failed", "does not chain")
        wait(refused, "Kafka of node 3 refuses to start with its old certificate", 180)
        password = stack.env["PATTERNSTUDIO_WORKER_PASSWORD"]
        done = stack.worker_with("node3.test:9094", "worker", password)
        assert done.returncode == 1  # it is not there
    finally:
        stack.compose(3, "stop", "kafka")
        _node_certificate(stack, 3, "new/node3")
        stack.compose(3, "start", "kafka")
    _is_back(stack, 3)


HANDSHAKE = """
import socket, ssl, time
context = ssl.create_default_context(cafile="/certs/ca.pem")
deadline = time.time() + 180
while True:
    try:
        with socket.create_connection(("node3.test", 9094), timeout=5) as raw:
            with context.wrap_socket(raw, server_hostname="node3.test"):
                print("accepted")
                break
    except ssl.SSLCertVerificationError as error:
        print("refused:", error.verify_message)
        break
    except OSError as error:
        if time.time() > deadline:
            print("not listening:", error)
            break
        time.sleep(2)
"""


def _old_certificate_is_refused_by_clients(stack: HaStack) -> None:
    """A broker with its old certificate that does start, as its trust file still holds the old CA beside the new
    one: a client that trusts only the new CA refuses the handshake with it."""
    stack.compose(3, "stop", "kafka")
    try:
        _node_certificate(stack, 3, "old3")
        _pki(stack, "cat /pki/old/ca.pem /pki/new/ca.pem > /certs3/ca.pem")
        stack.compose(3, "start", "kafka")
        said = docker("exec", stack.client, "python", "-c", HANDSHAKE, limit_s=240).stdout
        assert said.strip().startswith("refused: unable to get local issuer certificate"), said
        # the same client, with the old CA: the broker is up and it is only the certificate that is refused
        old = _pki(stack, "cat /pki/old/ca.pem")
        old = old[old.index("-----BEGIN") :]
        docker("exec", "-i", stack.client, "sh", "-c", "cat > /tmp/old-ca.pem", stdin=old)
        both = HANDSHAKE.replace('cafile="/certs/ca.pem"', 'cafile="/tmp/old-ca.pem"')
        said = docker("exec", stack.client, "python", "-c", both, limit_s=240).stdout
        assert said.strip() == "accepted", said
    finally:
        stack.compose(3, "stop", "kafka")
        _node_certificate(stack, 3, "new/node3")
        _pki(stack, "cat /pki/new/ca.pem > /certs3/ca.pem")
        stack.compose(3, "start", "kafka")
    _is_back(stack, 3)


def _expired_certificate_is_named(stack: HaStack) -> None:
    """Broker and worker name the file."""
    make = """
cd /pki/new && mkdir -p expired && cd expired
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out node.key 2>/dev/null
openssl req -new -key node.key -subj /CN=node1 -out node.csr 2>/dev/null
openssl x509 -req -in node.csr -CA /pki/new/ca.pem -CAkey /pki/new/ca.key -set_serial 7 \\
  -not_before 20240101000000Z -not_after 20240102000000Z -out node.crt 2>/dev/null
"""
    _pki(stack, make)
    stack._script(
        f"--volume={stack.name}-pki:/pki", f"--volume={stack.name}-expired:/certs",
        "cp /pki/new/expired/node.crt /pki/new/expired/node.key /pki/new/ca.pem /certs/ && chown -R 10001 /certs",
    )  # fmt: skip
    # file by file, in place of the mounts of override1.yml: a volume given to "compose run --volume /certs"
    # would lie under them, and Kafka would start with the certificate of node 1
    mounts = "".join(
        f"\n      - {{type: volume, source: expired, target: /certs/{name}, read_only: true, "
        f"volume: {{subpath: {name}}}}}"
        for name in CERT_FILES["kafka"]
    )
    expired = stack.directory / "expired.yml"
    expired.write_text(
        f"services:\n  kafka:\n    volumes:{mounts}\n"
        f"volumes:\n  expired: {{external: true, name: {stack.name}-expired}}\n",
        encoding="utf-8",
    )
    done = stack.compose(
        1, "run", "--rm", "-T", "--no-deps", "kafka", check=False, overrides=(expired,)
    )
    assert done.returncode == 1, done.stdout[-3000:]
    assert "ERROR: a certificate in /certs/node.crt expired on 2024-01-02" in done.stdout

    # a wrong password, so that it ends by itself after the start
    settings = [f"--env={k}={v}" for k, v in stack.connection("worker", "not-the-password").items()]
    done = docker(
        "run", "--rm", "--network", stack.name, "-v", f"{stack.name}-expired:/certs:ro", *settings,
        f"{stack.name}-runtime", "worker", "--bootstrap", BOOTSTRAP, "--shared-events", "patternstudio.events",
        "--state-topic", "patternstudio.state", "--certificate", "/certs/node.crt",
        check=False,
    )  # fmt: skip
    assert done.returncode == 1
    assert "the certificate in /certs/node.crt expired" in done.stdout, done.stdout[-3000:]


# ------------------------------------------------------------ already expired
LIFE_S = 480  # of the short certificates: enough to put them in place broker by broker


def test_certificates_that_expired_already(ha_stack: HaStack) -> None:
    """The way out of docs/high-availability.md, "Already expired", after the test above (it needs /pki/new).

    Certificates that end in a few minutes go in place broker by broker, and events arrive until they have expired.
    A broker restarted then does not start, and check-node names the way out. That way: a new CA beside the one of
    the expired certificates in every trust file, and certificates of the new CA on all three machines together,
    then Kafka restarted on all three at once; then the workers and APIs in turn. Nothing confirmed is lost."""
    stack = ha_stack
    end_s = time.time() + LIFE_S
    _short_certificates(stack, "new", "short", end_s)
    assert abs(_end_s(stack, "/pki/short/node1/node.crt") - end_s) < 2
    with Traffic(stack):
        for node in NODES:
            _node_certificate(stack, node, f"short/node{node}")
            stack.compose(node, "restart", "kafka")
            _is_back(stack, node)
        assert _days_left_of_the_broker(stack, 1) < LIFE_S / DAY_S
        time.sleep(max(0.0, end_s - time.time() + 15))

        # a broker restarted now does not start: check-node names the way out
        since = _since()
        stack.compose(3, "restart", "kafka")
        named = partial(
            _logged,
            stack,
            3,
            since,
            "ERROR: a certificate in /certs/node.crt expired on",
            '"Already expired"',
        )
        wait(named, "check-node of node 3 names the way out", 180)

        # the way out
        _pki(stack, "/ha/make-certs.sh ca /pki/third >&2")
        _pki(
            stack,
            "for n in 1 2 3; do /ha/make-certs.sh node /pki/third node$n node$n.test >&2; done",
        )
        _trust(stack, "new", "third")
        for node in NODES:
            _node_certificate(stack, node, f"third/node{node}")
        started_s = time.time()
        for node in NODES:  # all three: a broker with a new certificate and one with an expired one refuse each other
            stack.compose(node, "restart", "kafka")
        for node in NODES:
            _is_back(stack, node)
        print(
            f"Kafka was back {time.time() - started_s:.0f} s after the restart of the three brokers"
        )
        _restart_clients_in_turn(stack)
        time.sleep(20)  # traffic after the last restart too

    _arrive(stack, "renewal-probe", "expired")
    for attempt in range(6):
        summary = _compare(stack)
        if not summary["sources"]["alerts"]["missing"]:
            break
        time.sleep(20)
    print(json.dumps(summary, indent=1)[:4000])
    assert summary["lost_events"] == []
    alerts = summary["sources"]["alerts"]
    assert alerts["missing"] == [] and alerts["false"] == [] and alerts["differs"] == [], alerts

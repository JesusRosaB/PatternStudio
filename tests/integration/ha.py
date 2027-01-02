"""Three nodes of ``docker-compose.ha.yml`` on this computer, for the integration tests.

The fixture ``ha_stack`` (``conftest.py``) gives a :class:`HaStack`: the Compose file, scripts and images as
they are, with one project per node. Only what one computer cannot have three times differs: the nodes
reach each other as ``node1.test`` to ``node3.test`` over a network of Docker instead of published ports. So
the ports, the address they are bound to and the firewall are not under test. The services of one node share one
volume of certificates, and the names begin with ``PATTERNSTUDIO_HA_PREFIX`` (``ps-ha``). With ``PATTERNSTUDIO_HA_LOGS=DIRECTORY``
the logs of all containers are written there at the end. With ``PATTERNSTUDIO_TEST_PORT_FROM=N`` the API of
node ``n`` is published on port ``N + n`` of 127.0.0.1, else on a free one below 32768 (``ports.py``). The
secrets and certificates are made for each run, by the scripts of ``deploy/ha``, in volumes: files that a
container reads as another user do not work the same from a directory of Windows.
"""

from __future__ import annotations

import json
import os
import re
import ssl
import subprocess
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
from ports import free_port

from scripts.lab.labels import with_label

REPO = Path(__file__).resolve().parents[2]
COMPOSE = REPO / "docker-compose.ha.yml"
NODES = (1, 2, 3)
HOSTS = {node: f"node{node}.test" for node in NODES}
STRANGER = "other.test"  # leads to node 1, but is not in its certificate
BOOTSTRAP = ",".join(f"{host}:9094" for host in HOSTS.values())
EVENT_PARTITIONS = 3
START_S = 180.0
PORT_FROM = int(os.environ.get("PATTERNSTUDIO_TEST_PORT_FROM", "0"))

# The files of /certs that each service mounts in docker-compose.ha.yml, one by one (R17): no service sees a key
# that the Compose file keeps from it. tests/unit/test_ha_files.py compares them.
CERT_FILES = {
    "kafka": ("ca.pem", "node.crt", "node.key"),
    "worker": ("ca.pem", "node.crt", "metrics.token", "rules-signing.pub"),
    "router": ("ca.pem", "metrics.token", "rules-signing.pub"),
    "api": ("ca.pem", "api.crt", "api.key", "api-secret.key", "rules-signing.key"),
}


def _mounts(service: str) -> str:
    """The files of the service from the volume of certificates, in place of those of the Compose file."""
    return "".join(
        f"\n      - {{{{type: volume, source: certs, target: /certs/{name}, read_only: true, "
        f"volume: {{{{subpath: {name}}}}}}}}}"
        for name in CERT_FILES[service]
    )


OVERRIDE = f"""\
services:
  kafka:
    ports: !reset []
    volumes:  # merged by their target: the other files of the service stay{_mounts("kafka")}
    networks:
      default: {{{{aliases: [{{aliases}}]}}}}
  worker:
    image: {{images}}-runtime
    ports: !reset []
    volumes:{_mounts("worker")}
  router:
    image: {{images}}-runtime
    ports: !reset []
    volumes:{_mounts("router")}
  api:
    image: {{images}}-api
    ports: !override ["127.0.0.1:{{api_port}}:8000"]
    volumes:{_mounts("api")}
networks:
  default: !override {{{{external: true, name: {{name}}}}}}
volumes:
  certs: {{{{external: true, name: {{name}}-certs{{node}}}}}}
"""

# In a container with the scripts at /ha. Sets 1 to 3 belong to the user of the containers; "root" is what
# somebody gets who makes the files with sudo and copies them. Each set has the files of the broker, of the API (of
# their own CA), the token of the metrics, the secret key of the APIs and the key pair of the rules; the output is the CA of
# the brokers, then that of the APIs.
MAKE_CERTS = """
set -e
{
/ha/make-certs.sh ca /tmp/ca
/ha/make-certs.sh api-ca /tmp/api-ca
openssl rand -hex 24 > /tmp/metrics.token
openssl rand 32 > /tmp/api-secret.key
openssl genpkey -algorithm ed25519 -out /tmp/rules-signing.key 2> /dev/null
openssl pkey -in /tmp/rules-signing.key -pubout -out /tmp/rules-signing.pub
for n in 1 2 3; do
  /ha/make-certs.sh node /tmp/ca node$n node$n.test
  /ha/make-certs.sh api /tmp/api-ca node$n node$n.test
  cp /tmp/ca/node$n/* /tmp/api-ca/node$n/api.* /tmp/metrics.token /tmp/api-secret.key /certs$n/
  cp /tmp/rules-signing.key /tmp/rules-signing.pub /certs$n/
  chown -R 10001 /certs$n
done
cp /tmp/ca/node1/* /root-certs/
} >&2
cat /tmp/ca/ca.pem /tmp/api-ca/api-ca.pem
"""
# the token of the metrics of the workers, sent from inside a container of a node
WITH_TOKEN = "{'Authorization': 'Bearer ' + open('/certs/metrics.token').read().strip()}"
METRICS = (
    "import urllib.request as u; print(u.urlopen(u.Request('http://127.0.0.1:9100/metrics', "
    f"headers={WITH_TOKEN})).read().decode())"
)

# One record; prints "ok" or the name of the error.
WRITE = """
import sys
from confluent_kafka import KafkaError, Producer
from patternstudio.runtime.kafka_config import connection_config
topic, key, value = sys.argv[1:]
said = []
p = Producer({**connection_config(), "bootstrap.servers": "BOOTSTRAP", "message.timeout.ms": 30000})
p.produce(topic, key=key, value=value or None, callback=lambda e, m: said.append(e.name() if e else "ok"))
p.flush(40)
print("said:", said[0] if said else "no answer")
""".replace("BOOTSTRAP", BOOTSTRAP)

# Joins a group; prints how many partitions it was given, or the name of the error.
JOIN = """
import sys, time
from confluent_kafka import Consumer
from patternstudio.runtime.kafka_config import connection_config
topic, group = sys.argv[1:]
c = Consumer({**connection_config(), "bootstrap.servers": "BOOTSTRAP", "group.id": group})
c.subscribe([topic])
until, said = time.monotonic() + 40, "no answer"
while time.monotonic() < until and said == "no answer":
    m = c.poll(0.5)
    if m is not None and m.error():
        said = m.error().name()
    elif c.assignment():
        said = str(len(c.assignment()))
print("said:", said)
c.close()
""".replace("BOOTSTRAP", BOOTSTRAP)


def docker(
    *args: str,
    stdin: str | None = None,
    check: bool = True,
    limit_s: float = 300,
    env: dict[str, str] | None = None,
    stderr_apart: bool = False,
) -> Any:
    """``env``: variables added to those of this process. ``stderr_apart``: stderr in ``.stderr``, not mixed
    into ``.stdout``."""
    done = subprocess.run(
        ["docker", *with_label(args)],  # labelled only under the lab runner
        env=None if env is None else {**os.environ, **env},
        input=stdin,
        stdin=subprocess.DEVNULL if stdin is None else None,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE if stderr_apart else subprocess.STDOUT,
        check=False,
        encoding="utf-8",
        errors="replace",
        timeout=limit_s,
    )
    if check and done.returncode:
        raise RuntimeError(f"docker {args[0]} {args[-1]}: {done.stdout[-3000:]}{done.stderr or ''}")
    return done


def wait(condition: Callable[[], Any], what: str, limit_s: float = 90) -> None:
    deadline = time.monotonic() + limit_s
    while not condition():
        assert time.monotonic() < deadline, f"timed out: {what}"
        time.sleep(0.5)


class HaStack:
    def __init__(self, directory: Path, name: str = "", images: str = "") -> None:
        """``images``: the prefix of images ``PREFIX-runtime`` and ``PREFIX-api`` that are there already;
        without it, they are built from this tree and removed at the end."""
        self.directory = directory
        self.name = (
            name or f"{os.environ.get('PATTERNSTUDIO_HA_PREFIX', 'ps-ha')}-{uuid.uuid4().hex[:8]}"
        )
        self.images = images or self.name
        self.built = not images
        self.client = f"{self.name}-client"
        self.volumes = [f"{self.name}-{v}" for v in ("certs1", "certs2", "certs3", "root")]
        self.ca = f"{directory / 'ca.pem'}:/certs/ca.pem:ro"
        self.api_ca = f"{directory / 'api-ca.pem'}:/certs/api-ca.pem:ro"
        self.env: dict[str, str] = {}

    # ------------------------------------------------------------ life
    def start(self, rest: tuple[str, ...] = ("worker", "router", "api")) -> None:
        """In the order of the guide: Kafka everywhere, topics and permissions, then ``rest``."""
        for name, file in (("runtime", "Dockerfile.runtime"), ("api", "Dockerfile.api")):
            image = f"{self.images}-{name}"
            if self.built:
                docker("build", "-q", "-t", image, "-f", str(REPO / file), str(REPO), limit_s=900)
        docker("network", "create", self.name)
        for volume in self.volumes:
            docker("volume", "create", volume)
        self._make_secrets()
        for node in NODES:
            aliases = HOSTS[node] + (f", {STRANGER}" if node == 1 else "")
            api_port = str(PORT_FROM + node) if PORT_FROM else str(free_port())
            text = OVERRIDE.format(
                name=self.name, images=self.images, node=node, aliases=aliases, api_port=api_port
            )
            (self.directory / f"override{node}.yml").write_text(text, encoding="utf-8")
        for node in NODES:
            self.compose(node, "up", "-d", "kafka")
        out = self.init(EVENT_PARTITIONS)
        assert out.returncode == 0, out.stdout + self.logs("--tail", "15")
        self.first_init = out.stdout
        docker(
            *("run", "-d", "--init", "--name", self.client, "--network", self.name),
            *("-v", self.ca, "-v", self.api_ca, "--entrypoint", "sleep"),
            *(f"{self.images}-runtime", "infinity"),
        )
        if rest:
            self.up(*rest)

    def up(self, *services: str) -> None:
        """``ha up -d`` of these services on the three nodes; with the API, until each one answers."""
        for node in NODES:
            self.compose(node, "up", "-d", "--no-build", *services)
        if "api" in services:
            wait(self.all_serve, "every API answers", START_S)

    def close(self) -> None:
        """Removes what this run made, and nothing else."""
        self._keep_logs()
        docker("rm", "-f", self.client, check=False)
        for node in NODES:
            if (self.directory / f"override{node}.yml").exists():
                self.compose(node, "--profile", "init", "down", "-v", "-t", "10", check=False)
        for volume in self.volumes:
            docker("volume", "rm", volume, check=False)
        docker("network", "rm", self.name, check=False)
        if self.built:
            docker("image", "rm", f"{self.images}-runtime", f"{self.images}-api", check=False)

    def _keep_logs(self) -> None:
        directory = os.environ.get("PATTERNSTUDIO_HA_LOGS")
        if directory:
            Path(directory).mkdir(parents=True, exist_ok=True)
            for node in NODES:
                if (self.directory / f"override{node}.yml").exists():
                    text = self.compose(node, "logs", "--timestamps", check=False).stdout
                    (Path(directory) / f"node{node}.log").write_text(text, encoding="utf-8")

    def compose(
        self, node: int, *args: str, check: bool = True, overrides: tuple[Path, ...] = ()
    ) -> Any:
        """``overrides``: Compose files after those of the node."""
        files = (COMPOSE, self.directory / f"override{node}.yml", *overrides)
        return docker(
            *("compose", "-p", f"{self.name}-{node}"),
            *("--env-file", str(self.directory / f"node{node}.env")),
            *(word for file in files for word in ("-f", str(file))),
            *args,
            check=check,
        )

    def init(self, event_partitions: int | None = None) -> Any:
        """The one-time service, on node 1; the output has the lines of both streams."""
        extra = ["-e", f"EVENT_PARTITIONS={event_partitions}"] if event_partitions else []
        args = ("--profile", "init", "run", "--rm", "-T", *extra, "init")
        return self.compose(1, *args, check=False)

    # ------------------------------------------------------------ clients
    def run(self, code: str, *args: str, user: str, password: str | None = None) -> str:
        """Python code in the container for clients, logged in as this user."""
        secret = password or self.env[f"PATTERNSTUDIO_{user.upper().replace('-', '_')}_PASSWORD"]
        settings = [f"--env={k}={v}" for k, v in self.connection(user, secret).items()]
        # stdout alone: librdkafka writes its log lines to stderr, and docker exec can cut one of them in two
        # around the line of the script (run 53291122733: "...(id hf1we1zrQB6CYi9said: TOPIC_AUTHORIZATION_FAILED
        # \n+uLGMQQ) partition count changed...")
        done = docker(
            "exec",
            "-i",
            *settings,
            self.client,
            "python",
            "-",
            *args,
            stdin=code,
            stderr_apart=True,
        )
        found = re.findall(r"^said: (.*?)\r?$", done.stdout, re.MULTILINE)
        # the whole output when the line is not there, as the test cannot tell why otherwise
        assert len(found) == 1, (
            f"docker exec ended with {done.returncode}: {done.stdout[-4000:]!r} {done.stderr[-4000:]!r}"
        )
        return str(found[0])

    def connection(self, user: str, password: str) -> dict[str, str]:
        return {
            "PATTERNSTUDIO_KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
            "PATTERNSTUDIO_KAFKA_SASL_MECHANISM": "PLAIN",
            "PATTERNSTUDIO_KAFKA_SASL_USERNAME": user,
            "PATTERNSTUDIO_KAFKA_SASL_PASSWORD": password,
            "PATTERNSTUDIO_KAFKA_SSL_CA_LOCATION": "/certs/ca.pem",
        }

    def worker_with(self, bootstrap: str, user: str, password: str) -> Any:
        """A worker that ends by itself because it cannot connect; its exit code and log."""
        settings = [f"--env={k}={v}" for k, v in self.connection(user, password).items()]
        return docker(
            *("run", "--rm", "--network", self.name, "-v", self.ca, *settings),
            *(f"{self.images}-runtime", "worker", "--bootstrap", bootstrap),
            *("--shared-events", "patternstudio.events", "--state-topic", "patternstudio.state"),
            *("--group", "patternstudio-worker"),
            check=False,
        )

    def http(self, node: int, **more: Any) -> httpx.Client:
        """``more``: other arguments of ``httpx.Client``, ``verify`` among them."""
        port = self.compose(node, "port", "api", "8000").stdout.strip().rpartition(":")[2]
        token = self.env["PATTERNSTUDIO_API_TOKENS"]
        # HTTPS with the certificate of the node. Neither its name nor its CA is checked: the port is
        # 127.0.0.1, and the renewal test changes the CA under the client (TLS itself: tests/unit/api)
        tls = ssl.create_default_context()
        tls.check_hostname, tls.verify_mode = False, ssl.CERT_NONE
        verify = more.pop("verify", tls)
        return httpx.Client(
            base_url=f"https://127.0.0.1:{port}",
            verify=verify,
            headers={"Authorization": f"Bearer {token}"},
            timeout=60,
            **more,
        )

    def container(self, node: int, service: str) -> Any:
        [found] = json.loads(docker("inspect", f"{self.name}-{node}-{service}-1").stdout)
        return found

    def kafka_tool(self, tool: str, *args: str) -> str:
        """A tool of Kafka as the user broker, by the way of the guide."""
        done = self.compose(1, "--profile", "init", "run", "--rm", "-T", "init", tool, *args)
        lines = str(done.stdout).splitlines(keepends=True)
        return "".join(line for line in lines if not line.startswith(" Container "))

    def logs(self, *args: str) -> str:
        return "".join(self.compose(n, "logs", *args, check=False).stdout for n in NODES)

    # ------------------------------------------------------------ inside
    def all_serve(self) -> bool:
        try:
            return all(self.http(node).get("/v2/health").status_code == 200 for node in NODES)
        except (httpx.HTTPError, RuntimeError):
            return False

    def _script(self, *args: str) -> str:
        scripts = f"{REPO / 'deploy' / 'ha'}:/ha:ro"
        image = f"{self.images}-runtime"
        done = docker("run", "--rm", "-u", "0", "-v", scripts, "--entrypoint", "bash", *args[:-1],
                      image, "-c", args[-1])  # fmt: skip
        return str(done.stdout)

    def _make_secrets(self) -> None:
        places = ("/certs1", "/certs2", "/certs3", "/root-certs")
        mounts = [f"--volume={v}:{p}" for v, p in zip(self.volumes, places, strict=True)]
        out = self._script(*mounts, MAKE_CERTS)
        end = "-----END CERTIFICATE-----\n"
        brokers, api = out[out.index("-----BEGIN") :].split(end)[:2]
        for name, text in (("ca.pem", brokers + end), ("api-ca.pem", api.lstrip() + end)):
            path = self.directory / name
            path.write_text(text, encoding="utf-8", newline="\n")
            path.chmod(0o644)
        make = f"/ha/new-cluster.sh /tmp/env {','.join(HOSTS.values())} >&2 && cd /tmp/env && "
        files = self._script(make + 'for n in 1 2 3; do echo "==== $n"; cat node$n.env; done')
        extra = (
            f"PATTERNSTUDIO_CERTS={self.directory.as_posix()}\n"
            "PATTERNSTUDIO_CLOCK_CHECK=warn\n"  # the clock of this computer is not under test
            "PATTERNSTUDIO_API_EVENT_KEY_FIELDS=sensor_id\n"
        )
        for part in files.split("==== ")[1:]:
            node, _, text = part.partition("\n")
            text = text.replace("BIND_ADDRESS=\n", "BIND_ADDRESS=127.0.0.1\n") + extra
            (self.directory / f"node{node}.env").write_text(text, encoding="utf-8")
            pairs = (line.split("=", 1) for line in text.splitlines() if "=" in line)
            self.env = {name: value for name, value in pairs if not name.startswith("#")}

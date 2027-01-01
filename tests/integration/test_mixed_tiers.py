"""No tier runs two major versions (design D9, R36), with the images of 2.1.0 beside those of this tree.

On the broker of ``docker-compose.runtime.yml`` (TLS, passwords and the permissions of ``deploy/ha/init.sh``),
started from a fresh copy of this tree (``runtime_stack.py``):

1. A worker of 2.1.0 joins the group ``patternstudio-worker``: a worker of this tree refuses to start beside it
   (exit code 1, the log names ``rdkafka``, the client id of 2.1). Once the old one has stopped, it starts,
   and its member shows ``patternstudio-worker/<version>``.
2. An API of 2.1.0 makes the config topic (format 1) and joins the webhooks group: an API of this tree refuses
   to move the topic to format 2 (exit code 1, naming the member); the user ``api`` asks through the permission
   ``Describe`` on ``patternstudio-worker`` that ``init.sh`` gives. Once the old one has stopped, it moves the
   topic, and an API of 2.1.0 then refuses the topic of format 2 (its own behaviour).

The images of 2.1.0 are built from ``git archive PATTERNSTUDIO_2_1_REF`` (default ``v2.1.0``). Skipped unless
``PATTERNSTUDIO_STACK=1``::

    PATTERNSTUDIO_STACK=1 python -m pytest -m integration tests/integration/test_mixed_tiers.py

Names of containers and images begin with ``PATTERNSTUDIO_MIXED_PREFIX`` (``ps-mixed``); the stack removes its
own at the end, and the test removes the images of 2.1.0 that it built.
"""

from __future__ import annotations

import base64
import os
import subprocess
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from tests.skips import skip_for

pytestmark = pytest.mark.integration

if os.environ.get("PATTERNSTUDIO_STACK") != "1":
    skip_for("docker", "PATTERNSTUDIO_STACK is not 1")

from runtime_stack import REPO, RuntimeStack, docker, free_ports, fresh_clone

import patternstudio
from patternstudio.runtime.tier_guard import WEBHOOKS_GROUP, WORKER, WORKER_GROUP, client_id

PREFIX = os.environ.get("PATTERNSTUDIO_MIXED_PREFIX", "ps-mixed")
REF_2_1 = os.environ.get("PATTERNSTUDIO_2_1_REF", "v2.1.0")
OLD_CLIENT = "rdkafka"  # releases before 3.0 set no client.id
OVERRIDE = """\
services:
  worker-1:
    ports: !override ["127.0.0.1:{metrics1}:9100"]
  worker-2:
    ports: !override ["127.0.0.1:{metrics2}:9100"]
  api:
    ports: !override ["127.0.0.1:{api}:8000"]
"""
WORKER_OPTIONS = [
    "--bootstrap=kafka:9092",
    "--shared-events=patternstudio.events=default",
    "--state-topic=patternstudio.state",
    f"--group={WORKER_GROUP}",
    "--dead-letter-topic=patternstudio.dead-letter",
    "--consumer-config=session.timeout.ms=10000",
]
API_OPTIONS = [
    "serve",
    "--host=127.0.0.1",
    "--port=8000",
    "--bootstrap=kafka:9092",
    "--config-topic=patternstudio.config",
    "--webhooks-topic=patternstudio.webhooks",
    "--shared-events-topic=patternstudio.events=default",
    "--rules-topic=patternstudio.rules",
    "--alerts-topic=patternstudio.alerts",
]


def _wait(condition: Callable[[], Any], what: str, limit_s: float = 180) -> Any:
    deadline = time.monotonic() + limit_s
    while True:
        found = condition()
        if found:
            return found
        assert time.monotonic() < deadline, f"not in {limit_s:.0f} s: {what}"
        time.sleep(2)


def _source_2_1(directory: Path) -> Path:
    files = [".dockerignore", "Dockerfile.api", "Dockerfile.runtime", "pyproject.toml", "README.md"]
    archive = subprocess.run(
        ["git", "-C", str(REPO), "archive", REF_2_1, *files, "LICENSE", "patternstudio"],
        capture_output=True,
        check=False,
    )
    if archive.returncode:
        pytest.fail(f"no {REF_2_1} here: {archive.stderr.decode().strip()}: git fetch --tags")
    source = directory / "source"
    source.mkdir()
    (directory / "source.tar").write_bytes(archive.stdout)
    subprocess.run(["tar", "-x", "-f", "source.tar", "-C", "source"], cwd=directory, check=True)
    return source


class Mixed:
    """The stack of this tree, and what runs beside it."""

    def __init__(self, stack: RuntimeStack, images: dict[str, str], key_dir: Path) -> None:
        self.stack = stack
        self.images = images  # "runtime" and "api" of 2.1.0
        self.key_dir = key_dir
        self.network = f"{stack.name}_default"
        self.containers: list[str] = []

    def members(self, group: str) -> list[str] | None:
        """The client ids of the members of ``group``, as the user ``broker`` sees them."""
        done = self.stack.compose(
            "run", "--rm", "-T", "kafka-init", "kafka-consumer-groups.sh", "--describe", "--group", group,
            "--members", check=False,
        )  # fmt: skip
        if done.returncode != 0 and "does not exist" not in (done.stdout + done.stderr):
            return None
        found = []
        for line in str(done.stdout).splitlines():
            parts = line.split()
            if len(parts) >= 4 and parts[0] == group:
                found.append(parts[3])
        return sorted(found)

    def old(self, kind: str, secrets: str, *command: str, detach: bool = True) -> Any:
        """A container of 2.1.0 on the network of the stack, with the login of ``secrets``."""
        name = f"{PREFIX}-{kind}-{uuid.uuid4().hex[:6]}"
        self.containers.append(name)
        login = "worker.properties" if secrets == "worker" else "api.properties"
        return docker(
            "run", *(["-d"] if detach else []), "--name", name, "--network", self.network,
            "-v", f"{self.stack.clone / 'secrets' / secrets}:/secrets:ro",
            "-e", f"PATTERNSTUDIO_KAFKA_CONFIG_FILE=/secrets/{login}",
            "-e", "PATTERNSTUDIO_KAFKA_SSL_CA_LOCATION=/secrets/ca.pem",
            "-e", "PATTERNSTUDIO_API_TOKENS=mixed-tiers-token-of-the-test",
            "-e", "PATTERNSTUDIO_API_EVENT_KEY_FIELDS=sensor_id",
            self.images[kind], *command, check=False, limit_s=300,
        ), name  # fmt: skip

    def new_api(self, *more: str) -> Any:
        """``compose run`` of the API of this tree with the config topic."""
        return self.stack.compose(
            "run", *more, "--no-deps", "-T", "-v", f"{self.key_dir}:/key:ro",
            "-e", "PATTERNSTUDIO_API_SECRET_KEY_FILE=/key/secret.key",
            "-e", "PATTERNSTUDIO_API_TOKENS=mixed-tiers-token-of-the-test",
            "api", *API_OPTIONS, check=False,
        )  # fmt: skip

    def stop(self, name: str) -> None:
        docker("stop", "-t", "30", name, check=False)

    def logs(self, name: str) -> str:
        done = docker("logs", name, check=False)
        return str(done.stdout) + str(done.stderr)


@pytest.fixture(scope="module")
def mixed(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Mixed]:
    folder = tmp_path_factory.mktemp("mixed")
    source = _source_2_1(folder)
    run = uuid.uuid4().hex[:8]
    images = {"runtime": f"{PREFIX}-runtime:2.1.0-{run}", "api": f"{PREFIX}-api:2.1.0-{run}"}
    kafka, api, metrics1, metrics2 = free_ports(4)
    clone = fresh_clone(folder / "tree")
    (clone / "ports.override.yml").write_text(
        OVERRIDE.format(api=api, metrics1=metrics1, metrics2=metrics2), encoding="utf-8"
    )
    key_dir = folder / "key"
    key_dir.mkdir()
    (key_dir / "secret.key").write_text(base64.b64encode(os.urandom(32)).decode() + "\n")
    stack = RuntimeStack(
        clone,
        f"{PREFIX}-{run}",
        {"PATTERNSTUDIO_KAFKA_PORT": str(kafka)},
        ("docker-compose.runtime.yml", "ports.override.yml"),
    )
    made = Mixed(stack, images, key_dir)
    try:
        for kind, dockerfile in (("runtime", "Dockerfile.runtime"), ("api", "Dockerfile.api")):
            docker("build", "-q", "-t", images[kind], "-f", str(source / dockerfile), str(source))
        stack.compose("build")
        stack.compose("up", "-d", "--wait", "--wait-timeout", "300", "kafka")
        stack.compose("run", "--rm", "-T", "kafka-init")  # topics and permissions
        yield made
    finally:
        for name in made.containers:
            docker("rm", "-f", "-v", name, check=False)
        stack.close()
        docker("image", "rm", *images.values(), check=False)


def test_a_worker_refuses_a_group_with_a_worker_of_2_1(mixed: Mixed) -> None:
    _, old = mixed.old("runtime", "worker", "worker", *WORKER_OPTIONS)
    _wait(lambda: mixed.members(WORKER_GROUP) == [OLD_CLIENT], "the worker of 2.1.0 in the group")
    refused = mixed.stack.compose("run", "--rm", "--no-deps", "-T", "worker-1", check=False)
    said = str(refused.stdout) + str(refused.stderr)
    assert refused.returncode == 1, said
    assert f"group '{WORKER_GROUP}' has 1 member(s) of another version: {OLD_CLIENT}" in said, said
    assert mixed.members(WORKER_GROUP) == [OLD_CLIENT]  # it never joined
    mixed.stop(old)
    _wait(lambda: mixed.members(WORKER_GROUP) == [], "the worker of 2.1.0 left the group", 60)
    mixed.stack.compose("up", "-d", "--no-deps", "worker-1")
    own = client_id(WORKER, patternstudio.__version__)
    _wait(lambda: mixed.members(WORKER_GROUP) == [own], "the worker of this tree in the group")


def test_an_api_does_not_move_format_1_beside_an_api_of_2_1(mixed: Mixed) -> None:
    _, old = mixed.old("api", "api", *API_OPTIONS)
    _wait(
        lambda: mixed.members(WEBHOOKS_GROUP) == [OLD_CLIENT],
        "the API of 2.1.0 in the webhooks group",
    )
    refused = mixed.new_api("--rm")
    said = str(refused.stdout) + str(refused.stderr)
    assert refused.returncode == 1, said
    assert "has format 1, and instances of an older version still run" in said, said
    assert f"{WEBHOOKS_GROUP}: {OLD_CLIENT}" in said, said
    # the user api may describe the workers' group (init.sh): no warning that it could not ask
    assert f"the members of group '{WORKER_GROUP}' could not be asked" not in said, said
    mixed.stop(old)
    _wait(
        lambda: mixed.members(WEBHOOKS_GROUP) == [], "the API of 2.1.0 left the webhooks group", 60
    )
    name = f"{PREFIX}-api-{uuid.uuid4().hex[:6]}"
    mixed.containers.append(name)
    mixed.new_api("-d", "--name", name)
    _wait(
        lambda: "Application startup complete" in mixed.logs(name), "the API of this tree started"
    )
    # an API of 2.1.0 refuses the topic that is of format 2 now
    done, _ = mixed.old("api", "api", *API_OPTIONS, detach=False)
    said = str(done.stdout) + str(done.stderr)
    assert done.returncode != 0, said
    assert "the config topic has format 2, this release knows up to 1" in said, said

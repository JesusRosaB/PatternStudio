"""The Kafka of every shipped Compose file has TLS, passwords and permissions (design R21 of 3.0), and each client
logs in as a user of its own. ``tests/integration/test_stack_ports.py`` checks the same from outside, on the ports.

The stack of one machine, ``docker-compose.runtime.yml``, makes its certificates and passwords at the first start
(service ``init``) in the directory ``secrets``, with ``deploy/ha/make-certs.sh one-node`` and
``deploy/ha/new-cluster.sh one-node``. Each service mounts one directory of it, so which files a service holds is
decided by the scripts: they run here."""

from __future__ import annotations

import re
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

from tests.unit.test_ha_files import BASH, needs_bash
from tests.unit.test_ha_files import _run as run_script

ROOT = Path(__file__).resolve().parents[2]
SHIPPED = sorted(p.name for p in ROOT.glob("docker-compose*.yml"))
RUNTIME = "docker-compose.runtime.yml"
HA = "docker-compose.ha.yml"
# the services that connect to Kafka, by file; the workers of one file share one user
CLIENT_SERVICES = {
    RUNTIME: {"worker-1": "worker", "worker-2": "worker", "api": "api"},
    HA: {"worker": "worker", "worker-extra": "worker-extra", "router": "router", "api": "api"},
}


def services(name: str) -> dict[str, Any]:
    found: dict[str, Any] = yaml.safe_load((ROOT / name).read_text(encoding="utf-8"))["services"]
    return found


def env(service: str, name: str = RUNTIME) -> dict[str, str]:
    environment = services(name)[service].get("environment") or {}
    return {key: str(value) for key, value in environment.items()}


def listeners(name: str) -> list[str]:
    """``PROTOCOL://NAME`` for each listener of the brokers of a file."""
    found = []
    for body in services(name).values():
        settings = {k: str(v) for k, v in (body.get("environment") or {}).items()}
        if "KAFKA_LISTENERS" not in settings:
            continue
        protocols = dict(
            item.split(":") for item in settings["KAFKA_LISTENER_SECURITY_PROTOCOL_MAP"].split(",")
        )
        for item in settings["KAFKA_LISTENERS"].split(","):
            listener = item.partition("://")[0]
            found.append(f"{protocols.get(listener, 'PLAINTEXT')}://{listener}")
    return found


def _scripts_users() -> dict[str, str]:
    """The user that ``new-cluster.sh one-node`` writes into each login file: ``worker/worker.properties``
    and so on."""
    script = (ROOT / "deploy" / "ha" / "new-cluster.sh").read_text(encoding="utf-8")
    found = re.findall(r'^\s*login (\w+) "\$\w+" > "\$dir/(\S+?)"$', script, re.MULTILINE)
    return {path: user for user, path in found}


def user_of(service: str, name: str = RUNTIME) -> str:
    """The Kafka user of a service: named in its environment (HA) or in the login file it mounts (runtime)."""
    settings = env(service, name)
    if "PATTERNSTUDIO_KAFKA_SASL_USERNAME" in settings:
        return settings["PATTERNSTUDIO_KAFKA_SASL_USERNAME"]
    file = settings["PATTERNSTUDIO_KAFKA_CONFIG_FILE"]  # /secrets/worker.properties
    [directory] = [m.split(":")[0] for m in services(name)[service]["volumes"] if ":/secrets" in m]
    return _scripts_users()[f"{directory.removeprefix('./secrets/')}/{Path(file).name}"]


def jaas_users(name: str) -> set[str]:
    """The users that the broker of a file knows, from its JAAS settings or from its start script."""
    text = yaml.safe_dump(services(name)["kafka"])
    return set(re.findall(r"user_([\w-]+)=", text))


# ------------------------------------------------------------ listeners and permissions
def test_both_stacks_are_shipped() -> None:
    assert SHIPPED == [HA, RUNTIME]


def test_no_plain_listener_in_shipped_compose() -> None:
    """Every listener, the controllers' too, has TLS and a password."""
    found = [listener for name in SHIPPED for listener in listeners(name)]
    assert len(found) == 5  # three of the runtime broker, two of the HA broker
    assert [listener for listener in found if not listener.startswith("SASL_SSL")] == []
    assert all("PLAINTEXT" not in (ROOT / name).read_text(encoding="utf-8") for name in SHIPPED)


def test_runtime_acls_deny_by_default() -> None:
    kafka = env("kafka")
    assert kafka["KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND"] == "false"
    assert (
        kafka["KAFKA_AUTHORIZER_CLASS_NAME"]
        == "org.apache.kafka.metadata.authorizer.StandardAuthorizer"
    )
    assert kafka["KAFKA_SUPER_USERS"] == "User:broker"
    assert kafka["KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM"] == "https"
    # the permissions are those of the three machines: init.sh with one broker
    init = services(RUNTIME)["kafka-init"]
    assert "./deploy/ha/init.sh:/ha/init.sh:ro" in init["volumes"]
    assert str(init["environment"]["REPLICAS"]) == "1"


def test_runtime_kafka_is_published_with_the_address_of_its_certificate() -> None:
    kafka = env("kafka")
    port = "${PATTERNSTUDIO_KAFKA_PORT:-29092}"
    assert f"EXTERNAL://127.0.0.1:{port}" in kafka["KAFKA_ADVERTISED_LISTENERS"]
    assert services(RUNTIME)["kafka"]["ports"] == [f"127.0.0.1:{port}:{port}"]


@pytest.mark.parametrize("name", [RUNTIME, HA])
def test_one_user_per_client(name: str) -> None:
    kinds = CLIENT_SERVICES[name]
    users = {service: user_of(service, name) for service in kinds}
    assert users == kinds
    assert len(set(users.values())) == len(set(kinds.values()))
    # the broker knows these users, its own, and the one of the producers; nobody else
    assert jaas_users(name) == {"broker", "producer", *kinds.values()}


def test_worker_profile_has_its_own_user() -> None:
    """Design D7: workers on machines without a broker run the profile ``worker`` of the HA file."""
    extra = services(HA)["worker-extra"]
    assert extra["profiles"] == ["worker"]
    assert user_of("worker-extra", HA) not in {"worker"}
    assert env("worker-extra", HA)["PATTERNSTUDIO_KAFKA_SASL_PASSWORD"] == (
        "${PATTERNSTUDIO_WORKER_EXTRA_PASSWORD:?}"
    )
    assert all(
        "profiles" not in body
        for key, body in services(HA).items()
        if key not in {"init", "worker-extra"}
    )


# ------------------------------------------------------------ the secrets of the runtime stack
def test_only_init_writes_the_secrets_and_each_service_reads_its_own() -> None:
    mounted = {
        service: [m for m in body.get("volumes", []) if isinstance(m, str) and "secrets" in m]
        for service, body in services(RUNTIME).items()
    }
    assert mounted == {
        "init": ["./secrets:/secrets"],
        "kafka": ["./secrets/kafka:/secrets:ro"],
        "kafka-init": ["./secrets/kafka:/certs:ro"],
        "worker-1": ["./secrets/worker:/secrets:ro"],
        "worker-2": ["./secrets/worker:/secrets:ro"],
        "api": ["./secrets/api:/secrets:ro"],
    }
    # and init is done before Kafka starts, Kafka before the others
    assert services(RUNTIME)["kafka"]["depends_on"] == {
        "init": {"condition": "service_completed_successfully"}
    }
    assert services(RUNTIME)["init"]["network_mode"] == "none"


def test_the_secrets_are_neither_in_git_nor_in_an_image() -> None:
    assert "/secrets/" in (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    assert "secrets" in (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()


def test_the_runtime_workers_and_api_use_their_secrets() -> None:
    worker = services(RUNTIME)["worker-1"]["command"]
    assert "--metrics-token-file=/secrets/metrics.token" in worker
    assert "--rules-public-key=/secrets/rules-signing.pub" in worker
    assert not any("insecure" in option for name in (RUNTIME, HA) for b in services(name).values()
                   for option in b.get("command") or [] if isinstance(option, str))  # fmt: skip
    api = services(RUNTIME)["api"]
    assert {"--tls-cert=/secrets/api.crt", "--tls-key=/secrets/api.key"} <= set(api["command"])
    assert env("api")["PATTERNSTUDIO_API_RULES_SIGNING_KEY_FILE"] == "/secrets/rules-signing.key"
    assert all(
        p.startswith("127.0.0.1:") for b in services(RUNTIME).values() for p in b.get("ports", [])
    )


@pytest.fixture(scope="module")
def secrets(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """What init writes, without Docker: both scripts in one-node mode."""
    out = tmp_path_factory.mktemp("runtime") / "secrets"
    for script in ("make-certs.sh", "new-cluster.sh"):
        done = run_script(script, "one-node", out.as_posix())
        assert done.returncode == 0, done.stderr
        assert "three machines" not in done.stdout  # one machine: no advice for the cluster
    return out


def _files(directory: Path) -> set[str]:
    return {p.relative_to(directory).as_posix() for p in directory.rglob("*") if p.is_file()}


@needs_bash
def test_each_service_directory_holds_only_its_files(secrets: Path) -> None:
    assert _files(secrets) == {
        "ca/ca.key", "ca/ca.pem", "ca/api-ca.key", "ca/api-ca.pem", "producer.properties",
        "kafka/node.key", "kafka/node.crt", "kafka/ca.pem", "kafka/users.env",
        "worker/ca.pem", "worker/worker.properties", "worker/metrics.token", "worker/rules-signing.pub",
        "api/ca.pem", "api/api.key", "api/api.crt", "api/api.properties", "api/rules-signing.key",
    }  # fmt: skip
    users = dict(line.split("=", 1) for line in (secrets / "kafka/users.env").read_text().split())
    assert set(users) == {
        f"PATTERNSTUDIO_{u}_PASSWORD" for u in ("BROKER", "WORKER", "API", "PRODUCER")
    }
    assert len(set(users.values())) == 4
    for path, user in _scripts_users().items():
        login = (secrets / path).read_text(encoding="utf-8")
        assert f"sasl.username={user}\n" in login
        assert f"sasl.password={users[f'PATTERNSTUDIO_{user.upper()}_PASSWORD']}\n" in login
        assert "security.protocol=SASL_SSL\n" in login
    if sys.platform != "win32":
        secret = {p for p in _files(secrets) if not p.endswith((".pem", ".crt", ".pub"))}
        assert {p: (secrets / p).stat().st_mode & 0o777 for p in secret} == dict.fromkeys(
            secret, 0o600
        )


@needs_bash
def test_the_certificates_name_the_addresses_of_the_stack(secrets: Path) -> None:
    from cryptography import x509

    def names(path: str) -> set[str]:
        cert = x509.load_pem_x509_certificate((secrets / path).read_bytes())
        san = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
        return {str(n.value) for n in san}

    assert names("kafka/node.crt") == {"kafka", "localhost", "127.0.0.1"}
    assert names("api/api.crt") == {"localhost", "127.0.0.1"}
    # the API certificate comes from the CA of the HTTP endpoints, which no broker trusts
    assert (secrets / "api/ca.pem").read_bytes() == (secrets / "ca/ca.pem").read_bytes()
    assert (secrets / "ca/api-ca.pem").read_bytes() != (secrets / "ca/ca.pem").read_bytes()


@needs_bash
def test_a_second_start_changes_nothing(secrets: Path) -> None:
    before = {p: (secrets / p).read_bytes() for p in _files(secrets)}
    for script in ("make-certs.sh", "new-cluster.sh"):
        done = run_script(script, "one-node", secrets.as_posix())
        assert done.returncode == 0 and "already" in done.stdout, done.stderr
    assert {p: (secrets / p).read_bytes() for p in _files(secrets)} == before


def test_bash_is_found_on_ci() -> None:
    """The tests above need bash; on Linux and on Windows with git it is there."""
    assert BASH is not None or sys.platform not in {"linux", "darwin"}

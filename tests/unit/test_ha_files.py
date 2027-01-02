"""docker-compose.ha.yml and the scripts of deploy/ha: what must hold for three machines to survive the
loss of one, without Docker. ``tests/integration/test_ha_stack.py`` starts them."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path, PurePosixPath

import pytest
import yaml

from tests.skips import skip_for, skip_when

ROOT = Path(__file__).resolve().parents[2]
HA = ROOT / "deploy" / "ha"
COMPOSE = (ROOT / "docker-compose.ha.yml").read_text(encoding="utf-8")
INIT = (HA / "init.sh").read_text(encoding="utf-8")
IMAGE = "apache/kafka:3.8.0@sha256:c89f315cff967322c5d2021434b32271393cb193aa7ec1d43e97341924e57069"
THREE = ",".join(f"${{PATTERNSTUDIO_HOST_{n}:?}}:9094" for n in (1, 2, 3))
MIB = {"m": 1, "g": 1024}


def _service(name: str) -> str:
    body = COMPOSE.partition("\nservices:\n")[2].partition("\nvolumes:\n")[0] + "\n"
    found = re.search(rf"^  {name}:\n((?:(?:    .*|  #.*)?\n)+)", body, re.MULTILINE)
    assert found, name
    return found[1]


def _settings(service: str) -> dict[str, str]:
    """The environment of a service; comments are cut off."""
    block = _service(service).partition("    environment:\n")[2]
    block = re.split(r"^    \w", block, maxsplit=1, flags=re.MULTILINE)[0]
    pairs = re.findall(r"^      (\w+): *(.*?)(?: +#.*)?$", block, re.MULTILINE)
    return {name: value.strip('"') for name, value in pairs}


def _limit(service: str) -> int:
    found = re.search(
        r"^    mem_limit: (?:\$\{\w+:-)?(\d+)([mg])\b", _service(service), re.MULTILINE
    )
    assert found, service
    return int(found[1]) * MIB[found[2]]


KAFKA = _settings("kafka")


# ------------------------------------------------------------ the Compose file
def test_every_listener_has_tls_and_a_password() -> None:
    protocols = dict(p.split(":") for p in KAFKA["KAFKA_LISTENER_SECURITY_PROTOCOL_MAP"].split(","))
    listeners = {item.partition("://")[0] for item in KAFKA["KAFKA_LISTENERS"].split(",")}
    assert protocols == dict.fromkeys(listeners, "SASL_SSL") and len(listeners) == 2
    assert "PLAINTEXT" not in COMPOSE
    assert KAFKA["KAFKA_INTER_BROKER_LISTENER_NAME"] in listeners
    assert KAFKA["KAFKA_CONTROLLER_LISTENER_NAMES"] in listeners
    assert KAFKA["KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM"] == "https"


def test_only_the_broker_logs_in_at_the_controllers() -> None:
    controllers = _service("kafka").partition("CONTROLLER_PLAIN_SASL_JAAS_CONFIG:")[2]
    controllers = controllers.partition(";")[0]
    assert re.findall(r"user_(\w+)=", controllers) == ["broker"]
    clients = _service("kafka").partition("CLIENTS_PLAIN_SASL_JAAS_CONFIG:")[2].partition(";")[0]
    assert re.findall(r"user_([\w-]+)=", clients) == [
        "broker",
        "worker",
        "worker-extra",
        "api",
        "producer",
        "router",
    ]


def test_what_is_confirmed_is_on_two_machines() -> None:
    expected = {
        "KAFKA_DEFAULT_REPLICATION_FACTOR": "3",
        "KAFKA_MIN_INSYNC_REPLICAS": "2",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "3",
        "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "3",
        "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "2",
        "KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE": "false",
        "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
    }
    assert {name: KAFKA.get(name) for name in expected} == expected


def test_what_no_permission_allows_is_refused() -> None:
    authorizer = "org.apache.kafka.metadata.authorizer.StandardAuthorizer"
    assert KAFKA["KAFKA_AUTHORIZER_CLASS_NAME"] == authorizer
    assert KAFKA["KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND"] == "false"
    assert KAFKA["KAFKA_SUPER_USERS"] == "User:broker"


def test_a_node_fits_in_its_memory() -> None:
    """The four services of a machine take 2.25 GB at most, of the 4 GB that it needs."""
    assert _limit("kafka") + _limit("worker") + _limit("api") + _limit("router") <= 2304
    heap = re.fullmatch(r"-Xms(\d+)m -Xmx(\d+)m", KAFKA["KAFKA_HEAP_OPTS"])
    assert heap and int(heap[2]) <= _limit("kafka") * 0.6  # Java needs more than its heap


def test_the_image_is_pinned() -> None:
    assert f"x-kafka-image: &kafka-image {IMAGE}\n" in COMPOSE
    assert re.findall(r"^    image: (.*)$", COMPOSE, re.MULTILINE) == [
        "*kafka-image",
        "*kafka-image",
        "patternstudio-runtime:dev",
        "patternstudio-runtime:dev",
        "patternstudio-runtime:dev",
        "patternstudio-api:dev",
    ]


def test_only_kafka_and_the_api_with_tls_are_published_on_the_network() -> None:
    ports = re.findall(r'^      - "([^"]+:\d+)"', COMPOSE, re.MULTILINE)
    bind = "PATTERNSTUDIO_BIND_ADDRESS:?"
    published = [p.rpartition("}:")[2] for p in ports if bind in p]
    assert published == ["9094:9094", "9093:9093", "8000:8000"]
    assert [p for p in ports if bind not in p] == [
        "127.0.0.1:9111-9120:9100",
        "127.0.0.1:9121-9130:9100",
        "127.0.0.1:9131:9100",
    ]
    # the address of the machine unless another is given
    assert "${PATTERNSTUDIO_API_BIND_ADDRESS:-${PATTERNSTUDIO_BIND_ADDRESS:?}}:8000:8000" in ports
    api = _service("api")
    assert re.search(r"^      - --tls-cert=/certs/api.crt(  #.*)?$", api, re.MULTILINE)
    assert "      - --tls-key=/certs/api.key\n" in api


# ------------------------------------------------------------ keys (R17, R20)
ALL_COMPOSE = sorted(
    [*ROOT.glob("docker-compose*.yml"), *ROOT.glob("tests/**/docker-compose*.yml")]
)


def _expand(text: str) -> str:
    """``${NAME:-default}`` becomes its default, any other variable its name."""
    while "${" in text:
        text = re.sub(
            r"\$\{(\w+)(?::?-([^${}]*)|:?\?[^${}]*)?\}",
            lambda m: m[2] if m[2] is not None else m[1],
            text,
        )
    return text


def mounts(files: list[Path]) -> list[tuple[str, str, PurePosixPath]]:
    """(file, service, path) for the source and the target of each mount of each service."""
    found = []
    for file in files:
        services = yaml.safe_load(file.read_text(encoding="utf-8")).get("services") or {}
        for service, body in services.items():
            for volume in body.get("volumes") or []:
                if isinstance(volume, str):
                    paths = _expand(volume).split(":")[:2]
                else:
                    paths = [_expand(str(volume.get("source", ""))), str(volume["target"])]
                found += [(file.name, service, PurePosixPath(p)) for p in paths if p]
    return found


def mounted(file: str, service: str) -> set[str]:
    """The names of the files that a service mounts (targets and sources)."""
    return {m.name for f, s, m in mounts([ROOT / file]) if s == service}


def test_the_mounts_are_read() -> None:
    """So that the test below cannot pass by reading nothing."""
    assert {"ca.pem", "node.crt", "node.key"} <= mounted("docker-compose.ha.yml", "kafka")
    assert {"ca.pem", "node.crt"} <= mounted("docker-compose.ha.yml", "worker")
    assert "kafka-data" in mounted("docker-compose.ha.yml", "kafka")
    assert len(ALL_COMPOSE) >= 3


def test_no_broker_key_outside_brokers() -> None:
    """Whoever has the key of a broker, or of the CA of the brokers, can pretend to be a broker."""
    assert [
        (f, s)
        for f, s, m in mounts(ALL_COMPOSE)
        if s != "kafka" and m.name in {"node.key", "ca.key"}
    ] == []


BROKER_FILES = {"node.key", "node.crt", "ca.pem"}
API_KEYS = {"api-secret.key", "rules-signing.key"}


def test_kafka_mounts_only_the_files_of_the_broker() -> None:
    """Kafka never sees the secret key of the APIs nor the key that signs the rules (R19)."""
    kafka = [(f, m) for f, s, m in mounts(ALL_COMPOSE) if s == "kafka"]
    assert [(f, m) for f, m in kafka if m.name in API_KEYS] == []
    # in the HA compose file, every file of the certificates directory is named, and no directory is mounted
    ha = {m for f, m in kafka if f == "docker-compose.ha.yml" and "certs" in m.parts}
    assert {m.name for m in ha} == BROKER_FILES
    assert ha == {
        PurePosixPath(directory, name)
        for directory in ("/etc/patternstudio/certs", "/certs")
        for name in BROKER_FILES
    }


def test_api_mounts_its_own_certificate() -> None:
    assert {"api.crt", "api.key"} <= mounted("docker-compose.ha.yml", "api")
    api = _service("api")
    for name in ("api.crt", "api.key"):
        mount = f"certs}}/{name}\n        target: /certs/{name}\n        read_only: true\n"
        assert mount in api, name
    assert "api-ca.key" not in COMPOSE


def test_api_mounts_the_secret_key() -> None:
    """R18: the APIs need the key that encrypts the secrets of the webhooks, the same file on every
    machine; new-cluster.sh makes it."""
    api = _service("api")
    mount = (
        "certs}/api-secret.key\n        target: /certs/api-secret.key\n        read_only: true\n"
    )
    assert mount in api
    assert "      PATTERNSTUDIO_API_SECRET_KEY_FILE: /certs/api-secret.key" in api
    assert "api-secret.key" not in _service("worker") + _service("kafka")


def test_ha_files() -> None:
    """R19: only the APIs hold the private key of the rules, the workers the public one, and they
    run only signed rules; on machines without a broker too (worker-extra). The stack of one machine keeps
    the files of each service in a directory of its own (tests/unit/test_compose_files.py)."""
    private = [(f, s) for f, s, m in mounts(ALL_COMPOSE) if m.name == "rules-signing.key"]
    assert sorted(set(private)) == [("docker-compose.ha.yml", "api")]
    workers = _service("worker") + _service("worker-extra") + _service("router")
    assert "rules-signing.key" not in workers + _service("kafka")
    option = r"^      - --rules-public-key=/certs/rules-signing.pub(  #.*)?$"
    for name in ("worker", "worker-extra", "router"):  # the routers copy only for signed routes
        assert "rules-signing.pub" in mounted("docker-compose.ha.yml", name)
        assert re.search(option, _service(name), re.MULTILINE), name
    assert "rules-signing.pub" not in _service("api")
    assert (
        _settings("api")["PATTERNSTUDIO_API_RULES_SIGNING_KEY_FILE"] == "/certs/rules-signing.key"
    )
    mount = "certs}/rules-signing.key\n        target: /certs/rules-signing.key\n        read_only: true\n"
    assert mount in _service("api")


@pytest.mark.parametrize("name", ["worker", "worker-extra", "router"])
def test_the_metrics_of_the_workers_need_a_token(name: str) -> None:
    """Inside the container they listen on 0.0.0.0, which the worker refuses without a token (R20). The
    health check needs no token: the status code is the same."""
    worker = _service(name)
    assert re.search(r"^      - --metrics-host=0.0.0.0(  #.*)?$", worker, re.MULTILINE)
    assert re.search(
        r"^      - --metrics-token-file=/certs/metrics.token(  #.*)?$", worker, re.MULTILINE
    )
    assert "--metrics-insecure" not in COMPOSE
    assert "metrics.token" in mounted("docker-compose.ha.yml", name)


def test_every_client_knows_the_three_machines() -> None:
    assert COMPOSE.count(f"--bootstrap={THREE}\n") == 4
    assert f"x-bootstrap: &bootstrap {THREE}\n" in COMPOSE
    assert _settings("init")["BOOTSTRAP"] == "*bootstrap"
    voters = ",".join(f"{n}@${{PATTERNSTUDIO_HOST_{n}:?}}:9093" for n in (1, 2, 3))
    assert KAFKA["KAFKA_CONTROLLER_QUORUM_VOTERS"] == voters


def test_workers_have_the_same_options_as_those_of_other_machines() -> None:
    """A partition can move to any of them. The machines without a broker log in as worker-extra."""

    def options(service: str) -> list[str]:
        text = _service(service)
        [command] = re.findall(r"^      - worker\n((?:      - --.*\n)+)", text, re.MULTILINE)
        lines = [line.partition(" #")[0].strip(" -") for line in command.splitlines()]
        # the certificate of the broker of the same machine is no option of the partitions
        return [line for line in lines if not line.startswith("certificate=")]

    assert options("worker") == options("worker-extra")
    assert _settings("worker")["PATTERNSTUDIO_KAFKA_SASL_USERNAME"] == "worker"
    assert _settings("worker-extra")["PATTERNSTUDIO_KAFKA_SASL_USERNAME"] == "worker-extra"
    assert "node.crt" not in mounted("docker-compose.ha.yml", "worker-extra")
    assert "      - --config-topic=patternstudio.config\n" in COMPOSE and "--db" not in COMPOSE


def test_workers_and_apis_share_one_events_topic() -> None:
    """Shared mode, so that rules can join streams: the workers read every stream of the topic, the APIs write
    the stream into each record, and both name the same default stream. init.sh makes the topic with append
    times, and the workers may write their time markers into it."""
    options = re.findall(r"^      - (--[\w-]*events[\w-]*=.*?)(?:  #.*)?$", COMPOSE, re.MULTILINE)
    events = "patternstudio.events=default"
    routed = "--routed-events=patternstudio.config"
    assert options == [
        f"--shared-events={events}",
        routed,
        f"--shared-events={events}",
        routed,
        f"--shared-events-topic={events}",
    ]
    for service, option in (
        ("worker", "--shared-events"),
        ("worker-extra", "--shared-events"),
        ("api", "--shared-events-topic"),
    ):
        line = rf"^      - {option}={re.escape(events)}(?:  #.*)?$"
        assert re.search(line, _service(service), re.MULTILINE), service
    assert '  echo "patternstudio.events $EVENT_PARTITIONS ' in INIT
    assert "allow worker,worker-extra Read,Write,DescribeConfigs --topic $topic.events " in INIT
    assert "allow api Write,DescribeConfigs --topic $topic.events\n" in INIT
    assert "allow producer Write --topic $topic.events\n" in INIT


def test_the_worker_watches_the_certificate_of_its_broker() -> None:
    """Kafka exports no such metric itself; the worker mounts the same file, without the key."""
    worker = _service("worker")
    assert re.search(r"^      - --certificate=/certs/node.crt(  #.*)?$", worker, re.MULTILINE)
    mount = (
        "      - type: bind\n"
        "        source: ${PATTERNSTUDIO_CERTS:-/etc/patternstudio/certs}/node.crt\n"
        "        target: /certs/node.crt\n"
        "        read_only: true\n"
    )
    assert mount in worker and "node.key" not in worker


def test_the_api_outlasts_a_change_of_leader_and_has_time_to_stop() -> None:
    settings = _settings("api")
    assert settings["PATTERNSTUDIO_API_INGEST_TIMEOUT_S"] == "30"
    assert "    stop_grace_period: 80s\n" in _service("api")  # docs/api.md


def test_the_bodies_that_the_api_holds_fit_in_its_memory() -> None:
    """Each byte of an ingestion request took up to 6.2 in memory while it waited for Kafka (docs/api.md):
    with ten, those in flight together take at most half of the memory of the container."""
    held = int(_settings("api")["PATTERNSTUDIO_API_MAX_INGEST_BYTES"])
    assert 1_048_576 <= held and 10 * held <= _limit("api") * 1024 * 1024 // 2


def test_the_check_runs_at_every_start_of_kafka() -> None:
    """Not as a service of its own: after a power cut Docker starts the containers without Compose."""
    service = _service("kafka")
    assert '    entrypoint: ["/bin/sh", "/ha/check-node.sh"]\n' in service
    assert '    command: ["/etc/kafka/docker/run"]\n' in service


def test_kafka_writes_no_log_files() -> None:
    """They would be in memory, and nothing deletes them."""
    assert KAFKA["KAFKA_LOG4J_OPTS"] == "-Dlog4j.configuration=file:/ha/log4j.properties"
    assert "-loggc" not in KAFKA["EXTRA_ARGS"]  # the default of kafka-server-start.sh has it
    assert "/tmp:exec,size=64m" in _service("kafka")
    text = (HA / "log4j.properties").read_text(encoding="utf-8")
    assert re.findall(r"^log4j\.appender\.\w+=(.*)$", text, re.MULTILINE) == [
        "org.apache.log4j.ConsoleAppender"
    ]


@pytest.mark.parametrize("name", ["kafka", "worker", "worker-extra", "router", "api"])
def test_a_service_starts_again_and_its_log_has_a_limit(name: str) -> None:
    service = _service(name)
    assert "restart: unless-stopped" in service and "logging: *logging" in service
    assert "read_only: true" in service and "cap_drop: [ALL]" in service


@pytest.mark.parametrize(
    ("name", "limit"),
    [
        ("kafka", 1024),
        ("init", 1024),
        ("worker", 1024),
        ("worker-extra", 1024),
        ("router", 512),
        ("api", 2048),
    ],
)
def test_a_service_has_a_limit_of_processes(name: str, limit: int) -> None:
    """A fork bomb, for instance in a dry-run child of the API, ends at the limit instead of filling memory.
    Every thread counts, so the limit is several times what a service needs at its peak: the API, during a change of
    leader, has up to 128 ingestion threads, 100 alert streams, 40 in its pool, 20 webhook runners and about 20 Kafka
    clients of about 9 threads each, about 500 in all."""
    found = re.search(r"^    pids_limit: (\d+)\b", _service(name), re.MULTILINE)
    assert found, name
    assert int(found[1]) == limit


def test_passwords_have_no_default() -> None:
    secrets = re.findall(r"\$\{(PATTERNSTUDIO_\w*(?:PASSWORD|TOKENS|CLUSTER_ID))(.*?)\}", COMPOSE)
    assert len(secrets) > 8 and all(rest.startswith(":?") for _, rest in secrets)


def test_the_example_names_every_variable() -> None:
    names = set(re.findall(r"\$\{(PATTERNSTUDIO_\w+)", COMPOSE))
    example = (HA / "node.env.example").read_text(encoding="utf-8")
    assert names == set(re.findall(r"^#?(PATTERNSTUDIO_\w+)=", example, re.MULTILINE))


# ------------------------------------------------------------ topics and permissions
def test_init_makes_the_topics() -> None:
    lines = re.findall(r'^  echo "(patternstudio\.\S+) (\S+) (.*)"$', INIT, re.MULTILINE)
    topics = {name: (partitions, settings.split()) for name, partitions, settings in lines}
    compacted = {t: p for t, (p, s) in topics.items() if "cleanup.policy=compact" in s}
    assert compacted == {
        "patternstudio.rules": "1",
        "patternstudio.state": "6",
        "patternstudio.config": "1",
        "patternstudio.webhooks": "12",
    }
    assert set(topics) - set(compacted) == {
        "patternstudio.events",
        "patternstudio.alerts",
        "patternstudio.dead-letter",
    }
    assert "message.timestamp.type=LogAppendTime" in topics["patternstudio.events"][1]
    # three replicas, two of them confirmed; with REPLICAS=1, for docker-compose.runtime.yml, one
    assert "REPLICAS=${REPLICAS:-3}\n" in INIT and "isr=min.insync.replicas=2\n" in INIT
    assert INIT.count("for setting in $isr $settings;") == 2


def test_the_rows_of_the_guide_are_what_init_allows() -> None:
    """docs/high-availability.md has the topics and permissions for another cluster."""
    guide = (ROOT / "docs" / "high-availability.md").read_text(encoding="utf-8")
    for name in re.findall(r'^  echo "(patternstudio\.\S+) ', INIT, re.MULTILINE):
        assert f"| `{name}` |" in guide, name
    kinds = {"topic": "topic", "group": "group", "transactional-id": "transactional id"}
    allowed = set()
    for users, operations, resource in re.findall(
        r"^allow ([\w,-]+) (\S+) (--.*?)(?:  #.*)?$",
        INIT.replace("$topic", "patternstudio"),
        re.MULTILINE,
    ):
        prefix = " with the prefix" if resource.endswith("-type prefixed") else ""
        for kind, name in re.findall(r"--(topic|group|transactional-id) (\S+)", resource):
            for user in users.split(","):
                allowed.add((user, kinds[kind] + prefix, name, operations.replace(",", ", ")))
    said = set()
    for users, resource, operations in re.findall(
        r"^\| ((?:`(?:worker|worker-extra|api|producer|router)`(?:, )?)+) \| ((?:topic|group|transactional).*?) \| (.*?) \|$",
        guide,
        re.MULTILINE,
    ):
        kind = re.sub(r"^(topic|group|transactional id)s", r"\1", resource.partition(" `")[0])
        for user in re.findall(r"`(.+?)`", users):
            said |= {(user, kind, name, operations) for name in re.findall(r"`(.+?)`", resource)}
    assert said == allowed and len(allowed) == 44
    # the workers of the machines without a broker may do what those of the three machines may do
    worker = {rest for user, *rest in allowed if user == "worker" for rest in [tuple(rest)]}
    assert worker == {tuple(rest) for user, *rest in allowed if user == "worker-extra"}


def test_the_sections_that_messages_name_are_in_the_guide() -> None:
    """A log line or an error that points to ``docs/high-availability.md, "SECTION"`` names a heading of it."""
    guide = (ROOT / "docs" / "high-availability.md").read_text(encoding="utf-8")
    headings = set(re.findall(r"^#+ (.+?)\s*$", guide, re.MULTILINE))
    named = set()
    for path in (ROOT / "patternstudio").rglob("*.py"):
        # adjacent literals as one string, and \" as "
        text = re.sub(r"""["']\s*\n\s*["']""", "", path.read_text(encoding="utf-8")).replace(
            '\\"', '"'
        )
        named |= {
            (path.name, section)
            for section in re.findall(r'docs/high-availability\.md, "([^"]+)"', text)
        }
    assert {section for _, section in named} >= {"Upgrade from 2.1", "Renewing the certificates"}, (
        named
    )
    assert {(name, section) for name, section in named if section not in headings} == set()


def test_the_integration_mounts_the_files_that_the_compose_file_mounts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """tests/integration/ha.py puts the volume of certificates in place of the files of each service: the
    same files, one by one, so that no service sees a key that the Compose file keeps from it (R17)."""
    monkeypatch.syspath_prepend(str(ROOT / "tests" / "integration"))  # as pytest runs them
    from tests.integration.ha import OVERRIDE

    compose = yaml.safe_load((ROOT / "docker-compose.ha.yml").read_text(encoding="utf-8"))
    text = OVERRIDE.format(name="n", images="i", node=1, aliases="[]", api_port=1)
    override = yaml.safe_load(re.sub(r"!\w+ ", "", text))["services"]
    for service in ("kafka", "worker", "router", "api"):
        wanted = {
            mount["target"]
            for mount in compose["services"][service]["volumes"]
            if isinstance(mount, dict) and mount["target"].startswith("/certs/")
        }
        given = set()
        for mount in override[service]["volumes"]:
            assert isinstance(mount, dict), (service, mount)  # not the whole volume
            assert mount["volume"]["subpath"] == PurePosixPath(mount["target"]).name
            given.add(mount["target"])
        assert given == wanted, service


def test_the_plain_copy_of_the_config_topic_is_kept_private_and_removed() -> None:
    """docs/high-availability.md, "Upgrade from 2.1": the copy of step 0 holds the URLs and headers of
    the webhooks in plain text. Only its owner reads it, and step 6 removes it with the rest."""
    guide = (ROOT / "docs" / "high-availability.md").read_text(encoding="utf-8")
    upgrade = guide.partition("## Upgrade from 2.1")[2].partition("\n## ")[0]
    step_0, _, rest = upgrade.partition("**1. Prepare")
    made = step_0.index(
        "sudo install -m 600 -o 10001 /dev/null /srv/patternstudio/backup/config-2.1.tsv"
    )
    assert made < step_0.index("sudo tee /srv/patternstudio/backup/config-2.1.tsv")
    step_6 = rest.partition("**6. ")[2]
    assert "sudo shred -u /srv/patternstudio/backup/config-2.1.tsv" in step_6


def test_step_3_waits_until_the_rules_are_signed() -> None:
    """docs/high-availability.md, step 3 of "Upgrade from 2.1": the API is started again without the
    setting only after it said that it is done (or cannot start); a
    start that ended midway has its way out."""
    guide = (ROOT / "docs" / "high-availability.md").read_text(encoding="utf-8")
    block = guide.partition("<!-- upgrade: step 3 -->")[2].partition("```bash\n")[2]
    lines = block.partition("```")[0].strip().splitlines()
    assert lines[1] == (
        "until ha logs api | grep -E 'start this instance again without|cannot start'; "
        "do sleep 5; done"
    )
    # the line itself: tests/unit/api/test_rule_signing_api.py, test_head_rules_republished_signed
    after = " ".join(block.partition("```")[2].partition("**Going back")[0].split())
    assert (
        "If the second line shows `cannot start`" in after and "run the three lines again" in after
    )


def test_step_3_says_to_look_at_the_rules_before_step_5() -> None:
    """What the setting signs is whatever the config topic holds: the rules are compared with the
    copy of step 0 before the workers run them with the public key (review of 3.0)."""
    guide = (ROOT / "docs" / "high-availability.md").read_text(encoding="utf-8")
    step_3 = guide.partition("<!-- upgrade: step 3 -->")[2].partition("**Going back")[0]
    text = " ".join(step_3.split())
    assert "before step 5, compare the rules that `GET /v2/rules` lists" in text
    security = " ".join((ROOT / "SECURITY.md").read_text(encoding="utf-8").split())
    assert "compare `GET /v2/rules` with the copy of step 0" in security


def test_a_stolen_key_is_not_given_as_the_key_before() -> None:
    """docs/high-availability.md, "A new key pair": an API signs again what the key before signed,
    so after a theft that key must not be given; the rules are looked at and saved again instead."""
    guide = (ROOT / "docs" / "high-availability.md").read_text(encoding="utf-8")
    new_pair = " ".join(guide.partition("**A new key pair**")[2].partition("\n## ")[0].split())
    step_3 = new_pair.partition("3. ")[2].partition(" 4. ")[0]
    assert "do not give the old public key" in step_3
    assert "GET /v2/rules" in step_3 and "/disable" in step_3 and "/enable" in step_3


def test_the_permissions_of_step_1_of_the_upgrade_are_those_of_init() -> None:
    """docs/high-availability.md, "Upgrade from 2.1", step 1: the new permissions of the API, by hand, before init."""
    guide = (ROOT / "docs" / "high-availability.md").read_text(encoding="utf-8")
    block = guide.partition("<!-- upgrade: permissions of step 1 -->\n```bash\n")[2].partition(
        "```"
    )[0]
    given = set()
    for line in block.strip().splitlines():
        assert line.startswith(
            "ha --profile init run --rm init kafka-acls.sh --add --force --allow-principal User:api "
        )
        prefix = " prefix" if line.endswith("--resource-pattern-type prefixed") else ""
        [(kind, name)] = re.findall(r"--(topic|group|transactional-id) (\S+)", line)
        given |= {
            (operation, kind + prefix, name) for operation in re.findall(r"--operation (\w+)", line)
        }
    with_2_1 = {
        ("Describe", "group", "patternstudio-worker"),
        ("Read", "topic", "patternstudio.dead-letter"),
        ("Create", "topic prefix", "patternstudio.routed."),
        ("Describe", "topic prefix", "patternstudio.routed."),
    }
    assert given == with_2_1 and given <= _allowed("api")


def _allowed(user: str) -> set[tuple[str, str, str]]:
    """What init.sh allows ``user``: (operation, kind with " prefix" for a prefix, name)."""
    found = set()
    for users, operations, resource in re.findall(
        r"^allow ([\w,-]+) (\S+) (--.*?)(?:  #.*)?$",
        INIT.replace("$topic", "patternstudio"),
        re.MULTILINE,
    ):
        if user not in users.split(","):
            continue
        prefix = " prefix" if resource.endswith("-type prefixed") else ""
        for kind, name in re.findall(r"--(topic|group|transactional-id) (\S+)", resource):
            found |= {(operation, kind + prefix, name) for operation in operations.split(",")}
    return found


def test_one_router_on_each_machine() -> None:
    """R28: the three machines run this file, so three routers of one group, each with an id of its own: one that
    starts again settles its open transaction at once, and the brokers abort one that a paused router holds after
    10 s; another router takes the sources of a lost one after 10 s, as a worker does. The router reads the events
    and the routes (the config topic), and writes the routed topics, the prefix only, and its dead letters."""
    router = _service("router")
    command = re.findall(r"^      - (\S+)", router, re.MULTILINE)
    assert command[0] == "route" and f"--bootstrap={THREE}" in command
    assert "--config-topic=patternstudio.config" in command
    assert "--group=patternstudio-router" in command
    assert "--instance-id=node${PATTERNSTUDIO_NODE:?}" in command
    assert "--transaction-timeout-ms=10000" in command
    assert "--consumer-config=session.timeout.ms=10000" in command  # a takeover as fast
    assert "--dead-letter-topic=patternstudio.dead-letter" in command
    assert "replicas:" not in router and "--scale" not in router  # one per machine
    assert ":9100/healthz" in router and "    restart: unless-stopped\n" in router
    assert _settings("router")["PATTERNSTUDIO_KAFKA_SASL_USERNAME"] == "router"
    assert (
        _settings("router")["PATTERNSTUDIO_KAFKA_SASL_PASSWORD"]
        == "${PATTERNSTUDIO_ROUTER_PASSWORD:?}"
    )
    assert "node.crt" not in router and "api-secret.key" not in router
    allowed = _allowed("router")
    topics = {(op, kind, name) for op, kind, name in allowed if kind.startswith("topic")}
    assert {name for op, _, name in topics if op == "Read"} == {
        "patternstudio.events",
        "patternstudio.config",
    }
    assert {(kind, name) for op, kind, name in topics if op == "Write"} == {
        ("topic prefix", "patternstudio.routed."),
        ("topic", "patternstudio.dead-letter"),
    }
    assert ("Write", "transactional-id prefix", "patternstudio-router.") in allowed
    assert ("Read", "group", "patternstudio-router") in allowed
    assert not {op for op, _, _ in allowed} & {"Create", "Delete", "Alter", "All"}


def test_the_workers_read_the_routed_topics() -> None:
    """``--routed-events``: the routes of the config topic, and the routed topics, which only the routers write (the
    workers take their time from the progress records of the routers). Only the API makes them."""
    for user in ("worker", "worker-extra"):
        allowed = _allowed(user)
        assert {
            ("Read", "topic prefix", "patternstudio.routed."),
            ("Read", "topic", "patternstudio.config"),
        } <= allowed
        assert ("Write", "topic prefix", "patternstudio.routed.") not in allowed
        assert ("Write", "topic", "patternstudio.config") not in allowed
    creators = [
        line for line in INIT.splitlines() if "Create" in line and line.startswith("allow ")
    ]
    assert creators == [
        "allow api Create,Describe --topic $topic.routed. --resource-pattern-type prefixed  # the routed topics (R28)"
    ]


# ------------------------------------------------------------ the scripts
def _bash() -> str | None:
    if sys.platform != "win32":
        return shutil.which("bash")
    git = shutil.which("git")  # the bash of Windows itself starts a Linux machine
    found = [p / "usr/bin/bash.exe" for p in Path(git).parents] if git else []
    return next((str(p) for p in found if p.exists()), None)


BASH = _bash()
needs_bash = skip_when(BASH is None, "platform", "bash is not installed")


def _run(script: str, *args: str, **env: str) -> subprocess.CompletedProcess[str]:
    assert BASH
    return subprocess.run(
        [BASH, (HA / script).as_posix(), *args],
        env=os.environ | env,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        encoding="utf-8",
        errors="replace",  # openssl on Windows writes paths in another encoding
        timeout=120,
        check=False,
    )


def _openssl(*args: str) -> str:
    assert BASH
    done = subprocess.run(
        [BASH, "-c", 'openssl "$@"', "openssl", *args],
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        timeout=60,
        check=False,
    )
    return done.stdout + done.stderr


@needs_bash
def test_certificates(tmp_path: Path) -> None:
    ca, node = tmp_path / "ca", tmp_path / "ca" / "node1"
    assert _run("make-certs.sh", "ca", ca.as_posix()).returncode == 0
    made = _run("make-certs.sh", "node", ca.as_posix(), "node1", "192.168.1.11,node1.lan")
    assert made.returncode == 0, made.stderr
    assert {p.name for p in node.iterdir()} == {"node.key", "node.crt", "ca.pem"}
    assert {p.name for p in ca.iterdir()} == {"ca.key", "ca.pem", "node1"}
    crt = (node / "node.crt").as_posix()
    dates = _openssl("x509", "-in", crt, "-noout", "-startdate", "-enddate")
    start, end = (
        datetime.strptime(" ".join(d.split()), "%b %d %H:%M:%S %Y GMT")
        for d in re.findall(r"=(.*)", dates)
    )
    assert (end - start).days == 825
    verify = ("verify", "-x509_strict", "-CAfile", (ca / "ca.pem").as_posix())
    for name in (("-verify_ip", "192.168.1.11"), ("-verify_hostname", "node1.lan")):
        assert "node.crt: OK" in _openssl(*verify, *name, crt)
    assert "mismatch" in _openssl(*verify, "-verify_ip", "192.168.1.12", crt)
    if sys.platform != "win32":
        assert {(p.stat().st_mode & 0o777) for p in (ca / "ca.key", node / "node.key")} == {0o600}

    key = (ca / "ca.key").read_bytes()
    assert _run("make-certs.sh", "ca", ca.as_posix()).returncode == 1  # nothing is overwritten
    assert _run("make-certs.sh", "node", ca.as_posix(), "node1", "10.0.0.1").returncode == 1
    assert (ca / "ca.key").read_bytes() == key


@needs_bash
def test_no_certificate_outlives_its_ca(tmp_path: Path) -> None:
    """Renewing with an old CA: a certificate of 825 days would fail when the CA ends."""
    script = (
        "openssl req -x509 -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes "
        '-keyout "$1/ca.key" -out "$1/ca.pem" -days 100 -subj /CN=old 2>&1'
    )
    done = subprocess.run(
        [BASH, "-c", script, "sh", tmp_path.as_posix()],
        env=os.environ | {"MSYS_NO_PATHCONV": "1", "MSYS2_ARG_CONV_EXCL": "*"},
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stdout
    made = _run("make-certs.sh", "node", tmp_path.as_posix(), "node1", "10.0.0.1")
    assert made.returncode == 1 and not (tmp_path / "node1").exists()
    assert "ca.pem ends on " in made.stderr and "before the certificate would" in made.stderr
    assert "make-certs.sh ca" in made.stderr


@needs_bash
def test_a_failure_says_why_and_leaves_nothing(tmp_path: Path) -> None:
    ca = tmp_path.as_posix()
    assert _run("make-certs.sh", "ca", ca).returncode == 0
    key = (tmp_path / "ca.key").read_bytes()
    (tmp_path / "ca.key").write_text("not a key\n", encoding="utf-8")
    done = _run("make-certs.sh", "node", ca, "node1", "10.0.0.1")
    assert done.returncode != 0 and "ca.key" in done.stderr
    assert not (tmp_path / "node1").exists()
    (tmp_path / "ca.key").write_bytes(key)
    assert _run("make-certs.sh", "node", ca, "node1", "10.0.0.1").returncode == 0


@needs_bash
def test_a_wrong_address_or_name_makes_no_certificate(tmp_path: Path) -> None:
    ca = tmp_path.as_posix()
    assert _run("make-certs.sh", "ca", ca).returncode == 0
    for name, address in (("n", "a b;c"), ("../n", "10.0.0.1"), ("n", "10.0.0.1,$x"), ("n", ",")):
        assert _run("make-certs.sh", "node", ca, name, address).returncode != 0, (name, address)
    assert {p.name for p in tmp_path.iterdir()} == {"ca.key", "ca.pem"}


def _env(text: str) -> dict[str, str]:
    pairs = (line.split("=", 1) for line in text.splitlines() if line and line[0] != "#")
    return {name: value for name, value in pairs}


@needs_bash
def test_a_new_cluster_has_an_id_and_six_passwords() -> None:
    values = _env(_run("new-cluster.sh").stdout)
    assert re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]{21}", values["PATTERNSTUDIO_CLUSTER_ID"])
    users = {n for n in values if n.endswith("_PASSWORD")}
    names = ("BROKER", "WORKER", "WORKER_EXTRA", "API", "PRODUCER", "ROUTER")
    assert users == {f"PATTERNSTUDIO_{u}_PASSWORD" for u in names}
    assert len({values[n] for n in users}) == 6
    assert all(re.fullmatch(r"[0-9a-f]{48}", values[n]) for n in users)
    assert _env(_run("new-cluster.sh").stdout) != values


@needs_bash
def test_the_env_files_of_a_new_cluster(tmp_path: Path) -> None:
    out = tmp_path / "env"
    hosts = "10.0.0.1,10.0.0.2,node3.lan"
    done = _run("new-cluster.sh", out.as_posix(), hosts)
    assert done.returncode == 0, done.stderr
    nodes = [_env((out / f"node{n}.env").read_text(encoding="utf-8")) for n in (1, 2, 3)]
    own = ("PATTERNSTUDIO_NODE", "PATTERNSTUDIO_HOST", "PATTERNSTUDIO_BIND_ADDRESS")
    assert [[node.pop(name) for name in own] for node in nodes] == [
        ["1", "10.0.0.1", "10.0.0.1"],
        ["2", "10.0.0.2", "10.0.0.2"],
        ["3", "node3.lan", ""],
    ]
    assert nodes[0] == nodes[1] == nodes[2]
    # a machine with workers only: the three addresses, its own password, and every other variable that Compose
    # asks for, with a value that is none of the secrets of the cluster and that Kafka and the API refuse
    worker = _env((out / "worker.env").read_text(encoding="utf-8"))
    assert [worker[f"PATTERNSTUDIO_HOST_{n}"] for n in (1, 2, 3)] == [
        "10.0.0.1",
        "10.0.0.2",
        "node3.lan",
    ]
    password = nodes[0]["PATTERNSTUDIO_WORKER_EXTRA_PASSWORD"]
    assert worker["PATTERNSTUDIO_WORKER_EXTRA_PASSWORD"] == password and len(password) == 48
    assert password != nodes[0]["PATTERNSTUDIO_WORKER_PASSWORD"]
    required = set(re.findall(r"\$\{(PATTERNSTUDIO_\w+):\?", COMPOSE))
    assert set(worker) == required
    secrets = {v for v in nodes[0].values() if len(v) > 20} - {password}
    assert secrets.isdisjoint(worker.values()) and worker["PATTERNSTUDIO_NODE"] == "0"
    assert (
        ":none:" in worker["PATTERNSTUDIO_API_TOKENS"]
    )  # an unknown scope: the API does not start
    assert not any(value in done.stdout for value in nodes[0].values() if len(value) > 20)
    # the token of the metrics of the workers, a file for /etc/patternstudio/certs of every machine
    token = (out / "metrics.token").read_text(encoding="utf-8")
    assert re.fullmatch(r"[0-9a-f]{48}\n", token) and token.strip() not in done.stdout
    assert token.strip() not in nodes[0].values()
    key = (out / "api-secret.key").read_bytes()  # the secret key of the APIs: 32 raw bytes
    assert len(key) == 32 and key.hex() not in done.stdout
    # the key pair of the rules (R19): the private one of the APIs, the public one of the workers
    private = (out / "rules-signing.key").read_text(encoding="ascii")
    public = (out / "rules-signing.pub").read_text(encoding="ascii")
    assert "BEGIN PRIVATE KEY" in private and "BEGIN PUBLIC KEY" in public
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    loaded = serialization.load_pem_private_key(private.encode(), password=None)
    assert isinstance(loaded, Ed25519PrivateKey)
    signature = loaded.sign(b"rule")
    serialization.load_pem_public_key(public.encode()).verify(signature, b"rule")  # type: ignore[union-attr,call-arg]
    assert private.splitlines()[1] not in done.stdout + done.stderr
    if sys.platform != "win32":
        modes = {p.name: p.stat().st_mode & 0o777 for p in out.iterdir()}
        assert modes.pop("rules-signing.pub") == 0o644  # no secret
        assert set(modes.values()) == {0o600}
    assert _run("new-cluster.sh", out.as_posix(), hosts).returncode == 1  # not overwritten
    for wrong in ("10.0.0.1,10.0.0.2", "10.0.0.1,10.0.0.1,10.0.0.2", "a,b,c d"):
        assert _run("new-cluster.sh", (tmp_path / "x").as_posix(), wrong).returncode == 1
    assert not (tmp_path / "x").exists()


# ------------------------------------------------------------ check-node.sh
class Node:
    """What the check looks at; ``clock`` is what ``adjtimex`` says."""

    def __init__(self, path: Path) -> None:
        self.path = path
        for name in ("certs", "data", "bin", "sys"):
            (path / name).mkdir()
        for name in ("node.key", "node.crt", "ca.pem"):
            (path / "certs" / name).write_text(f"{name}\n", encoding="utf-8", newline="\n")
        self.mountinfo = "1 0 0:1 / / rw - overlay overlay rw\n"
        self.clock("0 (clock synchronized)")
        self.ends(node_days=800, ca_days=3000)

    def ends(self, node_days: float, ca_days: float, *more_ca_days: float) -> None:
        """What keytool says of the files: when each certificate in them ends, from now."""

        def lines(*days: float) -> str:
            now = datetime.now(UTC)
            out = []
            for n, d in enumerate(days, 1):
                end = (now + timedelta(days=d)).strftime("%a %b %d %H:%M:%S UTC %Y")
                out += [
                    f"Certificate[{n}]:",
                    f"Valid from: Mon Jan 01 00:00:00 UTC 2024 until: {end}",
                ]
            return "\n".join(out)

        tool = self.path / "bin" / "keytool"
        tool.write_text(
            "#!/bin/sh\n"
            f'case "$*" in\n  *node.crt*) cat <<"END"\n{lines(node_days)}\nEND\n;;\n'
            f'  *ca.pem*) cat <<"END"\n{lines(ca_days, *more_ca_days)}\nEND\n;;\n'
            "  *) echo 'keytool error: java.lang.Exception: Failed to parse input'; exit 1;;\nesac\n",
            encoding="utf-8",
            newline="\n",
        )
        tool.chmod(0o755)

    def clock(self, value: str) -> None:
        tool = self.path / "bin" / "adjtimex"
        tool.write_text(
            f"#!/bin/sh\necho '    return value: {value}'\n", encoding="utf-8", newline="\n"
        )
        tool.chmod(0o755)

    def check(self, *command: str, **env: str) -> subprocess.CompletedProcess[str]:
        (self.path / "mountinfo").write_text(self.mountinfo, encoding="utf-8", newline="\n")
        return _run(
            "check-node.sh",
            *command,
            **{
                "PATH": f"{self.path / 'bin'}{os.pathsep}{os.environ['PATH']}",
                "PATTERNSTUDIO_NODE": "2",
                "PATTERNSTUDIO_HOST": "b",
                "PATTERNSTUDIO_HOSTS": "a b c",
                "CERTS": (self.path / "certs").as_posix(),
                "SYS": (self.path / "sys").as_posix(),
                "MOUNTINFO": (self.path / "mountinfo").as_posix(),
                "KAFKA_LOG_DIRS": (self.path / "data").as_posix(),
                "KAFKA_SSL_KEYSTORE_LOCATION": (self.path / "node.pem").as_posix(),
                **env,
            },
        )


@pytest.fixture
def node(tmp_path: Path) -> Node:
    if BASH is None:
        skip_for("platform", "bash is not installed")
    return Node(tmp_path)


def test_a_node_in_order_starts_the_command(node: Node) -> None:
    done = node.check("echo", "kafka starts")
    assert (done.returncode, done.stdout, done.stderr) == (0, "kafka starts\n", "check-node: ok\n")
    assert (node.path / "node.pem").read_text(encoding="utf-8") == "node.key\nnode.crt\n"


def test_the_env_file_of_another_machine_is_noticed(node: Node) -> None:
    done = node.check("echo", "kafka starts", PATTERNSTUDIO_NODE="3")
    assert (done.returncode, done.stdout) == (1, "")
    assert "PATTERNSTUDIO_HOST_3 is 'c'" in done.stderr
    assert "must be 1, 2 or 3" in node.check(PATTERNSTUDIO_NODE="4").stderr


@pytest.mark.parametrize("name", ["node.key", "node.crt", "ca.pem"])
def test_a_missing_certificate_file_is_named(node: Node, name: str) -> None:
    (node.path / "certs" / name).unlink()
    done = node.check("echo", "kafka starts")
    assert (done.returncode, done.stdout) == (1, "")
    assert f"/certs/{name} does not exist" in done.stderr


def test_a_certificate_that_ends_soon_gives_a_warning(node: Node) -> None:
    node.ends(20.5, 3000, 10.5)
    done = node.check("echo", "started")
    assert done.stdout == "started\n"
    warnings = [line for line in done.stderr.splitlines() if "WARNING" in line]
    assert len(warnings) == 2
    assert "/certs/node.crt ends in 20 days" in warnings[0]
    assert "/certs/ca.pem ends in 10 days" in warnings[1]


def test_an_expired_certificate_of_the_broker_stops_it_with_the_file(node: Node) -> None:
    node.ends(node_days=-2.5, ca_days=3000)
    done = node.check("echo", "started")
    assert (done.returncode, done.stdout) == (1, "")
    assert (
        "ERROR: a certificate in " in done.stderr and "/certs/node.crt expired on " in done.stderr
    )


def test_an_expired_ca_besides_others_is_only_a_warning(node: Node) -> None:
    """Until the old CA is taken out of the trust file after a renewal."""
    node.ends(800, -1, 3000)
    done = node.check("echo", "started")
    assert done.stdout == "started\n"
    assert (
        "WARNING: a certificate in " in done.stderr and "/certs/ca.pem expired on " in done.stderr
    )


def test_an_expired_certificate_points_to_the_way_out(node: Node) -> None:
    """The steps for valid certificates do not work once they have expired: the cluster is down."""
    node.ends(node_days=-2.5, ca_days=3000)
    assert '"Already expired"' in node.check("echo", "started").stderr


def test_the_certificates_are_checked_once_the_clock_is_right(node: Node) -> None:
    """With a wrong clock the days are wrong too, and a good certificate could be refused."""
    order = (node.path / "order").as_posix()
    tool = node.path / "bin" / "adjtimex"
    tool.write_text(
        f"#!/bin/sh\necho clock >> '{order}'\n"
        f"[ $(grep -c clock '{order}') -ge 2 ] && echo 'return value: 0' || echo 'return value: 5'\n",
        encoding="utf-8",
        newline="\n",
    )
    keytool = node.path / "bin" / "keytool"
    text = keytool.read_text(encoding="utf-8")
    keytool.write_text(
        text.replace("#!/bin/sh\n", f"#!/bin/sh\necho keytool >> '{order}'\n", 1),
        encoding="utf-8",
        newline="\n",
    )
    done = node.check("echo", "started")
    assert done.stdout == "started\n", done.stderr
    lines = (node.path / "order").read_text(encoding="utf-8").split()
    assert lines == ["clock", "clock", "keytool", "keytool"]


def test_an_end_date_that_cannot_be_read_is_named(node: Node) -> None:
    keytool = node.path / "bin" / "keytool"
    keytool.write_text(
        "#!/bin/sh\necho 'Valid from: Mon Jan 01 00:00:00 UTC 2024 until: Xyz Abc 99 25:61:00 UTC 2029'\n",
        encoding="utf-8",
        newline="\n",
    )
    done = node.check("echo", "started")
    assert (done.returncode, done.stdout) == (1, "")
    assert "check-node: ERROR: the end date of a certificate in " in done.stderr
    assert "/certs/node.crt cannot be read" in done.stderr


def test_a_file_without_a_certificate_is_named(node: Node) -> None:
    (node.path / "certs" / "node.crt").rename(node.path / "certs" / "other")
    (node.path / "certs" / "node.crt").write_text("not a certificate\n", encoding="utf-8")
    (node.path / "bin" / "keytool").write_text(
        "#!/bin/sh\necho 'keytool error: java.lang.Exception: Failed to parse input'\nexit 1\n",
        encoding="utf-8",
        newline="\n",
    )
    done = node.check("echo", "started")
    assert (done.returncode, done.stdout) == (1, "")
    assert "/certs/node.crt holds no certificate that keytool can read" in done.stderr


def test_kafka_waits_for_the_clock(node: Node) -> None:
    node.clock("5 (clock not synchronized)")
    done = node.check("echo", "started", PATTERNSTUDIO_CLOCK_CHECK="warn")
    assert done.stdout == "started\n" and "WARNING: the clock of this machine is not" in done.stderr
    # adjtimex sets it right when it is asked for the third time
    tool = node.path / "bin" / "adjtimex"
    count = (node.path / "count").as_posix()
    tool.write_text(
        f"#!/bin/sh\necho x >> '{count}'\n"
        f"[ $(wc -l < '{count}') -ge 3 ] && echo 'return value: 0' || echo 'return value: 5'\n",
        encoding="utf-8",
        newline="\n",
    )
    done = node.check("echo", "started")
    assert done.stdout == "started\n"
    assert done.stderr.count("waiting: the clock") == 1
    assert (node.path / "count").read_text(encoding="utf-8").count("x") == 3


def test_a_clock_that_cannot_be_read_is_only_a_warning(node: Node) -> None:
    (node.path / "bin" / "adjtimex").write_text(
        "#!/bin/sh\nexit 1\n", encoding="utf-8", newline="\n"
    )
    done = node.check("echo", "started")
    assert done.stdout == "started\n" and "cannot be read" in done.stderr


@skip_when(sys.platform == "win32", "platform", "needs symbolic links and names with a colon")
@pytest.mark.parametrize("kind, warned", [("SD", True), ("MMC", False)])
def test_an_sd_card_gives_a_warning_and_an_emmc_does_not(
    node: Node, kind: str, warned: bool
) -> None:
    disk = node.path / "sys" / "devices" / "mmcblk0"
    (disk / "mmcblk0p2").mkdir(parents=True)
    (disk / "device").mkdir()
    (disk / "device" / "type").write_text(f"{kind}\n", encoding="utf-8")
    links = node.path / "sys" / "dev" / "block"
    links.mkdir(parents=True)
    (links / "179:2").symlink_to(disk / "mmcblk0p2")
    data = (node.path / "data").as_posix()
    node.mountinfo += (
        f"2 1 179:2 /vol {data} rw - ext4 /dev/mmcblk0p2 rw\n3 1 8:1 / /other rw - ext4 x rw\n"
    )
    done = node.check("echo", "started")
    assert done.stdout == "started\n"
    assert ("on an SD card (mmcblk0)" in done.stderr) is warned


def test_the_api_is_healthy_when_it_is_ready() -> None:
    check = re.search(r"^    healthcheck:\n      test: (\[.*\])\n", _service("api"), re.MULTILINE)
    assert check, "the api has no healthcheck"
    code = json.loads(check[1])[-1]
    # its certificate may be of any CA, and names the machine, not 127.0.0.1 in the container
    assert "c.check_hostname = False; c.verify_mode = ssl.CERT_NONE;" in code
    assert code.endswith("u.urlopen('https://127.0.0.1:8000/v2/ready', timeout=4, context=c)")
    assert "      - --port=8000\n" in _service("api")


# ------------------------------------------------------------ load balancers
HAPROXY_IMAGE = (
    "haproxy:3.0.7-alpine@sha256:7965ed622cc3be1311e9fc52c70a3f509b6bdcd9601f2b83e4eac05c3f8d829b"
)
NGINX_IMAGE = (
    "nginx:1.27.3-alpine@sha256:814a8e88df978ade80e584cc5b333144b9372a8e3c98872d07137dbf3b44d0e4"
)


def test_the_load_balancers_check_readiness_every_2_s_and_do_not_buffer() -> None:
    """What tests/integration/test_load_balancers.py cannot see: nginx passes small frames at once
    even when it buffers, and a longer read timeout looks the same in a short test."""
    haproxy = (HA / "haproxy.cfg").read_text(encoding="utf-8")
    assert "http-check send meth GET uri /v2/ready " in haproxy
    assert "    default-server check inter 2s " in haproxy
    assert "    timeout server 60s\n" in haproxy
    assert not re.search(r"^\s*(option http-buffer-request|compression)", haproxy, re.MULTILINE)
    assert re.findall(r"^    server api\d (\S+):8000 verifyhost (\S+)$", haproxy, re.MULTILINE) == [
        (f"node{n}.example.org", f"node{n}.example.org") for n in (1, 2, 3)
    ]
    assert "ssl-default-bind-options ssl-min-ver TLSv1.2" in haproxy
    nginx = (HA / "nginx.conf").read_text(encoding="utf-8")
    assert "js_periodic ready.check interval=2s;" in nginx
    assert "proxy_pass https://$target/v2/ready;" in nginx
    assert "proxy_buffering off;" in nginx and "proxy_request_buffering off;" in nginx
    assert "proxy_read_timeout 60s;" in nginx and "proxy_ssl_verify on;" in nginx
    assert "ssl_protocols TLSv1.2 TLSv1.3;" in nginx


def test_the_port_of_the_nginx_checks_is_written_once() -> None:
    """The script takes it from nginx: changing the listen port cannot leave the checks behind."""
    nginx = (HA / "nginx.conf").read_text(encoding="utf-8")
    ready = (HA / "nginx-ready.js").read_text(encoding="utf-8")
    assert not re.search(r"\b8081\b", ready)
    assert "s.variables.ready_port" in ready
    assert re.findall(r"^\s*(\S+) 127\.0\.0\.1:(\d+);", nginx, re.MULTILINE) == [("listen", "8081")]
    assert "    js_var $ready_port 8081;\n" in nginx
    assert nginx.count("8081") == 2


def test_the_load_balancers_fail_fast_limit_clients_and_forward_who_asked() -> None:
    haproxy = (HA / "haproxy.cfg").read_text(encoding="utf-8")
    nginx = (HA / "nginx.conf").read_text(encoding="utf-8")
    # a machine that is off answers nothing: 2 s, not 5, before another one is tried
    assert "    timeout connect 2s\n" in haproxy and "    proxy_connect_timeout 2s;\n" in nginx
    # per client address, and the times of the API for a head and a body
    assert "tcp-request connection reject if { sc_conn_cur(0) gt 64 }" in haproxy
    assert "    timeout http-request 10s\n" in haproxy
    assert " maxconn 200 " in haproxy and "    timeout queue 10s\n" in haproxy
    assert "    limit_conn per_address 64;\n" in nginx
    assert "client_header_timeout 10s;" in nginx and "client_body_timeout 10s;" in nginx
    assert "    option forwardfor\n" in haproxy
    assert "http-request set-header X-Forwarded-Proto https" in haproxy
    for header in (
        "Host $host",
        "X-Forwarded-For $proxy_add_x_forwarded_for",
        "X-Forwarded-Proto https",
    ):
        assert f"proxy_set_header {header};" in nginx, header


def test_the_load_balancer_images_are_pinned_by_digest() -> None:
    haproxy = (HA / "haproxy.cfg").read_text(encoding="utf-8")
    nginx = (HA / "nginx.conf").read_text(encoding="utf-8")
    test = (ROOT / "tests" / "integration" / "test_load_balancers.py").read_text(encoding="utf-8")
    assert f"     {HAPROXY_IMAGE}\n" in haproxy and f" {NGINX_IMAGE}\n" in nginx
    assert f'"haproxy": "{HAPROXY_IMAGE}"' in test and f'"nginx": "{NGINX_IMAGE}"' in test

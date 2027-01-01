"""docker-compose.ha.yml: three nodes with TLS, passwords and permissions, as the guide starts them.

Skipped unless ``PATTERNSTUDIO_HA=1``. It needs Docker with about 5 GB of memory, and no broker::

    PATTERNSTUDIO_HA=1 python -m pytest -m integration tests/integration/test_ha_stack.py
"""

from __future__ import annotations

import json
import os
import re
import ssl

import httpx
import pytest

from tests.skips import skip_for

pytestmark = pytest.mark.integration

if os.environ.get("PATTERNSTUDIO_HA") != "1":
    skip_for("docker", "PATTERNSTUDIO_HA is not 1")

from ha import BOOTSTRAP, JOIN, METRICS, NODES, STRANGER, WRITE, HaStack, docker, wait

REFUSED = "TOPIC_AUTHORIZATION_FAILED"
ACL_CASES = [
    ("worker", "events", True),
    ("worker", "rules", False),
    ("worker", "config", False),
    ("worker", "webhooks", False),
    # the workers of machines without a broker: a user of their own, with the permissions of "worker"
    ("worker-extra", "events", True),
    ("worker-extra", "dead-letter", True),
    ("worker-extra", "rules", False),
    ("worker-extra", "config", False),
    # the routers copy events to the routed topics and write nothing else of the cluster
    ("router", "events", False),
    ("router", "rules", False),
    ("router", "config", False),
    ("router", "alerts", False),
    ("router", "dead-letter", True),
    ("api", "events", True),
    ("api", "webhooks", True),
    ("api", "alerts", False),
    ("api", "state", False),
    ("producer", "events", True),
    ("producer", "rules", False),
    ("producer", "alerts", False),
    ("producer", "state", False),
    ("producer", "config", False),
]
HOT = {
    "ir_version": 3,
    "id": "hot",
    "name": "hot",
    "partition_by": ["sensor_id"],
    "pattern": {
        "kind": "event",
        "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80},
    },
}


def _alerts_arrive(stack: HaStack, sender: int, reader: int, name: str) -> None:
    """Events sent through one API give alerts that another one shows. There is one for each of 30 sensors, so
    that every partition has some, whichever node leads it and whichever worker owns it."""
    missing = {f"{name}-{n:02}" for n in range(30)}
    with stack.http(sender) as sends, stack.http(reader) as reads:

        def seen() -> bool:
            events = {"events": [{"sensor_id": sensor, "temp": 95} for sensor in sorted(missing)]}
            assert sends.post("/v2/events", json=events).status_code in (202, 503)
            answer = reads.get("/v2/alerts", params={"rule_id": "hot", "limit": 1000})
            if answer.status_code == 200:
                missing.difference_update([sensor for sensor in missing if sensor in answer.text])
            return not missing

        wait(seen, f"an alert for each sensor of {name}", 120)


def _rule(stack: HaStack) -> None:
    with stack.http(1) as http:
        if http.get("/v2/rules/hot").status_code == 404:
            assert http.post("/v2/rules", json=HOT).status_code == 201


def test_a_node_starts_and_an_alert_arrives(ha_stack: HaStack) -> None:
    _rule(ha_stack)
    _alerts_arrive(ha_stack, 1, 2, "first")
    for node in NODES:
        assert ha_stack.container(node, "kafka")["State"]["Health"]["Status"] == "healthy"
        for service in ("kafka", "worker", "router", "api"):
            assert ha_stack.container(node, service)["RestartCount"] == 0, (node, service)

    def routers_healthy() -> bool:
        health = [ha_stack.container(n, "router")["State"]["Health"]["Status"] for n in NODES]
        return health == ["healthy"] * 3

    wait(routers_healthy, "one healthy router on each machine", 120)


def test_every_worker_gets_partitions_and_nothing_is_refused(ha_stack: HaStack) -> None:
    _rule(ha_stack)
    _alerts_arrive(ha_stack, 2, 3, "second")

    def owned(node: int) -> int:
        metrics = ha_stack.compose(node, "exec", "-T", "worker", "python", "-c", METRICS).stdout
        assert "patternstudio_topics_not_durable 0" in metrics
        return int(
            float(re.findall(r"^patternstudio_partitions_owned (\S+)$", metrics, re.MULTILINE)[0])
        )

    wait(lambda: [owned(node) for node in NODES] == [1, 1, 1], "each worker has one partition")
    refused = [
        line
        for line in ha_stack.logs("worker", "router", "api").splitlines()
        if re.search("AUTHORI[SZ]ATION|not authori[sz]ed|no permission", line, re.IGNORECASE)
    ]
    assert refused == []


def test_the_api_serves_a_certificate_of_the_api_ca(ha_stack: HaStack) -> None:
    """Not the one of the broker (R17): its issuer is the API CA, which a client of the API trusts and Kafka does not."""
    api_ca = (ha_stack.directory / "api-ca.pem").as_posix()
    for node in NODES:
        trusted = ssl.create_default_context(cafile=api_ca)
        trusted.check_hostname = False  # it names node1.test, not 127.0.0.1
        with ha_stack.http(node, verify=trusted) as http:
            assert http.get("/v2/health").status_code == 200
        brokers = ssl.create_default_context(cafile=(ha_stack.directory / "ca.pem").as_posix())
        brokers.check_hostname = False
        with (
            ha_stack.http(node, verify=brokers) as http,
            pytest.raises(httpx.ConnectError, match="CERTIFICATE_VERIFY_FAILED"),
        ):
            http.get("/v2/health")


# from inside the worker's container, as Prometheus from the machine would
ASK = """
import json, sys, urllib.error, urllib.request as u
headers = {} if sys.argv[1] == "none" else {"Authorization": "Bearer " + (
    open("/certs/metrics.token").read().strip() if sys.argv[1] == "token" else "wrong")}
said = []
for path in ("/metrics", "/healthz"):
    try:
        with u.urlopen(u.Request("http://127.0.0.1:9100" + path, headers=headers), timeout=10) as r:
            said.append([r.status, r.read().decode()])
    except urllib.error.HTTPError as e:
        said.append([e.code, e.read().decode()])
print(json.dumps(said))
"""


def test_worker_metrics_need_the_token(ha_stack: HaStack) -> None:
    """R20: 401 without the token or with another one, and /healthz without the reasons, with the same status."""
    for node in NODES:
        said = {
            who: json.loads(
                ha_stack.compose(
                    node, "exec", "-T", "worker", "python", "-c", ASK, who
                ).stdout.splitlines()[-1]
            )
            for who in ("none", "wrong", "token")
        }
        assert [said[who][0][0] for who in ("none", "wrong", "token")] == [401, 401, 200]
        assert "patternstudio_partitions_owned" in said["token"][0][1]
        assert "patternstudio_" not in said["none"][0][1] + said["wrong"][0][1]
        assert said["none"][1][0] == said["token"][1][0]
        assert set(json.loads(said["none"][1][1])) == {"status"}
        assert set(json.loads(said["token"][1][1])) == {"status", "reasons"}


def test_the_brokers_refuse_nothing_and_write_no_log_files(ha_stack: HaStack) -> None:
    """A client whose permission is missing asks again for ever, and a log file is in the memory of Kafka."""
    look = "find /tmp -name '*.log*'"
    for node in NODES:
        assert ha_stack.compose(node, "exec", "-T", "kafka", "sh", "-c", look).stdout == "", node

    def refused() -> set[tuple[str, ...]]:
        line = r"Principal = (\S+) is Denied operation = (\S+) from host = (\S+) on resource = (.{0,60})"
        return set(re.findall(line, ha_stack.logs("kafka")))

    # the container from which other tests ask for what is not allowed. One refusal shows that the log has them
    [network] = json.loads(docker("inspect", ha_stack.client).stdout)[0]["NetworkSettings"][
        "Networks"
    ].values()
    client = network["IPAddress"]
    ha_stack.run(WRITE, "patternstudio.rules", "acl", "", user="producer")
    wait(
        lambda: any(who == "User:producer" and host == client for who, _, host, _ in refused()),
        "the refusal of the producer is in the log",
    )
    assert {entry for entry in refused() if entry[2] != client} == set()


def test_init_twice_changes_nothing_and_reports_differences(ha_stack: HaStack) -> None:
    assert (
        ha_stack.first_init.count(": created") == 7 and "permissions: added" in ha_stack.first_init
    )

    def state() -> list[str]:
        topics = ha_stack.kafka_tool("kafka-topics.sh", "--describe")
        topics = re.sub(r"(Leader|Isr): \S+", "", topics)  # these change by themselves
        lines = (topics + ha_stack.kafka_tool("kafka-acls.sh", "--list")).splitlines()
        return sorted(line.strip() for line in lines)

    extra = ("--force", "--allow-principal", "User:producer", "--operation", "Read")
    extra += ("--topic", "patternstudio.alerts")
    ha_stack.kafka_tool("kafka-acls.sh", "--add", *extra)
    before = state()
    done = ha_stack.init()  # the stack was made with 3 partitions, the default is 6
    out, code = done.stdout, done.returncode
    assert "patternstudio.events: partitions: 3, expected 6" in out and code == 0
    assert "created" not in out and "permissions: exist" in out and "2 differences" in out
    assert out.count("permission that") == 1
    assert "not give: User:producer ALLOW READ TOPIC LITERAL patternstudio.alerts\n" in out
    assert out.count(": exists") == 6
    assert state() == before
    ha_stack.kafka_tool("kafka-acls.sh", "--remove", *extra)


@pytest.mark.parametrize("user, topic, allowed", ACL_CASES)
def test_acls(ha_stack: HaStack, user: str, topic: str, allowed: bool) -> None:
    record = json.dumps({"sensor_id": "acl", "temp": 0}) if topic == "events" else ""
    said = ha_stack.run(WRITE, f"patternstudio.{topic}", "acl", record, user=user)
    assert said == ("ok" if allowed else REFUSED)


def test_the_api_may_join_the_group_of_the_webhooks(ha_stack: HaStack) -> None:
    """The three APIs are members already, so a fourth one gets a share of the 12 partitions, not all."""
    topic, group = "patternstudio.webhooks", "patternstudio-api-webhooks"
    said = ha_stack.run(JOIN, topic, group, user="api")
    assert said.isdigit() and 1 <= int(said) <= 12, said
    assert "AUTHORIZATION_FAILED" in ha_stack.run(JOIN, topic, group, user="worker")


def test_a_producer_cannot_read_events(ha_stack: HaStack) -> None:
    said = ha_stack.run(JOIN, "patternstudio.events", "patternstudio-worker", user="producer")
    assert "AUTHORIZATION_FAILED" in said


def _signature_refusals(stack: HaStack, node: int) -> int:
    metrics = stack.compose(node, "exec", "-T", "worker", "python", "-c", METRICS).stdout
    found = re.findall(
        r'^patternstudio_rule_records_invalid_total\{reason="signature"\} (\S+)$',
        metrics,
        re.MULTILINE,
    )
    return int(float(found[0])) if found else -1


def test_a_rule_without_a_signature_is_refused(ha_stack: HaStack) -> None:
    """R19: the user api may write the rules topic, but only the APIs hold the private key. A record that it
    writes by hand, without a signature, runs on no worker; the rules of the APIs go on."""
    _rule(ha_stack)
    before = {node: _signature_refusals(ha_stack, node) for node in NODES}
    assert all(n >= 0 for n in before.values()), before
    forged = {**HOT, "id": "forged", "name": "forged"}
    said = ha_stack.run(WRITE, "patternstudio.rules", "forged", json.dumps(forged), user="api")
    assert said == "ok"
    wait(
        lambda: all(_signature_refusals(ha_stack, node) > before[node] for node in NODES),
        "every worker refuses the record",
    )
    assert "rule=forged offset=" in ha_stack.logs("worker") and "reason=signature" in ha_stack.logs(
        "worker"
    )
    _alerts_arrive(ha_stack, 3, 1, "unsigned")
    with ha_stack.http(1) as http:
        alerts = http.get("/v2/alerts", params={"rule_id": "forged", "limit": 10}).json()
    assert alerts.get("alerts") == [], alerts
    assert "rules are not verified" not in ha_stack.logs("worker")


def test_wrong_password_names_the_user(ha_stack: HaStack) -> None:
    done = ha_stack.worker_with(BOOTSTRAP, "worker", "not-the-password")
    assert done.returncode == 1
    assert "Authentication failed" in done.stdout and "'worker'" in done.stdout
    assert "not-the-password" not in done.stdout


def test_wrong_host_name_is_refused(ha_stack: HaStack) -> None:
    password = ha_stack.env["PATTERNSTUDIO_WORKER_PASSWORD"]
    done = ha_stack.worker_with(f"{STRANGER}:9094", "worker", password)
    assert done.returncode == 1
    assert "certificate verify failed" in done.stdout


def test_unreadable_key(ha_stack: HaStack) -> None:
    """A key that was made with sudo and copied as it is: of root, with mode 600."""
    volume = f"{ha_stack.name}-root:/root-certs:ro"
    args = ("--volume", volume, "--env", "CERTS=/root-certs", "kafka")
    done = ha_stack.compose(1, "run", "--rm", "-T", "--no-deps", *args, check=False)
    log, exit_code = done.stdout, done.returncode
    assert "/root-certs/node.key" in log and "user 10001" in log and exit_code == 1
    assert "belongs to user 0, mode 600" in log


def _is_back(stack: HaStack, node: int) -> None:
    def healthy() -> bool:
        return bool(stack.container(node, "kafka")["State"]["Health"]["Status"] == "healthy")

    def in_sync() -> bool:
        args = ("--describe", "--under-replicated-partitions")
        return "Topic:" not in stack.kafka_tool("kafka-topics.sh", *args)

    wait(healthy, f"Kafka of node {node} is healthy", 180)
    wait(in_sync, f"node {node} has copied everything", 180)


def test_the_others_go_on_without_a_node(ha_stack: HaStack) -> None:
    _rule(ha_stack)
    names = [f"{ha_stack.name}-3-{service}-1" for service in ("kafka", "worker", "api")]
    docker("kill", *names)
    try:
        _alerts_arrive(ha_stack, 1, 2, "without-node-3")
    finally:
        docker("start", *names)
    _is_back(ha_stack, 3)
    wait(ha_stack.all_serve, "its API answers", 180)
    _alerts_arrive(ha_stack, 3, 1, "with-node-3")


def test_an_empty_machine_takes_the_place_of_a_lost_one(ha_stack: HaStack) -> None:
    """The steps of docs/high-availability.md, "Replacing a machine"."""
    _rule(ha_stack)
    ha_stack.compose(2, "kill")
    ha_stack.compose(2, "down", "-v")  # its data is gone
    ha_stack.compose(2, "up", "-d", "kafka")
    _is_back(ha_stack, 2)
    ha_stack.compose(2, "up", "-d", "--no-build", "worker", "api")
    wait(ha_stack.all_serve, "its API answers", 180)
    _alerts_arrive(ha_stack, 2, 3, "with-the-new-node-2")
    # it has everything: without another node the cluster goes on with it
    names = [f"{ha_stack.name}-1-{service}-1" for service in ("kafka", "worker", "api")]
    docker("kill", *names)
    try:
        _alerts_arrive(ha_stack, 2, 3, "with-the-new-node-2-and-without-1")
    finally:
        docker("start", *names)
    _is_back(ha_stack, 1)

"""SQLite files of 2.0.0 and 2.1.0, written by those releases, opened by this one with ``--db`` and imported with
``--import-db`` (design 11, R38; docs/api.md, "One server"; docs/high-availability.md, "Rules from a database of 2.0").

Skipped unless ``PATTERNSTUDIO_UPGRADE=1``. It needs Docker, for one Kafka broker, and git with the tags ``v2.0.0``
and ``v2.1.0``::

    PATTERNSTUDIO_UPGRADE=1 python -m pytest -m integration tests/integration/test_open_2_x_files.py

For each release, its wheel (``old_releases.py``) runs its one server, ``serve --embedded --db``, which gets streams,
rules with several versions, one switched off, one deleted and one that this release refuses (``">"`` with a text,
which never matched in 2.x). What its API then lists, every rule with every version, is the export of the old
version. This release must list the same, with the rules upgraded to format 3 (``patternstudio.ir.upgrade``), the one it
refuses as it is stored and ``invalid``, and the versions with their numbers, times and notes:

- with ``--db`` on a copy of the file, which it moves to schema 3 after a copy to ``FILE.2.1-backup``, byte for byte
  (both releases write schema 2);
- with ``--import-db`` of another copy, into a new config topic.

The broker is ``apache/kafka`` of ``docker-compose.ha.yml`` on a free port of 127.0.0.1 below 32768, in a container whose
name begins with ``PATTERNSTUDIO_UPGRADE_PREFIX`` (``ps-upgrade``); it is removed at the end.
"""

from __future__ import annotations

import filecmp
import os
import re
import shutil
import sys
import time
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from tests.skips import skip_for

pytestmark = pytest.mark.integration

if os.environ.get("PATTERNSTUDIO_UPGRADE") != "1":
    skip_for("docker", "PATTERNSTUDIO_UPGRADE is not 1")

from old_releases import REPO, Server, environment, listing, run_env, same_rules
from runtime_stack import docker, free_ports

PREFIX = os.environ.get("PATTERNSTUDIO_UPGRADE_PREFIX", "ps-upgrade")
[KAFKA_IMAGE] = re.findall(
    r"x-kafka-image: &kafka-image (\S+)", (REPO / "docker-compose.ha.yml").read_text("utf-8")
)
TOKEN = "open-2-x-files-token-of-the-test"
BACKUP = ".2.1-backup"  # 2.0.0 and 2.1 both write schema 2 (docs/api.md, "One server")


# ------------------------------------------------------------------------------------------- what 2.x gets
def _rule(rule_id: str, pattern: dict[str, Any], **more: Any) -> dict[str, Any]:
    return {
        "ir_version": 2,
        "id": rule_id,
        "name": rule_id,
        "partition_by": ["sensor_id"],
        "pattern": pattern,
        **more,
    }


def _is(value: str) -> dict[str, Any]:
    return {"kind": "cmp", "field": "type", "op": "==", "value": value}


def _single(rule_id: str, amount: int) -> dict[str, Any]:
    where = {
        "kind": "and",
        "items": [_is("order"), {"kind": "cmp", "field": "amount", "op": ">", "value": amount}],
    }
    return _rule(rule_id, {"kind": "event", "where": where})


def _window(rule_id: str, kind: str, **spec: int) -> dict[str, Any]:
    return _rule(
        rule_id,
        {
            "kind": "window",
            "where": _is("login"),
            "window": {"type": kind, **spec},
            "field": "amount",
            "agg": "count",
            "op": ">=",
            "value": 3,
        },
    )


SEQUENCE = _rule(
    "login-then-pay",
    {
        "kind": "sequence",
        "within_ms": 60_000,
        "steps": [
            {"event": {"kind": "event", "where": _is("login")}},
            {"event": {"kind": "event", "stream": "payments", "where": _is("pay")}},
        ],
    },
)
ABSENCE = _rule(
    "login-no-logout",
    {
        "kind": "sequence",
        "within_ms": 30_000,
        "steps": [
            {"event": {"kind": "event", "where": _is("login")}},
            {"mode": "not", "event": {"kind": "event", "where": _is("logout")}},
        ],
    },
)
BROKEN = _rule(
    "text-above",
    {"kind": "event", "where": {"kind": "cmp", "field": "amount", "op": ">", "value": "75"}},
)
VERSIONS = {  # each list: the versions, oldest first
    "big-order": [_single("big-order", a) for a in (500, 800, 900)],
    "tumbling-logins": [_window("tumbling-logins", "tumbling", size_ms=60_000)],
    "session-logins": [_window("session-logins", "session", gap_ms=20_000)],
    "sliding-logins": [
        _window("sliding-logins", "sliding", size_ms=60_000),
        _window("sliding-logins", "sliding", size_ms=120_000),
    ],
    "login-then-pay": [SEQUENCE, SEQUENCE | {"description": "a note of its own"}],
    "login-no-logout": [ABSENCE],
    "switched-off": [_single("switched-off", 1)],
    "gone": [_single("gone", 2)],
    "text-above": [BROKEN],
}
STREAMS = {
    "default": {
        "fields": {"sensor_id": "string", "type": "string", "amount": "number"},
        "description": "shop",
    },
    "payments": {"fields": {"sensor_id": "string", "type": "string"}, "description": "cards"},
}


def _ok(answer: Any, *codes: int) -> Any:
    assert answer.status_code in (codes or (200, 201, 204)), answer.text
    return answer.json() if answer.content else None


def _fill(api: Any) -> None:
    for name, body in STREAMS.items():
        _ok(api.put(f"/v2/streams/{name}", json=body), 200, 201)
    for rule_id, versions in VERSIONS.items():
        _ok(api.post("/v2/rules", json=versions[0]), 201)
        for later in versions[1:]:
            _ok(api.put(f"/v2/rules/{rule_id}", json=later))
    _ok(api.post("/v2/rules/switched-off/disable"))
    _ok(api.delete("/v2/rules/gone"), 204)


def _export(api: Any) -> dict[str, Any]:
    return listing(api)


def _same(old: dict[str, Any], new: dict[str, Any]) -> None:
    assert "needs a number, not text" in new["rules"]["text-above"]["invalid"], new["rules"][
        "text-above"
    ]
    same_rules(old, new, invalid=frozenset({"text-above"}))
    for rule_id in (
        "tumbling-logins",
        "session-logins",
        "sliding-logins",
    ):  # the windows are there, and upgraded
        assert all(
            rule["pattern"]["emit"] == "every_event"
            for *_, rule in new["rules"][rule_id]["versions"]
        )


# ------------------------------------------------------------------------------------------- the broker
@pytest.fixture(scope="module")
def kafka() -> Iterator[str]:
    [port] = free_ports(1)
    name = f"{PREFIX}-open-kafka-{uuid.uuid4().hex[:6]}"
    env = {
        "KAFKA_NODE_ID": "1",
        "KAFKA_PROCESS_ROLES": "broker,controller",
        # the broker reaches itself on BROKER (the markers of transactions), this computer on PLAINTEXT
        "KAFKA_LISTENERS": "PLAINTEXT://:9092,CONTROLLER://:9093,BROKER://:9094",
        "KAFKA_ADVERTISED_LISTENERS": f"PLAINTEXT://127.0.0.1:{port},BROKER://localhost:9094",
        "KAFKA_INTER_BROKER_LISTENER_NAME": "BROKER",
        "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,BROKER:PLAINTEXT",
        "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
        "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
        "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1",
        "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
        "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
    }
    settings = [part for k, v in env.items() for part in ("-e", f"{k}={v}")]
    docker("run", "-d", "--name", name, "-p", f"127.0.0.1:{port}:9092", *settings, KAFKA_IMAGE)
    bootstrap = f"127.0.0.1:{port}"
    try:
        from confluent_kafka.admin import AdminClient

        admin = AdminClient({"bootstrap.servers": bootstrap})
        deadline = time.monotonic() + 120
        while True:
            try:
                admin.list_topics(timeout=5)
                break
            except Exception:  # noqa: BLE001 - not up yet
                assert time.monotonic() < deadline, docker("logs", name, check=False).stdout[-3000:]
                time.sleep(1)
        yield bootstrap
    finally:
        docker("rm", "-f", "-v", name, check=False)


def _topics(bootstrap: str, run: str) -> dict[str, str]:
    from confluent_kafka.admin import AdminClient, NewTopic

    names = {n: f"open-{n}-{run}" for n in ("config", "rules", "events", "alerts", "webhooks")}
    compacted = ("config", "rules", "webhooks")
    new = [
        NewTopic(
            topic,
            {"webhooks": 12}.get(n, 1 if n in compacted else 3),
            1,
            config={"cleanup.policy": "compact"} if n in compacted else {},
        )
        for n, topic in names.items()
    ]
    admin = AdminClient({"bootstrap.servers": bootstrap})  # held until the answers are in
    for future in admin.create_topics(new).values():
        future.result(timeout=30)
    return names


def _copy(db: Path, to: Path) -> Path:
    """The file and its ``-wal``, if a stop left one, as a backup tool copies them."""
    for path in db.parent.glob(db.name + "*"):
        shutil.copyfile(path, to.parent / (to.name + path.name[len(db.name) :]))
    return to


# ------------------------------------------------------------------------------------------- the test
@pytest.mark.parametrize("version", ["2.0.0", "2.1.0"])
def test_a_file_of_2_x_is_opened_and_imported(version: str, kafka: str, tmp_path: Path) -> None:
    python = environment(version, tmp_path)
    old_db = tmp_path / "old" / "rules.db"
    old_db.parent.mkdir()
    port_old, port_open, port_import = free_ports(3)
    old = Server(
        python,
        port_old,
        ["--embedded", f"--db={old_db}"],
        tmp_path,
        tmp_path / "old.log",
        run_env(PATTERNSTUDIO_API_TOKENS=TOKEN),
    )
    try:
        old.wait_ready(TOKEN)
        with old.client(TOKEN) as api:
            _fill(api)
            export = _export(api)
    finally:
        assert old.stop() == 0, old.text()[-3000:]
    assert len(export["rules"]) == 8 and export["rules"]["big-order"]["version"] == 3, export
    assert not export["rules"]["switched-off"]["enabled"] and "gone" not in export["rules"]
    mine = run_env(PATTERNSTUDIO_API_TOKENS=TOKEN, PYTHONPATH=str(REPO))

    # opened with --db: a backup byte for byte, then schema 3 in place
    (tmp_path / "opened").mkdir()
    opened = _copy(old_db, tmp_path / "opened" / "rules.db")
    before = tmp_path / "before.db"
    shutil.copyfile(opened, before)
    server = Server(
        sys.executable,
        port_open,
        ["--embedded", f"--db={opened}"],
        tmp_path,
        tmp_path / "opened.log",
        mine,
    )
    try:
        server.wait_ready(TOKEN)
        with server.client(TOKEN) as api:
            _same(export, _export(api))
    finally:
        assert server.stop() == 0, server.text()[-3000:]
    backup = opened.with_name(opened.name + BACKUP)
    assert filecmp.cmp(backup, before, shallow=False), "the backup is not the file of 2.x"
    assert opened.with_name("rules.db.key").is_file()

    # imported with --import-db into a new config topic
    (tmp_path / "import").mkdir()
    imported = _copy(old_db, tmp_path / "import" / "rules.db")
    topics = _topics(kafka, uuid.uuid4().hex[:8])
    key = tmp_path / "secret.key"
    key.write_bytes(os.urandom(32))
    args = [
        f"--bootstrap={kafka}",
        f"--config-topic={topics['config']}",
        f"--rules-topic={topics['rules']}",
        f"--shared-events-topic={topics['events']}=default",
        f"--alerts-topic={topics['alerts']}",
        f"--webhooks-topic={topics['webhooks']}",
        f"--import-db={imported}",
    ]
    server = Server(
        sys.executable,
        port_import,
        args,
        tmp_path,
        tmp_path / "imported.log",
        {**mine, "PATTERNSTUDIO_API_SECRET_KEY_FILE": str(key)},
    )
    try:
        server.wait_ready(TOKEN)
        assert re.search(r"rules\.db was imported into config topic", server.text()), server.text()[
            -3000:
        ]
        with server.client(TOKEN) as api:
            _same(export, _export(api))
    finally:
        assert server.stop() == 0, server.text()[-3000:]

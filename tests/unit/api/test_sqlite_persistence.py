"""One server keeps webhooks and alerts in the SQLite file of ``--db`` (R23, R18, P20)."""

from __future__ import annotations

import json
import logging
import os
import shutil
import socket
import sqlite3
import stat
import threading
import time
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api import embedded, sqlite_webhooks
from patternstudio.api.__main__ import main
from patternstudio.api.alerts import AlertBuffer
from patternstudio.api.app import NOTHING_PERSISTS, create_app
from patternstudio.api.embedded import BATCH_MAX, COMMIT_EVERY_S, EmbeddedBackend
from patternstudio.api.secret_box import SecretBox, SecretKeyMismatch, create_key_file, key_id
from patternstudio.api.settings import Settings
from patternstudio.api.sqlite_alert_log import WAL_CHECKPOINT_PAGES, SqliteAlertLog, connect
from patternstudio.api.sqlite_webhooks import (
    RotationRefused,
    SqliteWebhookStore,
    rotate_secret_key,
)
from patternstudio.api.store import SqliteRuleStore, schema_of
from patternstudio.api.webhooks import WebhookRegistry

from .conftest import TOKEN
from .live_rules import rule, threshold
from .serving import H, wait_until

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "v2_1"
URL = "https://hooks.example.com/S3CRET-PATH?key=S3CRET-QUERY"
SECRET = "S3CRET-123"


def public(host: str, port: Any, *args: Any, **kw: Any) -> list[Any]:
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))]


class Recorder:
    def __init__(self, order: list[str] | None = None) -> None:
        self.bodies: list[dict[str, Any]] = []
        self.order = order

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes, timeout: float) -> int:
        if self.order is not None:
            self.order.append("webhook")
        self.bodies.append(json.loads(body))
        return 200

    def seqs(self) -> list[int]:
        return [int(b["seq"]) for b in self.bodies]


def copied(name: str, tmp_path: Path) -> Path:
    target = tmp_path / name
    shutil.copyfile(FIXTURES / name, target)
    return target


def rule_rows(path: Path) -> list[Any]:
    conn = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
    try:
        return [
            conn.execute("SELECT * FROM rules ORDER BY id").fetchall(),
            conn.execute("SELECT * FROM rule_versions ORDER BY rule_id, version").fetchall(),
            conn.execute("SELECT * FROM streams ORDER BY name").fetchall(),
        ]
    finally:
        conn.close()


def tables(path: Path) -> set[str]:
    conn = sqlite3.connect(path)
    try:
        return {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    finally:
        conn.close()


def app_on(db: Path, registry: WebhookRegistry | None = None, **kw: Any) -> TestClient:
    settings = Settings(tokens=(TOKEN,), db_path=str(db), **kw)
    registry = registry or WebhookRegistry(resolver=public, sender=Recorder())
    return TestClient(create_app(settings, webhooks=registry), headers=H)


# ------------------------------------------------------------------------------- migration (P20)
def test_2_1_file_migrates_after_a_backup(tmp_path: Path) -> None:
    db = copied("store.sqlite", tmp_path)
    original = db.read_bytes()
    rules_before = rule_rows(db)
    SqliteRuleStore(str(db)).close()
    backup = Path(f"{db}.2.1-backup")
    assert backup.read_bytes() == original
    assert schema_of(db) == 3
    assert rule_rows(db) == rules_before
    assert {"webhooks", "webhook_progress", "alert_log", "engine_snapshot", "meta"} <= tables(db)
    SqliteRuleStore(str(db)).close()  # schema 3 now: no second backup is made
    assert backup.read_bytes() == original
    assert sorted(p.name for p in tmp_path.iterdir() if "backup" in p.name) == [backup.name]


def test_2_0_file_opens(tmp_path: Path) -> None:
    """2.0.0 wrote schema 2 as 2.1 does (the fixtures are the same bytes), so its backup is named
    after schema 2: ``.2.1-backup``. Schema 1 gets ``.2.0-backup`` (test_store)."""
    db = copied("store_2_0.sqlite", tmp_path)
    original = db.read_bytes()
    rules_before = rule_rows(db)
    store = SqliteRuleStore(str(db))
    try:
        assert store.get("r-hot").rule.description == "third"
    finally:
        store.close()
    assert schema_of(db) == 3 and rule_rows(db) == rules_before
    assert Path(f"{db}.2.1-backup").read_bytes() == original


def test_a_backup_is_never_written_over(tmp_path: Path) -> None:
    db = copied("store.sqlite", tmp_path)
    backup = Path(f"{db}.2.1-backup")
    backup.write_bytes(b"older backup")
    SqliteRuleStore(str(db)).close()
    assert backup.read_bytes() == b"older backup" and schema_of(db) == 3


def test_the_app_migrates_before_anything_else_opens_the_file(tmp_path: Path) -> None:
    db = copied("store.sqlite", tmp_path)
    original = db.read_bytes()
    with app_on(db) as c:
        assert c.get("/v2/rules/r-hot").status_code == 200
    assert Path(f"{db}.2.1-backup").read_bytes() == original


# ------------------------------------------------------------------------------- webhooks (R18)
def test_webhooks_survive_a_restart(tmp_path: Path) -> None:
    db = tmp_path / "one.db"
    with app_on(db) as c:
        r = c.post("/v2/webhooks", json={"url": URL, "headers": {"X-Key": SECRET}})
        assert r.status_code == 201, r.text
        created = r.json()
    registry = WebhookRegistry(resolver=public, sender=Recorder())
    with app_on(db, registry) as c:
        listed = c.get("/v2/webhooks").json()["webhooks"]
        assert [(w["id"], w["header_names"], w["signed"]) for w in listed] == [
            (created["id"], ["X-Key"], True)
        ]
        definition = registry.get(created["id"]).definition
        assert (definition.url, definition.headers) == (URL, {"X-Key": SECRET})
        assert definition.secret == created["secret"]
        rotated = c.post(f"/v2/webhooks/{created['id']}/secret").json()["secret"]
        assert c.delete(f"/v2/webhooks/{created['id']}").status_code == 204
        c.post("/v2/webhooks", json={"url": URL})
    registry = WebhookRegistry(resolver=public, sender=Recorder())
    with app_on(db, registry) as c:
        kept = registry.list()
        assert len(kept) == 1 and kept[0].id != created["id"]
        assert rotated != kept[0].definition.secret


def test_a_rotated_webhook_secret_survives_a_restart(tmp_path: Path) -> None:
    db = tmp_path / "one.db"
    with app_on(db) as c:
        wid = c.post("/v2/webhooks", json={"url": URL}).json()["id"]
        secret = c.post(f"/v2/webhooks/{wid}/secret").json()["secret"]
    registry = WebhookRegistry(resolver=public, sender=Recorder())
    with app_on(db, registry):
        assert registry.get(wid).definition.secret == secret


def test_secret_not_in_the_file(tmp_path: Path) -> None:
    db = tmp_path / "one.db"
    files = (db, Path(f"{db}-wal"), Path(f"{db}-shm"))

    def leaked(*texts: str) -> list[str]:
        return [
            f"{t} in {p.name}"
            for p in files
            if p.exists()
            for t in texts
            if t.encode() in p.read_bytes()
        ]

    with app_on(db) as c:
        signing = c.post("/v2/webhooks", json={"url": URL, "headers": {"X-Key": SECRET}}).json()
        assert leaked(SECRET, "S3CRET-PATH", "S3CRET-QUERY", signing["secret"]) == []
    assert leaked(SECRET, "S3CRET-PATH", "S3CRET-QUERY", signing["secret"]) == []
    assert any(p.exists() for p in files)


def test_key_file_created_once(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    db = tmp_path / "one.db"
    key_path = Path(f"{db}.key")
    caplog.set_level(logging.INFO)
    with app_on(db) as c:
        wid = c.post("/v2/webhooks", json={"url": URL, "headers": {"X-Key": SECRET}}).json()["id"]
    key = key_path.read_bytes()
    assert len(key) == 32 and str(key_path) in caplog.text
    if os.name != "nt":
        assert stat.S_IMODE(key_path.stat().st_mode) == 0o600
    caplog.clear()
    registry = WebhookRegistry(resolver=public, sender=Recorder())
    with app_on(db, registry):
        assert registry.get(wid).definition.headers == {"X-Key": SECRET}
    assert key_path.read_bytes() == key and str(key_path) not in caplog.text
    assert key.hex() not in caplog.text


def test_a_start_with_another_key_is_refused(tmp_path: Path) -> None:
    db = tmp_path / "one.db"
    with app_on(db) as c:
        c.post("/v2/webhooks", json={"url": URL})
    other = tmp_path / "other.key"
    create_key_file(other)
    with pytest.raises(SecretKeyMismatch):
        create_app(Settings(tokens=(TOKEN,), db_path=str(db), secret_key_file=str(other)))


def test_without_db_the_start_says_nothing_persists(caplog: pytest.LogCaptureFixture) -> None:
    with TestClient(create_app(Settings(tokens=(TOKEN,)))):
        pass
    assert NOTHING_PERSISTS in caplog.text


def test_with_db_the_start_does_not_say_it(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    with app_on(tmp_path / "one.db"):
        pass
    assert NOTHING_PERSISTS not in caplog.text


# ------------------------------------------------------------------------------- the alert log
def alert(n: int, rule_id: str = "hot") -> dict[str, Any]:
    return {"match_id": f"m{n}", "rule_id": rule_id, "ts_ms": n, "severity": "info"}


@pytest.fixture
def db(tmp_path: Path) -> Path:
    path = tmp_path / "one.db"
    SqliteRuleStore(str(path)).close()
    return path


def test_log_keeps_the_newest_10000(db: Path) -> None:
    log = SqliteAlertLog(connect(str(db)))

    def oldest_seq_after(count: int) -> int | None:
        for first in range(1, count + 1, 1000):
            log.append_many([alert(n) for n in range(first, min(first + 1000, count + 1))])
        return int(log.read(0, 1)[0]["seq"])

    assert oldest_seq_after(10_005) == 6
    assert log.newest() == 10_005
    assert [a["seq"] for a in log.read(10_002, 10)] == [10_003, 10_004, 10_005]
    log.close()


def test_a_known_match_id_keeps_its_seq(db: Path) -> None:
    log = SqliteAlertLog(connect(str(db)), max_rows=5)
    assert log.append_many([alert(1), alert(2), alert(1)]) == [1, 2, 1]
    assert log.append_many([alert(2), alert(3)]) == [2, 3]
    assert log.read(0, 10) == [alert(1) | {"seq": 1}, alert(2) | {"seq": 2}, alert(3) | {"seq": 3}]
    log.close()
    again = SqliteAlertLog(connect(str(db)), max_rows=5)  # seq goes on after a restart
    assert again.append_many([alert(4)]) == [4] and again.newest() == 4
    again.close()


def test_an_alert_is_encoded_once_for_the_log_and_the_buffer(db: Path) -> None:
    """The text in the log and the size that the buffer counts are those of the JSON that was
    written before the one encoding; a repeat writes nothing and takes no seq."""
    log = SqliteAlertLog(connect(str(db)), max_rows=5)
    plain = alert(1) | {"events": {"a": [{"t": 1.5, "s": "é"}]}, "n": None}
    shown = alert(2) | {"seq": 99, "cursor": "c"}  # what the buffer and the API add
    sizes: list[int] = []
    assert log.append_many([plain, shown, alert(1)], sizes=sizes) == [1, 2, 1]
    assert log.append_many([alert(3)]) == [3]  # the repeat took no seq
    compact = (",", ":")
    written = [json.dumps(a, separators=compact) for a in (plain, alert(2), alert(3))]
    assert [text for (text,) in rows(db, "alert_log", "alert_json")] == written
    assert sizes == [len(json.dumps(a, separators=compact)) for a in (plain, shown, alert(1))]
    given, measured = AlertBuffer(), AlertBuffer()  # the size from the log, or its own
    for a, seq, nbytes in zip([plain, shown], [1, 2], sizes, strict=False):
        given.publish(a, seq=seq, nbytes=nbytes)
        measured.publish(a, seq=seq)
    assert given._bytes == measured._bytes == sizes[0] + sizes[1]
    log.close()


def test_a_batch_that_fails_leaves_nothing_behind(db: Path) -> None:
    """An alert that cannot be encoded after others of its batch: nothing of the batch is
    written, no seq is taken, and no size is given."""
    log = SqliteAlertLog(connect(str(db)))
    assert log.append_many([alert(1)]) == [1]
    sizes: list[int] = []
    bad = alert(3) | {"events": {"a": [{"v": {1, 2}}]}}  # a set is no JSON
    with pytest.raises(TypeError):
        log.append_many([alert(2), alert(4), bad], sizes=sizes)
    assert sizes == [] and log.newest() == 1
    assert [text for (text,) in rows(db, "alert_log", "alert_json")] == [
        json.dumps(alert(1), separators=(",", ":"))
    ]
    assert log.append_many([alert(2)]) == [2]  # the next seq, as if the batch had never been
    log.close()


def rows(db: Path, table: str, column: str) -> list[tuple[Any, ...]]:
    conn = sqlite3.connect(str(db))
    try:
        return conn.execute(f"SELECT {column} FROM {table} ORDER BY rowid").fetchall()
    finally:
        conn.close()


class RecordingLog(SqliteAlertLog):
    def __init__(self, conn: sqlite3.Connection, order: list[str]) -> None:
        super().__init__(conn)
        self.order = order

    def append_many(self, alerts: Any, *args: Any, **kwargs: Any) -> list[int]:
        seqs = super().append_many(alerts, *args, **kwargs)
        self.order.append("log")  # committed
        return seqs


@pytest.fixture
def stopping() -> Iterator[list[Any]]:
    """Things with a ``stop`` method, stopped at the end."""
    started: list[Any] = []
    yield started
    for thing in reversed(started):
        thing.stop()


def test_alert_is_logged_before_anyone_gets_it(db: Path, stopping: list[Any]) -> None:
    order: list[str] = []
    backend = EmbeddedBackend(alert_log=RecordingLog(connect(str(db)), order))
    buffer = backend.alerts()
    publish = buffer.publish

    def published(*args: Any, **kw: Any) -> int:
        order.append("stream")
        return publish(*args, **kw)

    buffer.publish = published  # type: ignore[method-assign]
    registry = WebhookRegistry(resolver=public, sender=Recorder(order))
    backend.apply_rule(rule(threshold()))
    backend.start()
    stopping.append(backend)
    registry.start(buffer)
    stopping.append(registry)
    registry.add(URL)
    assert backend.ingest("default", [{"t": 50}]).accepted == 1
    wait_until(lambda: "webhook" in order)
    assert order == ["log", "stream", "webhook"]


def test_alerts_are_written_in_batches(db: Path) -> None:
    order: list[str] = []
    backend = EmbeddedBackend(alert_log=RecordingLog(connect(str(db)), order))
    backend.apply_rule(rule(threshold()))
    backend.ingest("default", [{"t": 50}] * (2 * BATCH_MAX + 200))
    assert order == [] and backend.alerts().latest_seq == 0  # the writer is not started
    backend.flush()
    assert order == ["log"] * 3 and backend.alerts().latest_seq == 2 * BATCH_MAX + 200


def test_the_log_checkpoints_its_wal_seldom(db: Path) -> None:
    """Each checkpoint writes the pages of the log to the file again and waits for the disk: with the
    default (1000 pages) a busy log spends most of its time there on an SD card."""
    conn = connect(str(db))
    try:
        assert conn.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == WAL_CHECKPOINT_PAGES
        assert conn.execute("PRAGMA synchronous").fetchone()[0] == 1  # NORMAL
        assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    finally:
        conn.close()
    assert WAL_CHECKPOINT_PAGES >= 10_000


def test_a_transaction_holds_thousands_of_alerts(db: Path) -> None:
    """A commit on an SD card costs by the pages it writes, and the index of ``match_id`` is
    written again in every transaction: few large ones write far less than many small ones."""
    order: list[str] = []
    backend = EmbeddedBackend(alert_log=RecordingLog(connect(str(db)), order))
    backend.apply_rule(rule(threshold()))
    backend.ingest("default", [{"t": 50}] * 5000)
    backend.flush()
    assert order == ["log"] and backend.alerts().latest_seq == 5000


def test_the_writer_commits_at_most_every_commit_interval(
    db: Path, stopping: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Group commit: a steady flow of small ingests, each of which asks for a write, gives one
    transaction per ``COMMIT_EVERY_S``, not one per ingest."""
    assert 0 < COMMIT_EVERY_S <= 0.25  # an alert waits that long at most in a steady flow
    monkeypatch.setattr(embedded, "COMMIT_EVERY_S", 0.5)  # long: the count does not hang on timing
    order: list[str] = []
    backend = EmbeddedBackend(alert_log=RecordingLog(connect(str(db)), order))
    backend.apply_rule(rule(threshold()))
    backend.start()
    stopping.append(backend)
    began = time.monotonic()
    sent = 0
    while time.monotonic() - began < 1.5:
        backend.ingest("default", [{"t": 50}])
        sent += 1
        time.sleep(0.005)
    took = time.monotonic() - began
    wait_until(lambda: backend.alerts().latest_seq == sent)
    assert sent >= 20
    assert len(order) <= took / 0.5 + 2


def test_an_alert_after_a_quiet_time_is_written_at_once(
    db: Path, stopping: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The interval holds back only a commit that follows another one: the first alert after a quiet
    time waits for no interval, the next one does."""
    monkeypatch.setattr(embedded, "COMMIT_EVERY_S", 30.0)
    order: list[str] = []
    backend = EmbeddedBackend(alert_log=RecordingLog(connect(str(db)), order))
    backend.apply_rule(rule(threshold()))
    backend.start()
    stopping.append(backend)
    backend.ingest("default", [{"t": 50}])
    wait_until(lambda: backend.alerts().latest_seq == 1, timeout_s=10)  # not 30 s
    backend.ingest("default", [{"t": 50}])
    time.sleep(0.5)
    assert backend.alerts().latest_seq == 1 and order == ["log"]  # waits for the interval
    backend.flush()  # does not wait for it
    assert backend.alerts().latest_seq == 2 and order == ["log"] * 2


def test_a_full_batch_does_not_wait_for_the_interval(
    db: Path, stopping: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(embedded, "COMMIT_EVERY_S", 30.0)
    monkeypatch.setattr(embedded, "BATCH_MAX", 10)
    order: list[str] = []
    backend = EmbeddedBackend(alert_log=RecordingLog(connect(str(db)), order))
    backend.apply_rule(rule(threshold()))
    backend.start()
    stopping.append(backend)
    backend.ingest("default", [{"t": 50}])
    wait_until(lambda: backend.alerts().latest_seq == 1, timeout_s=10)
    backend.ingest("default", [{"t": 50}] * 25)
    wait_until(lambda: backend.alerts().latest_seq == 21, timeout_s=10)  # two full batches
    assert order == ["log"] * 3


def test_the_buffer_starts_from_the_log(db: Path) -> None:
    log = SqliteAlertLog(connect(str(db)))
    log.append_many([alert(n) for n in range(1, 8)])
    backend = EmbeddedBackend(alert_buffer=5, alert_log=log)
    buffer = backend.alerts()
    assert (buffer.oldest_seq, buffer.latest_seq) == (3, 7)
    assert buffer.query(limit=1) == [alert(7) | {"seq": 7}]
    backend.apply_rule(rule(threshold()))
    backend.ingest("default", [{"t": 50}])
    backend.stop()  # writes what waits
    assert buffer.latest_seq == 8 and log.newest() == 8


def test_a_graceful_stop_keeps_every_alert(tmp_path: Path) -> None:
    db = tmp_path / "one.db"
    with app_on(db) as c:
        assert c.post("/v2/rules", json=threshold()).status_code == 201
        r = c.post("/v2/events", json={"events": [{"t": 50}] * 30})
        assert r.status_code == 202
    with app_on(db) as c:
        wait_until(lambda: len(c.get("/v2/alerts", params={"limit": 100}).json()["alerts"]) == 30)
        c.post("/v2/events", json={"events": [{"t": 51}]})
        wait_until(lambda: len(c.get("/v2/alerts", params={"limit": 100}).json()["alerts"]) == 31)
        seqs = [a["seq"] for a in c.get("/v2/alerts", params={"limit": 100}).json()["alerts"]]
    assert seqs == list(range(1, 32))


# ------------------------------------------------------------------------------- delivery (R23)
def test_delivery_goes_on_from_its_progress(db: Path, stopping: list[Any]) -> None:
    box = SecretBox(os.urandom(32))
    first = Recorder()
    log = SqliteAlertLog(connect(str(db)))
    store = SqliteWebhookStore(connect(str(db)), box)
    backend = EmbeddedBackend(alert_log=log)
    registry = WebhookRegistry(resolver=public, sender=first)
    registry.keep_in(store, log)
    backend.apply_rule(rule(threshold()))
    backend.start()
    registry.start(backend.alerts())
    wid = registry.add(URL).id
    backend.ingest("default", [{"t": 50}] * 5)
    wait_until(lambda: store.progress(wid) == 5)
    assert first.seqs() == [1, 2, 3, 4, 5]
    registry.stop()
    backend.stop()
    log.append_many([alert(n) for n in (6, 7, 8)])  # in the log, nobody got them: a crash
    again = Recorder()
    log2 = SqliteAlertLog(connect(str(db)))
    store2 = SqliteWebhookStore(connect(str(db)), box)
    backend2 = EmbeddedBackend(alert_log=log2)
    registry2 = WebhookRegistry(resolver=public, sender=again)
    registry2.keep_in(store2, log2)
    backend2.start()
    stopping.append(backend2)
    registry2.start(backend2.alerts())
    stopping.append(registry2)
    wait_until(lambda: len(again.bodies) >= 3)
    delivered_after_restart = again.seqs()
    assert delivered_after_restart == [6, 7, 8]
    wait_until(lambda: store2.progress(wid) == 8)


def test_a_new_webhook_begins_at_the_newest_alert(db: Path) -> None:
    log = SqliteAlertLog(connect(str(db)))
    log.append_many([alert(n) for n in (1, 2, 3)])
    store = SqliteWebhookStore(connect(str(db)), SecretBox(os.urandom(32)))
    registry = WebhookRegistry(resolver=public, sender=Recorder())
    registry.keep_in(store, log)
    registry.start(AlertBuffer())
    try:
        assert store.progress(registry.add(URL).id) == 3
    finally:
        registry.stop()


# ------------------------------------------------------------------------------- key rotation
def two_webhooks(db: Path, key: bytes) -> SqliteWebhookStore:
    store = SqliteWebhookStore(connect(str(db)), SecretBox(key))
    registry = WebhookRegistry(resolver=public, sender=Recorder())
    registry.keep_in(store)
    registry.start(AlertBuffer())
    try:
        registry.add(URL, headers={"X-Key": SECRET})
        registry.add(URL, headers={"X-Key": "other"})
    finally:
        registry.stop()
    return store


def test_rotation_of_the_sqlite_key_is_one_transaction(
    db: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    old, new = os.urandom(32), os.urandom(32)
    two_webhooks(db, old).close()
    real = sqlite_webhooks._record
    calls: list[str] = []

    def failing(definition: Any, box: SecretBox) -> str:
        calls.append(definition.id)
        if len(calls) == 2:
            raise RuntimeError("the disk is full")
        return real(definition, box)

    monkeypatch.setattr(sqlite_webhooks, "_record", failing)
    with pytest.raises(RuntimeError):
        rotate_secret_key(str(db), new, [old])
    monkeypatch.setattr(sqlite_webhooks, "_record", real)
    with pytest.raises(SecretKeyMismatch):  # nothing moved to the new key
        SqliteWebhookStore(connect(str(db)), SecretBox(new))
    kept = SqliteWebhookStore(connect(str(db)), SecretBox(old))
    assert [d.headers for d in kept.load()] == [{"X-Key": SECRET}, {"X-Key": "other"}]
    kept.close()
    done = rotate_secret_key(str(db), new, [old])
    assert (done.secret_key_id, done.webhooks) == (key_id(new), 2)
    with pytest.raises(SecretKeyMismatch):
        SqliteWebhookStore(connect(str(db)), SecretBox(old))
    rotated = SqliteWebhookStore(connect(str(db)), SecretBox(new))
    assert [d.headers for d in rotated.load()] == [{"X-Key": SECRET}, {"X-Key": "other"}]
    rotated.close()


def test_rotation_needs_the_key_that_the_database_names(db: Path) -> None:
    old = os.urandom(32)
    two_webhooks(db, old).close()
    with pytest.raises(RotationRefused):
        rotate_secret_key(str(db), os.urandom(32), [os.urandom(32)])


def test_rotate_secret_key_with_db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.delenv("PATTERNSTUDIO_API_SECRET_KEY_FILE", raising=False)
    monkeypatch.delenv("PATTERNSTUDIO_API_PREVIOUS_SECRET_KEY_FILE", raising=False)
    db = tmp_path / "one.db"
    with app_on(db) as c:
        wid = c.post("/v2/webhooks", json={"url": URL, "headers": {"X-Key": SECRET}}).json()["id"]
    c.app.state.close_database()  # type: ignore[attr-defined]  # as serve does when it stops
    new = tmp_path / "new.key"
    create_key_file(new)
    assert main(["rotate-secret-key", "--db", str(db), "--new", str(new)]) == 0
    with pytest.raises(SecretKeyMismatch):  # <db>.key is the old one
        create_app(Settings(tokens=(TOKEN,), db_path=str(db)))
    registry = WebhookRegistry(resolver=public, sender=Recorder())
    with app_on(db, registry, secret_key_file=str(new)):
        assert registry.get(wid).definition.headers == {"X-Key": SECRET}


@pytest.mark.parametrize(
    "argv",
    [
        ["rotate-secret-key", "--new", "x.key"],
        ["rotate-secret-key", "--db", "a.db", "--bootstrap", "k:9092", "--new", "x.key"],
    ],
)
def test_rotate_secret_key_needs_one_place(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        main(argv)
    assert exc.value.code == 2


def test_rotation_is_refused_while_the_database_is_in_use(db: Path) -> None:
    old = os.urandom(32)
    two_webhooks(db, old).close()
    held = SqliteAlertLog(connect(str(db)))  # as a running server holds it
    try:
        held.newest()
        with pytest.raises(RotationRefused, match="in use"):
            rotate_secret_key(str(db), os.urandom(32), [old])
    finally:
        held.close()
    kept = SqliteWebhookStore(connect(str(db)), SecretBox(old))  # nothing changed
    assert len(kept.load()) == 2
    kept.close()


# ------------------------------------------------------------------------------- catch-up per webhook
URL_DOWN = "https://down.example.com/hook"
URL_UP = "https://up.example.com/hook"


class ByUrl:
    """Records per host; the receiver at ``URL_DOWN`` hangs until ``release`` is set."""

    def __init__(self) -> None:
        self.release = threading.Event()
        self.seqs: dict[str, list[int]] = {URL_DOWN: [], URL_UP: []}

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes, timeout: float) -> int:
        if url == URL_DOWN:
            self.release.wait(30)
        self.seqs[url].append(int(json.loads(body)["seq"]))
        return 200


def restarted(
    db: Path, sender: Any, stopping: list[Any], **registry_kw: Any
) -> tuple[EmbeddedBackend, WebhookRegistry, SqliteWebhookStore]:
    log = SqliteAlertLog(connect(str(db)), **registry_kw.pop("log_kw", {}))
    store = SqliteWebhookStore(connect(str(db)), BOX)
    backend = EmbeddedBackend(alert_log=log)
    registry = WebhookRegistry(resolver=public, sender=sender, **registry_kw)
    registry.keep_in(store, log)
    backend.apply_rule(rule(threshold()))
    backend.start()
    stopping.append(backend)
    registry.start(backend.alerts())
    stopping.append(registry)
    return backend, registry, store


BOX = SecretBox(os.urandom(32))


def made(db: Path, *webhooks: dict[str, Any]) -> list[str]:
    """Webhooks made by a server that then stopped; their progress is the log's newest."""
    log = SqliteAlertLog(connect(str(db)))
    registry = WebhookRegistry(resolver=public, sender=Recorder())
    registry.keep_in(SqliteWebhookStore(connect(str(db)), BOX), log)
    registry.start(AlertBuffer())
    try:
        return [registry.add(**w).id for w in webhooks]
    finally:
        registry.stop()


def test_a_receiver_that_is_down_holds_back_only_its_own_webhook(
    db: Path, stopping: list[Any]
) -> None:
    down, up = made(db, {"url": URL_DOWN}, {"url": URL_UP})
    SqliteAlertLog(connect(str(db))).append_many([alert(n) for n in range(1, 9)])
    sender = ByUrl()
    backend, _, store = restarted(db, sender, stopping, queue_size=2)
    try:
        wait_until(lambda: sender.seqs[URL_UP] == list(range(1, 9)))
        backend.ingest("default", [{"t": 50}, {"t": 51}])  # live: 9 and 10
        wait_until(lambda: sender.seqs[URL_UP] == list(range(1, 11)))
        assert sender.seqs[URL_DOWN] == [] and store.progress(down) == 0
    finally:
        sender.release.set()
    wait_until(lambda: sender.seqs[URL_DOWN] == list(range(1, 11)))
    wait_until(lambda: (store.progress(down), store.progress(up)) == (10, 10))


def test_catch_up_keeps_to_the_rule_ids(db: Path, stopping: list[Any]) -> None:
    made(db, {"url": URL_UP, "rule_ids": ["hot"]})
    log = SqliteAlertLog(connect(str(db)))
    log.append_many([alert(n, "hot" if n % 2 else "cold") for n in range(1, 9)])
    sender = ByUrl()
    restarted(db, sender, stopping)
    wait_until(lambda: len(sender.seqs[URL_UP]) >= 4)
    assert sender.seqs[URL_UP] == [1, 3, 5, 7]


def test_catch_up_counts_what_the_log_deleted(
    db: Path, stopping: list[Any], caplog: pytest.LogCaptureFixture
) -> None:
    (wid,) = made(db, {"url": URL_UP})
    SqliteAlertLog(connect(str(db)), max_rows=5).append_many([alert(n) for n in range(1, 11)])
    sender = ByUrl()
    _, registry, _ = restarted(db, sender, stopping, log_kw={"max_rows": 5})
    wait_until(lambda: len(sender.seqs[URL_UP]) >= 5)
    assert sender.seqs[URL_UP] == [6, 7, 8, 9, 10]
    assert registry.lost() == {wid: 5}
    assert f"webhook {wid}: 5 alerts were deleted from the alert log" in caplog.text


def test_a_webhook_kept_without_the_alert_log_begins_at_the_newest_alert(
    db: Path, stopping: list[Any]
) -> None:
    """As a server with Kafka and --db keeps it; later a start with --embedded."""
    registry = WebhookRegistry(resolver=public, sender=Recorder())
    store = SqliteWebhookStore(connect(str(db)), BOX)
    registry.keep_in(store)
    registry.start(AlertBuffer())
    wid = registry.add(URL_UP).id
    registry.stop()
    SqliteAlertLog(connect(str(db))).append_many([alert(n) for n in range(1, 4)])
    sender = ByUrl()
    backend, _, store2 = restarted(db, sender, stopping)
    wait_until(lambda: store2.progress(wid) == 3)
    backend.ingest("default", [{"t": 50}])
    wait_until(lambda: sender.seqs[URL_UP] == [4])


def test_the_alert_writer_has_metrics(tmp_path: Path) -> None:
    with app_on(tmp_path / "one.db") as c:
        assert c.post("/v2/rules", json=threshold()).status_code == 201
        c.post("/v2/events", json={"events": [{"t": 50}]})
        c.app.state.backend.flush()  # type: ignore[attr-defined]
        text = c.get("/v2/metrics").text
    assert "patternstudio_alert_log_pending 0" in text
    assert "patternstudio_alert_log_write_failures_total 0" in text
    assert "patternstudio_alert_repeats_dropped_total 0" in text


def test_an_incident_takes_no_seq_of_the_alerts(tmp_path: Path) -> None:
    """R26: the overflows are kept in the alert log, apart: a hole in ``seq`` would read as a lost
    alert to the stream and the webhooks."""
    log = SqliteAlertLog(connect(str(tmp_path / "log.db")), max_rows=2)
    overflow = {"kind": "overflow", "rule_id": "r", "key": "k", "ts_ms": 5}
    assert log.append_many([{"match_id": "m1", "rule_id": "r"}]) == [1]
    assert log.append_many([], [overflow, {**overflow, "ts_ms": 7}, {**overflow, "ts_ms": 6}]) == []
    assert log.append_many([{"match_id": "m2", "rule_id": "r"}], [overflow]) == [2]
    assert [a["seq"] for a in log.read(0, 10)] == [1, 2] and log.newest() == 2
    assert log.incident_counts("overflow", "r") == (2, 6)  # the newest 2 are kept
    assert log.incident_counts("overflow", "other") == (0, None)
    assert log.incident_counts("state_shed", "r") == (0, None)
    log.close()

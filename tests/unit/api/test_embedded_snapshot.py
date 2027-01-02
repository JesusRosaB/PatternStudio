"""One server keeps its open windows and sequences in the SQLite file of ``--db`` (R23, V12)."""

from __future__ import annotations

import json
import logging
import sqlite3
import zlib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.embedded import EmbeddedBackend
from patternstudio.api.settings import Settings
from patternstudio.api.sqlite_alert_log import SqliteAlertLog, connect
from patternstudio.api.store import EngineSnapshot, SqliteEngineSnapshot, SqliteRuleStore
from patternstudio.ir.models import Rule
from patternstudio.runtime.clock import ManualClock
from tests.rules import window

from .conftest import TOKEN
from .live_rules import absence, cmp, rule
from .serving import H, wait_until

NEVER_MS = 3_600_000  # a watermark interval that lets the tests tick by hand


def pair(rid: str, first: str = "a", then: str = "b") -> dict[str, Any]:
    """``first`` then ``then`` per ``k``, with no time limit: the state stays until it matches."""
    return {
        "ir_version": 3,
        "id": rid,
        "name": f"name-{rid}",
        "partition_by": ["k"],
        "pattern": {
            "kind": "sequence",
            "steps": [
                {"event": {"kind": "event", "where": cmp("t", "==", first)}},
                {"event": {"kind": "event", "where": cmp("t", "==", then)}},
            ],
        },
    }


class Recording(SqliteEngineSnapshot):
    def __init__(self, conn: sqlite3.Connection, alert_log: SqliteAlertLog | None = None) -> None:
        super().__init__(conn)
        self.writes: list[EngineSnapshot] = []
        self.logged_at_write: list[int | None] = []
        self.alert_log = alert_log

    def write(self, snapshot: EngineSnapshot) -> None:
        if self.alert_log is not None:
            self.logged_at_write.append(self.alert_log.newest())
        super().write(snapshot)
        self.writes.append(snapshot)


@pytest.fixture
def db(tmp_path: Path) -> Path:
    path = tmp_path / "one.db"
    SqliteRuleStore(str(path)).close()
    return path


@pytest.fixture
def fake_clock() -> ManualClock:
    return ManualClock(1_000_000)


@pytest.fixture
def opened() -> Iterator[list[Any]]:
    """Things with a ``close`` method, closed at the end."""
    things: list[Any] = []
    yield things
    for thing in reversed(things):
        thing.close()


def backend_on(
    db: Path, clock: ManualClock, opened: list[Any], *rules: dict[str, Any]
) -> tuple[EmbeddedBackend, SqliteAlertLog, Recording]:
    """A backend on ``db`` with ``rules`` applied, as the app makes it at a start (not started)."""
    alert_log = SqliteAlertLog(connect(str(db)))
    snapshots = Recording(connect(str(db)), alert_log)
    opened += [alert_log, snapshots]
    backend = EmbeddedBackend(
        clock=clock,
        watermark_interval_ms=NEVER_MS,
        alert_log=alert_log,
        snapshots=snapshots,
    )
    for doc in rules:
        backend.apply_rule(Rule.model_validate(doc))
    return backend, alert_log, snapshots


def logged(alert_log: SqliteAlertLog) -> list[dict[str, Any]]:
    return alert_log.read(0, 1000)


# ------------------------------------------------------------------------------------ when (L11)
def test_snapshot_only_when_changed(
    fake_clock: ManualClock, tmp_path: Path, opened: list[Any]
) -> None:
    def writes_in(ms: int, events: int) -> int:
        db = tmp_path / f"{events}.db"
        SqliteRuleStore(str(db)).close()
        backend, _, snapshots = backend_on(db, fake_clock, opened, pair("seq"))
        backend.start()
        backend.ingest("default", [{"t": "a", "k": n} for n in range(events)])
        for step in range(1, ms // 1000 + 1):
            fake_clock.advance(1000)
            backend.tick()
            if step % 5 == 0:  # as the thread does, every snapshot_interval_s
                backend.save_snapshot()
        backend.stop()  # nothing changed since the last one: no write at the stop either
        return len(snapshots.writes)

    assert writes_in(20_000, events=0) == 0 and writes_in(20_000, events=1) == 1


def test_the_thread_writes_every_interval(db: Path, opened: list[Any]) -> None:
    alert_log = SqliteAlertLog(connect(str(db)))
    snapshots = Recording(connect(str(db)))
    opened += [alert_log, snapshots]
    backend = EmbeddedBackend(alert_log=alert_log, snapshots=snapshots, snapshot_interval_s=0.05)
    backend.apply_rule(rule(pair("seq")))
    backend.start()
    try:
        backend.ingest("default", [{"t": "a", "k": 1}])
        wait_until(lambda: len(snapshots.writes) == 1)
    finally:
        backend.stop()
    assert len(snapshots.writes) == 1


def test_a_snapshot_comes_after_the_alerts_of_its_state(
    fake_clock: ManualClock, db: Path, opened: list[Any]
) -> None:
    """Alerts raised up to the snapshot are in the alert log before it: restored, the engine would
    not raise them again."""
    backend, _, snapshots = backend_on(db, fake_clock, opened, pair("seq"))
    backend.ingest("default", [{"t": "a", "k": n} for n in range(3)])
    backend.ingest("default", [{"t": "b", "k": n} for n in range(3)])  # 3 alerts wait for the log
    assert backend.save_snapshot()
    assert snapshots.logged_at_write == [3]


def test_a_snapshot_waits_while_the_alert_log_refuses(
    fake_clock: ManualClock, db: Path, opened: list[Any]
) -> None:
    class Refusing(SqliteAlertLog):
        refuse = True

        def append_many(self, alerts: Any, *args: Any, **kwargs: Any) -> list[int]:
            if self.refuse:
                raise sqlite3.OperationalError("disk I/O error")
            return super().append_many(alerts, *args, **kwargs)

    alert_log = Refusing(connect(str(db)))
    snapshots = Recording(connect(str(db)))
    opened += [alert_log, snapshots]
    backend = EmbeddedBackend(clock=fake_clock, alert_log=alert_log, snapshots=snapshots)
    backend.apply_rule(rule(pair("seq")))
    backend.ingest("default", [{"t": "a", "k": 1}, {"t": "b", "k": 1}])
    assert not backend.save_snapshot() and snapshots.writes == []
    alert_log.refuse = False
    assert backend.save_snapshot() and len(snapshots.writes) == 1
    assert [a["rule_id"] for a in logged(alert_log)] == ["seq"]


# --------------------------------------------------------------------------- restart (R23, V12)
def test_graceful_stop_loses_nothing(tmp_path: Path) -> None:
    db = tmp_path / "one.db"
    three = pair("abc", "a", "b")
    three["pattern"]["steps"].append({"event": {"kind": "event", "where": cmp("t", "==", "c")}})

    def app() -> TestClient:
        return TestClient(create_app(Settings(tokens=(TOKEN,), db_path=str(db))), headers=H)

    with app() as c:
        assert c.post("/v2/rules", json=three).status_code == 201
        events = [{"t": "a", "k": 1}, {"t": "b", "k": 1}]
        assert c.post("/v2/events", json={"events": events}).status_code == 202
    with app() as c:
        assert c.post("/v2/events", json={"events": [{"t": "c", "k": 1}]}).status_code == 202
        c.app.state.backend.flush()  # type: ignore[attr-defined]
        alerts = c.get("/v2/alerts").json()["alerts"]
    alert_after_restart_and_third_event = [a["rule_id"] for a in alerts] == ["abc"]
    assert alert_after_restart_and_third_event


def test_changed_version_drops_only_that_rule(
    fake_clock: ManualClock, db: Path, opened: list[Any]
) -> None:
    keep, change = pair("keep"), pair("change")
    first, _, _ = backend_on(db, fake_clock, opened, keep, change)
    first.start()
    first.ingest("default", [{"t": "a", "k": 1}])
    first.stop()
    changed = change | {"description": "a new version"}
    second, alert_log, _ = backend_on(db, fake_clock, opened, keep, changed)
    second.start()  # after the rules were loaded, as the app does
    second.ingest("default", [{"t": "b", "k": 1}])
    second.stop()
    assert [a["rule_id"] for a in logged(alert_log)] == ["keep"]


def test_a_rule_that_is_gone_is_not_restored(
    fake_clock: ManualClock, db: Path, opened: list[Any]
) -> None:
    first, _, _ = backend_on(db, fake_clock, opened, pair("keep"), pair("gone"))
    first.start()
    first.ingest("default", [{"t": "a", "k": 1}])
    first.stop()
    second, alert_log, _ = backend_on(db, fake_clock, opened, pair("keep"))
    second.start()
    assert second.info()["rules_loaded"] == 1
    second.apply_rule(rule(pair("gone")))  # made again: it starts empty
    second.ingest("default", [{"t": "b", "k": 1}])
    second.stop()
    assert [a["rule_id"] for a in logged(alert_log)] == ["keep"]


def test_close_due_while_down_fires_once(
    fake_clock: ManualClock, db: Path, opened: list[Any]
) -> None:
    """Review Focus 3: a window close and an absence that fall due while the server is down fire
    at the first tick after the start, once, also when the server dies before its next snapshot."""
    win = window("tumbling", "n", "count", ">=", 2, size_ms=10_000, id="win")
    rules = (win, absence("absent"))
    fake_clock.set(1_000)
    first, _, _ = backend_on(db, fake_clock, opened, *rules)
    first.start()
    first.ingest("default", [{"n": 1}, {"n": 2}])
    fake_clock.set(9_500)
    first.ingest("default", [{"t": "a", "k": 1}])  # absent if no b until 10.5 s
    first.tick()
    first.stop()
    fake_clock.set(60_000)  # the window ended at 10 s and the absence at 10.5 s: both while down

    second, alert_log, _ = backend_on(db, fake_clock, opened, *rules)
    assert logged(alert_log) == []
    second.start()
    second.tick()
    second.flush()
    alerts_after_start = logged(alert_log)
    assert [a["rule_id"] for a in alerts_after_start] == ["win", "absent"]
    fake_clock.advance(1_000)
    second.tick()
    second.flush()  # no snapshot since the tick: as if the server died here

    third, alert_log, _ = backend_on(db, fake_clock, opened, *rules)
    third.start()
    third.tick()  # the restored engine raises both again: the log knows their match_id
    third.stop()
    fourth, alert_log, _ = backend_on(db, fake_clock, opened, *rules)
    fourth.start()
    fourth.tick()  # the stop wrote a snapshot after them: nothing is due
    fourth.stop()
    assert logged(alert_log) == alerts_after_start
    assert third.info()["alert_repeats_dropped"] == 2
    second.stop()  # its thread


# ------------------------------------------------------------------------------- fail safe
@pytest.mark.parametrize(
    "row",
    [
        ("{}", b"not zlib", 1),
        ("{}", b"x\x9c\xcbH\xcd\xc9\xc9\x07\x00\x06,\x02\x15", 1),  # "hello"
        ("[1]", b"", 1),
        ("{}", "S3CRET-EVENT", 1),  # a text where the bytes belong
    ],
)
def test_an_unreadable_snapshot_starts_empty(
    row: tuple[Any, ...],
    fake_clock: ManualClock,
    db: Path,
    opened: list[Any],
    caplog: pytest.LogCaptureFixture,
) -> None:
    conn = sqlite3.connect(db)
    with conn:
        conn.execute("INSERT INTO engine_snapshot VALUES (1, ?, ?, ?)", row)
    conn.close()
    backend, alert_log, _ = backend_on(db, fake_clock, opened, pair("seq"))
    with caplog.at_level(logging.INFO, "patternstudio.api"):
        backend.start()
    backend.ingest("default", [{"t": "a", "k": 1}, {"t": "b", "k": 1}])
    backend.stop()
    assert [a["rule_id"] for a in logged(alert_log)] == ["seq"]
    (record,) = [r for r in caplog.records if "snapshot" in r.getMessage()]
    assert record.levelname == "ERROR" and "S3CRET" not in record.getMessage()


def test_a_snapshot_of_other_state_starts_empty_without_event_data(
    fake_clock: ManualClock, db: Path, opened: list[Any], caplog: pytest.LogCaptureFixture
) -> None:
    first, _, snapshots = backend_on(db, fake_clock, opened, pair("seq"))
    first.start()
    first.ingest("default", [{"t": "a", "k": "S3CRET-EVENT"}])
    first.stop()
    (written,) = snapshots.writes
    data = json.loads(zlib.decompress(written.data))
    data["partitions"]["seq"][0]["state"] = {"S3CRET-EVENT": "broken"}
    broken = zlib.compress(json.dumps(data).encode())
    snapshots.write(EngineSnapshot(written.rule_versions, broken, written.written_ms))
    second, alert_log, _ = backend_on(db, fake_clock, opened, pair("seq"))
    with caplog.at_level(logging.INFO, "patternstudio.api"):
        second.start()
    second.ingest("default", [{"t": "b", "k": "S3CRET-EVENT"}])
    second.stop()
    assert logged(alert_log) == []  # the state of the first start is gone
    messages = [r.getMessage() for r in caplog.records if "snapshot" in r.getMessage()]
    assert messages and all("S3CRET" not in m for m in messages)


def test_a_failed_write_keeps_the_old_snapshot_and_is_tried_again(
    fake_clock: ManualClock, db: Path, opened: list[Any]
) -> None:
    class Failing(Recording):
        fail = False

        def write(self, snapshot: EngineSnapshot) -> None:
            if self.fail:
                raise sqlite3.OperationalError("database is locked")
            super().write(snapshot)

    alert_log = SqliteAlertLog(connect(str(db)))
    snapshots = Failing(connect(str(db)))
    opened += [alert_log, snapshots]
    backend = EmbeddedBackend(clock=fake_clock, alert_log=alert_log, snapshots=snapshots)
    backend.apply_rule(rule(pair("seq")))
    backend.ingest("default", [{"t": "a", "k": 1}])
    assert backend.save_snapshot()
    old = snapshots.read()
    snapshots.fail = True
    backend.ingest("default", [{"t": "a", "k": 2}])
    assert not backend.save_snapshot()
    assert snapshots.read() == old and backend.info()["engine_snapshot_failures"] == 1
    snapshots.fail = False
    assert backend.save_snapshot() and snapshots.read() != old


def test_without_db_nothing_is_written() -> None:
    backend = EmbeddedBackend()
    backend.apply_rule(rule(pair("seq")))
    backend.ingest("default", [{"t": "a", "k": 1}])
    assert not backend.save_snapshot()
    assert "engine_snapshots_written" not in backend.info()


def test_the_app_keeps_the_snapshot_in_the_db(tmp_path: Path) -> None:
    db = tmp_path / "one.db"
    settings = Settings(tokens=(TOKEN,), db_path=str(db), snapshot_interval_s=0.05)
    with TestClient(create_app(settings), headers=H) as c:
        assert c.post("/v2/rules", json=pair("seq")).status_code == 201
        c.post("/v2/events", json={"events": [{"t": "a", "k": 1}]})
        backend = c.app.state.backend  # type: ignore[attr-defined]
        wait_until(lambda: backend.info()["engine_snapshots_written"] >= 1)
    conn = sqlite3.connect(db)
    try:
        ((versions,),) = conn.execute("SELECT rule_versions FROM engine_snapshot").fetchall()
    finally:
        conn.close()
    assert list(json.loads(versions)) == ["seq"]


# ---------------------------------------------------------------------------------- settings
def test_the_interval_setting() -> None:
    assert Settings().snapshot_interval_s == 5.0
    env = {"PATTERNSTUDIO_API_SNAPSHOT_INTERVAL_S": "2.5"}
    assert Settings.from_env(env).snapshot_interval_s == 2.5
    for bad in ("0", "-1", "nan", "x"):
        with pytest.raises(ValueError, match="SNAPSHOT_INTERVAL_S"):
            Settings.from_env({"PATTERNSTUDIO_API_SNAPSHOT_INTERVAL_S": bad})
    with pytest.raises(ValueError, match="snapshot_interval_s"):
        Settings(snapshot_interval_s=7200)


def test_a_rule_changed_and_changed_back_does_not_get_its_old_state(
    fake_clock: ManualClock, db: Path, opened: list[Any]
) -> None:
    first, _, _ = backend_on(db, fake_clock, opened, pair("seq"))
    first.start()
    first.ingest("default", [{"t": "a", "k": 1}])
    assert first.save_snapshot()
    first.apply_rule(rule(pair("seq") | {"description": "other"}))  # its state goes
    first.apply_rule(rule(pair("seq")))
    first.stop()
    second, alert_log, _ = backend_on(db, fake_clock, opened, pair("seq"))
    second.start()
    second.ingest("default", [{"t": "b", "k": 1}])
    second.stop()
    assert logged(alert_log) == []


def test_a_rule_changed_while_down_and_changed_back_does_not_get_its_old_state(
    fake_clock: ManualClock, db: Path, opened: list[Any]
) -> None:
    """A -> B over a restart, then B -> A, then a crash: the snapshot must not bring back the
    state of A from before the restart (carry of Task 23)."""
    first, _, _ = backend_on(db, fake_clock, opened, pair("seq"))
    first.start()
    first.ingest("default", [{"t": "a", "k": 1}])
    first.stop()
    second, _, snapshots = backend_on(db, fake_clock, opened, pair("seq") | {"description": "B"})
    second.start()  # the state of A is dropped, and the snapshot says so at once
    assert len(snapshots.writes) == 1
    second.apply_rule(rule(pair("seq")))  # back to A, and a crash right after
    third, alert_log, _ = backend_on(db, fake_clock, opened, pair("seq"))
    third.start()
    third.ingest("default", [{"t": "b", "k": 1}])
    third.flush()
    assert logged(alert_log) == []
    third.stop()
    second.stop()


def test_alerts_that_flush_lost_block_the_snapshot(
    fake_clock: ManualClock, db: Path, opened: list[Any], caplog: pytest.LogCaptureFixture
) -> None:
    """Lost alerts are not settled: a snapshot after them would not raise them again."""

    class Refusing(SqliteAlertLog):
        def append_many(self, alerts: Any, *args: Any, **kwargs: Any) -> list[int]:
            raise sqlite3.OperationalError("disk I/O error")

    alert_log = Refusing(connect(str(db)))
    snapshots = Recording(connect(str(db)))
    opened += [alert_log, snapshots]
    backend = EmbeddedBackend(clock=fake_clock, alert_log=alert_log, snapshots=snapshots)
    backend.apply_rule(rule(pair("seq")))
    backend.ingest("default", [{"t": "a", "k": 1}, {"t": "b", "k": 1}])
    with caplog.at_level(logging.ERROR):
        backend.flush()
    assert "1 alerts could not be written to the alert log and are lost" in caplog.text
    assert not backend.save_snapshot() and snapshots.writes == []
    assert not backend.save_snapshot()  # told once, counted each time
    assert backend.info()["engine_snapshot_failures"] == 2
    assert caplog.text.count("no engine snapshot is written any more") == 1


def test_a_rule_changed_and_changed_back_then_a_crash_does_not_get_its_old_state(
    fake_clock: ManualClock, db: Path, opened: list[Any]
) -> None:
    """The snapshot after each rule change is written at once: A with state and a snapshot of it,
    then A -> B -> A and a crash before the next interval."""
    first, _, snapshots = backend_on(db, fake_clock, opened, pair("seq"))
    first.start()
    first.ingest("default", [{"t": "a", "k": 1}])
    assert first.save_snapshot()
    first.apply_rule(rule(pair("seq") | {"description": "B"}))
    first.apply_rule(rule(pair("seq")))
    assert len(snapshots.writes) == 3  # no stop: the crash comes now
    second, alert_log, _ = backend_on(db, fake_clock, opened, pair("seq"))
    second.start()
    second.ingest("default", [{"t": "b", "k": 1}])
    second.flush()
    assert logged(alert_log) == []
    second.stop()
    first.stop()


# ------------------------------------------------------------------ resent events (R25)
def test_the_seen_ids_ride_the_snapshot_and_a_broken_field_keeps_the_engine_state(
    fake_clock: ManualClock, db: Path, opened: list[Any], caplog: pytest.LogCaptureFixture
) -> None:
    first, _, snapshots = backend_on(db, fake_clock, opened, pair("seq"))
    first.start()
    first.ingest("default", [{"t": "a", "k": 1}], event_ids=[("key1", 0)])
    first.stop()
    (written,) = snapshots.writes
    data = json.loads(zlib.decompress(written.data))
    assert data["event_dedup"] == {"keys": [["key1", 1_000_000, [[0, 1]], False]]}
    # a resend after the restart counts once, and the open sequence is back
    second, alert_log, _ = backend_on(db, fake_clock, opened, pair("seq"))
    second.start()
    second.ingest("default", [{"t": "a", "k": 1}], event_ids=[("key1", 0)])
    assert second.info()["event_repeats_dropped"] == 1
    second.ingest("default", [{"t": "b", "k": 1}])
    second.stop()
    assert [a["rule_id"] for a in logged(alert_log)] == ["seq"]
    # a field that cannot be read loses the seen ids only, and says so without the ids
    data = json.loads(zlib.decompress(snapshots.read().data))  # type: ignore[union-attr]
    data["event_dedup"] = {"keys": [["SECRET-KEY", "x", [], False]]}
    blob = zlib.compress(json.dumps(data).encode())
    snapshots.write(EngineSnapshot(written.rule_versions, blob, written.written_ms))
    third, _, _ = backend_on(db, fake_clock, opened, pair("seq"))
    with caplog.at_level(logging.INFO, "patternstudio.api"):
        third.start()
    third.ingest("default", [{"t": "a", "k": 1}], event_ids=[("key1", 0)])
    assert third.info()["event_repeats_dropped"] == 0
    third.stop()
    (record,) = [r for r in caplog.records if "resent events" in r.getMessage()]
    assert record.levelname == "ERROR" and "SECRET" not in record.getMessage()
    assert any("restored" in r.getMessage() for r in caplog.records)  # the engine state was


def test_a_snapshot_without_seen_ids_restores_as_before(
    fake_clock: ManualClock, db: Path, opened: list[Any]
) -> None:
    """A snapshot of 2.1 has no ``event_dedup``: the engine state comes back, no id is seen."""
    first, _, snapshots = backend_on(db, fake_clock, opened, pair("seq"))
    first.start()
    first.ingest("default", [{"t": "a", "k": 1}], event_ids=[("key1", 0)])
    first.stop()
    (written,) = snapshots.writes
    data = json.loads(zlib.decompress(written.data))
    del data["event_dedup"]
    blob = zlib.compress(json.dumps(data).encode())
    snapshots.write(EngineSnapshot(written.rule_versions, blob, written.written_ms))
    second, alert_log, _ = backend_on(db, fake_clock, opened, pair("seq"))
    second.start()
    second.ingest("default", [{"t": "b", "k": 1}], event_ids=[("key1", 0)])
    second.stop()
    assert [a["rule_id"] for a in logged(alert_log)] == ["seq"]
    assert second.info()["event_repeats_dropped"] == 0

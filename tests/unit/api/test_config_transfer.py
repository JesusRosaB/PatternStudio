"""The import of a SQLite database into the config topic, and the export back, over the fake log."""

from __future__ import annotations

import dataclasses
import hashlib
import importlib.util
import json
import logging
import os
import sqlite3
import stat
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from patternstudio.api import __main__ as cli
from patternstudio.api import config_transfer
from patternstudio.api.config_reader import ConfigFollower
from patternstudio.api.config_records import (
    InvalidRule,
    VersionRecord,
    decode,
    encode_key,
    encode_value,
    stored_rule,
)
from patternstudio.api.config_repair import StartRefused, settle_meta
from patternstudio.api.config_transfer import (
    ImportRefused,
    ImportReport,
    KeepingState,
    export_db,
    import_db,
)
from patternstudio.api.config_writer import OutcomeUnknown
from patternstudio.api.store import SqliteRuleStore
from patternstudio.api.streams import SqliteStreamRegistry, StreamSchema

from .fake_log import BOOTSTRAP, FakeLog
from .kafka_changes import CONFIG, META, RULES, Cluster, Instance, follower_options, replica
from .live_rules import rule, threshold

REPO = Path(__file__).resolve().parents[3]
PERSIST = config_transfer._persist
REFUSED = threshold("bad") | {"pattern": {"kind": "all_of", "items": []}}


class Clock:
    def __init__(self) -> None:
        self.now = 1_000

    def __call__(self) -> int:
        self.now += 10
        return self.now


def database(path: Path) -> Path:
    """Rules with versions, a disabled rule, a deleted one, a refused one and two streams, as 2.0
    leaves them."""
    store = SqliteRuleStore(str(path), clock=Clock())
    store.create(rule(threshold("a", description="first")), note="made ✓")
    store.replace(rule(threshold("a", description="second")), note="")
    store.replace(rule(threshold("a", description="third")), note="last")
    store.mark_deploy("a", "deployed")
    store.create(rule(threshold("off")))
    store.set_enabled("off", False)
    store.create(rule(threshold("gone")))
    store.delete("gone")
    store.close()
    streams = SqliteStreamRegistry(str(path))
    streams.put("sensors", StreamSchema({"temp": "number"}, "of the hall"))
    streams.put("doors", StreamSchema({}, ""))
    streams.close()
    with sqlite3.connect(path) as conn:  # stored by a release with fewer checks
        text = json.dumps(REFUSED, separators=(",", ":"))
        conn.execute(
            "INSERT INTO rules VALUES (?, ?, ?, 1, '[]', 1, 5, 6, 'deployed', NULL, 2)",
            ("bad", REFUSED["name"], text),
        )
        conn.execute("INSERT INTO rule_versions VALUES ('bad', 1, ?, 5, '')", (text,))
    conn.close()
    return path


@pytest.fixture
def db(tmp_path: Path) -> Path:
    return database(tmp_path / "rules.db")


@pytest.fixture
def cluster() -> Iterator[Cluster]:
    made = Cluster()
    yield made
    made.close()


@pytest.fixture
def one(cluster: Cluster) -> Instance:
    return cluster.instance()


def imported(path: Path, instance: Instance, **kw: Any) -> ImportReport:
    return import_db(path, instance.changes, **({"expected": META} | kw))


def newest(log: FakeLog, topic: str) -> dict[bytes, bytes | None]:
    return {k: v for k, v in log.committed(topic) if k is not None}


def config_records(log: FakeLog) -> list[tuple[Any, Any]]:
    return [decode(k, v) for k, v in log.committed(CONFIG) if k is not None]


def summary(instance: Instance) -> dict[str, Any]:
    """What the state holds, without what each import gives anew."""
    state = instance.state
    heads = {
        h.rule_id: dataclasses.replace(h, rules_offset=None, operation="") for h in state.rules()
    }
    versions = {
        (rule_id, n): dataclasses.replace(
            VersionRecord(**instance.reader.read_version(rule_id, n, 5)), operation=""
        )
        for rule_id in heads
        for n in state.version_offsets(rule_id)
    }
    return {"rules": heads, "versions": versions, "streams": state.streams()}


def published(log: FakeLog) -> dict[str, Any]:
    return {k.decode(): v for k, v in newest(log, RULES).items()}


# --------------------------------------------------------------------------- what arrives
def test_rules_versions_streams_and_removals_arrive(
    cluster: Cluster, one: Instance, db: Path
) -> None:
    report = imported(db, one)
    assert report == ImportReport(
        rules=3, versions=5, streams=2, removals=1, refused=["bad"], done_before=False
    )
    a = one.state.rule("a")
    assert a is not None
    store = SqliteRuleStore(str(db))
    try:
        old = store.get("a")
        assert (a.name, a.enabled, a.version) == ("name-a", True, 3)
        assert (a.created_at_ms, a.updated_at_ms) == (old.created_at_ms, old.updated_at_ms)
        assert a.generation == old.generation and a.document == old.rule.model_dump(mode="json")
        versions = [VersionRecord(**one.reader.read_version("a", n, 5)) for n in (1, 2, 3)]
        expected = store.versions("a")
        assert [(v.version, v.created_at_ms, v.note) for v in versions] == [
            (v.version, v.created_at_ms, v.note) for v in expected
        ]
        assert [v.document["description"] for v in versions] == ["first", "second", "third"]
    finally:
        store.close()
    off = one.state.rule("off")
    assert off is not None and not off.enabled and off.version == 1
    assert one.state.rule("gone") is None
    assert one.state.streams() == {
        "doors": StreamSchema({}, ""),
        "sensors": StreamSchema({"temp": "number"}, "of the hall"),
    }
    sent = published(cluster.log)
    assert sent["a"] == rule(threshold("a", description="third")).model_dump_json().encode()
    assert sent["off"] is None and sent["gone"] is None  # the removal is a tombstone
    assert json.loads(sent["bad"] or b"") == REFUSED
    offsets = {k.decode(): i for i, (k, _) in enumerate(cluster.log.committed(RULES)) if k}
    assert a.rules_offset == offsets["a"] and off.rules_offset == offsets["off"]
    meta = one.state.meta
    assert meta is not None and meta.imported is not None and meta.importing is None
    assert "rules.db" in meta.imported
    assert dataclasses.replace(meta, imported=None) == META


def test_the_file_is_only_read(one: Instance, db: Path) -> None:
    before = hashlib.sha256(db.read_bytes()).hexdigest()
    os.chmod(db, stat.S_IREAD)
    try:
        assert imported(db, one).rules == 3
    finally:
        os.chmod(db, stat.S_IREAD | stat.S_IWRITE)
    assert hashlib.sha256(db.read_bytes()).hexdigest() == before


@pytest.mark.parametrize("wal", [b"", b"changes"], ids=["closed", "in use"])
def test_a_directory_that_cannot_be_written(
    cluster: Cluster, one: Instance, db: Path, monkeypatch: pytest.MonkeyPatch, wal: bytes
) -> None:
    """SQLite cannot make its -shm file there. A closed file is read as one that never changes;
    one with changes in its -wal file would be read without them."""
    opened = config_transfer._opened
    tried: list[str] = []

    def readonly_directory(path: Path, options: str) -> sqlite3.Connection:
        tried.append(options)
        if "immutable=1" not in options:
            raise config_transfer._NotOpened("no -shm", readonly=True)
        return opened(path, options)

    monkeypatch.setattr(config_transfer, "_opened", readonly_directory)
    if wal:
        db.with_name(db.name + "-wal").write_bytes(wal)
        with pytest.raises(ImportRefused, match="no -shm"):
            imported(db, one)
        assert cluster.log.committed(CONFIG) == []
    else:
        assert imported(db, one).rules == 3
        assert tried == ["?mode=ro", "?mode=ro&immutable=1"]


def test_a_rule_equal_to_the_rules_topic_is_published_with_equal_content(
    cluster: Cluster, one: Instance, db: Path
) -> None:
    """As 2.0 published it: the workers keep their open runs."""
    there = rule(threshold("a", description="third")).model_dump_json().encode()
    cluster.log.append(RULES, b"a", there)
    imported(db, one)
    [*_, last] = [v for k, v in cluster.log.committed(RULES) if k == b"a"]
    assert last == there and len([k for k, _ in cluster.log.committed(RULES) if k == b"a"]) == 2


def test_a_refused_rule_is_kept(
    cluster: Cluster, one: Instance, db: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    report = imported(db, one)
    assert report.refused == ["bad"]
    head = one.state.rule("bad")
    assert head is not None and head.document == REFUSED
    listed = stored_rule(head)
    assert isinstance(listed, InvalidRule) and listed.reason
    assert one.state.rule("a") is not None and one.state.rule("off") is not None
    [line] = [m for m in caplog.messages if "refuses" in m]
    assert "bad" in line


def test_a_schema_1_file_is_imported(cluster: Cluster, one: Instance, tmp_path: Path) -> None:
    """Of 1.0, without pending removals and without streams."""
    path = tmp_path / "old.db"
    with sqlite3.connect(path) as conn:
        conn.executescript(
            """
            CREATE TABLE schema_version (version INTEGER NOT NULL);
            INSERT INTO schema_version VALUES (1);
            CREATE TABLE rules (id TEXT PRIMARY KEY, name TEXT NOT NULL, rule_json TEXT NOT NULL,
                enabled INTEGER NOT NULL, tags_json TEXT NOT NULL, version INTEGER NOT NULL,
                created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL,
                deploy_status TEXT NOT NULL, deploy_error TEXT,
                generation INTEGER NOT NULL DEFAULT 1);
            CREATE TABLE rule_versions (rule_id TEXT NOT NULL, version INTEGER NOT NULL,
                rule_json TEXT NOT NULL, created_at_ms INTEGER NOT NULL, note TEXT NOT NULL,
                PRIMARY KEY (rule_id, version));
            """
        )
        text = rule(threshold("a")).model_dump_json()
        conn.execute(
            "INSERT INTO rules VALUES ('a', 'name-a', ?, 1, '[]', 1, 7, 8, 'deployed', NULL, 1)",
            (text,),
        )
        conn.execute("INSERT INTO rule_versions VALUES ('a', 1, ?, 7, 'v1')", (text,))
    conn.close()
    report = imported(path, one)
    assert (report.rules, report.versions, report.streams, report.removals) == (1, 1, 0, 0)
    head = one.state.rule("a")
    assert head is not None and (head.created_at_ms, head.updated_at_ms) == (7, 8)


@pytest.mark.parametrize("schema", [3, None], ids=["newer", "no PatternStudio file"])
def test_a_file_that_is_no_database_of_rules_is_refused(
    cluster: Cluster, one: Instance, tmp_path: Path, schema: int | None
) -> None:
    path = tmp_path / "other.db"
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE schema_version (version INTEGER NOT NULL)")
        if schema is not None:
            conn.execute("INSERT INTO schema_version VALUES (?)", (schema,))
        else:
            conn.execute("DROP TABLE schema_version")
            conn.execute("CREATE TABLE x (a)")
    conn.close()
    with pytest.raises(ImportRefused):
        imported(path, one)
    assert cluster.log.committed(CONFIG) == [] and cluster.log.committed(RULES) == []


def test_a_missing_file_is_refused(cluster: Cluster, one: Instance, tmp_path: Path) -> None:
    with pytest.raises(ImportRefused, match="no file"):
        imported(tmp_path / "nothing.db", one)
    assert not (tmp_path / "nothing.db").exists()


# --------------------------------------------------------------------------- transactions
def test_a_small_file_is_one_transaction(cluster: Cluster, one: Instance, db: Path) -> None:
    calls = len([c for c in cluster.log.calls if c == "commit"])
    imported(db, one)
    assert len([c for c in cluster.log.calls if c == "commit"]) == calls + 1
    metas = [v for k, v in config_records(cluster.log) if k == ("meta",)]
    assert [m.importing for m in metas] == [None]  # no mark of an import in progress


class Killed(BaseException):
    """The process ends here."""


def kill_after(monkeypatch: pytest.MonkeyPatch, transactions: int) -> None:
    persist = config_transfer._persist
    done = 0

    def counted(*args: Any, **kw: Any) -> Any:
        nonlocal done
        if done == transactions:
            raise Killed
        done += 1
        return persist(*args, **kw)

    monkeypatch.setattr(config_transfer, "_persist", counted)


def many(path: Path) -> Path:
    store = SqliteRuleStore(str(path), clock=Clock())
    for i in range(12):
        store.create(rule(threshold(f"r{i:02}")))
        for n in range(i % 4):
            store.replace(rule(threshold(f"r{i:02}", value=n)))
    for i in range(3):
        store.create(rule(threshold(f"x{i}")))
        store.delete(f"x{i}")
    store.close()
    return path


def test_killed_after_half_of_the_transactions_the_next_start_imports_again(
    cluster: Cluster, one: Instance, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = many(tmp_path / "many.db")
    monkeypatch.setattr(config_transfer, "BATCH_RECORDS", 7)
    clean = Cluster()
    try:
        whole = clean.instance()
        assert imported(path, whole).rules == 12
        expected = summary(whole), published(clean.log)
        commits = len([c for c in clean.log.calls if c == "commit"])
        assert commits > 6
    finally:
        clean.close()

    kill_after(monkeypatch, commits // 2)
    with pytest.raises(Killed):
        imported(path, one)
    monkeypatch.setattr(config_transfer, "_persist", PERSIST)
    meta = one.state.meta
    assert meta is not None and meta.importing is not None and meta.imported is None
    assert all(v.imported is None for k, v in config_records(cluster.log) if k == ("meta",))

    again = cluster.instance()
    report = imported(path, again)
    assert not report.done_before and report.rules == 12
    assert again.reader.wait_for(cluster.log.end_of(CONFIG), 20)
    assert (summary(again), published(cluster.log)) == expected
    key, last = config_records(cluster.log)[-1]
    assert key == ("meta",) and last.imported is not None and last.importing is None


def test_a_mark_says_already_imported_and_nothing_is_written(
    cluster: Cluster, one: Instance, db: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    imported(db, one)
    meta = one.state.meta
    assert meta is not None and meta.imported is not None
    ends = cluster.log.end_of(CONFIG), cluster.log.end_of(RULES)
    calls = len(cluster.log.calls)
    report = imported(db, cluster.instance())
    assert report.done_before and report.rules == 0
    assert (cluster.log.end_of(CONFIG), cluster.log.end_of(RULES)) == ends
    assert len(cluster.log.calls) == calls  # not even a transaction
    assert f"already imported on {meta.imported}" in caplog.text


def test_the_settings_are_those_of_the_stored_record(
    cluster: Cluster, one: Instance, db: Path
) -> None:
    """An instance that shares the events topic does not make it a shared one by an import: that is
    for the comparison after it, which says so."""
    settle_meta(one.writer, META, {})
    imported(db, one, expected=dataclasses.replace(META, shared=True))
    meta = one.state.meta
    assert meta is not None and meta.imported is not None and not meta.shared


def test_a_lost_answer_to_the_last_commit_is_no_import_of_before(
    cluster: Cluster, one: Instance, db: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = one.writer.run
    calls = 0

    def lost(*args: Any, **kw: Any) -> Any:
        nonlocal calls
        calls += 1
        written = run(*args, **kw)
        if calls == 1:
            raise OutcomeUnknown("the time was up")
        return written

    monkeypatch.setattr(one.writer, "run", lost)
    report = imported(db, one)
    assert not report.done_before and report.rules == 3 and calls == 2


def test_a_config_topic_in_use_is_not_imported_into(
    cluster: Cluster, one: Instance, db: Path
) -> None:
    settle_meta(one.writer, META, {})
    one.do(lambda change: change.rules.create(rule(threshold("mine"))))
    before = cluster.log.committed(CONFIG), cluster.log.committed(RULES)
    with pytest.raises(ImportRefused, match="holds rules"):
        imported(db, one)
    assert (cluster.log.committed(CONFIG), cluster.log.committed(RULES)) == before


def test_another_import_that_began_meanwhile_stops_this_one(
    cluster: Cluster, one: Instance, db: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = many(tmp_path / "many.db")
    monkeypatch.setattr(config_transfer, "BATCH_RECORDS", 7)
    persist = config_transfer._persist
    done = 0
    other = cluster.instance()

    def interrupted(*args: Any, **kw: Any) -> Any:
        nonlocal done
        done += 1
        if done == 2:  # another process starts the import of another file
            monkeypatch.setattr(config_transfer, "_persist", persist)
            kill_after(monkeypatch, 1)
            with pytest.raises(Killed):
                imported(db, other)
            monkeypatch.setattr(config_transfer, "_persist", interrupted)
            assert one.reader.wait_for(cluster.log.end_of(CONFIG), 20)
        return persist(*args, **kw)

    monkeypatch.setattr(config_transfer, "_persist", interrupted)
    with pytest.raises(ImportRefused, match="another import"):
        imported(path, one)


def test_a_rule_larger_than_a_record_stops_the_import_before_anything_is_written(
    tmp_path: Path,
) -> None:
    cluster = Cluster()
    cluster.log.create(CONFIG, max_message_bytes="4000")
    try:
        one = cluster.instance()
        path = tmp_path / "large.db"
        store = SqliteRuleStore(str(path))
        store.create(rule(threshold("small")))
        store.create(rule(threshold("big", description="x" * 5000)))
        store.close()
        with pytest.raises(ImportRefused, match="'big'") as info:
            imported(path, one)
        assert "4000" in str(info.value)
        assert cluster.log.committed(CONFIG) == [] and cluster.log.committed(RULES) == []
    finally:
        cluster.close()


def test_an_import_refused_is_a_refused_start() -> None:
    assert issubclass(ImportRefused, StartRefused)


# --------------------------------------------------------------------------- the start
def test_the_start_imports_before_it_compares_the_topics(
    cluster: Cluster, db: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The upgrade: 2.0 wrote the rules topic, and the config topic is empty."""
    cluster.log.append(
        RULES, b"a", rule(threshold("a", description="third")).model_dump_json().encode()
    )
    cluster.log.append(RULES, b"stray", b"{}")  # neither in the file nor removed
    made = replica(cluster.log, import_from=db)
    made.start()
    try:
        sent = published(cluster.log)
        assert sent["stray"] is None  # the repair after the import
        assert made.state.rule("a") is not None and made.confirmed_age_s() < 30
    finally:
        made.stop()
    again = replica(cluster.log, import_from=db)
    again.start()  # the mark: nothing is imported again
    again.stop()
    assert "already imported on" in caplog.text


def test_instances_that_start_during_an_import_are_not_ready_until_its_end(
    cluster: Cluster,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    path = many(tmp_path / "many.db")
    cluster.log.append(RULES, b"r00", b"{}")  # live: without the wait it would be refused
    monkeypatch.setattr(config_transfer, "BATCH_RECORDS", 7)
    one = cluster.instance()
    kill_after(monkeypatch, 2)
    with pytest.raises(Killed):
        imported(path, one)
    monkeypatch.setattr(config_transfer, "_persist", PERSIST)
    ends = cluster.log.end_of(RULES)
    waiting = replica(cluster.log)
    waiting.start()
    try:
        assert waiting.confirmed_age_s() == float("inf")
        assert "is not complete" in caplog.text
        time.sleep(0.2)
        assert cluster.log.end_of(RULES) == ends  # it repaired nothing
        imported(path, cluster.instance())
        until(lambda: waiting.confirmed_age_s() < 30)
    finally:
        waiting.stop()


def test_during_an_import_the_api_is_not_ready_and_refuses_changes(
    cluster: Cluster, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from fastapi.testclient import TestClient

    from patternstudio.api.app import create_app
    from patternstudio.api.settings import Settings

    from .conftest import TOKEN

    path = many(tmp_path / "many.db")
    monkeypatch.setattr(config_transfer, "BATCH_RECORDS", 7)
    kill_after(monkeypatch, 2)
    with pytest.raises(Killed):
        imported(path, cluster.instance())
    monkeypatch.setattr(config_transfer, "_persist", PERSIST)
    app = create_app(Settings(tokens=(TOKEN,)), replica=replica(cluster.log))
    with TestClient(
        app, raise_server_exceptions=False, headers={"Authorization": f"Bearer {TOKEN}"}
    ) as client:
        for method in ("GET", "HEAD", "OPTIONS"):
            r = client.request(method, "/v2/ready")
            assert r.status_code == 503, method
        assert client.get("/v2/ready").json()["error"]["code"] == "not_ready"
        ends = cluster.log.end_of(CONFIG)
        changes = [
            client.post("/v2/rules", json=threshold("new")),
            client.put("/v2/streams/s", json={"fields": {"t": "number"}}),
            client.delete("/v2/rules/r00"),
        ]
        for r in changes:
            assert (r.status_code, r.json()["error"]["code"]) == (503, "not_ready"), r.text
        assert cluster.log.end_of(CONFIG) == ends
        imported(path, cluster.instance())
        until(lambda: client.get("/v2/ready").status_code == 200)
        assert client.get("/v2/ready").json() == {"ready": True}
        assert client.post("/v2/rules", json=threshold("new")).status_code == 201


def until(condition: Callable[[], bool]) -> None:
    deadline = time.monotonic() + 20
    while not condition():
        assert time.monotonic() < deadline
        time.sleep(0.01)


# --------------------------------------------------------------------------- the export
def keeping(log: FakeLog) -> ConfigFollower:
    reader = ConfigFollower(BOOTSTRAP, CONFIG, KeepingState(), **follower_options(log))
    reader.start()
    assert reader.wait_loaded(20)
    return reader


def test_import_export_import_gives_equal_states(
    cluster: Cluster, one: Instance, db: Path, tmp_path: Path
) -> None:
    imported(db, one)
    one.do(lambda change: change.rules.replace(rule(threshold("a", description="fourth")), "4"))
    reader = keeping(cluster.log)
    try:
        report = export_db(tmp_path / "out.db", reader)
    finally:
        reader.stop()
    assert (report.rules, report.versions, report.streams) == (3, 6, 2)
    other = Cluster()
    try:
        two = other.instance()
        imported(tmp_path / "out.db", two)
        assert summary(two) == summary(one)
        assert published(other.log) | {"gone": None} == published(cluster.log) | {"gone": None}
    finally:
        other.close()


def test_the_export_refuses_an_existing_file(
    cluster: Cluster, one: Instance, tmp_path: Path
) -> None:
    there = tmp_path / "there.db"
    there.write_bytes(b"keep")
    reader = keeping(cluster.log)
    try:
        with pytest.raises(FileExistsError):
            export_db(there, reader)
    finally:
        reader.stop()
    assert there.read_bytes() == b"keep"


def released(name: str) -> Any:
    """The module ``name`` of 2.0.0, from the history of this repository."""
    try:
        source = subprocess.run(
            ["git", "show", f"v2.0.0:patternstudio/api/{name}.py"],
            cwd=REPO,
            capture_output=True,
            check=True,
        ).stdout
    except (OSError, subprocess.CalledProcessError):
        pytest.skip("the history of the repository, with tag v2.0.0, is not there")
    spec = importlib.util.spec_from_loader(f"released_{name}", loader=None)
    assert spec is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    exec(compile(source, f"v2.0.0/{name}.py", "exec"), module.__dict__)  # noqa: S102
    return module


def test_the_sqlite_store_of_2_0_0_opens_the_export(
    cluster: Cluster, one: Instance, db: Path, tmp_path: Path
) -> None:
    imported(db, one)
    reader = keeping(cluster.log)
    try:
        export_db(tmp_path / "out.db", reader)
    finally:
        reader.stop()
    with sqlite3.connect(tmp_path / "out.db") as conn:
        assert conn.execute("SELECT MAX(version) FROM schema_version").fetchone() == (2,)
    conn.close()
    store = released("store").SqliteRuleStore(str(tmp_path / "out.db"))
    streams = released("streams").SqliteStreamRegistry(str(tmp_path / "out.db"))
    try:
        listed = store.list()
        assert [r.rule_id for r in listed] == ["a", "bad", "off"]
        assert type(listed[1]).__name__ == "InvalidRule"
        a = store.get("a")
        assert (a.version, a.rule.description) == (3, "third")
        assert [(v.version, v.note) for v in store.versions("a")] == [
            (1, "made ✓"),
            (2, ""),
            (3, "last"),
        ]
        assert not store.get("off").rule.enabled and store.pending_removals() == []
        assert [name for name, _ in streams.list()] == ["doors", "sensors"]
        store.replace(rule(threshold("a", description="third")))  # equal: no new version
        assert store.get("a").version == 3
    finally:
        store.close()
        streams.close()


# --------------------------------------------------------------------------- the command line
def test_import_db_needs_a_config_topic(
    db: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr("patternstudio.api.__main__.serve", lambda *_: 0)
    monkeypatch.delenv("PATTERNSTUDIO_API_DB", raising=False)
    with pytest.raises(SystemExit) as info:
        cli.main(["serve", "--bootstrap", "k:9092", "--import-db", str(db)])
    assert info.value.code == cli.EXIT_USAGE and "--import-db" in capsys.readouterr().err


def test_import_db_reaches_the_replica(db: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}

    def connect(bootstrap: str, **kw: Any) -> str:
        seen.update(kw)
        return "made"

    monkeypatch.setattr("patternstudio.api.replica.connect", connect)
    argv = ["serve", "--bootstrap", "k:9092", "--config-topic", "cfg", "--import-db", str(db)]
    assert cli.build_replica(cli.build_parser().parse_args(argv), cli.Settings()) == "made"
    assert seen["import_from"] == db


def test_export_db_refuses_an_existing_file_before_it_connects(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    there = tmp_path / "there.db"
    there.write_bytes(b"keep")
    monkeypatch.setattr("patternstudio.api.__main__._configure_logging", lambda: None)
    monkeypatch.setattr(config_transfer, "export_topic", pytest.fail)
    argv = ["export-db", "--bootstrap", "k:9092", "--config-topic", "cfg", str(there)]
    assert cli.main(argv) == cli.EXIT_FAILURE
    assert "exists" in capsys.readouterr().err and there.read_bytes() == b"keep"


def test_export_db_writes_the_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[Any] = []
    monkeypatch.setattr("patternstudio.api.__main__._configure_logging", lambda: None)
    monkeypatch.setattr(
        config_transfer, "export_topic", lambda *args, **kw: seen.append((args, kw))
    )
    argv = ["export-db", "--bootstrap", "k:9092", "--config-topic", "cfg", str(tmp_path / "o.db")]
    assert cli.main(argv) == cli.EXIT_OK
    [(args, kw)] = seen
    assert args == ("k:9092", "cfg", tmp_path / "o.db") and kw["config"] == {}


def test_meta_without_a_mark_of_an_import_is_written_as_before() -> None:
    assert b"importing" not in (encode_value(META) or b"")
    marked = dataclasses.replace(META, importing="2026-12-29T10:00:00Z from rules.db (1a2b3c4d)")
    assert decode(encode_key(("meta",)), encode_value(marked))[1] == marked

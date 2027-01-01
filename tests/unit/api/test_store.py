from __future__ import annotations

import sqlite3
import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from patternstudio.api.config_store import KafkaChanges
from patternstudio.api.store import (
    InvalidRule,
    InvalidVersion,
    MemoryRuleStore,
    RuleExists,
    RuleNotFound,
    RuleStore,
    SqliteRuleStore,
    StoreError,
    VersionNotFound,
)
from patternstudio.ir.models import Rule

from ..timing import join_all
from .kafka_changes import Cluster, OneByOne


def make_rule(rule_id: str, name: str | None = None, **kw: Any) -> Rule:
    data: dict[str, Any] = {
        "id": rule_id,
        "name": name if name is not None else f"name-{rule_id}",
        "description": "ünïcode ✓ \"quotes\" 'single'",
        "severity": "warning",
        "tags": ["a", "b"],
        "pattern": {
            "kind": "window",
            "window": {"type": "sliding", "size_ms": 1000},
            "field": "temp",
            "agg": "count",
            "op": ">=",
            "value": 2,
        },
        "partition_by": ["sensor_id"],
    }
    data.update(kw)
    return Rule.model_validate(data)


def dump(rule: Rule) -> dict[str, Any]:
    return rule.model_dump(mode="json")


class Clock:
    def __init__(self) -> None:
        self.now = 1_000

    def __call__(self) -> int:
        self.now += 10
        return self.now


LOCAL = ["memory", "sqlite-mem", "sqlite-file"]


def _local(kind: str, tmp_path: Path) -> RuleStore:
    clock = Clock()
    if kind == "memory":
        return MemoryRuleStore(clock=clock)
    if kind == "sqlite-mem":
        return SqliteRuleStore(":memory:", clock=clock)
    return SqliteRuleStore(str(tmp_path / "rules.db"), clock=clock)


@pytest.fixture(params=[*LOCAL, "kafka"])
def store(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Any]:
    if request.param != "kafka":
        yield _local(request.param, tmp_path)
        return
    cluster = Cluster()
    try:
        yield OneByOne(cluster.instance(clock=Clock()))
    finally:
        cluster.close()


@pytest.fixture(params=LOCAL)
def local_store(request: pytest.FixtureRequest, tmp_path: Path) -> RuleStore:
    """The stores that say whether a rule was deployed. In Kafka it always is."""
    return _local(request.param, tmp_path)


class TestRuleStoreContract:
    def test_create_get_roundtrip_preserves_rule_exactly(self, store: RuleStore) -> None:
        rule = make_rule("r1")
        created = store.create(rule, note="first")
        got = store.get("r1")
        assert dump(got.rule) == dump(rule)
        assert dump(created.rule) == dump(rule)
        assert got.version == 1
        assert got.deploy_error is None
        assert got.created_at_ms == got.updated_at_ms
        assert store.count() == 1
        assert [v.note for v in store.versions("r1")] == ["first"]

    def test_stored_rule_isolated_from_caller_mutation(self, store: RuleStore) -> None:
        rule = make_rule("r1")
        store.create(rule)
        rule.tags.append("mutated")
        got = store.get("r1")
        got.rule.tags.append("mutated2")
        assert store.get("r1").rule.tags == ["a", "b"]

    def test_get_missing_raises(self, store: RuleStore) -> None:
        with pytest.raises(RuleNotFound):
            store.get("nope")
        with pytest.raises(RuleNotFound):
            store.versions("nope")
        with pytest.raises(RuleNotFound):
            store.replace(make_rule("nope"))
        with pytest.raises(RuleNotFound):
            store.set_enabled("nope", True)
        with pytest.raises(RuleNotFound):
            store.delete("nope")
        with pytest.raises(RuleNotFound):
            store.mark_deploy("nope", "deployed")

    def test_duplicate_id_and_duplicate_name_rejected(self, store: RuleStore) -> None:
        store.create(make_rule("r1", "same"))
        with pytest.raises(RuleExists):
            store.create(make_rule("r1", "other"))
        with pytest.raises(RuleExists):
            store.create(make_rule("r2", "same"))
        assert store.count() == 1
        store.create(make_rule("r2", "different"))
        with pytest.raises(RuleExists):
            store.replace(make_rule("r2", "same"))
        assert store.get("r2").version == 1
        # replace keeping its own name is fine
        assert store.replace(make_rule("r2", "different", severity="info")).version == 2

    def test_an_unchanged_rule_is_deployed_again(self, local_store: RuleStore) -> None:
        store = local_store
        store.create(make_rule("r1"))
        store.mark_deploy("r1", "failed", "boom")
        before = store.get("r1")
        same = store.replace(make_rule("r1"), note="again")
        assert (same.deploy_status, same.deploy_error) == ("pending", None)
        assert same.generation == before.generation + 1

    def test_an_unchanged_rule_adds_no_version(self, store: RuleStore) -> None:
        before = store.create(make_rule("r1"))
        same = store.replace(make_rule("r1"), note="again")
        assert (same.version, same.updated_at_ms) == (1, before.updated_at_ms)
        assert [v.version for v in store.versions("r1")] == [1]
        store.set_enabled("r1", False)
        # the enabled state counts: this turns the rule on again
        changed = store.replace(make_rule("r1"))
        assert changed.version == 2 and changed.rule.enabled
        store.set_enabled("r1", False)
        assert store.replace(make_rule("r1", enabled=False)).version == 2

    def test_equal_numbers_of_another_type_are_a_change(self, store: RuleStore) -> None:
        def of(value: Any) -> Rule:
            where = {"kind": "cmp", "field": "a", "op": "==", "value": value}
            return make_rule("r1", pattern={"kind": "event", "where": where})

        store.create(of(1))
        assert store.replace(of(True)).version == 2
        assert store.replace(of(1.0)).version == 3

    def test_replace_bumps_version_and_keeps_history(self, store: RuleStore) -> None:
        store.create(make_rule("r1"), note="v1")
        r2 = make_rule("r1", severity="critical", tags=["z"])
        replaced = store.replace(r2, note="v2")
        assert replaced.version == 2
        assert replaced.updated_at_ms > replaced.created_at_ms
        assert dump(store.get("r1").rule) == dump(r2)
        vs = store.versions("r1")
        assert [v.version for v in vs] == [1, 2]
        assert [v.note for v in vs] == ["v1", "v2"]
        assert dump(vs[0].rule) == dump(make_rule("r1"))
        assert dump(store.get_version("r1", 2).rule) == dump(r2)

    def test_versions_can_be_read_in_pages(self, store: RuleStore) -> None:
        store.create(make_rule("r1"))
        for i in range(6):
            store.replace(make_rule("r1", description=str(i)))
        assert [v.version for v in store.versions("r1", limit=3)] == [5, 6, 7]
        assert [v.version for v in store.versions("r1", limit=3, before=5)] == [2, 3, 4]
        assert [v.version for v in store.versions("r1", before=3)] == [1, 2]
        assert store.versions("r1", before=1) == []

    def test_stamp_changes_with_every_change(self, store: RuleStore) -> None:
        def stamp() -> tuple[int, int]:
            stored = store.get("r1")
            assert store.stamp("r1") == (stored.version, stored.updated_at_ms)
            return store.stamp("r1")

        store.create(make_rule("r1"))
        assert stamp()[0] == 1
        store.set_enabled("r1", False)
        assert stamp()[0] == 1
        store.replace(make_rule("r1", "other"))
        assert stamp()[0] == 2
        with pytest.raises(RuleNotFound):
            store.stamp("nope")

    def test_replace_resets_deploy_status_to_pending(self, local_store: RuleStore) -> None:
        store = local_store
        assert store.create(make_rule("r1")).deploy_status == "pending"
        assert store.get("r1").deploy_status == "pending"
        store.mark_deploy("r1", "failed", "boom")
        got = store.get("r1")
        assert (got.deploy_status, got.deploy_error) == ("failed", "boom")
        store.replace(make_rule("r1"))
        got = store.get("r1")
        assert (got.deploy_status, got.deploy_error) == ("pending", None)
        store.mark_deploy("r1", "deployed")
        assert store.get("r1").deploy_status == "deployed"
        assert store.get("r1").deploy_error is None

    def test_mark_deploy_validates_status(self, store: RuleStore) -> None:
        store.create(make_rule("r1"))
        with pytest.raises(StoreError):
            store.mark_deploy("r1", "bogus")

    def test_get_version_missing(self, store: RuleStore) -> None:
        store.create(make_rule("r1"))
        with pytest.raises(VersionNotFound):
            store.get_version("r1", 2)
        with pytest.raises(RuleNotFound):
            store.get_version("zzz", 1)

    def test_restore_old_version_is_a_replace_of_its_rule(self, store: RuleStore) -> None:
        v1 = make_rule("r1")
        store.create(v1)
        store.replace(make_rule("r1", severity="critical"))
        restored = store.replace(store.get_version("r1", 1).rule, note="restore v1")
        assert restored.version == 3
        assert dump(store.get("r1").rule) == dump(v1)
        assert [v.version for v in store.versions("r1")] == [1, 2, 3]

    def test_set_enabled_keeps_version_and_syncs_rule_enabled_flag(self, store: RuleStore) -> None:
        store.create(make_rule("r1"))
        out = store.set_enabled("r1", False)
        assert out.version == 1
        assert out.rule.enabled is False
        got = store.get("r1")
        assert got.rule.enabled is False
        assert got.version == 1
        assert len(store.versions("r1")) == 1
        assert store.versions("r1")[0].rule.enabled is True
        assert [s.rule.id for s in store.list(enabled=False)] == ["r1"]
        assert store.list(enabled=True) == []
        assert store.set_enabled("r1", True).rule.enabled is True

    def test_set_enabled_must_be_deployed(self, local_store: RuleStore) -> None:
        local_store.create(make_rule("r1"))
        local_store.mark_deploy("r1", "deployed")
        assert local_store.set_enabled("r1", False).deploy_status == "pending"

    def test_delete_removes_rule_and_history(self, store: RuleStore) -> None:
        store.create(make_rule("r1"))
        store.replace(make_rule("r1"))
        store.delete("r1")
        assert store.count() == 0
        with pytest.raises(RuleNotFound):
            store.get("r1")
        with pytest.raises(RuleNotFound):
            store.versions("r1")
        # name and id are reusable, history starts fresh
        store.create(make_rule("r1"))
        assert [v.version for v in store.versions("r1")] == [1]

    def test_a_new_rule_supersedes_the_removal(self, local_store: RuleStore) -> None:
        local_store.create(make_rule("r1"))
        local_store.delete("r1")
        assert local_store.pending_removals() == ["r1"]
        local_store.create(make_rule("r1"))
        assert local_store.pending_removals() == []

    def test_pending_removals_are_kept_until_cleared(self, local_store: RuleStore) -> None:
        store = local_store
        for rid in ("b", "a"):
            store.create(make_rule(rid))
            store.delete(rid)
        assert store.pending_removals() == ["a", "b"]
        store.clear_removal("a")
        store.clear_removal("unknown")
        assert store.pending_removals() == ["b"]

    def test_list_filters_and_keyset_pagination_is_stable_under_inserts(
        self, store: RuleStore
    ) -> None:
        for i in range(0, 10, 2):
            store.create(
                make_rule(f"r{i:02d}", tags=["even"] if i % 4 == 0 else ["x"], enabled=i != 4)
            )
        assert [s.rule.id for s in store.list()] == ["r00", "r02", "r04", "r06", "r08"]
        assert [s.rule.id for s in store.list(tag="even")] == ["r00", "r04", "r08"]
        assert [s.rule.id for s in store.list(enabled=False)] == ["r04"]
        assert [s.rule.id for s in store.list(enabled=True, tag="even")] == ["r00", "r08"]
        assert store.list(tag="none") == []

        page1 = store.list(limit=2)
        assert [s.rule.id for s in page1] == ["r00", "r02"]
        store.create(make_rule("r01"))  # inserted before the cursor
        store.create(make_rule("r03"))  # inserted right after the cursor
        page2 = store.list(limit=2, after=page1[-1].rule.id)
        assert [s.rule.id for s in page2] == ["r03", "r04"]
        page3 = store.list(limit=100, after=page2[-1].rule.id)
        assert [s.rule.id for s in page3] == ["r06", "r08"]
        assert store.list(after="zzz") == []

    def test_list_limit_is_clamped(self, store: RuleStore) -> None:
        for i in range(3):
            store.create(make_rule(f"r{i}"))
        assert len(store.list(limit=0)) == 1
        assert len(store.list(limit=-5)) == 1
        assert len(store.list(limit=10**9)) == 3

    def test_hostile_strings_are_data_not_sql(self, store: RuleStore) -> None:
        evil = "x'; DROP TABLE rules; --"
        store.create(make_rule(evil, evil, tags=[evil]))
        assert store.get(evil).rule.name == evil
        assert [s.rule.id for s in store.list(tag=evil, after="y' OR 1=1 --")] == []
        assert [s.rule.id for s in store.list(tag=evil)] == [evil]
        assert store.count() == 1

    def test_generation_bumps_on_every_write_but_not_mark_deploy(self, store: RuleStore) -> None:
        assert store.create(make_rule("r1")).generation == 1
        assert store.replace(make_rule("r1", severity="info")).generation == 2
        out = store.set_enabled("r1", False)
        assert (out.generation, out.version) == (3, 2)
        assert store.replace(store.get_version("r1", 1).rule).generation == 4
        assert store.mark_deploy("r1", "deployed") is True
        assert store.get("r1").generation == 4

    def test_mark_deploy_compare_and_set_ignores_stale_generation(
        self, local_store: RuleStore
    ) -> None:
        store = local_store
        store.create(make_rule("r1"))
        gen1 = store.get("r1").generation
        store.set_enabled("r1", False)  # no version bump, still invalidates in-flight deploys
        assert store.mark_deploy("r1", "deployed", expected_generation=gen1) is False
        got = store.get("r1")
        assert (got.deploy_status, got.deploy_error) == ("pending", None)
        assert store.mark_deploy("r1", "failed", "e", expected_generation=got.generation) is True
        got = store.get("r1")
        assert (got.deploy_status, got.deploy_error) == ("failed", "e")
        assert store.mark_deploy("r1", "deployed") is True  # unconditional
        with pytest.raises(RuleNotFound):
            store.mark_deploy("nope", "deployed", expected_generation=1)

    def test_concurrent_replaces_give_gapless_versions(self, store: RuleStore) -> None:
        store.create(make_rule("r1"))
        errors: list[BaseException] = []

        def work(n: int) -> None:
            try:
                for i in range(5):
                    store.replace(make_rule("r1", description=f"{n}-{i}"))
            except BaseException as e:  # noqa: BLE001
                errors.append(e)

        threads = [threading.Thread(target=work, args=(n,)) for n in range(8)]
        for th in threads:
            th.start()
        join_all(threads)
        assert errors == []
        assert [v.version for v in store.versions("r1")] == list(range(1, 42))
        assert store.get("r1").version == 41
        assert store.get("r1").generation == 41

    def test_concurrent_creates_from_threads_no_lost_rows(self, store: RuleStore) -> None:
        errors: list[BaseException] = []

        def work(t: int) -> None:
            try:
                for i in range(50):
                    store.create(make_rule(f"t{t}-{i:03d}"))
            except BaseException as e:  # noqa: BLE001
                errors.append(e)

        threads = [threading.Thread(target=work, args=(t,)) for t in range(8)]
        for th in threads:
            th.start()
        join_all(threads)
        assert errors == []
        assert store.count() == 400
        seen: list[str] = []
        after: str | None = None
        while True:
            page = store.list(limit=77, after=after)
            if not page:
                break
            seen.extend(s.rule.id for s in page)
            after = page[-1].rule.id
        assert len(seen) == 400 == len(set(seen))
        assert seen == sorted(seen)


class TestSqliteSpecific:
    def test_sqlite_file_survives_reopen(self, tmp_path: Path) -> None:
        path = str(tmp_path / "rules.db")
        s1 = SqliteRuleStore(path)
        s1.create(make_rule("r1"), note="n")
        s1.replace(make_rule("r1", severity="critical"))
        s1.set_enabled("r1", False)
        s1.mark_deploy("r1", "failed", "err")
        s1.close()
        s2 = SqliteRuleStore(path)
        got = s2.get("r1")
        assert got.version == 2
        assert got.rule.enabled is False
        assert got.rule.severity == "critical"
        assert (got.deploy_status, got.deploy_error) == ("failed", "err")
        assert [v.note for v in s2.versions("r1")] == ["n", ""]
        s2.close()

    def test_file_db_uses_wal_and_memory_db_works(self, tmp_path: Path) -> None:
        path = tmp_path / "rules.db"
        s = SqliteRuleStore(str(path))
        s.close()
        con = sqlite3.connect(path)
        assert con.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        con.close()
        m = SqliteRuleStore(":memory:")
        m.create(make_rule("r1"))
        assert m.count() == 1
        m.close()

    def test_schema_init_is_idempotent_and_refuses_newer_schema(self, tmp_path: Path) -> None:
        path = str(tmp_path / "rules.db")
        SqliteRuleStore(path).close()
        SqliteRuleStore(path).close()
        con = sqlite3.connect(path)
        assert con.execute("SELECT version FROM schema_version").fetchall() == [(3,)]
        con.execute("UPDATE schema_version SET version = 4")
        con.commit()
        con.close()
        with pytest.raises(StoreError):
            SqliteRuleStore(path)

    def test_version_1_database_is_migrated(self, tmp_path: Path) -> None:
        path = str(tmp_path / "rules.db")
        old = SqliteRuleStore(path)
        old.create(make_rule("r1"))
        old.close()
        con = sqlite3.connect(path)
        con.execute("DROP TABLE pending_removals")
        con.execute("UPDATE schema_version SET version = 1")
        con.commit()
        con.close()
        s = SqliteRuleStore(path)
        s.delete("r1")
        s.close()
        s = SqliteRuleStore(path)  # survives a restart
        assert s.pending_removals() == ["r1"]
        s.close()
        con = sqlite3.connect(path)
        assert con.execute("SELECT MAX(version) FROM schema_version").fetchone() == (3,)
        con.close()
        assert Path(f"{path}.2.0-backup").is_file()

    @pytest.mark.parametrize("table", ["rules", "rule_versions"])
    def test_corrupt_row_raises_store_error_not_validation_crash(
        self, tmp_path: Path, table: str
    ) -> None:
        path = str(tmp_path / "rules.db")
        s = SqliteRuleStore(path)
        s.create(make_rule("r1"))
        s.create(make_rule("r2"))
        con = sqlite3.connect(path)
        con.execute(
            f"UPDATE {table} SET rule_json = ? WHERE rule_id_col = 'r1'".replace(
                "rule_id_col", "id" if table == "rules" else "rule_id"
            ),
            ('{"id": "r1", "name": 5',),
        )
        con.commit()
        con.close()
        with pytest.raises(StoreError):
            s.get("r1") if table == "rules" else s.get_version("r1", 1)
        # the lists mark it and go on
        found = s.list()[0] if table == "rules" else s.versions("r1")[0]
        assert isinstance(found, (InvalidRule, InvalidVersion)) and found.document == {"id": "r1"}
        assert len(s.list()) == 2
        # schema-valid JSON that no longer validates as a Rule
        con = sqlite3.connect(path)
        con.execute('UPDATE rules SET rule_json = \'{"id": "r2", "pattern": 3}\' WHERE id = \'r2\'')
        con.commit()
        con.close()
        with pytest.raises(StoreError):
            s.get("r2")

    def test_failed_history_insert_rolls_back_whole_write(self, tmp_path: Path) -> None:
        path = str(tmp_path / "rules.db")
        s = SqliteRuleStore(path)
        s.create(make_rule("r1"))
        con = sqlite3.connect(path)
        con.execute(
            "INSERT INTO rule_versions (rule_id, version, rule_json, created_at_ms, note)"
            " VALUES ('r1', 2, '{}', 0, 'conflict')"
        )
        con.commit()
        con.close()
        before = s.get("r1")
        with pytest.raises(StoreError) as ei:
            s.replace(make_rule("r1", severity="critical"))
        assert not isinstance(ei.value, RuleExists)
        after = s.get("r1")
        assert after == before
        s.close()

    def test_corrupt_row_error_does_not_leak_input(self, tmp_path: Path) -> None:
        path = str(tmp_path / "rules.db")
        s = SqliteRuleStore(path)
        s.create(make_rule("r1"))
        con = sqlite3.connect(path)
        con.execute(
            "UPDATE rules SET rule_json = ? WHERE id = 'r1'",
            ('{"id": "r1", "name": "n", "pattern": "SECRETVAL"}',),
        )
        con.commit()
        con.close()
        with pytest.raises(StoreError) as ei:
            s.get("r1")
        assert "SECRETVAL" not in str(ei.value)
        assert ei.value.__cause__ is None and ei.value.__suppress_context__
        assert "r1" in str(ei.value)
        s.close()

    def test_set_enabled_is_a_single_json_update_preserving_rest(self, tmp_path: Path) -> None:
        s = SqliteRuleStore(str(tmp_path / "rules.db"))
        rule = make_rule("r1")
        s.create(rule)
        out = s.set_enabled("r1", False)
        assert dump(out.rule) == {**dump(rule), "enabled": False}
        s.close()

    def test_non_unique_integrity_error_is_store_error_not_rule_exists(
        self, tmp_path: Path
    ) -> None:
        s = SqliteRuleStore(str(tmp_path / "rules.db"))
        s._conn.execute("DROP TABLE rule_versions")
        s._conn.execute(
            "CREATE TABLE rule_versions (rule_id TEXT NOT NULL, version INTEGER NOT NULL,"
            " rule_json TEXT NOT NULL, created_at_ms INTEGER NOT NULL,"
            " note TEXT NOT NULL CHECK (note != 'bad'))"
        )
        with pytest.raises(StoreError) as ei:
            s.create(make_rule("r1"), note="bad")
        assert not isinstance(ei.value, RuleExists)
        assert s.count() == 0
        s.close()

    def test_error_hierarchy(self) -> None:
        for exc in (RuleExists, RuleNotFound, VersionNotFound):
            assert issubclass(exc, StoreError)

    def test_clock_default_returns_epoch_ms(self) -> None:
        import time

        s = MemoryRuleStore()
        before = int(time.time() * 1000)
        got = s.create(make_rule("r1"))
        assert before <= got.created_at_ms <= int(time.time() * 1000)


@pytest.fixture(params=["memory", "sqlite", "kafka"])
def store_of_three(request: pytest.FixtureRequest) -> Iterator[Any]:
    """Keeps three versions."""
    cluster = Cluster()
    try:
        if request.param == "memory":
            yield MemoryRuleStore(max_versions=3)
        elif request.param == "sqlite":
            yield SqliteRuleStore(":memory:", max_versions=3)
        else:
            yield OneByOne(cluster.instance(max_versions=3))
    finally:
        cluster.close()


def test_only_the_newest_versions_are_kept(store_of_three: RuleStore) -> None:
    store = store_of_three
    for rid in ("r1", "r2"):
        store.create(make_rule(rid, rid))
    for n in range(2, 7):
        assert store.replace(make_rule("r1", "r1", description=str(n)), note=str(n)).version == n
    assert [(v.version, v.note) for v in store.versions("r1")] == [(4, "4"), (5, "5"), (6, "6")]
    assert [v.version for v in store.versions("r2")] == [1]  # of another rule: not touched
    with pytest.raises(VersionNotFound):
        store.get_version("r1", 3)


def test_a_lower_limit_prunes_an_existing_database_at_the_next_write(tmp_path: Path) -> None:
    path = str(tmp_path / "rules.db")
    old = SqliteRuleStore(path)
    old.create(make_rule("r1"))
    for i in range(9):
        old.replace(make_rule("r1", description=str(i)))
    old.close()
    store = SqliteRuleStore(path, max_versions=2)
    assert len(store.versions("r1")) == 10
    store.replace(make_rule("r1"))
    assert [v.version for v in store.versions("r1")] == [10, 11]
    store.close()


@pytest.mark.parametrize(
    "make",
    [
        MemoryRuleStore,
        lambda **kw: SqliteRuleStore(":memory:", **kw),
        lambda **kw: KafkaChanges(None, None, timeout_s=1, **kw),  # type: ignore[arg-type]
    ],
)
def test_at_least_the_current_version_is_kept(make: Any) -> None:
    with pytest.raises(ValueError, match="max_versions"):
        make(max_versions=0)

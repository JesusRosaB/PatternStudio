"""``upgrade-check``: what 3.0 does otherwise with a file of 2.x (design 11, step 0)."""

from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from patternstudio.api import __main__ as cli
from patternstudio.api.settings import Settings
from patternstudio.api.upgrade_check import SECTIONS, check_file, regex_classes

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "v2_1"


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("TOKENS", "TOKENS_FILE", "V1_KEY_FIELD"):
        monkeypatch.delenv(f"PATTERNSTUDIO_API_{name}", raising=False)


@pytest.fixture
def store(tmp_path: Path) -> Path:
    """The database of one server of 2.1.0, copied."""
    path = tmp_path / "rules.db"
    shutil.copyfile(FIXTURES / "store.sqlite", path)
    return path


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def run(argv: list[str], capsys: pytest.CaptureFixture[str]) -> tuple[int, str]:
    code = cli.main(["upgrade-check", *argv])
    return code, capsys.readouterr().out


def report_of(path: Path, capsys: pytest.CaptureFixture[str]) -> dict[str, Any]:
    code, out = run([str(path), "--json"], capsys)
    report: dict[str, Any] = json.loads(out)
    assert code == (1 if any(report.values()) else 0)
    return report


# ------------------------------------------------------------------------------ nothing changes
def test_upgrade_check_changes_nothing(store: Path, capsys: pytest.CaptureFixture[str]) -> None:
    before = sha256(store)
    names = sorted(p.name for p in store.parent.iterdir())
    report_of(store, capsys)
    run([str(store)], capsys)
    file_after = store
    assert sha256(file_after) == before
    assert sorted(p.name for p in store.parent.iterdir()) == names  # no -wal, -shm, -journal


def test_a_file_with_changes_in_its_wal_is_read_whole_and_left_as_it_is(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A database that a running server of 2.x holds open: its newest rule is only in the
    ``-wal``. The check reads it from a copy, and the files stay as they were."""
    live = tmp_path / "live.db"
    shutil.copyfile(FIXTURES / "store.sqlite", live)
    conn = sqlite3.connect(live)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA wal_autocheckpoint=0")
    text = json.dumps(_rule("r-wal", {"kind": "cmp", "field": "s", "op": "contains", "value": 7}))
    conn.execute(
        "INSERT INTO rules VALUES ('r-wal', 'wal', ?, 1, '[]', 1, 1, 1, 'deployed', NULL, 1)",
        (text,),
    )
    conn.commit()
    copy = tmp_path / "copy"
    copy.mkdir()
    for suffix in ("", "-wal"):  # as a backup of the running server would be
        shutil.copyfile(f"{live}{suffix}", copy / f"rules.db{suffix}")
    conn.close()
    path = copy / "rules.db"
    before = {p.name: sha256(p) for p in copy.iterdir()}
    assert "rules.db-wal" in before and "rules.db-shm" not in before
    report = report_of(path, capsys)
    assert {"rule": "r-wal", "reason": "invalid_literal"} in report["broken"]
    assert {p.name: sha256(p) for p in copy.iterdir()} == before


def test_a_file_in_a_directory_that_cannot_be_written(
    store: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The file is opened as one that never changes: SQLite makes nothing beside it."""
    made: list[str] = []
    real = sqlite3.connect

    def connect(database: str, *args: Any, **kwargs: Any) -> sqlite3.Connection:
        made.append(str(database))
        return real(database, *args, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", connect)
    report_of(store, capsys)
    opened = [m for m in made if m.startswith("file:")]
    assert opened and all("mode=ro" in m and "immutable=1" in m for m in opened)


# ------------------------------------------------------------------------------ the sections
def test_upgrade_check_lists_each_kind(store: Path, capsys: pytest.CaptureFixture[str]) -> None:
    report = report_of(store, capsys)
    assert set(report) == SECTIONS
    assert report["broken"] == [{"rule": "r-text", "reason": "invalid_literal"}]
    assert report["numeric_comparisons"] == [
        {"rule": "r-any", "fields": ["temp"]},
        {"rule": "r-hot", "fields": ["temp"]},
        {"rule": "r-join", "fields": ["open"]},
        {"rule": "r-off", "fields": ["temp"]},
        {"rule": "r-seq", "fields": ["ok"]},
        {"rule": "r-session", "fields": ["temp"]},
        {"rule": "r-slide", "fields": ["temp"]},
    ]
    assert report["windows_every_event"] == [
        {"rule": "r-any", "windows": ["tumbling"]},
        {"rule": "r-session", "windows": ["session"]},
        {"rule": "r-tumble", "windows": ["tumbling"]},
    ]
    assert report["run_bound_default"] == [
        {"rule": "r-seq", "steps": ["fail"], "max_run_events": 1000}
    ]
    assert report["bare_tokens"] == report["http_webhooks"] == report["settings_gone"] == []


def test_regex_meaning(store: Path, capsys: pytest.CaptureFixture[str]) -> None:
    report = report_of(store, capsys)
    assert report["regex_meaning"] == [{"rule": "r-d", "pattern": r"\d+", "classes": ["\\d"]}]


def test_the_export_of_2_1_gives_the_same_report(
    store: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    export = tmp_path / "export.sqlite"
    shutil.copyfile(FIXTURES / "export.sqlite", export)
    assert report_of(export, capsys) == report_of(store, capsys)


def test_the_records_of_a_config_topic(
    tmp_path: Path, store: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The config topic of 2.1 as JSON lines, webhooks in plain text: the http:// ones that 3.0
    refuses are listed by host, never with their path or headers."""
    lines = (FIXTURES / "config_records.jsonl").read_text(encoding="utf-8").splitlines()
    hooks = {
        "wh-http": "http://10.1.2.3:8080/hooks/T0PSECRET?key=1",
        "wh-https": "https://example.com/hook",
        "wh-local": "http://127.0.0.1:9000/hook",
        "wh-gone": "http://10.9.9.9/old",
    }
    for webhook_id, url in hooks.items():
        value = {"url": url, "headers": {"Authorization": "Bearer S3CRET"}, "rule_ids": []}
        lines.append(_record(["webhook", webhook_id], value))
    lines.append(_record(["webhook", "wh-gone"], None))  # a tombstone: deleted
    records = tmp_path / "config.jsonl"
    records.write_text("\n".join(lines) + "\n", encoding="utf-8")
    report = report_of(records, capsys)
    assert report["http_webhooks"] == [{"webhook": "wh-http", "host": "10.1.2.3:8080"}]
    assert report["broken"] == [{"rule": "r-text", "reason": "invalid_literal"}]
    code, out = run([str(records)], capsys)
    assert code == 1 and "T0PSECRET" not in out and "S3CRET" not in out
    # the rules of a config topic are signed in step 3 only with the setting of that step
    assert "PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once" in out
    assert "PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED" not in run([str(store)], capsys)[1]
    # the same records as kafka-console-consumer.sh prints them: KEY<TAB>VALUE, a tombstone as
    # the key and "null" (the guide, step 0)
    tabbed = tmp_path / "config-2.1.tsv"
    rows = []
    for line in lines:
        record = json.loads(line)  # key and value as the texts of the records
        rows.append(f"{record['key']}\t{record['value'] or 'null'}")
    tabbed.write_text("\n".join(rows) + "\n", encoding="utf-8")
    assert report_of(tabbed, capsys) == report


@pytest.mark.parametrize(
    ("where", "reason"),
    [
        ({"kind": "cmp", "field": "s", "op": "contains", "value": 7}, "invalid_literal"),
        ({"kind": "cmp", "field": "s", "op": "regex", "value": 5.0}, "invalid_literal"),
        ({"kind": "cmp", "field": "s", "op": "in", "value": 3}, "invalid_literal"),
        ({"kind": "cmp", "field": "s", "op": "regex", "value": r"(a)\1"}, "regex_unsupported"),
        ({"kind": "cmp", "field": "s", "op": "regex", "value": "(?=a)b"}, "regex_unsupported"),
    ],
)
def test_rules_that_3_0_refuses_are_broken(
    where: dict[str, Any], reason: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = _database(tmp_path, _rule("r-1", where))
    assert report_of(path, capsys)["broken"] == [{"rule": "r-1", "reason": reason}]


@pytest.mark.parametrize(("op", "value"), [("==", "3"), ("exists", None), ("contains", "a")])
def test_window_operators_that_matched_by_coercion_are_broken(
    op: str, value: Any, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    window = {"type": "tumbling", "size_ms": 1000, "gap_ms": None}
    pattern = {"kind": "window", "stream": "default", "where": None, "window": window,
               "field": "x", "agg": "max", "op": op, "value": value}  # fmt: skip
    path = _database(tmp_path, _rule("r-w", pattern=pattern))
    assert report_of(path, capsys)["broken"] == [{"rule": "r-w", "reason": "invalid_literal"}]


@pytest.mark.parametrize(
    ("pattern", "classes"),
    [
        (r"\d+", ["\\d"]),
        (r"^\w+\s\b$", ["$", "\\b", "\\s", "\\w"]),
        (r"[\D\W]x", ["\\D", "\\W"]),
        (r"[[:alpha:]]+", ["[[:alpha:]]"]),
        (r"(?m)^a$", []),
        (r"[$]\$a\\d", []),
        (r"[\b]", []),
        (r"a{,3}", []),
        (r"\pN+", []),
        ("plain", []),
    ],
)
def test_regex_classes(pattern: str, classes: list[str]) -> None:
    assert regex_classes(pattern) == classes


# ------------------------------------------------------------------------------ the environment
def test_tokens_of_2_1(
    store: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    long = "L" * 24
    monkeypatch.setenv(
        "PATTERNSTUDIO_API_TOKENS",
        f"bare-token-of-2-1-with-length,x:admin:qzq9,console:read:{long},abc:def:ghj7,shrt7",
    )
    listed = tmp_path / "tokens"
    listed.write_text(f"# tokens\nfeed:ingest:{long}\n{long}\n", encoding="utf-8")
    monkeypatch.setenv("PATTERNSTUDIO_API_TOKENS_FILE", str(listed))
    report = report_of(store, capsys)
    assert report["bare_tokens"] == [
        {"token": "PATTERNSTUDIO_API_TOKENS item 1", "reasons": ["no_scopes"]},
        {"token": "PATTERNSTUDIO_API_TOKENS item 2", "reasons": ["short_secret"]},
        {"token": "PATTERNSTUDIO_API_TOKENS item 4", "reasons": ["refused"]},
        {"token": "PATTERNSTUDIO_API_TOKENS item 5", "reasons": ["no_scopes", "short_secret"]},
        {"token": "PATTERNSTUDIO_API_TOKENS_FILE line 3", "reasons": ["no_scopes"]},
        # console, feed and the bare one of the file have one secret: 3.0 does not start
        {
            "token": "PATTERNSTUDIO_API_TOKENS and PATTERNSTUDIO_API_TOKENS_FILE",
            "reasons": ["refused_together"],
        },
    ]
    _, out = run([str(store)], capsys)
    for secret in ("bare-token", "qzq9", long, "shrt7", "ghj7"):
        assert secret not in out


def test_settings_that_are_gone(
    store: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("PATTERNSTUDIO_API_V1_KEY_FIELD", "device")
    report = report_of(store, capsys)
    assert [s["setting"] for s in report["settings_gone"]] == ["PATTERNSTUDIO_API_V1_KEY_FIELD"]


def test_tokens_that_3_0_refuses_together(
    store: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Two tokens with one name, each good alone: the API of 3.0 refuses to start with both."""
    long = "x" * 32
    monkeypatch.setenv("PATTERNSTUDIO_API_TOKENS", f"ops:admin:{long}1,ops:read:{long}2")
    with pytest.raises(ValueError, match="two tokens are named"):
        Settings.from_env({"PATTERNSTUDIO_API_TOKENS": f"ops:admin:{long}1,ops:read:{long}2"})
    found = report_of(store, capsys)["bare_tokens"]
    assert {"token": "PATTERNSTUDIO_API_TOKENS", "reasons": ["refused_together"]} in found
    assert long not in json.dumps(found)


@pytest.mark.parametrize(("name", "value"), [("PATTERNSTUDIO_API_MAX_RUN_EVENTS", "500")])
def test_a_setting_that_stops_the_api_is_listed(
    name: str,
    value: str,
    store: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Every variable of 2.x that makes the API of 3.0 refuse to start is a finding of step 0, with
    its fix (review of 3.0, I4)."""
    with pytest.raises(ValueError, match=name):
        Settings.from_env({name: value})
    monkeypatch.setenv(name, value)
    report = report_of(store, capsys)
    [found] = [s for s in report["settings_gone"] if s["setting"] == name]
    assert "refuses to start" in found["reason"] and "MAX_RUN_EVENTS_CAP" in found["reason"]


# ------------------------------------------------------------------------------ the output
def test_nothing_to_say_is_exit_0(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    rule = {**_rule("r-3", {"kind": "cmp", "field": "t", "op": ">", "value": 1}), "ir_version": 3}
    del rule["output"]  # format 3 has none
    path = _database(tmp_path, rule)
    code, out = run([str(path), "--json"], capsys)
    assert code == 0 and json.loads(out) == {name: [] for name in SECTIONS}
    code, out = run([str(path)], capsys)
    assert code == 0 and "nothing" in out.lower()


def test_the_human_report_names_each_section_with_its_count_and_fix(
    store: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out = run([str(store)], capsys)
    assert code == 1
    assert "broken (1)" in out and "r-text: invalid_literal" in out
    assert "regex_meaning (1)" in out and "windows_every_event (3)" in out
    assert out.count("Fix:") == 5  # one for each section that lists something
    assert "bare_tokens" not in out  # an empty section is not shown


@pytest.mark.parametrize("content", [b"", b"not a database", b"SQLite format 3\x00" + b"\x00" * 90])
def test_a_file_that_cannot_be_read_is_exit_2(
    content: bytes, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "file"
    path.write_bytes(content)
    code = cli.main(["upgrade-check", str(path)])
    assert code == 2 and "error:" in capsys.readouterr().err


def test_a_missing_file_is_exit_2(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["upgrade-check", str(tmp_path / "none.db")]) == 2
    assert not (tmp_path / "none.db").exists()


def test_check_file_is_the_report(store: Path) -> None:
    assert set(check_file(store, env={})) == SECTIONS


# ------------------------------------------------------------------------------ helpers
def _rule(rule_id: str, where: Any = None, *, pattern: Any = None) -> dict[str, Any]:
    event = {"kind": "event", "stream": "default", "alias": None, "where": where}
    return {
        "ir_version": 2, "id": rule_id, "name": f"name {rule_id}", "description": "",
        "severity": "info", "enabled": True, "tags": [], "pattern": pattern or event,
        "partition_by": [], "time_semantics": "processing", "allowed_lateness_ms": 0,
        "skip": "skip_past_last", "cooldown_ms": 0, "output": None,
    }  # fmt: skip


def _database(folder: Path, *rules: dict[str, Any]) -> Path:
    """A database of schema 2 with these rules, as 2.1 writes it."""
    path = folder / "made.db"
    conn = sqlite3.connect(path)
    conn.executescript(
        "CREATE TABLE schema_version (version INTEGER NOT NULL);"
        "INSERT INTO schema_version VALUES (2);"
        "CREATE TABLE rules (id TEXT PRIMARY KEY, name TEXT NOT NULL, rule_json TEXT NOT NULL,"
        " enabled INTEGER NOT NULL, tags_json TEXT NOT NULL, version INTEGER NOT NULL,"
        " created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL,"
        " deploy_status TEXT NOT NULL, deploy_error TEXT, generation INTEGER NOT NULL DEFAULT 1);"
        "CREATE TABLE rule_versions (rule_id TEXT NOT NULL, version INTEGER NOT NULL,"
        " rule_json TEXT NOT NULL, created_at_ms INTEGER NOT NULL, note TEXT NOT NULL,"
        " PRIMARY KEY (rule_id, version));"
    )
    for rule in rules:
        conn.execute(
            "INSERT INTO rules VALUES (?, ?, ?, 1, '[]', 1, 1, 1, 'deployed', NULL, 1)",
            (rule["id"], rule["name"], json.dumps(rule)),
        )
    conn.commit()
    conn.close()
    return path


def _record(key: list[str], value: Any) -> str:
    return json.dumps(
        {"key": json.dumps(key), "value": None if value is None else json.dumps(value)}
    )

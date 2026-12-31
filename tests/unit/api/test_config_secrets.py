"""Format 2 of the config topic: the secrets of webhooks are encrypted at rest (R18).

The key of the topic is named in ``["meta"]``; an instance with another key refuses to start and
writes nothing (Review Focus 4). The first instance of format 2 moves a topic of format 1 in one
transaction, and ``rotate-secret-key`` gives it another key in one transaction.
"""

from __future__ import annotations

import dataclasses
import json
import logging
import sys
import threading
import types
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from patternstudio.api import __main__ as cli
from patternstudio.api.config_reader import ConfigFollower
from patternstudio.api.config_records import (
    FORMAT,
    ConfigState,
    WebhookDefinition,
    encode_key,
    encode_value,
)
from patternstudio.api.config_repair import (
    StartRefused,
    check_settings,
    rotate_secret_key,
    settle_meta,
)
from patternstudio.api.config_writer import ConfigWriter, OutcomeUnknown, WriterUnavailable
from patternstudio.api.embedded import EmbeddedBackend
from patternstudio.api.errors import ApiError
from patternstudio.api.secret_box import SecretBox, key_id
from patternstudio.api.settings import Settings
from patternstudio.runtime.kafka import KAFKA_ERROR_CODES

from .fake_log import BOOTSTRAP, Entry, FakeLog, kafka_error
from .kafka_changes import (
    CONFIG,
    KEY,
    META,
    Cluster,
    Instance,
    follower_options,
    key_file,
    replica,
)

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "v2_1"
OTHER_KEY = bytes(range(100, 132))  # dummy keys of the tests
NEW_KEY = bytes(range(200, 232))
KID, OTHER_KID, NEW_KID = key_id(KEY), key_id(OTHER_KEY), key_id(NEW_KEY)
HEADER = "Bearer S3CRET-123"
SIGNING = "whsec_" + "Q" * 43
PATH = "/hooks/T0PSECRETPATH"


def hook(webhook_id: str = "wh_1", **kw: Any) -> WebhookDefinition:
    data: dict[str, Any] = {
        "id": webhook_id,
        "url": f"https://example.com{PATH}",
        "headers": {"Authorization": HEADER},
        "rule_ids": ("r1",),
        "description": "d",
        "created_at_ms": 5,
        "secret": SIGNING,
    }
    data.update(kw)
    return WebhookDefinition(**data)


@pytest.fixture
def cluster() -> Iterator[Cluster]:
    made = Cluster()
    yield made
    made.close()


def raw_records(log: FakeLog) -> list[bytes]:
    """Keys and values of every record ever written into the config topic, aborted ones too."""
    entries = log.topics[CONFIG].logs[0]
    return [part for e in entries for part in (e.key, e.value) if part is not None]


def entries(log: FakeLog) -> list[Entry]:
    return list(log.topics[CONFIG].logs[0])


def newest(log: FakeLog) -> dict[bytes, Any]:
    """The newest committed value of each key, as JSON."""
    found = {k: v for k, v in log.committed(CONFIG) if k is not None}
    return {k: None if v is None else json.loads(v) for k, v in found.items()}


def sealed_kids(log: FakeLog) -> set[str]:
    values = newest(log).values()
    return {v["sealed"]["kid"] for v in values if v is not None and "sealed" in v}


def add(instance: Instance, definition: WebhookDefinition) -> None:
    instance.do(lambda change: change.webhooks.add(definition))


def format_1(log: FakeLog, *hooks: WebhookDefinition) -> None:
    """A config topic as 2.1 wrote it: ``["meta"]`` of format 1 and webhooks in plain text."""
    meta = dataclasses.replace(META, format=1, secret_key_id="")
    records = [(encode_key(("meta",)), encode_value(meta))]
    records += [(encode_key(("webhook", h.id)), encode_value(h)) for h in hooks]
    log.transaction(CONFIG, *records)


# --------------------------------------------------------------------------- what is stored
def test_dump_has_no_secret(cluster: Cluster) -> None:
    one = cluster.instance()
    settle_meta(one.writer, META, {})
    add(one, hook())
    add(one, hook("wh_2").rotated("whsec_" + "R" * 43, 1000))
    records = raw_records(cluster.log)
    assert records, "nothing was written"
    for secret in (b"S3CRET-123", SIGNING.encode(), b"Q" * 43, b"R" * 43, b"T0PSECRETPATH"):
        assert all(secret not in r for r in records)
    assert sealed_kids(cluster.log) == {KID}
    two = cluster.instance()  # another instance with the key reads them
    assert two.state.webhook("wh_1") == hook()
    assert two.state.webhook("wh_2") == hook("wh_2").rotated("whsec_" + "R" * 43, 1000)


def test_a_sealed_secret_moved_to_another_webhook_cannot_be_read(cluster: Cluster) -> None:
    one = cluster.instance()
    settle_meta(one.writer, META, {})
    add(one, hook())
    value = newest(cluster.log)[encode_key(("webhook", "wh_1"))]
    cluster.log.transaction(CONFIG, (encode_key(("webhook", "wh_9")), json.dumps(value).encode()))
    two = cluster.instance()
    assert two.state.webhook("wh_9") is None and ("webhook", "wh_9") in two.state.broken
    assert two.state.webhook("wh_1") == hook()


def test_a_state_without_the_key_cannot_read_a_sealed_webhook(
    cluster: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    one = cluster.instance()
    settle_meta(one.writer, META, {})
    add(one, hook())
    blind = cluster.instance(box=None)
    other = cluster.instance(box=SecretBox(OTHER_KEY))
    for state in (blind.state, other.state):
        assert state.webhooks() == [] and ("webhook", "wh_1") in state.broken
    assert "no secret key" in caplog.text and OTHER_KID in caplog.text and KID in caplog.text
    assert "S3CRET" not in caplog.text and "T0PSECRET" not in caplog.text


# --------------------------------------------------------------------------- format 1 to 2
def test_format_1_moves_in_one_transaction(cluster: Cluster) -> None:
    format_1(cluster.log, hook(), hook("wh_2", secret=None))
    before = len(entries(cluster.log))
    one = cluster.instance()
    assert one.state.meta is not None and one.state.meta.format == 1
    settle_meta(one.writer, META, {})
    moved = [
        e for e in entries(cluster.log)[before:] if e.marker is None and e.key != b'["barrier"]'
    ]
    assert {e.key for e in moved} == {
        b'["meta"]',
        encode_key(("webhook", "wh_1")),
        encode_key(("webhook", "wh_2")),
    }
    assert moved[0].key == b'["meta"]'  # a reader of format 1 stops before the first sealed one
    assert len({e.txn for e in moved}) == 1
    meta = newest(cluster.log)[b'["meta"]']
    assert (meta["format"], meta["secret_key_id"]) == (FORMAT, KID)
    assert sealed_kids(cluster.log) == {KID}
    assert all(b"S3CRET-123" not in (e.value or b"") for e in moved)
    two = cluster.instance()
    assert two.state.webhooks() == [hook(), hook("wh_2", secret=None)]
    again = len(entries(cluster.log))
    settle_meta(two.writer, META, {})  # the next start has nothing to move
    assert all(
        e.marker is not None or e.key == b'["barrier"]' for e in entries(cluster.log)[again:]
    )
    assert newest(cluster.log)[b'["meta"]'] == meta


def test_an_aborted_move_leaves_format_1(cluster: Cluster) -> None:
    format_1(cluster.log, hook())
    one = cluster.instance()
    lost = kafka_error(KAFKA_ERROR_CODES["_TIMED_OUT"], "_TIMED_OUT", abort=True)
    for _ in range(200):
        cluster.log.fail_at("commit", lost)
    with pytest.raises((WriterUnavailable, OutcomeUnknown)):  # no commit was done
        settle_meta(one.writer, META, {}, timeout_s=1.5)
    assert any(e.value and b'"sealed"' in e.value for e in entries(cluster.log))  # it was tried
    meta = newest(cluster.log)[b'["meta"]']
    assert meta["format"] == 1 and "secret_key_id" not in meta
    assert newest(cluster.log)[encode_key(("webhook", "wh_1"))]["headers"] == {
        "Authorization": HEADER
    }
    assert sealed_kids(cluster.log) == set()


def test_2_1_refuses_format_2() -> None:
    """The reader of the config topic of 2.1.0, as tag v2.1.0 has it."""
    source = (FIXTURES / "config_records_2_1_0.py.txt").read_text(encoding="utf-8")
    module = types.ModuleType("config_records_2_1_0")
    sys.modules[module.__name__] = module  # dataclasses look their module up
    try:
        exec(compile(source, "config_records_2_1_0.py", "exec"), module.__dict__)  # noqa: S102
        assert module.FORMAT == 1
        state = module.ConfigState()
        with pytest.raises(module.NewerFormatError, match="format 2"):
            state.apply(0, encode_key(("meta",)), encode_value(META))
        assert state.meta is None
    finally:
        del sys.modules[module.__name__]


# --------------------------------------------------------------------------- the key
def test_other_key_writes_nothing(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Review Focus 4: one of three instances starts with another key."""
    for _ in range(2):
        instance = cluster.instance()
        settle_meta(instance.writer, META, {})
    add(cluster.instances[0], hook())
    records_before = [(e.key, e.value, e.txn, e.marker) for e in entries(cluster.log)]
    other = dataclasses.replace(META, secret_key_id=OTHER_KID)
    made = replica(cluster.log, other, box=SecretBox(OTHER_KEY))
    monkeypatch.setattr(cli, "_configure_logging", lambda: None)
    monkeypatch.setattr(cli, "build_replica", lambda *_: made)
    monkeypatch.setattr(cli, "build_backend", lambda *_: EmbeddedBackend())
    monkeypatch.setattr(cli.signal, "signal", lambda *_: None)
    args = cli.build_parser().parse_args(["serve", *REPLICATED, "--port", "0"])
    exit_code = cli.serve(args, Settings(tokens=("t" * 32,)))
    err = caplog.text
    assert exit_code == 1 and KID in err and OTHER_KID in err and "cannot start" in err
    records_after = [(e.key, e.value, e.txn, e.marker) for e in entries(cluster.log)]
    assert records_after == records_before


def test_other_key_is_refused_by_the_check_of_the_settings(cluster: Cluster) -> None:
    one = cluster.instance()
    settle_meta(one.writer, META, {})
    other = cluster.instance(box=SecretBox(OTHER_KEY))
    with pytest.raises(StartRefused) as info:
        check_settings(CONFIG, other.state, dataclasses.replace(META, secret_key_id=OTHER_KID))
    assert KID in str(info.value) and OTHER_KID in str(info.value)
    blind = cluster.instance(box=None)
    with pytest.raises(StartRefused, match="holds the key none"):
        check_settings(CONFIG, blind.state, META)


def kids(log: FakeLog) -> dict[bytes, str]:
    """The key id of each sealed record, by record key."""
    values = newest(log).items()
    return {k: v["sealed"]["kid"] for k, v in values if v is not None and "sealed" in v}


def test_previous_key_accepted_during_rotation(cluster: Cluster) -> None:
    """Before ``rotate-secret-key`` an instance with the new key as its current one reads what the
    old key sealed, and seals with the key that ``["meta"]`` names: the old one. So instances that
    still hold only the old key read everything, during a rolling restart too."""
    one = cluster.instance()
    settle_meta(one.writer, META, {})
    add(one, hook())
    rotating = SecretBox(NEW_KEY, previous=KEY)
    two = cluster.instance(box=rotating)
    settle_meta(two.writer, dataclasses.replace(META, secret_key_id=NEW_KID), {})
    assert two.state.webhook("wh_1") == hook()
    add(two, hook("wh_2"))
    assert kids(cluster.log) == {
        encode_key(("webhook", "wh_1")): KID,
        encode_key(("webhook", "wh_2")): KID,
    }
    assert newest(cluster.log)[b'["meta"]']["secret_key_id"] == KID  # until the rotation
    assert one.reader.wait_for(cluster.log.end_of(CONFIG), 20)
    assert one.state.webhook("wh_2") == hook("wh_2")  # the old key alone reads it


@pytest.mark.parametrize("box", [SecretBox(OTHER_KEY), SecretBox(NEW_KEY, OTHER_KEY), None])
def test_a_write_without_the_key_of_the_topic_is_refused(
    cluster: Cluster, box: SecretBox | None, caplog: pytest.LogCaptureFixture
) -> None:
    one = cluster.instance()
    settle_meta(one.writer, META, {})
    add(one, hook())
    before = len(entries(cluster.log))
    other = cluster.instance(box=box)
    with pytest.raises(ApiError) as info:
        add(other, hook("wh_2"))
    assert info.value.status == 503
    [line] = [m for m in caplog.messages if "could not be made" in m]
    assert KID in line and "S3CRET" not in caplog.text
    assert all(kid in line for kid in box.key_ids()) if box is not None else "key none" in line
    assert all(
        e.marker is not None or e.key == b'["barrier"]' for e in entries(cluster.log)[before:]
    )
    assert one.state.webhook("wh_2") is None


def test_after_the_rotation_writes_are_sealed_with_the_new_key(
    cluster: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    one = cluster.instance()
    settle_meta(one.writer, META, {})
    add(one, hook())
    rotating = cluster.instance(box=SecretBox(NEW_KEY, previous=KEY))
    rotate_secret_key(rotating.writer, timeout_s=10)
    add(rotating, hook("wh_2"))
    assert set(kids(cluster.log).values()) == {NEW_KID}
    with pytest.raises(ApiError):  # an instance that was forgotten
        add(one, hook("wh_3"))
    assert f"seals the secrets of webhooks with the key {NEW_KID}" in caplog.text


def test_rotation_reseals_everything_in_one_transaction(cluster: Cluster) -> None:
    one = cluster.instance()
    settle_meta(one.writer, META, {})
    for n in range(3):
        add(one, hook(f"wh_{n}"))
    before = len(entries(cluster.log))
    rotating = cluster.instance(box=SecretBox(NEW_KEY, previous=KEY))
    done = rotate_secret_key(rotating.writer, timeout_s=10)
    assert (done.secret_key_id, done.webhooks, done.unreadable) == (NEW_KID, 3, [])
    written = [e for e in entries(cluster.log)[before:] if e.marker is None]
    assert len({e.txn for e in written}) == 1
    assert sealed_kids(cluster.log) == {NEW_KID}
    meta = newest(cluster.log)[b'["meta"]']
    assert meta["secret_key_id"] == NEW_KID
    after = cluster.instance(box=SecretBox(NEW_KEY))
    assert [h.id for h in after.state.webhooks()] == ["wh_0", "wh_1", "wh_2"]
    assert after.state.webhook("wh_1") == hook("wh_1")
    with pytest.raises(StartRefused, match=NEW_KID):  # the old key alone is not enough now
        check_settings(CONFIG, cluster.instance().state, META)


def test_rotation_with_a_key_that_does_not_open_writes_nothing(cluster: Cluster) -> None:
    one = cluster.instance()
    settle_meta(one.writer, META, {})
    add(one, hook())
    before = len(entries(cluster.log))
    wrong = cluster.instance(box=SecretBox(NEW_KEY, previous=OTHER_KEY))
    with pytest.raises(StartRefused) as info:
        rotate_secret_key(wrong.writer, timeout_s=5)
    assert KID in str(info.value)
    assert all(
        e.marker is not None or e.key == b'["barrier"]' for e in entries(cluster.log)[before:]
    )
    assert newest(cluster.log)[b'["meta"]']["secret_key_id"] == KID


def test_plain_webhooks_of_a_format_2_topic_are_sealed_at_the_start(
    cluster: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    """A webhook that an instance of 2.1 wrote after the move, before it saw the new format."""
    one = cluster.instance()
    settle_meta(one.writer, META, {})
    add(one, hook())
    cluster.log.transaction(CONFIG, (encode_key(("webhook", "wh_2")), encode_value(hook("wh_2"))))
    two = cluster.instance()
    assert two.state.plain_webhooks() == {"wh_2"}
    before = len(entries(cluster.log))
    settle_meta(two.writer, META, {})
    written = [e for e in entries(cluster.log)[before:] if e.marker is None]
    assert [e.key for e in written] == [b'["barrier"]', encode_key(("webhook", "wh_2"))]
    assert set(kids(cluster.log).values()) == {KID} and len(kids(cluster.log)) == 2
    assert "wh_2" in caplog.text and "S3CRET" not in caplog.text
    assert two.state.plain_webhooks() == frozenset()
    assert two.state.webhook("wh_2") == hook("wh_2")


def test_two_instances_that_start_together_move_the_topic_once(cluster: Cluster) -> None:
    format_1(cluster.log, hook(), hook("wh_2"))
    two = [cluster.instance(), cluster.instance()]
    failed: list[Exception] = []

    def settle(instance: Instance) -> None:
        try:
            settle_meta(instance.writer, META, {})
        except Exception as exc:  # noqa: BLE001 - looked at below
            failed.append(exc)

    threads = [threading.Thread(target=settle, args=(i,)) for i in two]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(60)
    assert not failed
    metas = [json.loads(v or b"") for k, v in cluster.log.committed(CONFIG) if k == b'["meta"]']
    assert [m["format"] for m in metas] == [1, FORMAT]
    sealed = [k for k, v in cluster.log.committed(CONFIG) if v is not None and b'"sealed"' in v]
    assert sorted(sealed) == [encode_key(("webhook", "wh_1")), encode_key(("webhook", "wh_2"))]


# --------------------------------------------------------------------------- the command line
REPLICATED = ["--bootstrap", "k:9092", "--config-topic", "cfg"]


def test_missing_key_refuses(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(cli, "serve", lambda *_: 0)
    monkeypatch.delenv("PATTERNSTUDIO_API_SECRET_KEY_FILE", raising=False)
    monkeypatch.delenv("PATTERNSTUDIO_API_DB", raising=False)
    with pytest.raises(SystemExit) as info:
        cli.main(["serve", *REPLICATED])
    assert info.value.code == cli.EXIT_USAGE
    assert "PATTERNSTUDIO_API_SECRET_KEY_FILE" in capsys.readouterr().err


@pytest.mark.parametrize("content", [b"short", b""])
def test_a_bad_key_file_exits_2_naming_it(
    content: bytes,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    path = tmp_path / "bad.key"
    path.write_bytes(content)
    monkeypatch.setattr(cli, "_configure_logging", lambda: None)
    args = cli.build_parser().parse_args(["serve", *REPLICATED])
    assert cli.serve(args, Settings(secret_key_file=str(path))) == cli.EXIT_USAGE
    err = capsys.readouterr().err
    assert "PATTERNSTUDIO_API_SECRET_KEY_FILE" in err and str(path) in err
    missing = str(tmp_path / "missing.key")
    assert cli.serve(args, Settings(secret_key_file=missing)) == cli.EXIT_USAGE
    assert missing in capsys.readouterr().err


def test_the_previous_key_flag_reaches_the_replica(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[Settings] = []
    monkeypatch.setattr(cli, "serve", lambda _, settings: seen.append(settings) or 0)
    monkeypatch.delenv("PATTERNSTUDIO_API_DB", raising=False)
    current, previous = key_file(tmp_path, NEW_KEY), key_file(tmp_path, KEY)
    monkeypatch.setenv("PATTERNSTUDIO_API_SECRET_KEY_FILE", current)
    monkeypatch.setenv("PATTERNSTUDIO_API_PREVIOUS_SECRET_KEY_FILE", str(tmp_path / "x.key"))
    assert cli.main(["serve", *REPLICATED, "--previous-secret-key-file", previous]) == 0
    assert seen[0].previous_secret_key_file == previous  # the flag wins over the variable
    connected: dict[str, Any] = {}
    monkeypatch.setattr(
        "patternstudio.api.replica.connect", lambda _, **kw: connected.update(kw) or "made"
    )
    args = cli.build_parser().parse_args(["serve", *REPLICATED])
    assert cli.build_replica(args, seen[0]) == "made"
    assert connected["box"].key_ids() == (NEW_KID, KID)


@pytest.fixture
def on_the_log(cluster: Cluster, monkeypatch: pytest.MonkeyPatch) -> Cluster:
    """``rotate-secret-key`` talks to the fake log."""

    def follower(bootstrap: str, topic: str, state: ConfigState, **_: Any) -> ConfigFollower:
        return ConfigFollower(BOOTSTRAP, topic, state, **follower_options(cluster.log))

    def writer(*args: Any, **_: Any) -> ConfigWriter:
        return ConfigWriter(*args, producer_factory=cluster.log.producer)

    monkeypatch.setattr("patternstudio.api.config_reader.ConfigFollower", follower)
    monkeypatch.setattr("patternstudio.api.config_writer.ConfigWriter", writer)
    monkeypatch.setattr(cli, "_configure_logging", lambda: None)
    monkeypatch.delenv("PATTERNSTUDIO_API_PREVIOUS_SECRET_KEY_FILE", raising=False)
    return cluster


@pytest.mark.parametrize("layout", ["old in the key variable", "old in the previous variable"])
def test_the_rotation_command(
    on_the_log: Cluster,
    layout: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    one = on_the_log.instance()
    settle_meta(one.writer, META, {})
    add(one, hook())
    old, new = key_file(tmp_path, KEY), key_file(tmp_path, NEW_KEY)
    if layout == "old in the key variable":
        monkeypatch.setenv("PATTERNSTUDIO_API_SECRET_KEY_FILE", old)
    else:  # as the instances run during the rotation
        monkeypatch.setenv("PATTERNSTUDIO_API_SECRET_KEY_FILE", new)
        monkeypatch.setenv("PATTERNSTUDIO_API_PREVIOUS_SECRET_KEY_FILE", old)
    argv = ["rotate-secret-key", "--bootstrap", BOOTSTRAP, "--config-topic", CONFIG, "--new", new]
    with caplog.at_level(logging.INFO):
        assert cli.main(argv) == cli.EXIT_OK
    assert sealed_kids(on_the_log.log) == {NEW_KID}
    assert newest(on_the_log.log)[b'["meta"]']["secret_key_id"] == NEW_KID
    assert NEW_KID in caplog.text and "1 webhooks" in caplog.text


def test_the_rotation_command_without_the_old_key_writes_nothing(
    on_the_log: Cluster,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    one = on_the_log.instance()
    settle_meta(one.writer, META, {})
    new = key_file(tmp_path, NEW_KEY)
    argv = ["rotate-secret-key", "--bootstrap", BOOTSTRAP, "--config-topic", CONFIG, "--new", new]
    monkeypatch.delenv("PATTERNSTUDIO_API_SECRET_KEY_FILE", raising=False)
    with pytest.raises(SystemExit) as info:
        cli.main(argv)
    assert info.value.code == cli.EXIT_USAGE
    assert "PATTERNSTUDIO_API_SECRET_KEY_FILE" in capsys.readouterr().err
    monkeypatch.setenv("PATTERNSTUDIO_API_SECRET_KEY_FILE", new)  # the new one only
    assert cli.main(argv) == cli.EXIT_USAGE
    assert "the old key is needed" in capsys.readouterr().err
    before = len(entries(on_the_log.log))
    monkeypatch.setenv("PATTERNSTUDIO_API_SECRET_KEY_FILE", key_file(tmp_path, OTHER_KEY))
    assert cli.main(argv) == cli.EXIT_FAILURE  # neither key is that of the topic
    assert KID in caplog.text and "was not changed" in caplog.text
    assert all(
        e.marker is not None or e.key == b'["barrier"]' for e in entries(on_the_log.log)[before:]
    )

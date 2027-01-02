"""The API signs every record of the rules topic (R19), and the start that the operator asks for
in the upgrade (``PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once``) signs the rules that 2.1 wrote, as
``ir_version`` 3."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator
from pathlib import Path

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from patternstudio.api.__main__ import rule_signer
from patternstudio.api.config_repair import SettingRefused
from patternstudio.api.settings import Settings
from patternstudio.runtime.rule_signing import (
    HEADER,
    RuleSigner,
    SignatureInvalid,
    public_key_id,
    verify_record,
)

from .fake_kafka import Cluster as KafkaCluster
from .fake_log import Entry
from .kafka_changes import RULES, Cluster, replica
from .live_rules import rule, threshold
from .test_format_3_api import ENABLED, records
from .test_kafka_backend import mk

KEY = Ed25519PrivateKey.generate()
SIGNER = RuleSigner(KEY)
ONCE = RuleSigner(KEY, sign_unsigned=True)  # step 3 of the upgrade from 2.1
PUBLIC = {public_key_id(KEY.public_key()): KEY.public_key()}


def _newest(cluster: Cluster) -> dict[str, Entry]:
    """The newest committed record of each rule, with its headers."""
    log = cluster.log.topics[RULES].logs[0]
    found = {}
    for _, entry in cluster.log.committed_entries(log):
        if entry.key is not None:
            found[entry.key.decode()] = entry
    return found


def _signed(rule_id: str, entry: Entry) -> bool:
    headers = [value for name, value in entry.headers or () if name == HEADER]
    try:
        verify_record(PUBLIC, RULES, rule_id.encode(), entry.value, (headers or [None])[0])
    except SignatureInvalid:
        return False
    return True


@pytest.fixture
def cluster_2_1() -> Iterator[Cluster]:
    """The config topic and the rules topic as the replicated API of 2.1 left them."""
    made = Cluster()
    for topic, name in (("cfg", "config_records.jsonl"), (RULES, "rules_topic.jsonl")):
        log = made.log.topics[topic].logs[0]
        for offset, key, value in records(name):
            while len(log) < offset:
                made.log._append(topic, 0, Entry(None, None, gone=True))
            assert made.log.append(topic, key, value) == offset
    yield made
    made.close()


def test_head_rules_republished_signed(
    cluster_2_1: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    before = _newest(cluster_2_1)
    assert not any(_signed(r, e) for r, e in before.items())
    with caplog.at_level(logging.WARNING, logger="patternstudio.api"):
        first = replica(cluster_2_1.log, signer=ONCE)
        first.start()
        heads = set(first.state.rule_stamps())
        first.stop()
    after = _newest(cluster_2_1)
    assert ENABLED < heads <= set(after)
    for rule_id in heads:
        entry = after[rule_id]
        assert _signed(rule_id, entry), rule_id
        if entry.value is None:
            assert rule_id == "r-off"
        elif (
            rule_id != "r-text"
        ):  # refused by 3.0: written as it is stored, for the workers to refuse
            assert json.loads(entry.value)["ir_version"] == 3, rule_id
    assert "not signed with the key" in caplog.text
    assert "did not come through the config topic" not in caplog.text
    # the last word of the signing, which step 3 of the guide waits for
    done = "are signed: start this instance again without PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED"
    assert caplog.text.index("did not hold every rule") < caplog.text.index(done)
    # the next start finds every rule signed, and writes nothing
    end = cluster_2_1.log.end_of(RULES)
    _start(cluster_2_1, SIGNER)
    assert cluster_2_1.log.end_of(RULES) == end
    # one with the setting left on does not start (exit code 2), and writes nothing
    _refused(cluster_2_1)
    assert cluster_2_1.log.end_of(RULES) == end


def _refused(cluster: Cluster) -> None:
    made = replica(cluster.log, signer=ONCE)
    try:
        with pytest.raises(SettingRefused, match="remove the setting"):
            made.start()
        assert made.refused_setting
    finally:
        made.stop()


def test_without_the_setting_the_rules_of_2_1_are_not_signed(
    cluster_2_1: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    """Nothing but the operator says that this is the upgrade from 2.1: without the setting, no rule
    that only the config topic vouches for is signed, and the error names the setting."""
    with caplog.at_level(logging.ERROR, logger="patternstudio.api"):
        _start(cluster_2_1, SIGNER)
    after = _newest(cluster_2_1)
    assert not any(_signed(r, e) for r, e in after.items() if e.value is not None)
    assert "PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once" in caplog.text


def _start(cluster: Cluster, signer: RuleSigner | None) -> set[str]:
    """One start of an instance; the ids of its rules."""
    made = replica(cluster.log, signer=signer)
    made.start()
    heads = set(made.state.rule_stamps())
    made.stop()
    return heads


def test_a_rule_written_without_the_key_is_not_signed_later(
    cluster_2_1: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    """Whoever holds the Kafka password of the APIs but not the key writes a rule into both topics,
    as an API without the key would: the next start of an API does not sign it (security review
    of 3.0, I1), and names it in an error."""
    _start(cluster_2_1, ONCE)  # the upgrade from 2.1: signs every rule once
    intruder = cluster_2_1.instance()
    intruder.do(lambda change: change.rules.create(rule(threshold("evil"))))
    intruder.do(lambda change: change.rules.replace(rule(threshold("r-seq"))))
    end = cluster_2_1.log.end_of(RULES)
    with caplog.at_level(logging.WARNING, logger="patternstudio.api"):
        _start(cluster_2_1, SIGNER)
    after = _newest(cluster_2_1)
    assert not _signed("evil", after["evil"]) and not _signed("r-seq", after["r-seq"])
    assert cluster_2_1.log.end_of(RULES) == end
    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert any("evil" in m and "r-seq" in m for m in errors), errors


def test_unsigned_copies_of_every_rule_do_not_make_a_start_sign_them(
    cluster_2_1: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    """The intruder of the test before also writes an unsigned copy of the newest record of every
    other rule, so that no newest record is signed, as after the upgrade from 2.1: a start still
    signs nothing that no trusted key signed (final review of 3.0, the bypass of I1); and one with
    the setting of the upgrade left on does not start, as older records are signed."""
    _start(cluster_2_1, ONCE)
    intruder = cluster_2_1.instance()
    intruder.do(lambda change: change.rules.create(rule(threshold("evil"))))
    for rule_id, entry in _newest(cluster_2_1).items():
        if rule_id != "evil":
            cluster_2_1.log.append(RULES, rule_id.encode(), entry.value)
    with caplog.at_level(logging.WARNING, logger="patternstudio.api"):
        _start(cluster_2_1, SIGNER)
    assert not _signed("evil", _newest(cluster_2_1)["evil"])
    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert any("evil" in m for m in errors), errors
    _refused(cluster_2_1)
    assert not _signed("evil", _newest(cluster_2_1)["evil"])


def test_a_new_cluster_needs_no_setting(caplog: pytest.LogCaptureFixture) -> None:
    """Each rule is signed when it is created; a start finds nothing to sign or to refuse."""
    cluster = Cluster()
    try:
        _start(cluster, SIGNER)
        cluster.instance(signer=SIGNER).do(lambda change: change.rules.create(rule(threshold("a"))))
        end = cluster.log.end_of(RULES)
        with caplog.at_level(logging.WARNING, logger="patternstudio.api"):
            assert _start(cluster, SIGNER) == {"a"}
        assert cluster.log.end_of(RULES) == end and _signed("a", _newest(cluster)["a"])
        assert not [r for r in caplog.records if r.levelno >= logging.ERROR]
    finally:
        cluster.close()


def test_a_foreign_record_of_a_rule_written_without_the_key_is_not_replaced_signed(
    cluster_2_1: Cluster,
) -> None:
    """The same, with another record of the rule after the one that the config topic names."""
    _start(cluster_2_1, ONCE)
    intruder = cluster_2_1.instance()
    intruder.do(lambda change: change.rules.create(rule(threshold("evil"))))
    cluster_2_1.log.append(RULES, b"evil", json.dumps(threshold("evil")).encode())
    end = cluster_2_1.log.end_of(RULES)
    _start(cluster_2_1, SIGNER)
    assert cluster_2_1.log.end_of(RULES) == end
    assert not _signed("evil", _newest(cluster_2_1)["evil"])


def test_a_new_key_without_the_old_public_key_signs_nothing(
    cluster_2_1: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    _start(cluster_2_1, ONCE)
    end = cluster_2_1.log.end_of(RULES)
    with caplog.at_level(logging.ERROR, logger="patternstudio.api"):
        _start(cluster_2_1, RuleSigner(Ed25519PrivateKey.generate()))
    log = cluster_2_1.log.topics[RULES].logs[0]
    written = [e for at, e in cluster_2_1.log.committed_entries(log) if at >= end and e.key]
    assert all(e.value is None for e in written)  # only tombstones: they stop rules, if anything
    assert "PATTERNSTUDIO_API_RULES_PREVIOUS_PUBLIC_KEY_FILE" in caplog.text


def test_a_new_key_signs_the_rules_again(cluster_2_1: Cluster) -> None:
    first = replica(cluster_2_1.log, signer=ONCE)
    first.start()
    first.stop()
    end = cluster_2_1.log.end_of(RULES)
    other = RuleSigner(Ed25519PrivateKey.generate(), trusted=[KEY.public_key()])
    second = replica(cluster_2_1.log, signer=other)
    second.start()
    heads = set(second.state.rule_stamps())
    second.stop()
    assert cluster_2_1.log.end_of(RULES) > end
    after = _newest(cluster_2_1)
    for rule_id in heads:
        [header] = [v for name, v in after[rule_id].headers or () if name == HEADER]
        assert other.signed(RULES, rule_id.encode(), after[rule_id].value, header), rule_id


def test_without_a_key_nothing_is_signed_or_written_again(cluster_2_1: Cluster) -> None:
    end = cluster_2_1.log.end_of(RULES)
    made = replica(cluster_2_1.log)
    made.start()
    made.stop()
    assert cluster_2_1.log.end_of(RULES) == end


def test_a_change_is_signed(cluster_2_1: Cluster) -> None:
    one = cluster_2_1.instance(signer=SIGNER)
    one.do(lambda change: change.rules.create(rule(threshold("new"))))
    one.do(lambda change: change.rules.delete("new"))
    log = cluster_2_1.log.topics[RULES].logs[0]
    written = [e for _, e in cluster_2_1.log.committed_entries(log) if e.key == b"new"]
    assert [e.value is None for e in written] == [False, True]
    assert all(_signed("new", e) for e in written)


def test_the_backend_of_a_database_signs_rules_and_tombstones() -> None:
    cluster = KafkaCluster()
    backend = mk(cluster, signer=SIGNER)
    backend.apply_rule(rule(threshold("hot")))
    backend.remove_rule("hot")
    assert [(key, value is None) for _, key, value in cluster.sent] == [
        (b"hot", False),
        (b"hot", True),
    ]
    for (topic, key, value), headers in zip(cluster.sent, cluster.headers, strict=True):
        [header] = [v for name, v in headers if name == HEADER]
        verify_record(PUBLIC, topic, key, value, header)


def _key_file(path: Path, mode: int = 0o600) -> str:
    path.write_bytes(
        KEY.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    path.chmod(mode)
    return str(path)


def test_the_signing_key_of_the_settings(tmp_path: Path) -> None:
    assert rule_signer(Settings()) is None
    file = _key_file(tmp_path / "rules-signing.key")
    settings = Settings.from_env({"PATTERNSTUDIO_API_RULES_SIGNING_KEY_FILE": file})
    signer = rule_signer(settings)
    assert signer is not None and signer.key_id == SIGNER.key_id
    public = tmp_path / "rules-signing.pub"
    public.write_bytes(
        KEY.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )
    )
    with pytest.raises(ValueError, match="PATTERNSTUDIO_API_RULES_SIGNING_KEY_FILE") as caught:
        rule_signer(Settings(rules_signing_key_file=str(public)))
    assert "holds no private key" in str(caught.value) and "BEGIN" not in str(caught.value)
    # the public key of the pair before, for a new pair: its records are signed again
    old = Ed25519PrivateKey.generate()
    record = (RULES, b"r", b"{}")
    header = RuleSigner(old).headers(*record)[0][1]
    assert not signer.verified(*record, header)
    previous = tmp_path / "rules-signing.old.pub"
    previous.write_bytes(
        old.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )
    )
    variable = "PATTERNSTUDIO_API_RULES_PREVIOUS_PUBLIC_KEY_FILE"
    env = {"PATTERNSTUDIO_API_RULES_SIGNING_KEY_FILE": file, variable: str(previous)}
    both = rule_signer(Settings.from_env(env))
    assert both is not None and both.key_id == SIGNER.key_id
    assert both.verified(*record, header) and not both.signed(*record, header)
    with pytest.raises(ValueError, match=variable):
        rule_signer(Settings.from_env(env | {variable: file}))  # a private key
    with pytest.raises(ValueError, match=variable):
        rule_signer(Settings.from_env({variable: str(previous)}))  # without a key to sign


def test_the_setting_that_signs_unsigned_rules_once(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    variable = "PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED"
    file = _key_file(tmp_path / "rules-signing.key")
    key = {"PATTERNSTUDIO_API_RULES_SIGNING_KEY_FILE": file}
    plain = rule_signer(Settings.from_env(key))
    assert plain is not None and not plain.sign_unsigned
    with caplog.at_level(logging.WARNING, logger="patternstudio.api"):
        once = rule_signer(Settings.from_env(key | {variable: "once"}))
    assert once is not None and once.sign_unsigned
    assert "Remove the setting after this start" in caplog.text
    for wrong in ("true", "1", "yes"):  # a switch that reads as "on" is easy to leave on
        with pytest.raises(ValueError, match=variable):
            Settings.from_env(key | {variable: wrong})
    with pytest.raises(ValueError, match=variable):
        rule_signer(Settings.from_env({variable: "once"}))  # without a key to sign

"""The API signs every record of the rules topic (R19), and its first start signs the rules that
2.1 wrote, as ``ir_version`` 3."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator
from pathlib import Path

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from patternstudio.api.__main__ import rule_signer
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
        first = replica(cluster_2_1.log, signer=SIGNER)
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
    # the next start finds every rule signed, and writes nothing
    end = cluster_2_1.log.end_of(RULES)
    again = replica(cluster_2_1.log, signer=SIGNER)
    again.start()
    again.stop()
    assert cluster_2_1.log.end_of(RULES) == end


def test_a_new_key_signs_the_rules_again(cluster_2_1: Cluster) -> None:
    first = replica(cluster_2_1.log, signer=SIGNER)
    first.start()
    first.stop()
    end = cluster_2_1.log.end_of(RULES)
    other = RuleSigner(Ed25519PrivateKey.generate())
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

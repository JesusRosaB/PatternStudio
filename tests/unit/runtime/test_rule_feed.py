"""The rule feed of the workers reads format 3 and upgrades 2 (R4); a record whose upgraded rule
equals the active one keeps the rule's open state (R37)."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey

from patternstudio.engine.engine import Engine
from patternstudio.ir import Rule
from patternstudio.runtime import (
    ManualClock,
    MemoryBroker,
    MemorySink,
    MemorySnapshotStore,
    Worker,
    WorkerConfig,
)
from patternstudio.runtime.contracts import RuleUpdate
from patternstudio.runtime.kafka import INVALID_RULE_REASONS, KafkaRuleFeed
from patternstudio.runtime.metrics import Metrics
from patternstudio.runtime.partition import PartitionRuntime
from patternstudio.runtime.rule_signing import HEADER, public_key_id, sign_record

from .fakes import FakeCluster, FakeConsumer

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "v2_1"


def _feed(cluster: FakeCluster, keys: tuple[Ed25519PublicKey, ...] = ()) -> KafkaRuleFeed:
    def factory(conf: dict[str, Any]) -> FakeConsumer:
        return FakeConsumer(conf, cluster)

    return KafkaRuleFeed("broker:9092", "rules", consumer_factory=factory, public_keys=keys)


def _doc(version: int | None, value: Any = 1, rule_id: str = "r1") -> dict[str, Any]:
    doc: dict[str, Any] = {
        "id": rule_id,
        "name": rule_id,
        "pattern": {
            "kind": "event",
            "where": {"kind": "cmp", "field": "t", "op": ">", "value": value},
        },
    }
    if version is not None:
        doc["ir_version"] = version
    if version == 2:
        doc["output"] = None  # as 2.1 wrote it
    return doc


def _bytes(doc: dict[str, Any]) -> bytes:
    return json.dumps(doc).encode()


V1 = {  # a rule of 1.x: it never had ``ir_version``
    "id": "r1",
    "name": "x",
    "pattern": {"type": "AND", "conditions": [{"field": "t", "operator": ">", "value": 1}]},
}

RECORDS = [
    pytest.param(_bytes(_doc(3, 2)), None, id="format-3"),
    pytest.param(_bytes(_doc(2, 2)), None, id="format-2"),
    pytest.param(_bytes(_doc(None, 2)), "no_ir_version", id="no-ir-version"),
    pytest.param(_bytes(V1), "no_ir_version", id="v1"),
    pytest.param(_bytes({**V1, "ir_version": 1}), "unknown_rule_format", id="v1-ir-version-1"),
    pytest.param(_bytes(_doc(4, 2)), "unknown_rule_format", id="format-4"),
    pytest.param(_bytes(_doc(3, 2) | {"ir_version": None}), "unknown_rule_format", id="null"),
    pytest.param(b"{", "not_json", id="not-json"),
    pytest.param(b"\xff", "not_json", id="not-utf8"),
    pytest.param(_bytes(_doc(2, "80")), "invalid_literal", id="text-literal"),
    pytest.param(_bytes(_doc(3, 2) | {"ir_version": 3, "pattern": {}}), "invalid_rule", id="bad"),
    pytest.param(b"[1]", "invalid_rule", id="not-an-object"),
    pytest.param(_bytes(_doc(3, 2, rule_id="other")), "invalid_rule", id="other-id"),
]


def _invalid(worker: Worker) -> dict[str, int]:
    found: dict[str, int] = {}
    for name, value in Metrics.from_worker(worker).snapshot().items():
        if name.startswith("rule_records_invalid{"):
            found[name.split('"')[1]] = int(value)
    return found


@pytest.mark.parametrize("value, reason", RECORDS)
def test_rule_records(value: bytes, reason: str | None, caplog: pytest.LogCaptureFixture) -> None:
    cluster = FakeCluster()
    cluster.produce("rules", 0, b"r1", _bytes(_doc(3, 1)))
    for n in range(1, 7):
        cluster.produce("rules", 0, f"f{n}".encode(), _bytes(_doc(3, rule_id=f"f{n}")))
    broker = MemoryBroker()
    worker = Worker(
        broker.join("g", "w1"),
        _feed(cluster),
        MemorySink(),
        MemorySnapshotStore(),
        ManualClock(),
        WorkerConfig(topics={"t": "default"}),
    )
    worker.step()
    old = worker.rules["r1"]
    assert _invalid(worker) == dict.fromkeys(INVALID_RULE_REASONS, 0)
    assert cluster.produce("rules", 0, b"r1", value) == 7
    with caplog.at_level(logging.WARNING, logger="patternstudio.runtime.kafka"):
        worker.step()
    invalid = _invalid(worker)
    assert set(invalid) == set(INVALID_RULE_REASONS)
    assert {r: n for r, n in invalid.items() if n} == ({reason: 1} if reason else {})
    rule = worker.rules["r1"]
    if reason:
        assert rule is old
        assert f"rule record invalid: rule=r1 offset=7 reason={reason}" in caplog.text
    else:
        assert rule is not old and rule.ir_version == 3
        assert rule.model_dump(mode="json")["pattern"]["where"]["value"] == 2
        assert "rule record invalid" not in caplog.text
    exported = Metrics.from_worker(worker).render_prometheus()
    line = 'patternstudio_rule_records_invalid_total{reason="no_ir_version"}'
    assert f"{line} {invalid['no_ir_version']}" in exported


def test_records_of_2_1_are_read_and_the_text_literal_is_counted() -> None:
    """The rules topic as the API of 2.1 left it (fixture of Task 8)."""
    cluster = FakeCluster()
    lines = [json.loads(line) for line in (FIXTURES / "rules_topic.jsonl").read_text().splitlines()]
    for line in lines:
        while len(cluster.logs.get(("rules", 0), [])) < line["offset"]:
            cluster.produce("rules", 0, b"gap", None)  # a marker of a transaction takes an offset
        value = None if line["value"] is None else line["value"].encode()
        assert cluster.produce("rules", 0, line["key"].encode(), value) == line["offset"]
    feed = _feed(cluster)
    updates = feed.poll()
    upserts = {u.rule_id: u.rule for u in updates if u.rule is not None}
    assert "r-text" not in upserts and len(upserts) >= 10
    assert {rule.ir_version for rule in upserts.values()} == {3}
    assert {r: n for r, n in feed.invalid_reasons.items() if n} == {"invalid_literal": 1}


SLIDING: dict[str, Any] = {
    "kind": "window",
    "where": {"kind": "cmp", "field": "t", "op": "==", "value": "C"},
    "window": {"type": "sliding", "size_ms": 600_000},
    "field": "n",
    "agg": "count",
    "op": ">=",
    "value": 4,
}


def _window_doc(version: int, **pattern: Any) -> dict[str, Any]:
    doc: dict[str, Any] = {
        "ir_version": version,
        "id": "w",
        "name": "w",
        "partition_by": ["k"],
        "pattern": {**SLIDING, **pattern},
    }
    if version == 2:
        doc["output"] = None
    return doc


def _two_records(first: dict[str, Any], second: bytes) -> tuple[Rule, Rule]:
    """The rules that the feed reads from two records of rule ``w``."""
    cluster = FakeCluster()
    cluster.produce("rules", 0, b"w", _bytes(first))
    cluster.produce("rules", 0, b"w", second)
    rules = [u.rule for u in _feed(cluster).poll()]
    assert len(rules) == 2 and rules[0] is not None and rules[1] is not None
    return rules[0], rules[1]


def _three_events(engine: Engine) -> None:
    for n in range(3):
        assert engine.on_event({"t": "C", "k": "a", "n": n}, 1000 + n) == []


def test_equal_upgraded_content_keeps_open_state() -> None:
    """Review Focus 5: a 2 document is active, the same rule comes as 3 with another key order
    (and the defaults of 3 written out)."""
    three = json.loads(Rule.model_validate(_window_doc(3)).model_dump_json())
    reordered = dict(reversed(list(three.items())))
    reordered["pattern"] = dict(reversed(list(three["pattern"].items())))
    second = json.dumps(reordered).encode()
    assert second != _bytes(_window_doc(2))
    active, again = _two_records(_window_doc(2), second)
    engine = Engine()
    assert engine.add_rule(active) == "added"
    _three_events(engine)
    assert engine.add_rule(again) == "kept"
    (alert,) = engine.on_event({"t": "C", "k": "a", "n": 3}, 1003)
    assert alert.details["count"] == 4


def test_changed_content_drops_state() -> None:
    active, changed = _two_records(_window_doc(2), _bytes(_window_doc(3, value=5)))
    engine = Engine()
    assert engine.add_rule(active) == "added"
    _three_events(engine)
    assert engine.add_rule(changed) == "replaced"
    assert engine.on_event({"t": "C", "k": "a", "n": 3}, 1003) == []


def test_an_equal_rule_that_differs_as_json_is_not_kept() -> None:
    """``1``, ``1.0`` and ``true`` are equal in Python, not as rules."""
    engine = Engine()
    one = Rule.model_validate(_doc(3, 1) | {"pattern": {"kind": "event", "where": {
        "kind": "cmp", "field": "t", "op": "==", "value": 1}}})  # fmt: skip
    true = one.model_copy(deep=True)
    true.pattern.where.value = True  # type: ignore[union-attr]
    assert engine.add_rule(one) == "added"
    assert engine.add_rule(true) == "replaced"


def test_a_newer_rule_that_changes_1_to_true_replaces_it_on_a_partition() -> None:
    """As dicts, ``{"value": 1}`` and ``{"value": True}`` are equal; as rules they are not."""
    doc = _window_doc(3, where={"kind": "cmp", "field": "t", "op": "==", "value": 1})
    one = Rule.model_validate(doc)
    true = Rule.model_validate(json.loads(json.dumps(doc).replace('"value": 1}', '"value": true}')))
    assert true.model_dump(mode="json")["pattern"]["where"]["value"] is True
    rt = PartitionRuntime("t", 0, {"w": one}, None, versions={"w": 0})
    rt.engine.on_event({"t": 1, "k": "a", "n": 0}, 1000)
    assert rt.engine.state_size() == 1
    rt.apply_rule(RuleUpdate("w", true, 1))
    assert rt.rules_version == {"w": 1}
    assert rt.engine.state_size() == 0
    active = rt.engine.snapshot()["rules"]
    assert [r["pattern"]["where"]["value"] for r in active] == [True]


# --------------------------------------------------------------------------- signatures (R19)
API_KEY = Ed25519PrivateKey.generate()
NEXT_KEY = Ed25519PrivateKey.generate()
STRANGER = Ed25519PrivateKey.generate()


def _signed(
    key: Ed25519PrivateKey, rule_key: bytes, value: bytes | None, topic: str = "rules"
) -> list[tuple[str, bytes | None]]:
    return [(HEADER, sign_record(key, topic, rule_key, value))]


def _signed_worker(
    cluster: FakeCluster, keys: tuple[Ed25519PrivateKey, ...] = (API_KEY,)
) -> Worker:
    feed = _feed(cluster, tuple(key.public_key() for key in keys))
    return Worker(
        MemoryBroker().join("g", "w1"),
        feed,
        MemorySink(),
        MemorySnapshotStore(),
        ManualClock(),
        WorkerConfig(topics={"t": "default"}),
    )


def _first(cluster: FakeCluster, key: Ed25519PrivateKey = API_KEY) -> None:
    value = _bytes(_doc(3, 1))
    cluster.produce("rules", 0, b"r1", value, headers=_signed(key, b"r1", value))


def test_a_key_read_from_the_topic_cannot_write_log_lines(caplog: pytest.LogCaptureFixture) -> None:
    """Whoever writes the topic does not choose what the log of a worker says."""
    cluster = FakeCluster()
    _first(cluster)
    worker = _signed_worker(cluster)
    worker.step()
    forged = b"r2\nrule record invalid: rule=r1 offset=0 reason=forged"
    cluster.produce("rules", 0, forged, _bytes(_doc(3, 1)), headers=None)
    with caplog.at_level(logging.WARNING, logger="patternstudio.runtime.kafka"):
        worker.step()
    assert _invalid(worker)["signature"] == 1
    assert all("\n" not in record.getMessage() for record in caplog.records)


def test_signed_record_is_accepted() -> None:
    cluster = FakeCluster()
    _first(cluster)
    worker = _signed_worker(cluster)
    worker.step()
    assert "r1" in worker.rules
    assert not any(_invalid(worker).values())


def test_rotation_with_two_keys() -> None:
    """The workers get the new public key beside the old one; then the API signs with the new."""
    cluster = FakeCluster()
    _first(cluster, API_KEY)
    value = _bytes(_doc(3, 2, rule_id="r2"))
    cluster.produce("rules", 0, b"r2", value, headers=_signed(NEXT_KEY, b"r2", value))
    worker = _signed_worker(cluster, (API_KEY, NEXT_KEY))
    worker.step()
    assert set(worker.rules) == {"r1", "r2"}
    only_old = _signed_worker(cluster, (API_KEY,))
    only_old.step()
    assert set(only_old.rules) == {"r1"} and _invalid(only_old)["signature"] == 1


def _changed(change: str) -> tuple[bytes, list[tuple[str, bytes | None]] | None]:
    value = _bytes(_doc(3, 5))
    if change == "value byte":
        return value.replace(b"5", b"6"), _signed(API_KEY, b"r1", value)
    if change == "key":
        return value, _signed(API_KEY, b"r2", value)
    if change == "topic":
        return value, _signed(API_KEY, b"r1", value, topic="other")
    if change == "no header":
        return value, None
    return value, _signed(STRANGER, b"r1", value)


@pytest.mark.parametrize("change", ["value byte", "key", "topic", "no header", "other key"])
def test_refused(change: str, caplog: pytest.LogCaptureFixture) -> None:
    cluster = FakeCluster()
    _first(cluster)
    worker = _signed_worker(cluster)
    worker.step()
    old = worker.rules["r1"]
    value, headers = _changed(change)
    assert cluster.produce("rules", 0, b"r1", value, headers=headers) == 1
    with caplog.at_level(logging.WARNING, logger="patternstudio.runtime.kafka"):
        worker.step()
    invalid = _invalid(worker)
    assert invalid["signature"] == 1 and sum(invalid.values()) == 1
    assert worker.rules["r1"] is old
    assert "rule record invalid: rule=r1 offset=1 reason=signature" in caplog.text
    if headers:  # the log names the key id, never the signature
        signature = headers[0][1] or b""
        assert signature.rpartition(b":")[2].decode() not in caplog.text


def test_unsigned_tombstone_does_not_remove() -> None:
    cluster = FakeCluster()
    _first(cluster)
    worker = _signed_worker(cluster)
    worker.step()
    cluster.produce("rules", 0, b"r1", None)
    value = _bytes(_doc(3, 1))  # a signature of the rule does not make a tombstone of it
    cluster.produce("rules", 0, b"r1", None, headers=_signed(API_KEY, b"r1", value))
    worker.step()
    assert "r1" in worker.rules and _invalid(worker)["signature"] == 2
    cluster.produce("rules", 0, b"r1", None, headers=_signed(API_KEY, b"r1", None))
    worker.step()
    assert "r1" not in worker.rules


def test_without_public_key_accepts_and_says_so_once(caplog: pytest.LogCaptureFixture) -> None:
    cluster = FakeCluster()
    _first(cluster)
    cluster.produce("rules", 0, b"r2", _bytes(_doc(3, 2, rule_id="r2")))  # unsigned
    cluster.produce("rules", 0, b"r3", _bytes(_doc(3, 2, rule_id="r3")), headers=[(HEADER, b"x")])
    with caplog.at_level(logging.INFO, logger="patternstudio.runtime.kafka"):
        worker = _signed_worker(cluster, ())
        for _ in range(3):
            worker.step()
    assert set(worker.rules) == {"r1", "r2", "r3"}
    assert not any(_invalid(worker).values())
    lines = [r for r in caplog.records if "rules are not verified" in r.getMessage()]
    assert len(lines) == 1 and lines[0].levelno == logging.WARNING


def test_with_public_keys_the_start_names_their_ids(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.INFO, logger="patternstudio.runtime.kafka"):
        _feed(FakeCluster(), (API_KEY.public_key(), NEXT_KEY.public_key()))
    ids = [public_key_id(k.public_key()) for k in (API_KEY, NEXT_KEY)]
    assert f"rules are verified with the public keys {ids[0]} and {ids[1]}" in caplog.text
    assert "rules are not verified" not in caplog.text
    with pytest.raises(ValueError, match="at most 2"):
        _feed(FakeCluster(), (API_KEY.public_key(),) * 3)

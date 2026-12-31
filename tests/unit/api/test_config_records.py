from __future__ import annotations

import dataclasses
import json
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from patternstudio.api.config_records import (
    FORMAT,
    Barrier,
    ConfigRecordError,
    ConfigState,
    Meta,
    NewerFormatError,
    RuleHead,
    VersionRecord,
    WebhookDefinition,
    decode,
    encode_key,
    encode_value,
    stored_rule,
    stored_version,
)
from patternstudio.api.cursor import Cursor
from patternstudio.api.secret_box import SecretBox
from patternstudio.api.store import InvalidRule, InvalidVersion, RuleVersion, StoredRule
from patternstudio.api.streams import StreamSchema


def document(rule_id: str = "r1", **kw: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "ir_version": 3,
        "id": rule_id,
        "name": f"name-{rule_id} ünï ✓",
        "severity": "warning",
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
    return data


META = Meta(
    FORMAT,
    ("user_id", "shop"),
    "patternstudio.events",
    "patternstudio.rules",
    "default",
    True,
    None,
    secret_key_id="0011223344556677",
)


def head(rule_id: str = "r1", version: int = 1, operation: str = "op-head", **kw: Any) -> RuleHead:
    data: dict[str, Any] = {
        "rule_id": rule_id,
        "name": f"name-{rule_id}",
        "enabled": True,
        "version": version,
        "created_at_ms": 10,
        "updated_at_ms": 20,
        "generation": 3,
        "rules_offset": 41,
        "document": document(rule_id),
        "operation": operation,
    }
    data.update(kw)
    return RuleHead(**data)


def version(rule_id: str = "r1", number: int = 1, operation: str = "op-v", **kw: Any) -> Any:
    data: dict[str, Any] = {
        "rule_id": rule_id,
        "version": number,
        "created_at_ms": 10,
        "note": "first ✓",
        "document": document(rule_id),
        "operation": operation,
    }
    data.update(kw)
    return VersionRecord(**data)


HOOK = WebhookDefinition(
    "wh_1", "https://example.com/x", {"Authorization": "Bearer s3cret"}, ("r1", "r2"), "d", 5
)
SCHEMA = StreamSchema({"temp": "number"}, "sensors")

ROUND_TRIPS: list[tuple[tuple[str | int, ...], Any]] = [
    (("meta",), META),
    (("meta",), Meta(FORMAT, ("k",), "t", "r", "s", False, "2026-12-28", None, "00aa00aa00aa00aa")),
    (("rule", "r1"), head()),
    (("rule", "r1"), head(rules_offset=None, enabled=False)),
    (("version", "r1", 7), version(number=7)),
    (("webhook", "wh_1"), HOOK),
    (("webhook", "wh_1"), dataclasses.replace(HOOK, start=Cursor("cQ9H6A9px00", (120, 0, 2**40)))),
    (("webhook", "wh_1"), dataclasses.replace(HOOK, secret="whsec_new")),
    (
        ("webhook", "wh_1"),
        dataclasses.replace(
            HOOK, secret="whsec_new", previous_secret="whsec_old", previous_valid_until_ms=9
        ),
    ),
    (("stream", "default"), SCHEMA),
    (("barrier",), Barrier("op-1")),
    (("barrier",), Barrier("")),
]


@pytest.mark.parametrize(("key", "value"), ROUND_TRIPS)
def test_round_trip(key: tuple[str | int, ...], value: Any) -> None:
    assert decode(encode_key(key), encode_value(value)) == (key, value)


@pytest.mark.parametrize("start", ["x", {}, {"topic_id": "a", "offsets": [-1]}, None])
def test_a_webhook_with_a_wrong_start_cannot_be_read(start: Any) -> None:
    data = json.loads(encode_value(HOOK) or b"") | {"start": start}
    with pytest.raises(ConfigRecordError, match="webhook record is"):
        decode(b'["webhook","wh_1"]', json.dumps(data).encode())


def test_keys_are_compact_json_lists() -> None:
    assert encode_key(("meta",)) == b'["meta"]'
    assert encode_key(("version", "r1", 12)) == b'["version","r1",12]'
    assert encode_key(("barrier",)) == b'["barrier"]'


def test_empty_barrier_is_accepted() -> None:
    assert decode(b'["barrier"]', b"") == (("barrier",), Barrier(""))


@pytest.mark.parametrize("key", [("meta",), ("rule", "r1"), ("version", "r1", 1), ("barrier",)])
def test_tombstone_decodes_to_none(key: tuple[str | int, ...]) -> None:
    assert decode(encode_key(key), None) == (key, None)


@pytest.mark.parametrize(
    ("key", "value"),
    [
        (b"", b"{}"),
        (b"not json", b"{}"),
        (b'{"a":1}', b"{}"),
        (b"[]", b"{}"),
        (b"[1]", b"{}"),
        (b'["rule"]', b"{}"),
        (b'["rule",3]', None),
        (b'["version","r1","1"]', None),
        (b'["version","r1",true]', None),
        (b'["rule",["x"]]', None),
        (b"\xff", None),
        (b'["rule","r1"]', b"not json"),
        (b'["rule","r1"]', b"[]"),
        (b'["rule","r1"]', b'{"name":"n"}'),
        (b'["stream","s"]', b'{"fields":{"a":1},"description":""}'),
        (b'["webhook","w"]', b"\xff"),
        (b'["meta"]', b'{"format":"1"}'),
        (b'["meta"]', b"[" * 100_000),
    ],
)
def test_bad_record(key: bytes, value: bytes | None) -> None:
    with pytest.raises(ConfigRecordError):
        decode(key, value)


def test_error_does_not_show_the_value() -> None:
    value = encode_value(HOOK)
    assert value is not None
    bad = value.replace(b'"created_at_ms": 5', b'"x": 5').replace(b'"created_at_ms":5', b'"x":5')
    with pytest.raises(ConfigRecordError) as caught:
        decode(b'["webhook","wh_1"]', bad)
    assert "s3cret" not in str(caught.value)


def test_newer_format() -> None:
    value = json.dumps({"format": FORMAT + 1, "something": "new"}).encode()
    with pytest.raises(NewerFormatError):
        decode(b'["meta"]', value)
    state = ConfigState()
    with pytest.raises(NewerFormatError):
        state.apply(0, b'["meta"]', value)
    assert state.meta is None and state.position == 0


def put(state: ConfigState, offset: int, key: tuple[str | int, ...], value: Any) -> None:
    state.apply(offset, encode_key(key), None if value is None else encode_value(value))


def test_state_holds_the_newest_record_of_each_key() -> None:
    state = ConfigState()
    assert state.position == 0 and state.meta is None and state.rules() == []
    put(state, 0, ("meta",), META)
    put(state, 1, ("rule", "b"), head("b"))
    put(state, 2, ("rule", "a"), head("a"))
    put(state, 3, ("version", "a", 1), version("a", 1))
    put(state, 4, ("version", "a", 2), version("a", 2))
    put(state, 5, ("webhook", "wh_1"), HOOK)
    put(state, 6, ("stream", "default"), SCHEMA)
    put(state, 9, ("rule", "a"), head("a", version=2))
    assert state.position == 10
    assert state.meta == META
    assert [r.rule_id for r in state.rules()] == ["a", "b"]
    found = state.rule("a")
    assert found is not None and found.version == 2
    assert state.rule("zz") is None
    assert state.version_offsets("a") == {1: 3, 2: 4}
    assert state.version_offsets("zz") == {}
    assert state.webhooks() == [HOOK]
    assert state.streams() == {"default": SCHEMA}


def test_tombstones() -> None:
    state = ConfigState()
    records: list[tuple[tuple[str | int, ...], Any]] = [
        (("meta",), META),
        (("rule", "a"), head("a")),
        (("version", "a", 1), version("a", 1)),
        (("webhook", "wh_1"), HOOK),
        (("stream", "default"), SCHEMA),
    ]
    for offset, (key, value) in enumerate(records):
        put(state, offset, key, value)
    for offset, (key, _) in enumerate(records, start=len(records)):
        put(state, offset, key, None)
    assert state.meta is None
    assert state.rules() == [] and state.rule("a") is None
    assert state.version_offsets("a") == {}
    assert state.webhooks() == [] and state.streams() == {}
    assert state.position == 2 * len(records)


def test_an_unreadable_object_is_broken_until_a_good_record_or_a_tombstone() -> None:
    keys: list[tuple[str | int, ...]] = [
        ("rule", "a"),
        ("version", "a", 1),
        ("webhook", "wh_1"),
        ("stream", "s"),
    ]
    state = ConfigState()
    assert state.broken == frozenset()
    for offset, key in enumerate(keys):
        state.apply(offset, encode_key(key), b"{}")
    assert state.broken == frozenset(keys)
    put(state, 4, ("rule", "a"), head("a"))
    put(state, 5, ("webhook", "wh_1"), HOOK)
    assert state.broken == {("version", "a", 1), ("stream", "s")}
    put(state, 6, ("version", "a", 1), None)
    put(state, 7, ("stream", "s"), None)
    assert state.broken == frozenset()


def test_only_objects_can_be_broken() -> None:
    state = ConfigState()
    state.apply(0, b'["barrier"]', b"not json")
    state.apply(1, b'["later"]', b"x")
    state.apply(2, b"not json", b"{}")
    assert state.broken == frozenset()


def test_head_of_another_rule_is_a_bad_record() -> None:
    other = encode_value(head("a", document=document("b")))
    assert other is not None
    with pytest.raises(ConfigRecordError):
        decode(b'["rule","a"]', other)
    state = ConfigState()
    state.apply(0, b'["rule","a"]', other)
    assert state.rules() == [] and state.broken == {("rule", "a")}


@pytest.mark.parametrize(
    "key",
    [b'["rule", "a"]', b' ["rule","a"]', b'["rule","\\u0061"]', b'["rule","\\ud800"]'],
)
def test_a_key_written_in_another_way_is_a_bad_record(key: bytes) -> None:
    with pytest.raises(ConfigRecordError):
        decode(key, None)
    state = ConfigState()
    put(state, 0, ("rule", "a"), head("a"))
    state.apply(1, key, None)  # another key for the topic: the rule stays
    assert state.rule("a") is not None and state.broken == frozenset()
    assert state.bad_records == 1


def test_secrets_of_a_webhook_are_not_in_its_repr() -> None:
    assert "s3cret" not in repr(HOOK) and "example.com" not in repr(HOOK)


def test_what_is_returned_cannot_change_the_state() -> None:
    state = ConfigState()
    put(state, 0, ("version", "a", 1), version("a"))
    put(state, 1, ("webhook", "wh_1"), HOOK)
    put(state, 2, ("stream", "s"), SCHEMA)
    put(state, 3, ("rule", "a"), head("a"))
    one = state.rule("a")
    assert one is not None
    one.document["pattern"]["window"].clear()
    state.rules()[0].document.clear()
    assert state.rule("a") == head("a")
    state.version_offsets("a").clear()
    state.webhooks()[0].headers.clear()
    state.streams()["s"].fields.clear()
    assert state.version_offsets("a") == {1: 0}
    assert state.webhooks() == [HOOK]
    assert state.streams() == {"s": SCHEMA}


def test_advance_moves_the_position_only_forward() -> None:
    state = ConfigState()
    state.advance(9)
    state.advance(4)
    assert state.position == 9


def test_operations_are_the_last_1000() -> None:
    state = ConfigState()
    put(state, 0, ("barrier",), Barrier("from-barrier"))
    put(state, 1, ("rule", "a"), head("a", operation="from-head"))
    put(state, 2, ("version", "a", 1), version("a", operation="from-version"))
    put(state, 3, ("barrier",), Barrier(""))
    assert set(state.operations) == {"from-barrier", "from-head", "from-version"}
    for n in range(999):
        put(state, 4 + n, ("barrier",), Barrier(f"op{n}"))
    assert len(state.operations) == 1000
    assert "from-version" in state.operations and "from-head" not in state.operations
    assert "op0" in state.operations and "op998" in state.operations


def test_unknown_kinds_are_skipped_and_counted() -> None:
    state = ConfigState()
    state.apply(0, b'["later","x",2]', b"\x00 anything")
    state.apply(1, b'["later","x",2]', None)
    put(state, 2, ("rule", "a"), head("a"))
    assert state.unknown_records == 2 and state.bad_records == 0
    assert state.position == 3 and state.rule("a") is not None


def test_bad_records_are_counted_and_drop_their_key(caplog: pytest.LogCaptureFixture) -> None:
    state = ConfigState()
    put(state, 0, ("rule", "a"), head("a"))
    put(state, 1, ("version", "a", 1), version("a"))
    put(state, 2, ("webhook", "wh_1"), HOOK)
    put(state, 3, ("stream", "s"), SCHEMA)
    for offset, key in enumerate(
        [b'["rule","a"]', b'["version","a",1]', b'["webhook","wh_1"]', b'["stream","s"]'], start=4
    ):
        state.apply(offset, key, b'{"secret":"s3cret"}')
    state.apply(8, b"not json", b"{}")
    # what a compacted topic would give a new reader
    assert state.rules() == [] and state.version_offsets("a") == {}
    assert state.webhooks() == [] and state.streams() == {}
    assert state.bad_records == 5 and state.position == 9
    assert "s3cret" not in caplog.text and "offset 8" in caplog.text


def test_what_counts_as_empty() -> None:
    state = ConfigState()
    assert state.empty and not state.holds_rules
    put(state, 0, ("meta",), META)
    put(state, 1, ("barrier",), Barrier("x"))
    assert state.empty and not state.holds_rules
    state.apply(2, b"o1", b"{}")  # as the rules topic has it: no key of this topic
    assert not state.empty and not state.holds_rules


@pytest.mark.parametrize(
    ("key", "value"),
    [
        (("rule", "a"), encode_value(head("a"))),
        (("version", "a", 1), encode_value(version("a", 1))),
        (("rule", "a"), b"{"),
        (("version", "a", 1), b"{"),
    ],
)
def test_a_state_that_holds_rules(key: tuple[str | int, ...], value: bytes) -> None:
    state = ConfigState()
    state.apply(0, encode_key(key), value)
    assert state.holds_rules
    state.apply(1, encode_key(key), None)
    assert not state.holds_rules


def test_bad_meta_is_not_taken_for_an_empty_topic() -> None:
    state = ConfigState()
    put(state, 0, ("meta",), META)
    with pytest.raises(ConfigRecordError):
        state.apply(1, b'["meta"]', b"{}")
    assert state.meta == META and state.position == 1


def test_stored_rule_and_version() -> None:
    stored = stored_rule(head("a", version=4))
    assert isinstance(stored, StoredRule)
    assert stored.rule.id == "a" and stored.version == 4 and stored.generation == 3
    assert (stored.created_at_ms, stored.updated_at_ms) == (10, 20)
    assert (stored.deploy_status, stored.deploy_error) == ("deployed", None)
    old = stored_version(version("a", 2))
    assert isinstance(old, RuleVersion)
    assert (old.version, old.created_at_ms, old.note) == (2, 10, "first ✓")
    assert old.rule.id == "a"


def test_refused_document_is_an_invalid_rule_with_its_text() -> None:
    refused = document("a", pattern={"kind": "all_of", "items": []})
    state = ConfigState()
    put(state, 0, ("rule", "a"), head("a", document=refused))
    found = state.rule("a")
    assert found is not None
    invalid = stored_rule(found)
    assert isinstance(invalid, InvalidRule)
    assert invalid.rule_id == "a" and invalid.document == refused and invalid.reason
    assert (invalid.version, invalid.deploy_status) == (1, "deployed")
    old = stored_version(version("a", 1, document=refused))
    assert isinstance(old, InvalidVersion)
    assert old.document == refused


def test_malformed_document_is_an_invalid_rule_with_only_its_id() -> None:
    invalid = stored_rule(head("a", document={"id": "a", "secret": "s3cret"}))
    assert isinstance(invalid, InvalidRule)
    assert invalid.document == {"id": "a"} and "s3cret" not in invalid.reason


def deep_size(root: object) -> int:
    seen: set[int] = set()
    todo = [root]
    total = 0
    while todo:
        item = todo.pop()
        if id(item) in seen or isinstance(item, type):
            continue
        seen.add(id(item))
        total += sys.getsizeof(item)
        if isinstance(item, dict):
            todo.extend(item.keys())
            todo.extend(item.values())
        elif isinstance(item, (list, tuple, set, frozenset)):
            todo.extend(item)
        elif hasattr(item, "__dict__"):
            todo.append(item.__dict__)
    return total


def test_old_versions_are_kept_as_offsets_only() -> None:
    state = ConfigState()
    offset = 0
    for r in range(1000):
        rule_id = f"r{r}"
        big = document(rule_id, description="x" * 2000)
        value = encode_value(version(rule_id, document=big, operation=f"op{r}"))
        for n in range(1, 101):
            state.apply(offset, encode_key(("version", rule_id, n)), value)
            offset += 1
    assert len(state.version_offsets("r999")) == 100
    # the bodies alone would be 200 MB
    assert deep_size(state) < 100 * 1024 * 1024


def test_readers_and_one_writer_at_once() -> None:
    state = ConfigState()
    done = threading.Event()

    def read() -> None:
        while not done.is_set():
            state.rules()
            state.webhooks()
            state.streams()
            state.version_offsets("r0")
            len(state.operations)

    with ThreadPoolExecutor(max_workers=3) as pool:
        readers = [pool.submit(read) for _ in range(3)]
        try:
            for n in range(3000):
                put(state, 2 * n, ("rule", f"r{n % 50}"), head(f"r{n % 50}", operation=f"o{n}"))
                put(state, 2 * n + 1, ("version", "r0", n), version("r0", n))
        finally:
            done.set()
        for reader in readers:
            reader.result(timeout=30)  # raises what the reader raised


KEYS: list[tuple[str | int, ...]] = [
    ("meta",),
    ("rule", "a"),
    ("rule", "b"),
    ("version", "a", 1),
    ("version", "a", 2),
    ("webhook", "wh_1"),
    ("stream", "s"),
    ("barrier",),
]


def record(key: tuple[str | int, ...], n: int) -> tuple[bytes, bytes | None]:
    """Record number ``n`` of ``key``: 0 is a tombstone, 1 is unreadable, the others are good."""
    if n == 0:
        return encode_key(key), None
    if n == 1 and key != ("meta",):
        return encode_key(key), b"{}"
    value: Any
    if key[0] == "meta":
        value = Meta(
            FORMAT, ("k",), f"t{n}", "r", "s", False, None, secret_key_id="00ff00ff00ff00ff"
        )
    elif key[0] == "rule":
        value = head(str(key[1]), version=n)
    elif key[0] == "version":
        value = version(str(key[1]), int(key[2]), note=f"n{n}")
    elif key[0] == "webhook":
        value = WebhookDefinition(str(key[1]), f"https://h{n}", {}, (), "", n)
    elif key[0] == "stream":
        value = StreamSchema({}, f"d{n}")
    else:
        value = Barrier(f"op{n}")
    return encode_key(key), encode_value(value)


def visible(state: ConfigState) -> tuple[Any, ...]:
    return (
        state.meta,
        state.rules(),
        [sorted(state.version_offsets(r)) for r in ("a", "b")],
        state.version_offsets("a"),
        state.webhooks(),
        state.streams(),
        state.broken,
    )


@settings(max_examples=200, deadline=None)
@given(
    st.lists(st.tuples(st.sampled_from(KEYS), st.integers(0, 4)), max_size=40),
    st.booleans(),
)
def test_compaction_gives_the_same_state(
    changes: list[tuple[tuple[str | int, ...], int]], drop_tombstones: bool
) -> None:
    log = [(offset, *record(key, n)) for offset, (key, n) in enumerate(changes)]
    newest = {key: offset for offset, key, _ in log}
    compacted = [
        (offset, key, value)
        for offset, key, value in log
        if newest[key] == offset and not (drop_tombstones and value is None)
    ]
    full, short = ConfigState(), ConfigState()
    for offset, key, value in log:
        full.apply(offset, key, value)
    for offset, key, value in compacted:
        short.apply(offset, key, value)
    assert visible(short) == visible(full)
    if not drop_tombstones:
        assert short.position == full.position


def test_a_webhook_without_a_secret_is_written_as_2_1_wrote_it() -> None:
    data = json.loads(encode_value(HOOK) or b"")
    assert set(data) == {"url", "headers", "rule_ids", "description", "created_at_ms"}
    assert decode(b'["webhook","wh_1"]', json.dumps(data).encode())[1].secret is None


@pytest.mark.parametrize(
    "field, value",
    [("secret", 5), ("previous_secret", None), ("previous_valid_until_ms", "9")],
)
def test_a_webhook_with_a_wrong_secret_field_cannot_be_read(field: str, value: Any) -> None:
    data = json.loads(encode_value(HOOK) or b"") | {field: value}
    with pytest.raises(ConfigRecordError, match="webhook record is") as caught:
        decode(b'["webhook","wh_1"]', json.dumps(data).encode())
    assert "whsec" not in str(caught.value)


def test_rotation_of_a_definition() -> None:
    signed = dataclasses.replace(HOOK, secret="whsec_a")
    once = signed.rotated("whsec_b", 1000)
    assert (once.secret, once.previous_secret) == ("whsec_b", "whsec_a")
    assert once.previous_valid_until_ms == 1000 + 86_400_000
    assert once.signing_secrets(1000 + 86_400_000) == ["whsec_b", "whsec_a"]
    assert once.signing_secrets(1000 + 86_400_001) == ["whsec_b"]
    twice = once.rotated("whsec_c", 2000)
    assert twice.signing_secrets(2000) == ["whsec_c", "whsec_b"]
    first = HOOK.rotated("whsec_a", 1000)
    assert (first.secret, first.previous_secret, first.previous_valid_until_ms) == (
        "whsec_a",
        None,
        None,
    )
    assert HOOK.signing_secrets(0) == []
    assert "whsec" not in repr(twice)


# --------------------------------------------------------------------------- format 2 (R18)
BOX = SecretBox(bytes(range(32)))  # a dummy key


def test_format_2_meta_names_its_key_and_format_1_has_none() -> None:
    meta = dataclasses.replace(META, secret_key_id="0011223344556677")
    data = json.loads(encode_value(meta) or b"")
    assert (data["format"], data["secret_key_id"]) == (2, "0011223344556677")
    assert decode(b'["meta"]', encode_value(meta))[1] == meta
    old = dataclasses.replace(META, format=1, secret_key_id="")
    assert "secret_key_id" not in json.loads(encode_value(old) or b"")
    assert decode(b'["meta"]', encode_value(old))[1] == old
    without = {k: v for k, v in data.items() if k != "secret_key_id"}
    with pytest.raises(ConfigRecordError, match="secret_key_id"):
        decode(b'["meta"]', json.dumps(without).encode())


@pytest.mark.parametrize(("key", "value"), [kv for kv in ROUND_TRIPS if kv[0][0] == "webhook"])
def test_a_sealed_webhook_round_trips_and_shows_no_secret(
    key: tuple[str | int, ...], value: WebhookDefinition
) -> None:
    raw = encode_value(value, BOX)
    assert raw is not None
    data = json.loads(raw)
    assert not set(data) & {"url", "headers", "secret", "previous_secret"}
    assert set(data["sealed"]) == {"kid", "n", "ct"}
    for secret in (b"s3cret", b"whsec", b"example.com"):
        assert secret not in raw
    assert decode(encode_key(key), raw, BOX) == (key, value)


def test_a_sealed_webhook_cannot_be_read_without_its_key_or_in_another_record() -> None:
    raw = encode_value(HOOK, BOX)
    with pytest.raises(ConfigRecordError, match="no secret key"):
        decode(b'["webhook","wh_1"]', raw)
    with pytest.raises(ConfigRecordError, match="was sealed with the key"):
        decode(b'["webhook","wh_1"]', raw, SecretBox(bytes(range(1, 33))))
    with pytest.raises(ConfigRecordError, match="wh_2"):
        decode(b'["webhook","wh_2"]', raw, BOX)
    mixed = json.loads(raw or b"") | {"headers": {}}
    with pytest.raises(ConfigRecordError, match="sealed and plain"):
        decode(b'["webhook","wh_1"]', json.dumps(mixed).encode(), BOX)


def test_a_state_with_a_box_reads_both_formats_of_webhooks() -> None:
    state = ConfigState(BOX)
    state.apply(0, b'["webhook","wh_1"]', encode_value(HOOK))
    state.apply(1, b'["webhook","wh_2"]', encode_value(dataclasses.replace(HOOK, id="wh_2"), BOX))
    assert [w.id for w in state.webhooks()] == ["wh_1", "wh_2"] and not state.broken
    blind = ConfigState()
    blind.apply(0, b'["webhook","wh_2"]', encode_value(dataclasses.replace(HOOK, id="wh_2"), BOX))
    assert blind.webhooks() == [] and blind.broken == {("webhook", "wh_2")}


def test_a_meta_of_format_2_without_a_key_id_is_refused() -> None:
    with pytest.raises(ValueError, match="secret key"):
        encode_value(dataclasses.replace(META, secret_key_id=""))
    data = json.loads(encode_value(META) or b"") | {"secret_key_id": ""}
    with pytest.raises(ConfigRecordError, match="secret_key_id"):
        decode(b'["meta"]', json.dumps(data).encode())

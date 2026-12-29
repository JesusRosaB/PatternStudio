from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from patternstudio.api.errors import ApiError
from patternstudio.api.schemas import parse_rule_payload
from patternstudio.api.settings import Settings
from patternstudio.api.store import MemoryRuleStore, SqliteRuleStore
from patternstudio.api.streams import (
    MAX_STREAMS,
    MemoryStreamRegistry,
    SqliteStreamRegistry,
    StreamLimitError,
    StreamSchema,
)
from patternstudio.ir.compat_v1 import compile_v1
from patternstudio.ir.models import Rule

S = Settings()
V2: dict[str, Any] = {
    "ir_version": 2,
    "id": "r1",
    "name": "hot",
    "pattern": {
        "kind": "event",
        "where": {"kind": "cmp", "field": "t", "op": ">", "value": 1},
    },
}
V1: dict[str, Any] = {
    "id": "v1",
    "name": "v1 rule",
    "window_type": "simple",
    "logic": {"field": "t", "operator": ">", "value": 3},
}
BENCH = Path(__file__).resolve().parents[2] / "benchmarks" / "static_rules_250.json"


def _err(payload: Any, settings: Settings = S) -> ApiError:
    with pytest.raises(ApiError) as ei:
        parse_rule_payload(payload, settings)
    return ei.value


def test_v2_and_v1_payloads_parse() -> None:
    assert parse_rule_payload(V2, S).id == "r1"
    r = parse_rule_payload(V1, S)
    assert r.ir_version == 2 and r.partition_by == ["sensor_id"]
    r = parse_rule_payload(V1, Settings(v1_key_field="device"))
    assert r.partition_by == ["device"]


def test_unknown_format_and_non_object() -> None:
    e = _err({"id": "x", "name": "n"})
    assert (e.status, e.code) == (422, "unknown_rule_format")
    assert _err({"ir_version": 3, "id": "x"}).code == "unknown_rule_format"
    for bad in ([1], "s", 5, None):
        assert _err(bad).status == 422


def test_size_is_utf8_length_not_ascii_escaped() -> None:
    # 60 chars of "é" = 120 UTF-8 bytes (but 360 bytes ASCII-escaped): under a 300-byte cap
    payload = V2 | {"description": "é" * 60}
    assert parse_rule_payload(payload, Settings(max_rule_bytes=300)).description == "é" * 60


def test_oversize_413() -> None:
    e = _err(V2 | {"description": "x" * 300}, Settings(max_rule_bytes=200))
    assert (e.status, e.code) == (413, "rule_too_large")


def test_invalid_rule_details_have_path_truncated_and_no_input_or_ctx() -> None:
    bad = json.loads(json.dumps(V2))
    bad["pattern"]["where"]["op"] = "SECRET-OP"
    bad["name"] = ["not", "a", "string"] * 100
    e = _err(bad)
    assert (e.status, e.code) == (422, "invalid_rule")
    assert isinstance(e.details, list) and 0 < len(e.details) <= 20
    assert all(set(d) == {"path", "message"} for d in e.details)
    assert all(len(d["message"]) <= 160 and len(d["path"]) <= 160 for d in e.details)
    assert any("pattern" in d["path"] for d in e.details)
    assert "ctx" not in json.dumps(e.details) and "'input'" not in json.dumps(e.details)


def test_semantic_error_has_message() -> None:
    bad = json.loads(json.dumps(V2))
    bad["pattern"] = {
        "kind": "sequence",
        "steps": [
            {"event": {"kind": "event", "alias": "a"}},
            {
                "event": {
                    "kind": "event",
                    "where": {"kind": "cmp", "field": "f", "op": "==", "value": {"ref": "zz.f"}},
                }
            },
        ],
    }
    e = _err(bad)
    assert e.code == "invalid_rule"
    assert "unknown or later alias" in json.dumps(e.details)


def test_v1_failures_are_422() -> None:
    join = {"id": "j", "name": "j", "window_type": "join", "logic": {}}
    assert _err(join).code == "invalid_rule"
    assert _err({"window_type": "simple", "logic": {}}).status == 422  # no id/name
    assert _err({"id": "a", "name": "b", "window_type": "simple", "logic": [1]}).status == 422
    assert (
        _err(
            {
                "id": "a",
                "name": "b",
                "window_type": "sliding",
                "logic": {
                    "field": "f",
                    "window_seconds": "abc",
                    "aggregator": "avg",
                    "operator": ">",
                    "value": 1,
                },
            }
        ).status
        == 422
    )


def test_bad_rule_id_rejected() -> None:
    assert _err(V2 | {"id": "has space"}).code == "invalid_rule"
    assert _err(V2 | {"id": "x" * 129}).code == "invalid_rule"
    assert parse_rule_payload(V2 | {"id": "A-b_c.d:e"}, S).id == "A-b_c.d:e"


@pytest.mark.parametrize("payload", [V2, V1], ids=["v2", "v1"])
@pytest.mark.parametrize("rule_id", [".", ".."])
def test_rule_id_that_a_url_cannot_hold_is_refused(payload: dict[str, Any], rule_id: str) -> None:
    e = _err(payload | {"id": rule_id})
    assert e.status == 422 and e.code == "invalid_rule"
    assert e.details == [{"path": "id", "message": "id must not be '.' or '..'"}]


def test_rule_id_of_other_dots_is_accepted() -> None:
    for rule_id in ("...", ".a", "a."):
        assert parse_rule_payload(V2 | {"id": rule_id}, S).id == rule_id


def test_deeply_nested_payload_is_422_not_crash() -> None:
    deep: Any = {"kind": "cmp", "field": "f", "op": "==", "value": 1}
    for _ in range(3000):
        deep = {"kind": "not", "item": deep}
    payload = V2 | {"pattern": {"kind": "event", "where": deep}}
    assert _err(payload, Settings(max_rule_bytes=10_000_000)).status in (413, 422)


def test_benchmark_rules_round_trip_losslessly() -> None:
    rules = json.loads(BENCH.read_text(encoding="utf-8"))
    assert len(rules) == 250
    store = SqliteRuleStore(":memory:")
    for raw in rules:
        rule = compile_v1(raw, key_field="sensor_id")
        store.create(rule)
        assert store.get(rule.id).rule == rule
        again = Rule.model_validate_json(json.dumps(rule.model_dump(mode="json")))
        assert again == rule
        assert again.model_dump(mode="json") == rule.model_dump(mode="json")


@pytest.mark.parametrize("make", [MemoryRuleStore, lambda: SqliteRuleStore(":memory:")])
def test_floats_and_big_ints_survive_the_store(make: Any) -> None:
    store = make()
    values = [0.1, 1e-9, 2**62, -(2**53) - 1, 1.7976931348623157e308, 5e-324, 123456789.123456789]
    rule = Rule.model_validate(
        {
            "id": "f",
            "name": "f",
            "pattern": {
                "kind": "event",
                "where": {
                    "kind": "and",
                    "items": [
                        {"kind": "cmp", "field": "x", "op": "==", "value": v} for v in values
                    ],
                },
            },
        }
    )
    store.create(rule)
    got = store.get("f").rule
    assert got == rule
    items = got.pattern.where.items  # type: ignore[union-attr]
    assert [i.value for i in items] == values
    assert [type(i.value) for i in items] == [type(v) for v in values]


@pytest.mark.parametrize("make", [MemoryStreamRegistry, lambda: SqliteStreamRegistry(":memory:")])
def test_stream_registry_crud_and_limit(make: Any) -> None:
    reg = make()
    assert reg.get("a") is None
    assert reg.put("a", StreamSchema({"t": "number"}, "d")) is True
    assert reg.put("a", StreamSchema({"t": "string"}, "d2")) is False
    assert reg.get("a") == StreamSchema({"t": "string"}, "d2")
    assert [n for n, _ in reg.list()] == ["a"] and reg.names() == {"a"}
    assert reg.delete("a") is True and reg.delete("a") is False
    assert reg.names() == frozenset()
    for i in range(MAX_STREAMS):
        reg.put(f"s{i}", StreamSchema())
    with pytest.raises(StreamLimitError):
        reg.put("overflow", StreamSchema())
    assert reg.put("s0", StreamSchema({"x": "any"})) is False  # replace allowed at the limit

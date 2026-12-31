from __future__ import annotations

import json
import threading
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.limits import check_event_limits
from patternstudio.api.settings import Settings
from patternstudio.api.store import MemoryRuleStore
from patternstudio.engine.engine import Engine
from patternstudio.ir.models import Rule
from patternstudio.runtime.serialize import match_to_dict
from tests.rules import cmp, sequence, threshold, window

from ..timing import join_all
from .conftest import TOKEN
from .fakes import FakeDeployer, mk, seq_rule, v2


@pytest.fixture
def c() -> TestClient:
    return mk()[0]


def _cmp(field: str, op: str, value: Any) -> dict[str, Any]:
    return {"kind": "cmp", "field": field, "op": op, "value": value}


def absence_rule() -> dict[str, Any]:
    return {
        "ir_version": 3,
        "id": "abs",
        "name": "abs",
        "partition_by": ["k"],
        "time_semantics": "event",
        "pattern": {
            "kind": "sequence",
            "within_ms": 1000,
            "steps": [
                {"event": {"kind": "event", "where": _cmp("t", "==", "a")}},
                {"event": {"kind": "event", "where": _cmp("t", "==", "b")}, "mode": "not"},
            ],
        },
    }


EVENTS = [
    {"t": "a", "k": "x"},
    {"t": "b", "k": "y"},
    {"t": "b", "k": "x"},
    {"t": "a", "k": "y"},
    {"t": "b", "k": "y"},
]


def test_dry_run_sequence_matches_expected(c: TestClient) -> None:
    r = c.post("/v2/dry-run", json={"rule": seq_rule(), "events": EVENTS})
    assert r.status_code == 200
    body = r.json()
    assert len(body["matches"]) == 2
    assert body["event_errors"] == []
    assert body["stats"]["events_processed"] == 5
    assert body["stats"]["events_rejected"] == 0
    assert body["stats"]["matches"] == 2
    assert "elapsed_ms" in body["stats"]
    assert body["matches"][0]["event_ids"] == ["dry-run:0:0", "dry-run:0:2"]


def test_dry_run_matches_equal_embedded_engine_run(c: TestClient) -> None:
    rule = Rule.model_validate(seq_rule())
    eng = Engine()
    eng.add_rule(rule)
    expected = []
    for i, ev in enumerate(EVENTS):
        expected += [match_to_dict(m) for m in eng.on_event(ev, i, "default", f"dry-run:0:{i}")]
    r = c.post("/v2/dry-run", json={"rule": seq_rule(), "events": EVENTS})
    assert r.json()["matches"] == json.loads(json.dumps(expected))
    assert [m["match_id"] for m in r.json()["matches"]] == [m["match_id"] for m in expected]


def test_rule_id_and_disabled_rule(c: TestClient) -> None:
    assert c.post("/v2/rules", json={**seq_rule(), "enabled": False}).status_code == 201
    r = c.post("/v2/dry-run", json={"rule_id": "seq", "events": EVENTS})
    assert r.status_code == 200 and len(r.json()["matches"]) == 2


def test_exactly_one_of_rule_and_rule_id(c: TestClient) -> None:
    assert c.post("/v2/dry-run", json={"events": []}).status_code == 422
    both = {"rule": seq_rule(), "rule_id": "seq", "events": []}
    assert c.post("/v2/dry-run", json=both).status_code == 422
    r = c.post("/v2/dry-run", json={"rule_id": "nope", "events": []})
    assert r.status_code == 404
    assert c.post("/v2/dry-run", json={"rule": seq_rule(), "events": []}).status_code == 200


def test_absence_rule_needs_final_watermark_and_fires_with_it(c: TestClient) -> None:
    ev = [{"t": "a", "k": "x", "timestamp": 1000}]
    r = c.post("/v2/dry-run", json={"rule": absence_rule(), "events": ev})
    assert r.json()["matches"] == []
    assert r.json()["stats"]["hint"] == "pending deadlines: pass final_watermark_ms"
    r = c.post(
        "/v2/dry-run", json={"rule": absence_rule(), "events": ev, "final_watermark_ms": 5000}
    )
    assert len(r.json()["matches"]) == 1
    assert "hint" not in r.json()["stats"]


def test_bad_events_reported_by_index_and_rest_processed(c: TestClient) -> None:
    ev: list[Any] = [
        {"t": "a", "k": "x"},
        "nope",
        {"t": "b", "k": "x", "timestamp": "123"},
        {"t": "b", "k": "x", "timestamp": 5},
        [1],
    ]
    body = c.post("/v2/dry-run", json={"rule": seq_rule(), "events": ev}).json()
    assert [e["index"] for e in body["event_errors"]] == [1, 2, 4]
    assert body["event_errors"][0]["reason"] == "event must be a JSON object"
    assert "timestamp" in body["event_errors"][1]["reason"]
    assert len(body["matches"]) == 1
    assert body["stats"]["events_processed"] == 2
    assert body["stats"]["events_rejected"] == 3


def test_over_limit_413() -> None:
    cl, _ = mk(Settings(tokens=(TOKEN,), max_dryrun_events=3))
    r = cl.post("/v2/dry-run", json={"rule": seq_rule(), "events": [{}] * 4})
    assert r.status_code == 413
    assert r.json()["error"]["code"] == "too_many_events"
    assert cl.post("/v2/dry-run", json={"rule": seq_rule(), "events": [{}] * 3}).status_code == 200


def test_nested_too_deep_event_is_reported_not_500(c: TestClient) -> None:
    deep: Any = {"x": 1}
    for _ in range(70):
        deep = {"n": deep}
    r = c.post("/v2/dry-run", json={"rule": seq_rule(), "events": [deep, {"t": "a", "k": "x"}]})
    assert r.status_code == 200
    errs = r.json()["event_errors"]
    assert (
        len(errs) == 1
        and errs[0]["index"] == 0
        and errs[0]["reason"] == "value is nested too deeply"
    )


def test_strings_and_size_caps(c: TestClient) -> None:
    long = {"t": "a", "k": "x" * 300}
    nested = {"t": "a", "k": "x", "l": [{"m": "y" * 257}]}
    big = {"t": "a", "k": "x", "l": ["z" * 200] * 400}
    body = c.post("/v2/dry-run", json={"rule": seq_rule(), "events": [long, nested, big]}).json()
    assert [e["index"] for e in body["event_errors"]] == [0, 1, 2]
    assert body["event_errors"][0]["reason"] == "string value too long"
    assert body["event_errors"][2]["reason"] == "event too large"


def test_huge_numbers(c: TestClient) -> None:
    raw = b'{"rule": %s, "events": [{"t":"a","k":"x","v":1e400},{"t":"a","k":"y","v":%s}]}' % (
        json.dumps(seq_rule()).encode(),
        b"9" * 400,
    )
    r = c.post("/v2/dry-run", content=raw, headers={"Content-Type": "application/json"})
    assert r.status_code == 200
    body = r.json()
    assert [e["index"] for e in body["event_errors"]] == [0]
    assert body["event_errors"][0]["reason"] == "event is not serialisable"
    assert body["stats"]["events_processed"] == 1


def test_check_event_limits_unit() -> None:
    assert check_event_limits({"a": "b"}) is None
    assert check_event_limits({"a": "b" * 10}, max_string_len=5) == "string value too long"
    assert check_event_limits({"a": ["x" * 10]}, max_string_len=5) == "string value too long"
    assert check_event_limits({"a": "b" * 100}, max_event_bytes=50) == "event too large"
    deep: Any = {"s": "q"}
    for _ in range(60_000):  # too deep for the json module
        deep = {"n": deep}
    assert check_event_limits(deep) == "event is not serialisable"  # iterative: no RecursionError


def test_dry_run_does_not_touch_live_state() -> None:
    store = MemoryRuleStore()
    dep = FakeDeployer()
    cl, _ = mk(store=store, deployer=dep)
    assert cl.post("/v2/rules", json=seq_rule()).status_code == 201
    applied, removed = len(dep.applied), len(dep.removed)
    count = store.count()
    before = cl.get("/v2/rules/seq").json()
    cl.post("/v2/dry-run", json={"rule_id": "seq", "events": EVENTS})
    cl.post("/v2/dry-run", json={"rule": seq_rule("other"), "events": EVENTS})
    assert (len(dep.applied), len(dep.removed)) == (applied, removed)
    assert store.count() == count
    assert cl.get("/v2/rules/seq").json() == before
    assert cl.get("/v2/rules/other").status_code == 404


@pytest.mark.parametrize("pat", ["(a+)+$", "(a|aa)+", "(.*)*"])
def test_regex_nested_quantifier_rejected_422(c: TestClient, pat: str) -> None:
    rule = v2()
    rule["pattern"]["where"] = _cmp("t", "regex", pat)
    r = c.post("/v2/dry-run", json={"rule": rule, "events": []})
    assert r.status_code == 422 and r.json()["error"]["code"] == "unsafe_regex"


def test_safe_regex_allowed(c: TestClient) -> None:
    rule = v2()
    rule["pattern"]["where"] = _cmp("t", "regex", "^ab+c$")
    r = c.post("/v2/dry-run", json={"rule": rule, "events": [{"t": "abbc"}, {"t": "zz"}]})
    assert r.status_code == 200 and len(r.json()["matches"]) == 1


def test_threshold_payload_with_partition_by(c: TestClient) -> None:
    rule = threshold("value", ">", 10, id="old", partition_by=["sensor_id"])
    r = c.post(
        "/v2/dry-run",
        json={"rule": rule, "events": [{"sensor_id": "s", "value": 11}, {"value": 1}]},
    )
    assert r.status_code == 200 and len(r.json()["matches"]) == 1


def test_concurrent_dry_runs_independent() -> None:
    cl, _ = mk(Settings(tokens=(TOKEN,), dryrun_max_concurrent=8))
    results: dict[int, Any] = {}

    def work(i: int) -> None:
        rule = v2(f"r{i}")
        rule["pattern"]["where"] = _cmp("t", ">", i)
        events = [{"t": j} for j in range(20)]
        results[i] = cl.post("/v2/dry-run", json={"rule": rule, "events": events}).json()

    threads = [threading.Thread(target=work, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    join_all(threads)
    for i in range(8):
        assert len(results[i]["matches"]) == 19 - i
        assert {m["rule_id"] for m in results[i]["matches"]} == {f"r{i}"}


def test_requires_auth(settings: Settings) -> None:
    from patternstudio.api.app import create_app

    cl = TestClient(create_app(settings), raise_server_exceptions=False)
    assert cl.post("/v2/dry-run", json={"rule_id": "x", "events": []}).status_code == 401


# ---- review fixes: limits helper, work bounds -------------------------------------------
def test_limits_regex_fields_bypasses() -> None:
    rf = frozenset({"msg"})
    assert check_event_limits({"msg": ["x" * 120] * 4}, regex_fields=rf) is not None
    assert check_event_limits(
        {"msg": {"a": "x" * 100, "b": "y" * 100, "c": "z" * 100}}, regex_fields=rf
    )
    assert check_event_limits({"msg": 10**400}, regex_fields=rf) is not None
    # same event, field not used by a regex: accepted
    assert check_event_limits({"msg": ["x" * 120] * 4}) is None
    assert check_event_limits({"other": 1}, regex_fields=rf) is None  # missing field


def test_limits_long_key_and_surrogates() -> None:
    assert check_event_limits({"k" * 480: 1}) is not None
    assert isinstance(check_event_limits({"a": "\ud800"}), str)
    assert isinstance(check_event_limits({"\ud800": 1}), str)


def test_regex_fields_of_rule_and_lookup_parity_with_engine() -> None:
    from patternstudio.api.limits import regex_fields_of

    rule = Rule.model_validate(
        {
            "id": "r",
            "name": "r",
            "pattern": {
                "kind": "sequence",
                "steps": [
                    {
                        "event": {
                            "kind": "event",
                            "alias": "a",
                            "where": {
                                "kind": "and",
                                "items": [
                                    _cmp("m", "regex", "x"),
                                    {"kind": "not", "item": _cmp("n.p", "regex", "y")},
                                    _cmp("z", "==", 1),
                                ],
                            },
                        },
                        "quantifier": {"min": 1, "max": None, "until": _cmp("u", "regex", "q")},
                    }
                ],
            },
        }
    )
    assert regex_fields_of(rule) == frozenset({"m", "n.p", "u"})
    # engine resolves "n.p" as the flat key "n.p" (no alias n bound): nested paths are not read
    eng = Engine()
    eng.add_rule(
        Rule.model_validate(
            {
                "id": "e",
                "name": "e",
                "pattern": {"kind": "event", "where": _cmp("n.p", "regex", "y")},
            }
        )
    )
    assert eng.on_event({"n": {"p": "y"}}, 0) == []
    assert len(eng.on_event({"n.p": "y"}, 1)) == 1
    nested = {"n": {"p": "y" * 200, "q": "y" * 200}}  # each string ok, container str() is long
    assert check_event_limits(nested, regex_fields=frozenset({"n.p"})) is None
    assert check_event_limits({"n": nested["n"]}, regex_fields=frozenset({"n"})) is not None
    assert check_event_limits({"n.p": "y" * 300}, regex_fields=frozenset({"n.p"})) is not None


def test_surrogate_event_is_event_error_not_500(c: TestClient) -> None:
    evs = '[{"t": "\\ud800"}, {"\\ud800": 1}, {"t": "a", "k": "x"}]'
    raw = f'{{"rule": {json.dumps(seq_rule())}, "events": {evs}}}'
    r = c.post("/v2/dry-run", content=raw, headers={"Content-Type": "application/json"})
    assert r.status_code == 200
    assert [e["index"] for e in r.json()["event_errors"]] == [0, 1]


def test_regex_field_cap_applied_by_route(c: TestClient) -> None:
    rule = v2()
    rule["pattern"]["where"] = _cmp("t", "regex", "^a")
    evs = [{"t": ["a" * 120] * 4}, {"t": "a"}]
    body = c.post("/v2/dry-run", json={"rule": rule, "events": evs}).json()
    assert [e["index"] for e in body["event_errors"]] == [0]
    assert len(body["matches"]) == 1


def test_run_dry_stops_at_match_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    import patternstudio.api.dryrun as d

    monkeypatch.setattr(d, "MAX_MATCHES", 2)
    res = d.run_dry(Rule.model_validate(v2()), [{"t": 5}] * 50)
    assert len(res.matches) == 2
    assert res.stats["matches_truncated"] is True and res.stats["stopped_early"] is True
    assert res.stats["events_processed"] == 3  # the third event produced the dropped match


def test_run_dry_response_size_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    import patternstudio.api.dryrun as d

    monkeypatch.setattr(d, "MAX_RESPONSE_BYTES", 1500)
    res = d.run_dry(Rule.model_validate(v2()), [{"t": 5, "p": "x" * 100}] * 100)
    assert 0 < len(res.matches) < 100
    assert res.stats["response_truncated"] is True and res.stats["stopped_early"] is True
    assert len(json.dumps(res.matches)) <= 1600


def test_hint_only_for_deadline_rules() -> None:
    from patternstudio.api.dryrun import run_dry

    res = run_dry(Rule.model_validate(v2()), [{"t": 5}])
    assert "hint" not in res.stats


def test_event_errors_capped_at_1000() -> None:
    import patternstudio.api.dryrun as d

    res = d.run_dry(Rule.model_validate(v2()), ["x"] * 1100)
    assert len(res.event_errors) == 1000
    assert res.stats["events_rejected"] == 1100
    assert res.stats["event_errors_truncated"] is True


def test_hint_not_for_within_only_rules() -> None:
    from patternstudio.api.dryrun import run_dry

    rule = seq_rule()
    rule["pattern"]["within_ms"] = 1000
    res = run_dry(Rule.model_validate(rule), [{"t": "a", "k": "x"}])
    assert "hint" not in res.stats


def test_settings_validation() -> None:
    for bad in (0.0, -1.0, float("nan"), float("inf")):
        with pytest.raises(ValueError, match="dryrun_timeout_s"):
            Settings(dryrun_timeout_s=bad)
    with pytest.raises(ValueError, match="dryrun_max_concurrent"):
        Settings(dryrun_max_concurrent=0)
    for bad_s in ("nan", "inf", "0", "-3"):
        with pytest.raises(ValueError, match="PATTERNSTUDIO_API_DRYRUN_TIMEOUT_S"):
            Settings.from_env({"PATTERNSTUDIO_API_DRYRUN_TIMEOUT_S": bad_s})
    with pytest.raises(ValueError, match="PATTERNSTUDIO_API_DRYRUN_MAX_CONCURRENT"):
        Settings.from_env({"PATTERNSTUDIO_API_DRYRUN_MAX_CONCURRENT": "0"})


def _join() -> dict[str, Any]:
    rule = seq_rule("join")
    for step, stream in zip(rule["pattern"]["steps"], ("order", "payment"), strict=True):
        step["event"]["stream"] = stream
    return rule


def test_each_event_can_have_its_stream(c: TestClient) -> None:
    events = [{"t": "a", "k": 1}, "x", {"t": "b", "k": 1}, {"t": "b", "k": 1}]
    body = {"rule": _join(), "events": events}
    out = c.post("/v2/dry-run", json={**body, "streams": ["order"] * 2 + ["order", "payment"]})
    assert [m["event_ids"] for m in out.json()["matches"]] == [["dry-run:0:0", "dry-run:0:3"]]
    assert [e["index"] for e in out.json()["event_errors"]] == [1]
    assert c.post("/v2/dry-run", json={**body, "stream": "order"}).json()["matches"] == []


@pytest.mark.parametrize(
    "more",
    [
        {"streams": []},
        {"streams": ["a", "b"]},
        {"streams": [""]},
        {"streams": ["x" * 65]},
        {"streams": [1]},
        {"streams": ["a"], "stream": "a"},
    ],
)
def test_streams_that_do_not_fit_the_events(c: TestClient, more: dict[str, Any]) -> None:
    r = c.post("/v2/dry-run", json={"rule": v2(), "events": [{"t": 5}], **more})
    assert (r.status_code, r.json()["error"]["code"]) == (422, "validation_error")


def test_dry_run_reports_type_mismatch(c: TestClient) -> None:
    rule = threshold("temp", ">", 50)
    body = c.post("/v2/dry-run", json={"rule": rule, "events": [{"temp": "75"}] * 2}).json()
    assert body["matches"] == []
    assert body["type_mismatches"] == [
        {"path": "pattern", "field": "temp", "expected": "number", "got": "string", "events": 2}
    ]


def test_type_mismatches_name_each_place_and_type(c: TestClient) -> None:
    rule = sequence(
        cmp("kind", "==", "order"),
        {"kind": "event", "stream": "pay", "where": cmp("paid", "==", True)},
        {"kind": "and", "items": [cmp("code", "starts_with", "A"), cmp("n", "in", [1, 2])]},
    )
    events = [
        {"kind": "order", "paid": 1, "code": 7, "n": "1"},  # paid: wrong stream for step 1
        {"kind": 1, "code": "A1", "n": 1, "other": "x"},
        {"kind": None, "code": None},  # null is a missing field
        {"kind": True},
    ]
    body = c.post("/v2/dry-run", json={"rule": rule, "events": events}).json()
    keys = ("path", "field", "expected", "got", "events")
    assert body["type_mismatches"] == [
        dict(zip(keys, row, strict=True))
        for row in [
            ("pattern.steps.0.event", "kind", "string", "number", 1),
            ("pattern.steps.0.event", "kind", "string", "boolean", 1),
            ("pattern.steps.2.event", "code", "string", "number", 1),
            ("pattern.steps.2.event", "n", "number", "string", 1),
        ]
    ]
    clean = c.post("/v2/dry-run", json={"rule": rule, "events": [{"kind": "order"}]}).json()
    assert clean["type_mismatches"] == []


def test_type_mismatches_check_the_field_a_window_aggregates(c: TestClient) -> None:
    rule = window("sliding", "temp", "avg", ">", 50, size_ms=60_000, where=cmp("zone", "==", "a"))
    events = [
        {"zone": "a", "temp": "75"},  # text is no number (R9, R11): the window leaves it out
        {"zone": "a", "temp": True},
        {"zone": 1, "temp": 60},
        {"zone": "a", "temp": [1]},
        {"zone": "a"},  # a missing field is not checked
        {"zone": "a", "temp": 80},
    ]
    body = c.post("/v2/dry-run", json={"rule": rule, "events": events}).json()
    keys = ("path", "field", "expected", "got", "events")
    assert body["type_mismatches"] == [
        dict(zip(keys, row, strict=True))
        for row in [
            ("pattern", "temp", "number", "string", 1),
            ("pattern", "temp", "number", "boolean", 1),
            ("pattern", "temp", "number", "array", 1),
            ("pattern", "zone", "string", "number", 1),
        ]
    ]
    assert [m["details"]["count"] for m in body["matches"]] == [1]


def test_a_window_inside_a_composite_is_checked_at_its_place(c: TestClient) -> None:
    item = window("tumbling", "temp", "sum", ">", 1000, size_ms=60_000)["pattern"]
    rule = {
        **threshold("temp", "between", [100, 200]),
        "pattern": {
            "kind": "any_of",
            "items": [{"kind": "event", "where": cmp("temp", "between", [100, 200])}, item],
        },
    }
    body = c.post("/v2/dry-run", json={"rule": rule, "events": [{"temp": "5"}]}).json()
    assert [(m["path"], m["got"]) for m in body["type_mismatches"]] == [
        ("pattern.items.0", "string"),
        ("pattern.items.1", "string"),
    ]

"""``scripts/compare_alerts.py`` and ``scripts/event_generator.py``: the four numbers of a lab run."""

from __future__ import annotations

import io
import json
import random
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from patternstudio.engine.engine import Engine
from patternstudio.ir.models import Rule
from scripts import compare_alerts as cmp
from scripts import event_generator as gen

T0 = 1_700_000_000_000

A = {"match_id": "a", "rule_id": "r", "rule_name": "n", "ts_ms": T0}
B = {"match_id": "b", "rule_id": "r", "rule_name": "n", "ts_ms": T0}
C = {"match_id": "c", "rule_id": "r", "rule_name": "n", "ts_ms": T0}


def _cmp(field: str, value: object) -> dict:
    return {"kind": "cmp", "field": field, "op": "==", "value": value}


def _event(alias: str | None, stream: str, kind: str) -> dict:
    return {"kind": "event", "alias": alias, "stream": stream, "where": _cmp("type", kind)}


def absence(within_ms: int = 10_000, name: str = "no payment") -> Rule:
    """An order (stream ``a``) without a payment (stream ``b``) within the limit."""
    return Rule.model_validate(
        {
            "id": "no-pay",
            "name": name,
            "partition_by": ["user"],
            "pattern": {
                "kind": "sequence",
                "within_ms": within_ms,
                "steps": [
                    {"event": _event("order", "a", "order")},
                    {"mode": "not", "event": _event(None, "b", "pay")},
                ],
            },
        }
    )


def single(name: str = "big", value: str = "order") -> Rule:
    return Rule.model_validate(
        {"id": "single", "name": name, "pattern": _event("e", "a", value), "partition_by": []}
    )


def record(
    offset: int,
    body: dict | None,
    ts_ms: int,
    stream: str | None = "a",
    *,
    partition: int = 0,
    append_time: bool = True,
    headers: tuple = (),
) -> cmp.DumpRecord:
    if stream is not None:
        headers = (*headers, ("patternstudio-stream", stream.encode()))
    value = b"" if body is None else json.dumps(body).encode()
    return cmp.DumpRecord("events", partition, offset, None, value, ts_ms, append_time, headers)


def marker(offset: int, ts_ms: int, *, partition: int = 0) -> cmp.DumpRecord:
    return record(
        offset,
        None,
        ts_ms,
        None,
        partition=partition,
        headers=(("patternstudio-time", b"1"),),
    )


ORDER = {"type": "order", "user": "u1", "run": "x", "number": 1}
PAY = {"type": "pay", "user": "u1", "run": "x", "number": 2}


def changes(*rules: Rule) -> list[cmp.RuleChange]:
    return [cmp.RuleChange(rule.id, rule) for rule in rules]


# ------------------------------------------------------------------------------ compare
def test_four_numbers() -> None:
    r = cmp.compare({"a": A, "b": B}, [A, A, C], late_ms=60_000)
    assert (r.missing, r.false, r.repeated) == (["b"], ["c"], 1)
    assert r.late is None and r.unmeasured == 2 and r.lost_events == []


def test_late_counts_from_ts_ms_to_emitted_at_ms() -> None:
    got = [A | {"emitted_at_ms": A["ts_ms"] + 60_001}]
    assert cmp.compare({"a": A}, got, 60_000).late == 1
    assert cmp.compare({"a": A}, [A | {"emitted_at_ms": A["ts_ms"] + 60_000}], 60_000).late == 0


def test_a_repeat_long_after_does_not_make_an_alert_late() -> None:
    got = [A | {"emitted_at_ms": T0 + 1}, A | {"emitted_at_ms": T0 + 600_000}]
    r = cmp.compare({"a": A}, got, 60_000)
    assert (r.late, r.repeated) == (0, 1)


def test_a_rule_checked_by_version_only() -> None:
    known = A | {"match_id": "v", "rule_id": "changed", "rule_name": "v2"}
    unknown = A | {"match_id": "w", "rule_id": "changed", "rule_name": "v9"}
    r = cmp.compare({}, [known, unknown], 60_000, version_only={"changed": {"v1", "v2"}})
    assert (r.missing, r.false) == ([], ["w"])


# ------------------------------------------------------------------------------ the journal
def _line(number: int, outcome: str) -> dict:
    return {
        "run": "x",
        "number": number,
        "stream": "a",
        "key": "u1",
        "outcome": outcome,
        "time": T0,
    }


def test_confirmed_event_that_is_not_in_the_topic() -> None:
    log = [record(0, ORDER, T0)]
    journal = [_line(1, "stored"), _line(17, "stored")]
    assert cmp.lost_events(journal, log) == [17]


def test_unknown_outcome_is_not_a_loss() -> None:
    journal = [_line(17, "unknown"), _line(18, "refused")]
    assert cmp.lost_events(journal, []) == []


def test_an_event_of_another_run_does_not_hide_a_loss() -> None:
    log = [record(0, ORDER | {"run": "earlier"}, T0), marker(1, T0 + 1)]
    assert cmp.lost_events([_line(1, "stored")], log) == [1]


def test_a_refused_event_in_the_topic_is_named() -> None:
    """The server said it was not stored: a client that sends it again stores it twice."""
    log = [record(0, ORDER, T0)]
    stored = cmp._Stored()
    for line in (_line(1, "refused"), _line(2, "refused"), _line(3, "unknown")):
        stored.add(line)
    for item in log:
        stored.see(item)
    assert stored.refused_present() == [1] and stored.lost() == []


def test_a_refused_event_in_the_topic_fails_the_run(tmp_path) -> None:
    events = [record(0, ORDER, T0)]
    alert = next(iter(cmp.replay(changes(single()), events).values()))
    journal = tmp_path / "journal.jsonl"
    journal.write_text(
        json.dumps(_line(1, "refused")) + "\n" + json.dumps(_line(2, "stored")) + "\n"
    )
    code, report = _run(tmp_path, events, [alert], "--journal", str(journal))
    assert code == 1 and report["refused_in_topic"] == [1] and report["lost_events"] == [2]
    journal.write_text(
        json.dumps(_line(1, "stored")) + "\n" + json.dumps(_line(2, "refused")) + "\n"
    )
    code, report = _run(tmp_path, events, [alert], "--journal", str(journal))
    assert code == 0 and report["refused_in_topic"] == [] and report["lost_events"] == []


# ------------------------------------------------------------------------------ replay
def test_replay_uses_append_time_and_time_markers() -> None:
    # the event claims another time; only the append times count, and only the marker fires
    order = ORDER | {"timestamp": T0 - 500_000}
    without = [record(0, order, T0)]
    assert cmp.replay(changes(absence()), without) == {}

    engine = Engine()
    engine.add_rule(absence())
    engine.on_event(order, T0 - 500_000, "a", event_id="events:0:0", now_ms=T0)
    expected_id = engine.on_watermark(T0 + 10_000)[0].match_id
    log_with_marker = [*without, marker(1, T0 + 10_001)]
    assert set(cmp.replay(changes(absence()), log_with_marker)) == {expected_id}


def test_replay_fires_only_past_the_deadline() -> None:
    log = [record(0, ORDER, T0), marker(1, T0 + 10_000)]
    assert cmp.replay(changes(absence()), log) == {}


def test_an_event_at_exactly_the_limit_still_cancels_an_absence() -> None:
    log = [record(0, ORDER, T0), record(1, PAY, T0 + 10_000, "b"), marker(2, T0 + 60_000)]
    assert cmp.replay(changes(absence()), log) == {}


def test_time_never_steps_back_in_a_partition() -> None:
    # the second order is appended "before" the first: it counts at the first one's time
    late = ORDER | {"user": "u2"}
    log = [record(0, ORDER, T0), record(1, late, T0 - 8_000), marker(2, T0 + 5_000)]
    assert cmp.replay(changes(absence()), log) == {}
    log.append(marker(3, T0 + 10_001))
    assert len(cmp.replay(changes(absence()), log)) == 2


def test_a_good_event_after_a_step_back_of_hours_is_not_left_out() -> None:
    """As in the worker, an event is from the future if it is ahead of the largest append time."""
    pay = PAY | {"timestamp": T0 + 5000}
    log = [record(0, ORDER, T0), record(1, pay, T0 - 7_200_000, "b"), marker(2, T0 + 60_000)]
    assert cmp.replay(changes(absence()), log) == {}


def test_each_partition_has_its_own_time() -> None:
    log = [record(0, ORDER, T0), marker(0, T0 + 60_000, partition=1)]
    assert cmp.replay(changes(absence()), log) == {}


def test_replay_takes_the_stream_from_the_header() -> None:
    log = [record(0, ORDER, T0, "b"), record(1, ORDER, T0, None)]
    assert cmp.replay(changes(single()), log) == {}
    found = cmp.replay(changes(single()), log, default_stream="a")
    assert [alert["event_ids"] for alert in found.values()] == [["events:0:1"]]


@pytest.mark.parametrize(
    "headers",
    [
        (("patternstudio-stream", b"a"), ("patternstudio-stream", b"b")),
        (("patternstudio-stream", b"\xff"),),
    ],
)
def test_replay_skips_a_bad_stream_header(headers: tuple) -> None:
    log = [record(0, ORDER, T0, None, headers=headers)]
    assert cmp.replay(changes(single()), log, default_stream="a") == {}


def test_replay_refuses_a_log_without_append_times() -> None:
    with pytest.raises(cmp.CompareError, match="LogAppendTime"):
        cmp.replay(changes(single()), [record(0, ORDER, T0, append_time=False)])


def test_replay_changes_rules_at_their_offset() -> None:
    log = [record(n, ORDER, T0 + n) for n in range(4)]
    rules = [
        cmp.RuleChange("single", single("v1"), offsets=1),
        cmp.RuleChange("single", None, offsets={0: 3}),
    ]
    found = cmp.replay(rules, log)
    assert sorted(a["event_ids"][0] for a in found.values()) == ["events:0:1", "events:0:2"]


def test_an_unchanged_rule_keeps_its_state_and_a_changed_one_does_not() -> None:
    log = [record(0, ORDER, T0), marker(1, T0 + 20_000)]
    same = [*changes(absence()), cmp.RuleChange("no-pay", absence(), offsets=1)]
    assert len(cmp.replay(same, log)) == 1
    other = [*changes(absence()), cmp.RuleChange("no-pay", absence(15_000), offsets=1)]
    assert cmp.replay(other, log) == {}


def test_a_version_only_rule_is_not_expected() -> None:
    rules = [cmp.RuleChange("single", single(), version_only=True)]
    assert cmp.replay(rules, [record(0, ORDER, T0)]) == {}


# ------------------------------------------------------------------------------ files
def test_rules_file_with_changes_at_a_time() -> None:
    text = json.dumps(
        [
            absence().model_dump(mode="json"),
            {"rule_id": "single", "rule": single("v1").model_dump(mode="json"), "at_ms": T0 + 1},
            {"rule_id": "single", "rule": None, "at_ms": T0 + 99, "version_only": True},
        ]
    )
    first, added, removed = cmp.read_rules(text)
    assert (first.rule_id, first.offsets, first.version_only) == ("no-pay", 0, False)
    assert added.at_ms == T0 + 1
    assert removed.rule is None and removed.at_ms == T0 + 99 and removed.version_only


def test_a_change_at_a_time_applies_from_the_first_record_of_that_time() -> None:
    log = [record(0, ORDER, T0), record(1, ORDER, T0 + 5), record(2, ORDER, T0 + 3)]
    rules = [cmp.RuleChange("single", single(), at_ms=T0 + 5)]
    found = cmp.replay(rules, log)  # once applied, it stays, though time steps back
    assert sorted(a["event_ids"][0] for a in found.values()) == ["events:0:1", "events:0:2"]


def test_alert_log_of_a_webhook_receiver_and_of_a_stream_client() -> None:
    lines = [
        json.dumps(A),
        json.dumps({"body": B}),
        json.dumps({"body": json.dumps(C)}),
        "id: 4",
        "event: alert",
        "data: " + json.dumps(A),
        "",
        ": keep-alive",
        "event: gap",
        'data: {"oldest_seq": 3}',
    ]
    alerts, skipped = cmp.read_alert_log(lines)
    assert [a["match_id"] for a in alerts] == ["a", "b", "c", "a"]
    assert skipped == 1  # the gap


def test_a_broken_line_of_an_alert_log_is_not_passed_over() -> None:
    with pytest.raises(cmp.CompareError, match="line 2"):
        cmp.read_alert_log([json.dumps(A), '{"match_id": "b'])


# ------------------------------------------------------------------------------ Kafka dump
class _Message:
    def __init__(self, offset: int, value: bytes | None, kind: int, headers: object = None):
        self._offset, self._value, self._kind, self._headers = offset, value, kind, headers

    def error(self) -> None:
        return None

    def topic(self) -> str:
        return "events"

    def partition(self) -> int:
        return 0

    def offset(self) -> int:
        return self._offset

    def key(self) -> bytes:
        return b"k"

    def value(self) -> bytes | None:
        return self._value

    def timestamp(self) -> tuple[int, int]:
        return self._kind, T0

    def headers(self) -> object:
        return self._headers


class _Consumer:
    def __init__(self, messages: list, high: int) -> None:
        self.messages, self.high, self.closed, self.read = list(messages), high, False, 0
        self.low = 0

    def list_topics(self, topic: str, timeout: float) -> object:
        meta = type("Topic", (), {"partitions": {0: None}, "error": None})()
        return type("Cluster", (), {"topics": {topic: meta}})()

    def get_watermark_offsets(self, tp: object, timeout: float) -> tuple[int, int]:
        return self.low, self.high

    def assign(self, partitions: list) -> None:
        pass

    def poll(self, timeout: float) -> object:
        if not self.messages:
            return None
        message = self.messages.pop(0)
        self.read = message.offset() + 1
        return message

    def position(self, partitions: list) -> list:
        return [type("TP", (), {"partition": 0, "offset": self.read})()]

    def close(self) -> None:
        self.closed = True


def test_dump_keeps_the_timestamp_type_and_the_headers() -> None:
    consumer = _Consumer(
        [_Message(0, b"{}", 2, [("h", b"1")]), _Message(1, None, 1)],
        high=2,
    )
    first, second = cmp.dump_topic(consumer, "events", tp=lambda *a: a)
    assert (first.append_time, first.headers, first.ts_ms) == (True, (("h", b"1"),), T0)
    assert (second.append_time, second.headers, second.value) == (False, (), b"")


def test_dump_stops_with_an_error_if_it_cannot_reach_the_end() -> None:
    consumer = _Consumer([_Message(0, b"{}", 2)], high=5)
    ticks = iter(range(0, 1000, 10))
    with pytest.raises(cmp.CompareError, match="end"):
        list(cmp.dump_topic(consumer, "events", tp=lambda *a: a, monotonic=lambda: next(ticks)))


# ------------------------------------------------------------------------------ the command
def _run(
    tmp_path,
    events: list,
    alerts: list,
    *extra: str,
    rules: list[Rule] | None = None,
    now_ms: int = T0 + 1_000,
) -> tuple[int, dict]:
    path = tmp_path / "rules.json"
    path.write_text(json.dumps([r.model_dump(mode="json") for r in rules or [single()]]))
    values = [
        a
        if isinstance(a, cmp.DumpRecord)
        else cmp.DumpRecord(
            "alerts", 0, n, None, a if isinstance(a, bytes) else json.dumps(a).encode(), T0
        )
        for n, a in enumerate(alerts)
    ]
    out = io.StringIO()
    code = cmp.main(
        ["--bootstrap", "x:1", "--events-topic", "events", "--rules", str(path),
         "--alerts-topic", "alerts", *extra],
        dump=lambda args, topic: events if topic == "events" else values,
        out=out,
        now_ms=lambda: now_ms,
    )  # fmt: skip
    return code, json.loads(out.getvalue())


def _expected(events: list, rule: Rule | None = None) -> dict:
    return next(iter(cmp.replay(changes(rule or single()), events).values()))


def _upgrade_log() -> list:
    """CreateTime first, as under 2.0, then append times after the switch of the topic."""
    order2 = ORDER | {"number": 3}
    return [
        record(0, ORDER, T0, append_time=False),
        record(1, PAY, T0 + 10, append_time=False),
        record(2, order2, T0 + 20),
    ]


def test_by_event_ids_judges_a_log_that_began_with_create_time(tmp_path) -> None:
    events = _upgrade_log()
    with pytest.raises(cmp.CompareError, match="--by-event-ids"):
        cmp.replay(changes(single()), events)  # no append time: no verdict without the option
    # a worker timed the events by its own clock: other ts_ms, other match_id, same records
    got = []
    for alert in cmp.replay(changes(single()), events, create_time=True).values():
        got.append(alert | {"match_id": "clock-" + alert["match_id"], "ts_ms": T0 + 5_000})
    assert len(got) == 2
    code, report = _run(tmp_path, events, got, "--by-event-ids", now_ms=T0 + 30)
    assert code == 0, report
    assert report["sources"]["alerts"]["missing"] == []
    assert report["sources"]["alerts"]["late"] is None
    assert report["expected"] == 2


def test_by_event_ids_names_the_rule_and_the_records(tmp_path) -> None:
    events = _upgrade_log()
    [first, second] = cmp.replay(changes(single()), events, create_time=True).values()
    other = first | {"event_ids": ["events:0:1"]}  # the pay, which the rule does not take
    code, report = _run(tmp_path, events, [first, other], "--by-event-ids", now_ms=T0 + 30)
    assert code == 1
    found = report["sources"]["alerts"]
    assert found["missing"] == [json.dumps(["single", second["event_ids"]])]
    assert found["false"] == [json.dumps(["single", ["events:0:1"]])]
    assert cmp.by_event_ids({"match_id": "m", "rule_id": "r"})["match_id"] == "m"


def test_by_event_ids_keeps_the_match_id_of_the_alert() -> None:
    alert = {"match_id": "m-1", "rule_id": "r", "event_ids": ["events:0:4"]}
    kept = cmp.by_event_ids(alert)
    assert kept["match_id"] == json.dumps(["r", ["events:0:4"]])
    assert kept["raw_match_id"] == "m-1"  # tells a copy (same) from a second alert (other)


def test_exit_code_and_report(tmp_path) -> None:
    events = [record(0, ORDER, T0)]
    alert = next(iter(cmp.replay(changes(single()), events).values()))
    code, report = _run(tmp_path, events, [alert, alert])
    assert code == 0 and report["expected"] == 1
    assert report["sources"]["alerts"] == {
        "missing": [], "false": [], "repeated": 1, "late": None, "unmeasured": 1,
        "differs": [], "skipped_lines": 0,
    }  # fmt: skip

    code, report = _run(tmp_path, events, [])
    assert code == 1 and report["sources"]["alerts"]["missing"] == [alert["match_id"]]


def test_a_webhook_log_and_a_journal_can_fail_the_run(tmp_path) -> None:
    events = [record(0, ORDER, T0)]
    alert = next(iter(cmp.replay(changes(single()), events).values()))
    hook = tmp_path / "hook.log"
    hook.write_text("")
    code, report = _run(tmp_path, events, [alert], "--webhook-log", str(hook))
    assert code == 1 and report["sources"]["webhook"]["missing"] == [alert["match_id"]]

    journal = tmp_path / "journal.jsonl"
    journal.write_text(json.dumps(_line(9, "stored")) + "\n")
    code, report = _run(tmp_path, events, [alert], "--journal", str(journal))
    assert code == 1 and report["lost_events"] == [9]


def test_nothing_to_compare_is_not_a_success(tmp_path) -> None:
    rules = tmp_path / "rules.json"
    rules.write_text("[]")
    code = cmp.main(
        ["--bootstrap", "x:1", "--events-topic", "events", "--rules", str(rules),
         "--alerts-topic", "alerts"],
        dump=lambda args, topic: [],
        out=io.StringIO(),
    )  # fmt: skip
    assert code == 2


# ------------------------------------------------------------------- nothing compared is no success
def test_nothing_expected_is_inconclusive(tmp_path) -> None:
    events = [record(0, PAY, T0)]
    code, report = _run(tmp_path, events, [])
    assert code == 2 and report["expected_by_rule"] == {"single": 0}
    assert any("expected" in reason for reason in report["inconclusive"])
    code, report = _run(tmp_path, events, [], "--allow-empty")
    assert code == 0 and report["inconclusive"] == []


def test_the_expected_alerts_are_counted_per_rule(tmp_path) -> None:
    events = [record(0, ORDER, T0)]
    code, report = _run(tmp_path, events, [_expected(events)], rules=[single(), absence()])
    assert code == 0 and report["expected_by_rule"] == {"single": 1, "no-pay": 0}


def test_a_deadline_that_only_the_end_of_the_run_passes_is_overdue(tmp_path) -> None:
    events = [record(0, ORDER, T0)]  # nobody wrote the marker
    rules = [single(), absence()]
    alert = _expected(events)
    code, report = _run(tmp_path, events, [alert], rules=rules, now_ms=T0 + 100_000)
    assert code == 1 and len(report["overdue"]) == 1
    # not yet due: within the margin in which the worker may still write
    code, report = _run(tmp_path, events, [alert], rules=rules, now_ms=T0 + 70_000)
    assert code == 0 and report["overdue"] == []


def test_the_end_of_the_run_is_at_least_the_newest_append_time(tmp_path) -> None:
    events = [record(0, ORDER, T0), marker(0, T0 + 200_000, partition=1)]
    code, report = _run(tmp_path, events, [_expected(events)], rules=[single(), absence()])
    assert code == 1 and len(report["overdue"]) == 1


def test_an_overdue_alert_that_did_arrive_is_not_also_false(tmp_path) -> None:
    events = [record(0, ORDER, T0)]
    late = _expected([*events, marker(1, T0 + 20_000)], absence())
    code, report = _run(tmp_path, events, [late], rules=[absence()], now_ms=T0 + 100_000)
    assert code == 1 and report["sources"]["alerts"]["false"] == []


def test_a_rule_removed_after_the_last_event_is_not_overdue() -> None:
    events = [record(0, ORDER, T0)]
    rules = [*changes(absence()), cmp.RuleChange("no-pay", None, offsets={}, at_ms=T0 + 5_000)]
    assert cmp.replay_to_end(rules, events, T0 + 100_000) == ({}, {})
    rules[1] = cmp.RuleChange("no-pay", None, offsets={}, at_ms=T0 + 50_000)
    assert len(cmp.replay_to_end(rules, events, T0 + 100_000)[1]) == 1


def test_a_journal_without_a_stored_event_is_inconclusive(tmp_path) -> None:
    events = [record(0, ORDER, T0)]
    journal = tmp_path / "journal.jsonl"
    journal.write_text("")
    code, report = _run(tmp_path, events, [_expected(events)], "--journal", str(journal))
    assert code == 2 and report["journal"] == {}
    journal.write_text(json.dumps(_line(1, "unknown")) + "\n")
    code, report = _run(tmp_path, events, [_expected(events)], "--journal", str(journal))
    assert code == 2 and report["journal"] == {"unknown": 1}
    journal.write_text(json.dumps(_line(1, "stored")) + "\n")
    code, report = _run(tmp_path, events, [_expected(events)], "--journal", str(journal))
    assert code == 0 and report["journal"] == {"stored": 1}


@pytest.mark.parametrize("junk", [b"not json", b'{"rule_id": "single"}', b"", b"[1]", b"\xff"])
def test_junk_in_the_alerts_topic_is_false(tmp_path, junk: bytes) -> None:
    events = [record(0, ORDER, T0)]
    code, report = _run(tmp_path, events, [_expected(events), junk])
    assert code == 1
    assert report["sources"]["alerts"]["false"] == ["no match_id at partition 0 offset 1"]


def test_skipped_lines_of_a_receiver_are_counted(tmp_path) -> None:
    events = [record(0, ORDER, T0)]
    hook = tmp_path / "hook.log"
    hook.write_text(json.dumps(_expected(events)) + '\n{"status": "up"}\n')
    code, report = _run(tmp_path, events, [_expected(events)], "--webhook-log", str(hook))
    assert code == 0 and report["sources"]["webhook"]["skipped_lines"] == 1


def test_late_is_unknown_without_emitted_at_ms() -> None:
    measured = A | {"emitted_at_ms": T0 + 61_000}
    r = cmp.compare({"a": A, "b": B}, [measured, B], 60_000)
    assert (r.late, r.unmeasured) == (1, 1)
    assert cmp.compare({"b": B}, [B], 60_000).late is None


def test_time_and_values_of_an_alert_are_compared() -> None:
    a = A | {"details": {"count": 3, "value": 0.1 + 0.2, "agg": "sum"}}
    same = a | {"details": {"count": 3, "value": 0.3}}
    assert cmp.compare({"a": a}, [same], 1).differs == []
    assert cmp.compare({"a": a}, [a | {"ts_ms": T0 + 1}], 1).differs == ["a"]
    assert cmp.compare({"a": a}, [a | {"details": {"count": 4, "value": 0.3}}], 1).differs == ["a"]
    assert cmp.compare({"a": a}, [a | {"details": {"count": 3, "value": 1.0}}], 1).differs == ["a"]
    cut = {k: v for k, v in a.items() if k != "details"} | {"truncated": True}
    assert cmp.compare({"a": a}, [cut], 1).differs == []


def test_an_alert_with_another_time_fails_the_run(tmp_path) -> None:
    events = [record(0, ORDER, T0)]
    alert = _expected(events) | {"ts_ms": T0 + 5}
    code, report = _run(tmp_path, events, [alert])
    assert code == 1 and report["sources"]["alerts"]["differs"] == [alert["match_id"]]


# ------------------------------------------------------------------------------ large runs
class _Counted:
    """A record that says how many of its kind are alive."""

    alive = 0
    most = 0
    key, append_time, topic, partition = None, True, "events", 0
    headers = (("patternstudio-stream", b"a"),)

    def __init__(self, offset: int) -> None:
        self.offset, self.ts_ms = offset, T0 + offset
        self.value = json.dumps({"type": "order", "run": "x", "number": offset}).encode()
        _Counted.alive += 1
        _Counted.most = max(_Counted.most, _Counted.alive)

    def __del__(self) -> None:
        _Counted.alive -= 1


def test_the_command_does_not_hold_the_dump_in_memory(tmp_path) -> None:
    rules = tmp_path / "rules.json"
    rules.write_text(json.dumps([absence().model_dump(mode="json")]))
    journal = tmp_path / "journal.jsonl"
    journal.write_text("".join(json.dumps(_line(n, "stored")) + "\n" for n in range(2_000)))
    out = io.StringIO()
    cmp.main(
        ["--bootstrap", "x:1", "--events-topic", "events", "--rules", str(rules),
         "--alerts-topic", "alerts", "--journal", str(journal)],
        dump=lambda args, topic: (_Counted(n) for n in range(2_000 if topic == "events" else 0)),
        out=out,
        now_ms=lambda: T0,
    )  # fmt: skip
    report = json.loads(out.getvalue())
    assert report["events"] == 2_000 and report["lost_events"] == []
    assert _Counted.most <= 3


# ------------------------------------------------------------------------------ repeats (--dedup)
def _resent(offset: int, body: dict, ts_ms: int, event_id: bytes, partition: int = 0) -> object:
    return record(offset, body, ts_ms, partition=partition,
                  headers=(("patternstudio-event-id", event_id),))  # fmt: skip


def _alert_record(partition: int, offset: int, alert: dict) -> cmp.DumpRecord:
    return cmp.DumpRecord("alerts", partition, offset, None, json.dumps(alert).encode(), T0)


def _log(path, alerts: list) -> str:
    path.write_text("".join(json.dumps({"body": a}) + "\n" for a in alerts), encoding="utf-8")
    return str(path)


def test_dedup_counts_repeats_in_the_raw_topics_and_none_at_the_consumers(tmp_path) -> None:
    """The events topic holds a batch sent again (the first try stored only its position 1, the
    retry both), the alerts topic an alert twice; the consumers got each alert once."""
    first = ORDER | {"number": 2}
    second = ORDER | {"number": 3}
    events = [
        record(0, ORDER, T0),
        _resent(1, second, T0 + 10, b"b1/1"),
        _resent(2, first, T0 + 20, b"b1/0"),
        _resent(3, second, T0 + 20, b"b1/1"),  # the retry: position 1 again, so a repeat
    ]
    wanted = list(cmp.replay(changes(single()), events[:3]).values())
    assert len({a["match_id"] for a in wanted}) == 3
    topic = [_alert_record(0, n, a) for n, a in enumerate(wanted)]
    topic.append(_alert_record(1, 0, wanted[0]))  # a copy, in another partition
    hooks = [_log(tmp_path / f"hook{n}.log", wanted) for n in range(3)]
    streams = [_log(tmp_path / f"stream{n}.log", wanted[::-1]) for n in range(2)]
    logs = [x for h in hooks for x in ("--webhook-log", h)]
    logs += [x for s in streams for x in ("--stream-log", s)]

    code, report = _run(tmp_path, events, topic, "--dedup", *logs, now_ms=T0 + 30)
    assert code == 0, report
    assert report["dedup"]["repeated_raw"] == 2
    assert report["dedup"]["repeated_at_consumers"] == 0
    assert (report["dedup"]["repeated_alerts"], report["dedup"]["repeated_events"]) == (1, 1)
    names = ["alerts", "webhook", "webhook-2", "webhook-3", "stream", "stream-2"]
    assert report["dedup"]["by_consumer"] == dict.fromkeys(names, 0)
    assert all(
        report["sources"][n]["missing"] == report["sources"][n]["false"] == [] for n in names
    )

    # without the event ids the replay runs the resent event again and expects a fourth alert
    code, report = _run(tmp_path, events, topic, *logs, now_ms=T0 + 30)
    assert code == 1 and len(report["sources"]["alerts"]["missing"]) == 1
    assert report["sources"]["alerts"]["repeated"] == 1 and "dedup" not in report


def test_dedup_fails_a_run_whose_consumer_got_an_alert_twice(tmp_path) -> None:
    events = [record(0, ORDER, T0)]
    alert = _expected(events)
    hook = _log(tmp_path / "hook.log", [alert, alert])
    code, report = _run(tmp_path, events, [alert, alert], "--dedup", "--webhook-log", hook)
    assert code == 1
    assert report["dedup"]["by_consumer"] == {"alerts": 0, "webhook": 1}
    assert (report["dedup"]["repeated_raw"], report["dedup"]["repeated_at_consumers"]) == (1, 1)


def test_dedup_keeps_a_copy_beyond_the_window_of_the_alerts(tmp_path) -> None:
    events = [record(0, ORDER, T0)]
    alert = _expected(events)
    copy = alert | {"ts_ms": alert["ts_ms"] + 1_001}  # the same match_id, a second later
    code, report = _run(
        tmp_path, events, [alert, copy], "--dedup", "--alert-dedup-window-ms", "1000"
    )
    assert report["dedup"]["repeated_alerts"] == 0
    assert report["dedup"]["by_consumer"] == {"alerts": 1}
    assert code == 1  # a repeat at a consumer fails the run, and the copy differs in its time


def test_resent_events_are_dropped_by_id_in_their_partition_within_the_window() -> None:
    again = ORDER | {"number": 9}
    events = [
        _resent(0, ORDER, T0, b"k/0"),
        _resent(1, ORDER, T0 + 5, b"k/0"),  # a repeat
        _resent(2, again, T0 + 1_006, b"k/0"),  # past the window of the first copy: runs again
        _resent(3, ORDER, T0 + 1_007, b"route:events:0:0"),  # the id of a router never drops
        _resent(4, ORDER, T0 + 1_008, b"route:events:0:0"),
        _resent(0, ORDER, T0, b"k/0", partition=1),  # another partition
    ]
    replayer = cmp.Replay(changes(single()), event_dedup_window_ms=1_000)
    for r in events:
        replayer.feed(r)
    bound = sorted(a["event_ids"][0] for a in replayer.expected.values())
    assert bound == ["events:0:0", "events:0:2", "events:0:3", "events:0:4", "events:1:0"]
    assert replayer.repeated_events == 1
    plain = cmp.Replay(changes(single()))
    for r in events:
        plain.feed(r)
    assert len(plain.expected) == 6 and plain.repeated_events == 0


def test_a_resent_event_still_moves_the_time_of_its_partition() -> None:
    events = [
        record(0, ORDER, T0),
        _resent(1, PAY | {"user": "u2"}, T0 + 100, b"k/0"),
        _resent(2, PAY | {"user": "u2"}, T0 + 10_001, b"k/0"),  # a repeat, past the limit
    ]
    replayer = cmp.Replay(changes(absence()), event_dedup_window_ms=600_000)
    for r in events:
        replayer.feed(r)
    assert [a["rule_id"] for a in replayer.expected.values()] == ["no-pay"]
    assert replayer.repeated_events == 1


def test_replay_refuses_records_out_of_order() -> None:
    replayer = cmp.Replay(changes(single()))
    replayer.feed(record(1, ORDER, T0))
    with pytest.raises(cmp.CompareError, match="order"):
        replayer.feed(record(0, ORDER, T0))


# ------------------------------------------------------------------------------ old records
def test_dump_refuses_a_topic_that_lost_its_old_records() -> None:
    consumer = _Consumer([_Message(3, b"{}", 2)], high=4)
    consumer.low = 3
    with pytest.raises(cmp.CompareError, match="--allow-trimmed"):
        list(cmp.dump_topic(consumer, "events", tp=lambda *a: a))
    consumer = _Consumer([_Message(3, b"{}", 2)], high=4)
    consumer.low = 3
    assert len(list(cmp.dump_topic(consumer, "events", tp=lambda *a: a, allow_trimmed=True))) == 1


@pytest.mark.parametrize("code", [-140, 1])  # auto offset reset, offset out of range
def test_dump_fails_when_records_vanish_while_it_reads(code: int) -> None:
    error = type("Error", (), {"code": lambda self: code})()
    message = type("Message", (), {"error": lambda self: error})()
    consumer = _Consumer([], high=4)
    consumer.poll = lambda timeout: message
    with pytest.raises(cmp.CompareError, match="removed"):
        list(cmp.dump_topic(consumer, "events", tp=lambda *a: a))


def test_the_consumer_never_jumps_to_another_offset_on_its_own() -> None:
    args = cmp._parser().parse_args(
        ["--bootstrap", "x:1", "--events-topic", "e", "--rules", "r", "--alerts-topic", "a"]
    )
    assert cmp.consumer_config(args)["auto.offset.reset"] == "error"


# ------------------------------------------------------------------------------ generator
@pytest.mark.parametrize(
    ("status", "body", "expected"),
    [
        (202, {"accepted": 3, "rejected": []}, ["stored", "stored", "stored"]),
        (202, {"rejected": [{"index": 1, "reason": "x"}]}, ["stored", "refused", "stored"]),
        (
            202,
            {"rejected": [{"index": 0}, {"index": 2}], "failed": [2]},
            ["refused", "stored", "unknown"],
        ),
        (503, {"error": {"code": "backend_unavailable"}}, ["unknown"] * 3),
        (503, {"error": {"details": {"failed": [0]}}}, ["unknown", "refused", "refused"]),
        (422, {"error": {"code": "validation_error"}}, ["refused"] * 3),
        (502, "<html>", ["unknown"] * 3),
    ],
)
def test_outcome_of_an_answer_of_the_api(status: int, body: object, expected: list) -> None:
    assert gen.api_outcomes(status, body, 3) == expected


class _Target:
    def __init__(self) -> None:
        self.sent: list[tuple[str, int]] = []

    def send(self, stream: str, batch: list, done) -> None:
        for number, key, event in batch:
            assert event["number"] == number and event["user"] == key
            self.sent.append((stream, number))
            done(number, "stored")

    def close(self) -> None:
        pass


def test_generator_numbers_every_event_and_writes_one_line_for_each() -> None:
    target, out, now = _Target(), io.StringIO(), [0.0]

    def sleep(seconds: float) -> None:
        now[0] += seconds

    gen.generate(
        target, out, rate=50, seconds=2, streams=["a", "b"], run="x", keys=5,
        rng=random.Random(1), monotonic=lambda: now[0], sleep=sleep,
    )  # fmt: skip
    lines = [json.loads(line) for line in out.getvalue().splitlines()]
    assert sorted(line["number"] for line in lines) == list(range(1, 101))
    assert {line["stream"] for line in lines} == {"a", "b"}
    assert set(lines[0]) == {"run", "number", "stream", "key", "outcome", "time"}
    assert now[0] >= 2  # paced, not sent at once


class _Producer:
    """Delivers the first message, fails the second, keeps the third."""

    def __init__(self) -> None:
        self.calls: list = []
        self.waiting: list = []

    def produce(self, topic, key, value, headers, on_delivery) -> None:
        self.calls.append((topic, key, headers))
        if len(self.calls) == 4:
            raise ValueError("too large")
        self.waiting.append(on_delivery)

    def poll(self, timeout: float) -> int:
        return 0

    def flush(self, timeout: float) -> int:
        self.waiting[0](None, None)
        self.waiting[1]("timed out", None)
        return 1


def test_outcomes_of_the_kafka_target() -> None:
    producer, outcomes = _Producer(), {}
    target = gen.KafkaTarget(producer, "events", "user")
    batch = [(n, "u1", {"user": "u1", "number": n}) for n in (1, 2, 3, 4)]
    target.send("a", batch, outcomes.__setitem__)
    target.close()
    assert outcomes == {1: "stored", 2: "unknown", 3: "unknown", 4: "refused"}
    assert producer.calls[0] == ("events", b"u1", [("patternstudio-stream", b"a")])


def test_api_target_posts_to_the_api_and_records_what_it_answered() -> None:
    seen: list = []

    class Api(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            seen.append((self.path, self.headers["Authorization"], body["stream"]))
            answer = json.dumps({"accepted": 1, "rejected": [{"index": 1}]}).encode()
            self.send_response(202)
            self.send_header("Content-Length", str(len(answer)))
            self.end_headers()
            self.wfile.write(answer)

        def log_message(self, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Api)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    outcomes: dict = {}
    try:
        target = gen.ApiTarget(f"http://127.0.0.1:{server.server_port}", "secret")
        target.send("a", [(1, "k", {"number": 1}), (2, "k", {"number": 2})], outcomes.__setitem__)
        target.close()
    finally:
        server.shutdown()
        server.server_close()
    assert outcomes == {1: "stored", 2: "refused"}
    assert seen == [("/v2/events", "Bearer secret", "a")]


# ------------------------------------------------------------------- failures of the generator
class _Silent:
    def send(self, stream: str, batch: list, done) -> None:
        pass

    def close(self) -> None:
        pass


class _Refusing(_Silent):
    def send(self, stream: str, batch: list, done) -> None:
        for number, _, _ in batch:
            done(number, "refused")


def _generate(target, out, **more) -> object:
    now = [0.0]

    def sleep(seconds: float) -> None:
        now[0] += seconds

    return gen.generate(
        target, out, rate=10, seconds=1, streams=["a"], run="x",
        monotonic=lambda: now[0], sleep=sleep, **more,
    )  # fmt: skip


def test_generator_fails_when_the_journal_does_not_add_up() -> None:
    with pytest.raises(gen.GeneratorError, match="0 of 10"):
        _generate(_Silent(), io.StringIO())


def test_generator_reports_the_rate_it_reached() -> None:
    result = _generate(_Refusing(), io.StringIO())
    assert result.total == 10 and result.counts == {"refused": 10}
    assert 0 < result.rate <= 10


def test_generator_command_fails_when_nothing_was_stored(tmp_path, capsys) -> None:
    argv = [
        "--target", "api", "--rate", "100", "--seconds", "0.1",
        "--journal", str(tmp_path / "journal.jsonl"),
    ]  # fmt: skip
    assert gen.main(argv, target=_Refusing()) == 1
    out = capsys.readouterr()
    assert json.loads(out.out)["refused"] == 10 and "rate" in json.loads(out.out)
    assert "nothing was stored" in out.err


class _Full(io.StringIO):
    def write(self, text: str) -> int:
        raise OSError("disk full")


def test_an_error_of_a_request_thread_reaches_the_caller() -> None:
    target = gen.ApiTarget("http://127.0.0.1:9", "secret")
    target._http.post = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("down"))

    def done(number: int, outcome: str) -> None:
        raise OSError("disk full")

    target.send("a", [(1, "k", {"number": 1})], done)
    with pytest.raises(gen.GeneratorError, match="disk full"):
        target.close()
    with pytest.raises(gen.GeneratorError):
        _generate(gen.ApiTarget("http://127.0.0.1:9", "secret"), _Full())

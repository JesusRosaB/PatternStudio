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
    assert r.late == 0 and r.lost_events == []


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
    log = [record(0, ORDER, T0), record(1, ORDER, T0 + 1), marker(0, T0 + 1, partition=1)]
    first, added, removed = cmp.read_rules(text, log)
    assert (first.rule_id, first.offsets, first.version_only) == ("no-pay", 0, False)
    assert added.offsets == {0: 1, 1: 0}
    assert removed.rule is None and removed.offsets == {} and removed.version_only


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
    assert [a["match_id"] for a in cmp.read_alert_log(lines)] == ["a", "b", "c", "a"]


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

    def list_topics(self, topic: str, timeout: float) -> object:
        meta = type("Topic", (), {"partitions": {0: None}, "error": None})()
        return type("Cluster", (), {"topics": {topic: meta}})()

    def get_watermark_offsets(self, tp: object, timeout: float) -> tuple[int, int]:
        return 0, self.high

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
        cmp.dump_topic(consumer, "events", tp=lambda *a: a, monotonic=lambda: next(ticks))


# ------------------------------------------------------------------------------ the command
def _run(tmp_path, events: list, alerts: list, *extra: str) -> tuple[int, dict]:
    rules = tmp_path / "rules.json"
    rules.write_text(json.dumps([single().model_dump(mode="json")]))
    values = [
        cmp.DumpRecord("alerts", 0, n, None, json.dumps(a).encode(), T0)
        for n, a in enumerate(alerts)
    ]
    out = io.StringIO()
    code = cmp.main(
        ["--bootstrap", "x:1", "--events-topic", "events", "--rules", str(rules),
         "--alerts-topic", "alerts", *extra],
        dump=lambda args, topic: events if topic == "events" else values,
        out=out,
    )  # fmt: skip
    return code, json.loads(out.getvalue())


def test_exit_code_and_report(tmp_path) -> None:
    events = [record(0, ORDER, T0)]
    alert = next(iter(cmp.replay(changes(single()), events).values()))
    code, report = _run(tmp_path, events, [alert, alert])
    assert code == 0 and report["expected"] == 1
    assert report["sources"]["alerts"] == {"missing": [], "false": [], "repeated": 1, "late": 0}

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

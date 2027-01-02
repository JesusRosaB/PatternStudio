"""Event time on one server (R27): the embedded backend runs the event-time watermark of the worker.

The property test feeds the same events, in the same order and at the same clock, to one server and
to a worker in memory with an ``EventTimeWatermark`` (``--event-time``), and wants the same alerts.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from hypothesis import given, settings
from hypothesis import strategies as st

from patternstudio.api.__main__ import EXIT_USAGE, main
from patternstudio.api.app import create_app
from patternstudio.api.embedded import EVENT_TIME_WARNING, EmbeddedBackend
from patternstudio.api.lint import EVENT_TIME_SUGGESTED, sample_lint
from patternstudio.api.settings import Settings
from patternstudio.api.sqlite_alert_log import SqliteAlertLog, connect
from patternstudio.api.store import SqliteEngineSnapshot, SqliteRuleStore
from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule
from patternstudio.runtime import (
    EventTimeWatermark,
    ManualClock,
    MemoryBroker,
    MemoryRuleFeed,
    MemorySink,
    MemorySnapshotStore,
    RuleUpdate,
    Worker,
    WorkerConfig,
)
from patternstudio.runtime.serialize import match_to_dict
from tests.rules import window

from .conftest import TOKEN
from .live_rules import absence, cmp, rule, threshold

START_MS = 1_000_000  # the clock at the start; event timestamps are near it
NEVER_MS = 3_600_000  # a watermark interval that lets the tests tick by hand
KEYS = ("x", "y", "z")
KINDS = ("a", "b", "c")


def _seq(rid: str, first: str, then: str, within: int, **extra: Any) -> dict[str, Any]:
    return {
        "ir_version": 3,
        "id": rid,
        "name": f"name-{rid}",
        "partition_by": ["k"],
        "pattern": {
            "kind": "sequence",
            "within_ms": within,
            "steps": [
                {"event": {"kind": "event", "where": cmp("t", "==", first)}},
                {"event": {"kind": "event", "where": cmp("t", "==", then)}},
            ],
        },
        **extra,
    }


def _rules() -> list[Rule]:
    """Absences, sequences, window closes and a single-event rule, in event and processing time."""
    docs = [
        absence("absent") | {"time_semantics": "event"},
        _seq("pair", "a", "b", 2000, time_semantics="event", allowed_lateness_ms=300),
        window(
            "tumbling",
            "v",
            "count",
            ">=",
            1,
            size_ms=1000,
            emit="on_close",
            id="close",
            partition_by=["k"],
            time_semantics="event",
            allowed_lateness_ms=200,
        ),
        window(
            "session",
            "v",
            "sum",
            ">=",
            3,
            gap_ms=700,
            id="session",
            partition_by=["k"],
            time_semantics="event",
        ),
        threshold("hot", "c", "=="),
        _seq("proc", "a", "c", 1500),  # processing time: on event timestamps, as in the worker
    ]
    return [rule(doc) for doc in docs]


# ------------------------------------------------------------------------------- the two sides
Op = tuple[str, Any]


def _event(key: str, kind: str, value: int, ts: int) -> dict[str, Any]:
    return {"k": key, "t": kind, "v": value, "timestamp": ts}


@st.composite
def event_time_case(draw: st.DrawFn) -> dict[str, Any]:
    """A bound, an idle timeout, and steps: batches of events (out of order, late, several keys)
    and waits of the clock."""
    bound = draw(st.sampled_from([0, 1, 250, 1000]))
    idle = draw(st.sampled_from([None, 1000, 2500]))
    ops: list[Op] = []
    cursor = START_MS
    for _ in range(draw(st.integers(1, 14))):
        if draw(st.integers(0, 3)) == 0:
            ops.append(("wait", draw(st.integers(0, 4000))))
            continue
        batch = []
        for _ in range(draw(st.integers(1, 4))):
            cursor += draw(st.integers(0, 600))
            ts = cursor - draw(st.sampled_from([0, 0, 0, 100, 400, 1200, 3000]))
            batch.append(
                _event(
                    draw(st.sampled_from(KEYS)),
                    draw(st.sampled_from(KINDS)),
                    draw(st.integers(0, 2)),
                    ts,
                )
            )
        ops.append(("events", batch))
    return {"bound": bound, "idle": idle, "ops": ops}


def _policy(case: dict[str, Any]) -> EventTimeWatermark:
    return EventTimeWatermark(max_out_of_orderness_ms=case["bound"], idle_timeout_ms=case["idle"])


def _comparable(alert: dict[str, Any], index_of: dict[str, int]) -> dict[str, Any]:
    """An alert without what differs by design: the event ids (and the ``match_id`` made of them)
    are those of each side, so they become the index of the event; ``emitted_at_ms`` is left out."""
    out = {k: v for k, v in alert.items() if k not in ("match_id", "seq", "emitted_at_ms")}
    out["event_ids"] = [index_of[e] for e in alert["event_ids"]]
    return out


def embedded(case: dict[str, Any]) -> tuple[list[dict[str, Any]], int]:
    """The alerts of one server in event time, and its count of late events."""
    clock = ManualClock(START_MS)
    backend = EmbeddedBackend(
        clock=clock, boot="b", watermark_interval_ms=NEVER_MS, event_time=_policy(case)
    )
    for r in _rules():
        backend.apply_rule(r)
    backend.tick()
    for kind, arg in case["ops"]:
        if kind == "wait":
            clock.advance(arg)
        else:
            result = backend.ingest("default", arg)
            assert result.rejected == []
        backend.tick()
    alerts = backend.alerts().query(limit=1000)
    seqs = {f"api:b:{n}": n - 1 for n in range(1, 1000)}
    return [_comparable(a, seqs) for a in alerts], backend.info()["late_dropped"]


def worker_in_memory(case: dict[str, Any], *, event_time: bool) -> tuple[list[dict[str, Any]], int]:
    """The alerts of a worker with ``--event-time`` on one partition, and its count of late events."""
    assert event_time
    broker = MemoryBroker({"t": 1})
    for version, r in enumerate(_rules(), start=1):
        broker.publish_rule(RuleUpdate(r.id, r, version))
    clock = ManualClock(START_MS)
    sink = MemorySink()
    worker = Worker(
        broker.join("g", "w1"),
        MemoryRuleFeed(broker),
        sink,
        MemorySnapshotStore(),
        clock,
        WorkerConfig(topics={"t": "default"}, watermark=_policy(case)),
    )

    def drain() -> None:
        for _ in range(1000):
            if worker.step() == 0 and worker.step() == 0:
                return
        raise AssertionError("worker did not go idle")

    drain()
    for kind, arg in case["ops"]:
        if kind == "wait":
            clock.advance(arg)
        else:
            for event in arg:
                broker.produce("t", None, json.dumps(event).encode())
        drain()
    offsets = {f"t:0:{n}": n for n in range(1000)}
    matches: list[Match] = sink.matches
    engine = worker.partition_runtimes[("t", 0)].engine
    return [_comparable(match_to_dict(m), offsets) for m in matches], engine.stats["late_dropped"]


@settings(max_examples=200, deadline=None)
@given(case=event_time_case())
def test_one_server_equals_a_worker_with_event_time(case: dict[str, Any]) -> None:
    assert embedded(case) == worker_in_memory(case, event_time=True)


def test_absences_due_together_come_in_one_order_on_both() -> None:
    """A case that the property test found: the absence of y was armed twice, and its old entry
    put it before x on the worker only (``test_a_stale_heap_entry_does_not_order_the_alerts``)."""
    one = [_event("x", "a", 0, START_MS)] * 3
    case = {
        "bound": 0,
        "idle": None,
        "ops": [
            ("events", [_event("y", "a", 0, START_MS - 100)]),
            ("events", one),
            ("events", [_event("y", "b", 0, START_MS), _event("y", "a", 0, START_MS)]),
            ("events", [_event("x", "a", 0, START_MS + n) for n in (93, 452, 1001)]),
        ],
    }
    alerts, _ = embedded(case)
    assert [a["partition_key"] for a in alerts if a["rule_id"] == "absent"] == [["x"]] * 3 + [["y"]]
    assert (alerts, 0) == worker_in_memory(case, event_time=True)


def test_the_cases_reach_every_kind_of_alert_and_late_events() -> None:
    """The property test is not vacuous: a fixed case gives closes, absences, pairs and drops."""
    ops: list[Op] = [
        ("events", [_event("x", "a", 1, START_MS), _event("y", "a", 2, START_MS + 100)]),
        ("events", [_event("x", "b", 1, START_MS + 500), _event("x", "c", 2, START_MS + 900)]),
        ("events", [_event("y", "b", 1, START_MS + 5000), _event("x", "a", 1, START_MS + 1000)]),
        ("wait", 10_000),
    ]
    case = {"bound": 250, "idle": 2500, "ops": ops}
    alerts, late = embedded(case)
    assert (alerts, late) == worker_in_memory(case, event_time=True)
    assert {a["rule_id"] for a in alerts} == {"absent", "pair", "close", "session", "hot", "proc"}
    assert late == 4  # the last "a" of x is too late for absent, pair, close and session


# --------------------------------------------------------------------------------- the default
def test_processing_time_stays_the_default() -> None:
    assert Settings().event_time is False
    assert Settings.from_env({}).event_time is False
    clock = ManualClock(START_MS)
    backend = EmbeddedBackend(clock=clock, watermark_interval_ms=NEVER_MS)
    backend.apply_rule(rule(absence()))
    backend.ingest("default", [{"t": "a", "k": 1, "timestamp": 5}])  # the time of the event: none
    clock.advance(999)
    backend.tick()
    assert backend.alerts().query() == []
    clock.advance(1)
    backend.tick()  # the clock, not the event, fires the absence
    (alert,) = backend.alerts().query()
    assert alert["ts_ms"] == START_MS + 1000
    assert backend.rule_warnings(rule(absence() | {"time_semantics": "event"})) == [
        EVENT_TIME_WARNING
    ]


def test_event_time_ignores_the_clock_and_keeps_no_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    clock = ManualClock(START_MS)
    backend = EmbeddedBackend(
        clock=clock, watermark_interval_ms=NEVER_MS, event_time=EventTimeWatermark()
    )
    event_rule = rule(absence() | {"time_semantics": "event"})
    assert backend.rule_warnings(event_rule) == []
    with caplog.at_level(logging.WARNING):
        backend.apply_rule(event_rule)
    assert caplog.records == [] and backend.info()["semantics_mismatch"] == 0
    backend.ingest("default", [{"t": "a", "k": 1, "timestamp": 5}])
    clock.advance(NEVER_MS)
    backend.tick()
    assert backend.alerts().query() == []  # no idle timeout: the clock moves nothing
    backend.ingest("default", [{"t": "c", "k": 2, "timestamp": 1005}])  # watermark 1004
    assert backend.alerts().query() == []
    backend.ingest("default", [{"t": "c", "k": 2, "timestamp": 1006}])  # watermark 1005: due
    (alert,) = backend.alerts().query()
    assert (alert["rule_id"], alert["ts_ms"]) == ("abs", 1005)


def test_a_watermark_that_failed_is_given_again() -> None:
    """The server takes a watermark as its own only once the engine has taken it: else the absence
    due at it would wait for a later one."""
    backend = EmbeddedBackend(
        clock=ManualClock(START_MS), watermark_interval_ms=NEVER_MS, event_time=EventTimeWatermark()
    )
    backend.apply_rule(rule(absence() | {"time_semantics": "event"}))
    backend.ingest("default", [{"t": "a", "k": 1, "timestamp": 5}])
    engine = backend._engine
    real = engine.on_watermark
    failures = [RuntimeError("once")]

    def fails_once(wm: int, **kw: Any) -> list[Match]:
        if failures:
            raise failures.pop()
        return real(wm, **kw)

    engine.on_watermark = fails_once  # type: ignore[method-assign]
    backend.ingest("default", [{"t": "c", "k": 2, "timestamp": 1006}])  # watermark 1005: fails
    assert backend.alerts().query() == [] and backend.info()["watermark_errors"] == 1
    backend.ingest("default", [{"t": "c", "k": 3, "timestamp": 1006}])  # the same watermark
    (alert,) = backend.alerts().query()
    assert (alert["rule_id"], alert["ts_ms"]) == ("abs", 1005)


def test_the_watermark_moves_after_an_event_whose_alerts_failed() -> None:
    backend = EmbeddedBackend(
        clock=ManualClock(START_MS), watermark_interval_ms=NEVER_MS, event_time=EventTimeWatermark()
    )
    backend.apply_rule(rule(absence() | {"time_semantics": "event"}))
    backend.apply_rule(rule(threshold(op="==", value="c") | {"time_semantics": "event"}))
    backend.ingest("default", [{"t": "a", "k": 1, "timestamp": 5}])
    real = backend._publish
    failures = [RuntimeError("once")]

    def fails_once(matches: list[Match]) -> None:
        if matches and failures:
            raise failures.pop()
        real(matches)

    backend._publish = fails_once  # type: ignore[method-assign]
    # its own alert is not published; the absence that its watermark (1005) makes due is
    backend.ingest("default", [{"t": "c", "k": 2, "timestamp": 1006}])
    assert [alert["rule_id"] for alert in backend.alerts().query()] == ["abs"]


# ------------------------------------------------------------------------------------ edges
@pytest.fixture
def fake_clock() -> ManualClock:
    return ManualClock(START_MS)


def test_idle_timeout_fires_deadlines(fake_clock: ManualClock) -> None:
    """Without new events, the idle timeout moves the watermark on the ticks of the clock."""
    policy = EventTimeWatermark(max_out_of_orderness_ms=100, idle_timeout_ms=5000)
    backend = EmbeddedBackend(clock=fake_clock, watermark_interval_ms=NEVER_MS, event_time=policy)
    backend.apply_rule(rule(absence() | {"time_semantics": "event"}))
    closes = window(
        "tumbling", "v", "count", ">=", 1, size_ms=10_000, emit="on_close", id="close"
    ) | {"time_semantics": "event", "partition_by": ["k"]}
    backend.apply_rule(rule(closes))
    backend.tick()
    backend.ingest("default", [{"t": "a", "k": 1, "v": 1, "timestamp": START_MS}])
    fake_clock.advance(4999)
    backend.tick()
    assert backend.alerts().query() == []  # not idle yet
    fake_clock.advance(1)
    backend.tick()  # watermark: now - 5000 - 100 - 1, still before the absence is due
    assert backend.alerts().query() == []
    fake_clock.advance(20_000)
    backend.tick()
    fired = [(a["rule_id"], a["ts_ms"]) for a in backend.alerts().query()]
    assert fired == [("abs", START_MS + 1000), ("close", START_MS + 10_000)]


def test_two_keys_with_different_progress_share_one_watermark() -> None:
    """As in a worker partition: a key far ahead makes an old event of another key late."""
    backend = EmbeddedBackend(
        clock=ManualClock(START_MS),
        watermark_interval_ms=NEVER_MS,
        event_time=EventTimeWatermark(max_out_of_orderness_ms=1000),
    )
    backend.apply_rule(rule(threshold("hot", "a", "==") | {"time_semantics": "event"}))
    result = backend.ingest(
        "default",
        [
            {"t": "a", "k": 1, "timestamp": START_MS + 10_000},
            {"t": "a", "k": 2, "timestamp": START_MS + 9000},  # within the bound: kept
            {"t": "a", "k": 2, "timestamp": START_MS + 8998},  # behind the watermark: late
        ],
    )
    assert result.accepted == 3  # a late event is accepted, as in 2.1, and counted
    assert [a["partition_key"] for a in backend.alerts().query()] == [[], []]
    assert backend.info()["late_dropped"] == 1


def test_an_invalid_timestamp_is_refused_and_moves_nothing() -> None:
    backend = EmbeddedBackend(
        clock=ManualClock(START_MS), watermark_interval_ms=NEVER_MS, event_time=EventTimeWatermark()
    )
    backend.apply_rule(rule(threshold("hot", "a", "==") | {"time_semantics": "event"}))
    result = backend.ingest(
        "default",
        [
            {"t": "a", "timestamp": "soon"},
            {"t": "a", "timestamp": True},
            {"t": "a", "timestamp": START_MS + NEVER_MS + 1},  # beyond the future skew
            {"t": "a", "timestamp": 10},
        ],
    )
    assert [r["index"] for r in result.rejected] == [0, 1, 2]
    assert [a["ts_ms"] for a in backend.alerts().query()] == [10]  # 10 was not late


@pytest.fixture
def opened() -> Iterator[list[Any]]:
    """Things with a ``close`` method, closed at the end."""
    things: list[Any] = []
    yield things
    for thing in reversed(things):
        thing.close()


def _on_db(
    db: Path, clock: ManualClock, event_time: EventTimeWatermark | None, opened: list[Any]
) -> EmbeddedBackend:
    """A backend with a snapshot in ``db`` and the absence rule, as the app makes it."""
    alert_log = SqliteAlertLog(connect(str(db)))
    snapshots = SqliteEngineSnapshot(connect(str(db)))
    opened += [alert_log, snapshots]
    backend = EmbeddedBackend(
        clock=clock,
        watermark_interval_ms=NEVER_MS,
        alert_log=alert_log,
        snapshots=snapshots,
        event_time=event_time,
    )
    backend.apply_rule(rule(absence() | {"time_semantics": "event"}))
    return backend


def test_the_watermark_survives_a_restart(tmp_path: Path, opened: list[Any]) -> None:
    db = tmp_path / "one.db"
    SqliteRuleStore(str(db)).close()
    clock = ManualClock(START_MS)
    first = _on_db(db, clock, EventTimeWatermark(), opened)
    first.start()
    first.ingest("default", [{"t": "a", "k": 1, "timestamp": 100}, {"t": "c", "timestamp": 600}])
    first.stop()
    second = _on_db(db, clock, EventTimeWatermark(), opened)
    second.start()
    # the watermark is 599: an event at 98 is late, as it was before the restart
    second.ingest("default", [{"t": "a", "k": 2, "timestamp": 98}])
    assert second.info()["late_dropped"] == 1
    second.ingest("default", [{"t": "c", "timestamp": 1200}])  # the absence of k=1 is due at 1100
    second.stop()
    fired = [(a["rule_id"], a["partition_key"]) for a in second.alerts().query()]
    assert fired == [("abs", [1])]


def test_event_time_off_then_on_keeps_the_watermark_of_the_clock(
    tmp_path: Path, opened: list[Any]
) -> None:
    """A snapshot of processing time holds the clock as watermark: event time goes on from it,
    never back, so older events are late for event-time rules."""
    db = tmp_path / "one.db"
    SqliteRuleStore(str(db)).close()
    clock = ManualClock(START_MS)
    first = _on_db(db, clock, None, opened)
    first.start()
    first.ingest("default", [{"t": "c", "timestamp": 5}])  # the state changed: a snapshot
    first.tick()
    first.stop()
    second = _on_db(db, clock, EventTimeWatermark(), opened)
    second.start()
    second.ingest("default", [{"t": "a", "k": 1, "timestamp": START_MS - 1}])
    assert second.info()["late_dropped"] == 1
    second.ingest("default", [{"t": "a", "k": 1, "timestamp": START_MS + 10}])
    second.ingest("default", [{"t": "c", "timestamp": START_MS + 2000}])
    second.stop()
    assert [a["ts_ms"] for a in second.alerts().query()] == [START_MS + 1010]


# --------------------------------------------------------------------------- settings and CLI
def test_settings_from_the_environment() -> None:
    p = "PATTERNSTUDIO_API_"
    env = {p + "EVENT_TIME": "1", p + "MAX_OUT_OF_ORDERNESS_MS": "250", p + "IDLE_TIMEOUT_MS": "9"}
    s = Settings.from_env(env)
    assert (s.event_time, s.max_out_of_orderness_ms, s.idle_timeout_ms) == (True, 250, 9)
    assert s.watermark_policy() == EventTimeWatermark(
        max_out_of_orderness_ms=250, idle_timeout_ms=9
    )
    alias = Settings.from_env({p + "EVENT_TIME": "true", p + "LATENESS_MS": "40"})
    assert alias.max_out_of_orderness_ms == 40
    assert Settings.from_env({p + "EVENT_TIME": "1"}).watermark_policy() == EventTimeWatermark()
    assert Settings().watermark_policy() is None


@pytest.mark.parametrize(
    ("env", "named"),
    [
        ({"EVENT_TIME": "maybe"}, "PATTERNSTUDIO_API_EVENT_TIME"),
        ({"EVENT_TIME": "1", "MAX_OUT_OF_ORDERNESS_MS": "x"}, "MAX_OUT_OF_ORDERNESS_MS"),
        ({"EVENT_TIME": "1", "MAX_OUT_OF_ORDERNESS_MS": "-1"}, "max_out_of_orderness_ms"),
        ({"EVENT_TIME": "1", "IDLE_TIMEOUT_MS": "0"}, "idle_timeout_ms"),
        ({"EVENT_TIME": "1", "IDLE_TIMEOUT_MS": "1.5"}, "IDLE_TIMEOUT_MS"),
        ({"EVENT_TIME": "1", "LATENESS_MS": "5", "MAX_OUT_OF_ORDERNESS_MS": "6"}, "disagree"),
        ({"MAX_OUT_OF_ORDERNESS_MS": "5"}, "EVENT_TIME"),
        ({"IDLE_TIMEOUT_MS": "5"}, "EVENT_TIME"),
    ],
)
def test_bad_event_time_variables_are_refused(env: dict[str, str], named: str) -> None:
    with pytest.raises(ValueError, match=named):
        Settings.from_env({f"PATTERNSTUDIO_API_{k}": v for k, v in env.items()})


def test_serve_takes_the_worker_options(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[Settings] = []
    monkeypatch.setattr("patternstudio.api.__main__.serve", lambda _args, s: seen.append(s) or 0)
    monkeypatch.setenv("PATTERNSTUDIO_API_MAX_OUT_OF_ORDERNESS_MS", "7")
    monkeypatch.setenv("PATTERNSTUDIO_API_EVENT_TIME", "1")
    argv = ["serve", "--embedded", "--event-time", "--max-out-of-orderness-ms", "2000"]
    assert main([*argv, "--idle-timeout-ms", "60000"]) == 0
    assert seen[-1].watermark_policy() == EventTimeWatermark(2000, 60_000)  # the flag wins
    assert main(["serve", "--embedded", "--lateness-ms", "300"]) == 0
    assert seen[-1].watermark_policy() == EventTimeWatermark(300)
    monkeypatch.delenv("PATTERNSTUDIO_API_EVENT_TIME")
    monkeypatch.delenv("PATTERNSTUDIO_API_MAX_OUT_OF_ORDERNESS_MS")
    assert main(["serve", "--embedded"]) == 0
    assert seen[-1].watermark_policy() is None


@pytest.mark.parametrize(
    "argv",
    [
        ["serve", "--embedded", "--max-out-of-orderness-ms", "5"],  # needs --event-time
        ["serve", "--embedded", "--idle-timeout-ms", "5"],
        ["serve", "--embedded", "--event-time", "--idle-timeout-ms", "0"],
        ["serve", "--embedded", "--event-time", "--max-out-of-orderness-ms", "-1"],
        [
            "serve",
            "--embedded",
            "--event-time",
            "--lateness-ms",
            "1",
            "--max-out-of-orderness-ms",
            "2",
        ],
        ["serve", "--bootstrap", "k:9092", "--event-time"],  # the workers have their own
    ],
)
def test_bad_event_time_options_exit_2(
    argv: list[str], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr("patternstudio.api.__main__.serve", lambda *_: 0)
    with pytest.raises(SystemExit) as info:
        main(argv)
    assert info.value.code == EXIT_USAGE and "error" in capsys.readouterr().err


def test_the_app_runs_event_time_from_the_settings() -> None:
    settings = Settings(tokens=(TOKEN,), event_time=True, max_out_of_orderness_ms=10)
    with TestClient(create_app(settings)) as c:
        backend = c.app.state.backend  # type: ignore[attr-defined]
        assert backend.event_time == EventTimeWatermark(max_out_of_orderness_ms=10)


# ------------------------------------------------------------------------------------- lint
def codes(rule_doc: dict[str, Any], samples: Sequence[Any]) -> list[str]:
    return [item["code"] for item in sample_lint(rule(rule_doc), samples)]


SEQUENCE = _seq("pair", "a", "b", 2000)
samples_with_timestamp = [{"t": "a"}, {"t": "b", "timestamp": 1_767_225_600_000}]
samples_without = [{"t": "a"}, {"t": "b"}]


def test_lint_suggests_event_time() -> None:
    assert "event_time_suggested" in codes(SEQUENCE, samples_with_timestamp)
    assert "event_time_suggested" not in codes(SEQUENCE, samples_without)
    assert sample_lint(rule(SEQUENCE), samples_with_timestamp) == [
        {"code": "event_time_suggested", "message": EVENT_TIME_SUGGESTED}
    ]


@pytest.mark.parametrize(
    ("rule_doc", "samples"),
    [
        (SEQUENCE | {"time_semantics": "event"}, samples_with_timestamp),  # already event time
        (threshold("hot", "a", "=="), samples_with_timestamp),  # one event: time does not matter
        (SEQUENCE, [{"t": "a", "timestamp": "soon"}]),  # not a time: the event is refused
        (SEQUENCE, [{"t": "a", "timestamp": True}]),
        (SEQUENCE, ["not an object", 7, None, []]),
        (SEQUENCE, []),
    ],
)
def test_lint_stays_quiet(rule_doc: dict[str, Any], samples: list[Any]) -> None:
    assert codes(rule_doc, samples) == []


def test_lint_suggests_for_a_cooldown_and_a_window() -> None:
    cooled = threshold("hot", "a", "==") | {"cooldown_ms": 1000}
    assert codes(cooled, samples_with_timestamp) == ["event_time_suggested"]
    counted = window("tumbling", "v", "count", ">=", 1, size_ms=1000)
    assert codes(counted, samples_with_timestamp) == ["event_time_suggested"]


def test_dry_run_answers_the_lint_in_each_language() -> None:
    with TestClient(create_app(Settings(tokens=(TOKEN,)))) as c:
        h = {"Authorization": f"Bearer {TOKEN}"}
        body = {"rule": SEQUENCE, "events": samples_with_timestamp}
        en = c.post("/v2/dry-run", json=body, headers=h).json()
        es = c.post("/v2/dry-run", json=body, headers=h | {"Accept-Language": "es"}).json()
        quiet = c.post("/v2/dry-run", json=body | {"events": samples_without}, headers=h).json()
    assert en["lint"] == [{"code": "event_time_suggested", "message": EVENT_TIME_SUGGESTED}]
    assert es["lint"][0]["code"] == "event_time_suggested"
    assert es["lint"][0]["message"] != EVENT_TIME_SUGGESTED
    assert quiet["lint"] == []

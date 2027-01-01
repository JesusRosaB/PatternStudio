from __future__ import annotations

import logging
import threading
import time
from typing import Any

import pytest

from patternstudio.api import embedded
from patternstudio.api.backend import BackendDeployer, BackendError
from patternstudio.api.deploy import DeployError
from patternstudio.api.embedded import EmbeddedBackend
from patternstudio.api.store import MemoryRuleStore
from patternstudio.ir.models import Rule
from patternstudio.runtime.clock import ManualClock
from patternstudio.runtime.watermark import EventTimeWatermark
from tests.rules import window

from ..timing import within
from .live_rules import absence, cmp, rule, threshold

SECRET = r"C:\secret\rules.db token=abc"


def mk(**kw: Any) -> tuple[EmbeddedBackend, ManualClock]:
    clock = ManualClock(1_000)
    return EmbeddedBackend(clock=clock, **kw), clock


def test_ingest_matches_and_publishes_alert_with_seq_and_event_id() -> None:
    b, _ = mk(boot="b00t")
    b.apply_rule(rule(threshold()))
    res = b.ingest("default", [{"t": 10}, {"t": 40}, {"t": 50, "timestamp": 7}])
    assert res.accepted == 3 and res.rejected == []
    alerts = b.alerts().query()
    assert [(a["seq"], a["ts_ms"], a["event_ids"]) for a in alerts] == [
        (1, 1_000, ["api:b00t:2"]),
        (2, 7, ["api:b00t:3"]),
    ]
    assert alerts[0]["rule_id"] == "hot" and alerts[0]["match_id"]
    assert [a["emitted_at_ms"] for a in alerts] == [1_000, 1_000]


def test_emitted_at_is_the_clock_and_not_the_time_of_the_match() -> None:
    b, clock = mk()
    b.apply_rule(rule(absence()))
    b.ingest("default", [{"t": "a", "k": 1}])
    clock.advance(3_600_000)
    b.tick()
    (alert,) = b.alerts().query()
    assert alert["ts_ms"] < alert["emitted_at_ms"] == 3_601_000


def test_match_ids_differ_between_process_runs_and_are_deterministic_within_one() -> None:
    def ids(event: dict[str, Any], **kw: Any) -> list[str]:
        b, _ = mk(**kw)
        b.apply_rule(rule(threshold()))
        b.ingest("default", [event])
        return [a["match_id"] for a in b.alerts().query()]

    assert ids({"t": 50}) != ids({"t": 60})  # both are the first event of their process
    assert ids({"t": 50}, boot="x") == ids({"t": 50}, boot="x")
    boot = mk()[0].boot
    assert len(boot) == 8 and int(boot, 16) >= 0


def test_event_time_rule_warns_and_late_drops_are_visible(
    caplog: pytest.LogCaptureFixture,
) -> None:
    b, clock = mk()
    b.apply_rule(rule(threshold("proc")))
    assert b.info()["semantics_mismatch"] == 0 and caplog.records == []
    b.apply_rule(rule(threshold("evt", time_semantics="event", name="top secret name")))
    (record,) = caplog.records
    assert record.levelname == "WARNING"
    assert "evt" in record.getMessage() and "secret" not in record.getMessage()
    clock.advance(10_000)
    b.tick()
    res = b.ingest("default", [{"t": 50, "timestamp": 1_000}])
    assert res.accepted == 1
    assert [a["rule_id"] for a in b.alerts().query()] == ["proc"]
    info = b.info()
    assert (info["semantics_mismatch"], info["late_dropped"]) == (1, 1)


def test_state_ttl_evicts_idle_partitions() -> None:
    doc = absence()
    doc["pattern"] = {
        "kind": "sequence",
        "steps": [
            {"event": {"kind": "event", "where": cmp("t", "==", "a")}},
            {"event": {"kind": "event", "where": cmp("t", "==", "b")}},
        ],
    }
    for ttl, evicted in ((None, 0), (5_000, 3)):
        b, clock = mk(state_ttl_ms=ttl)
        b.apply_rule(rule(doc))
        b.ingest("default", [{"t": "a", "k": k} for k in range(3)])
        clock.advance(6_000)
        b.tick()
        assert b.info()["engine"]["evicted_partitions"] == evicted


def test_watermark_thread_fires_the_absence_by_itself() -> None:
    b, clock = mk(watermark_interval_ms=1)
    b.apply_rule(rule(absence()))
    sub = b.alerts().subscribe()
    b.start()
    try:
        b.ingest("default", [{"t": "a", "k": 1}])
        clock.advance(5_000)
        alert = sub.get(2)
    finally:
        b.stop()
    assert alert is not None and alert["rule_id"] == "abs"


def test_stream_is_honoured() -> None:
    b, _ = mk()
    b.apply_rule(rule(threshold()))
    b.ingest("other", [{"t": 99}])
    assert b.alerts().query() == []


def test_absence_rule_fires_via_watermark_tick() -> None:
    b, clock = mk()
    b.apply_rule(rule(absence()))
    b.ingest("default", [{"t": "a", "k": 1}, {"t": "a", "k": 2}, {"t": "b", "k": 2}])
    clock.advance(500)
    b.tick()
    assert b.alerts().query() == []
    clock.advance(1_000)
    b.tick()
    b.tick()
    (only,) = b.alerts().query()
    assert only["partition_key"] == [1]


@pytest.mark.parametrize("kind", ["tumbling", "session"])
def test_a_window_closes_on_the_watermark_tick(kind: str) -> None:
    """One server fires closes from its clock, on the path of absences (R8)."""
    spec = {"size_ms": 10_000} if kind == "tumbling" else {"gap_ms": 10_000}
    body = window(kind, "t", "count", ">=", 2, **spec, id="win")
    b, clock = mk()  # the clock is at 1 s
    b.apply_rule(Rule.model_validate(body))
    b.ingest("default", [{"t": 1}, {"t": 2}, {"t": 3}])
    end = 10_000 if kind == "tumbling" else 1_000 + 10_000
    clock.set(end - 1)
    b.tick()
    assert b.alerts().query() == []
    clock.set(end + 500)
    b.tick()
    b.tick()
    (alert,) = b.alerts().query()
    assert (alert["rule_id"], alert["ts_ms"], alert["emitted_at_ms"]) == ("win", end, end + 500)
    assert alert["details"] == {"agg": "count", "value": 3.0, "count": 3}


def test_watermark_thread_calls_tick_and_survives_errors() -> None:
    calls = threading.Semaphore(0)

    class Flaky(EmbeddedBackend):
        def tick(self) -> None:
            calls.release()
            raise RuntimeError(SECRET)

    b = Flaky(watermark_interval_ms=1)
    b.start()
    try:
        assert calls.acquire(timeout=5) and calls.acquire(timeout=5)  # alive after an error
    finally:
        b.stop()


def _ticker_threads() -> list[threading.Thread]:
    return [t for t in threading.enumerate() if t.name == embedded.THREAD_NAME]


def test_embedded_backend_stop_joins_thread() -> None:
    b = EmbeddedBackend(watermark_interval_ms=60_000)
    b.stop()  # never started: no-op
    b.start()
    b.start()  # idempotent
    (thread,) = _ticker_threads()
    assert thread.daemon
    started = time.monotonic()
    b.stop()
    assert within(time.monotonic() - started, 5)  # wakes at once, does not wait for the interval
    assert not thread.is_alive() and _ticker_threads() == []
    b.start()  # restartable
    assert len(_ticker_threads()) == 1
    b.stop()
    assert _ticker_threads() == []


def test_info_tracks_rules_and_counters() -> None:
    b, _ = mk()
    b.apply_rule(rule(threshold("a")))
    b.apply_rule(rule(threshold("b", "x+", "regex")))
    info = b.info()
    assert info["mode"] == "embedded" and info["rules_loaded"] == 2
    assert "regex_fields" not in info
    b.apply_rule(rule(threshold("b")))  # replaced
    assert b.info()["rules_loaded"] == 2
    b.apply_rule(rule(threshold("a", enabled=False)))  # a disabled rule is not loaded
    b.ingest("default", [{"t": 40}, {"t": 40, "timestamp": "x"}])
    b.note_rejected(2)
    info = b.info()
    assert info["rules_loaded"] == 1
    assert (info["accepted"], info["rejected"], info["alerts"]) == (1, 3, 1)
    assert info["ingest_errors"] == 0
    b.remove_rule("b")
    b.remove_rule("b")  # unknown: no-op
    assert b.info()["rules_loaded"] == 0


def test_engine_failure_is_counted_and_reported_by_index(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    b, _ = mk()
    b.apply_rule(rule(threshold()))
    real = b._engine.on_event

    def boom(event: dict[str, Any], *a: Any) -> Any:
        if event["t"] == 41:
            raise RuntimeError(SECRET)
        return real(event, *a)

    monkeypatch.setattr(b._engine, "on_event", boom)
    res = b.ingest("default", [{"t": 40}, {"t": 41}, {"t": 42}])
    assert res.accepted == 2
    assert res.rejected == [{"index": 1, "reason": "event could not be processed"}]
    assert b.info()["ingest_errors"] == 1
    assert "secret" not in caplog.text


def test_backend_error_message_has_no_path(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    b, _ = mk()

    def boom(_: Any) -> None:
        raise OSError(SECRET)

    monkeypatch.setattr(b._engine, "add_rule", boom)
    monkeypatch.setattr(b._engine, "remove_rule", boom)
    stored = MemoryRuleStore().create(rule(threshold()))
    with pytest.raises(BackendError):
        b.apply_rule(stored.rule)
    deployer = BackendDeployer(b)
    for call in (lambda: deployer.apply(stored), lambda: deployer.remove("hot")):
        with pytest.raises(DeployError) as exc:
            call()
        assert "secret" not in str(exc.value) and "abc" not in str(exc.value)
        assert "BackendError" in str(exc.value)
        assert exc.value.__cause__ is None and exc.value.__suppress_context__
    assert "secret" not in caplog.text


def test_deployer_removes_a_disabled_rule() -> None:
    b, _ = mk()
    store = MemoryRuleStore()
    deployer = BackendDeployer(b)
    deployer.apply(store.create(rule(threshold())))
    assert b.info()["rules_loaded"] == 1
    deployer.apply(store.set_enabled("hot", False))
    assert b.info()["rules_loaded"] == 0


@pytest.mark.parametrize(
    "kw",
    [
        {"watermark_interval_ms": 0},
        {"alert_buffer": 0},
        {"state_ttl_ms": 0},
    ],
)
def test_invalid_arguments(kw: dict[str, int]) -> None:
    with pytest.raises(ValueError):
        EmbeddedBackend(**kw)  # type: ignore[arg-type]


def test_concurrent_ingest_and_rule_changes_no_exception_no_deadlock() -> None:
    b = EmbeddedBackend(watermark_interval_ms=1, alert_buffer=500)
    b.start()
    errors: list[BaseException] = []
    end = time.monotonic() + 2.0

    def loop(fn: Any) -> None:
        i = 0
        try:
            while time.monotonic() < end:
                fn(i)
                i += 1
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    def ingest(i: int) -> None:
        batch = [{"t": 40 + i % 5, "k": i % 7}, {"t": "a", "k": i % 7}, {"t": "b", "k": i % 3}]
        assert b.ingest("default", batch).accepted == 3

    def change(i: int) -> None:
        rid = f"r{i % 4}"
        b.apply_rule(rule(threshold(rid, 30 + i % 3)))
        b.apply_rule(rule(absence()))
        if i % 3 == 0:
            b.remove_rule(rid)

    def read(i: int) -> None:
        got = [a["seq"] for a in b.alerts().query(limit=50)]
        assert got == sorted(got)
        b.info()

    def subscribe(i: int) -> None:
        sub = b.alerts().subscribe()
        sub.get(0.001)
        sub.close()

    fns = [ingest, ingest, ingest, change, change, read, subscribe, lambda i: b.tick()]
    threads = [threading.Thread(target=loop, args=(f,), daemon=True) for f in fns]
    for t in threads:
        t.start()
    for t in threads:
        t.join(15)
    assert not any(t.is_alive() for t in threads)
    b.stop()
    assert errors == []
    info = b.info()
    assert info["alerts"] > 0 and info["ingest_errors"] == 0


def test_events_too_far_ahead_of_the_clock_are_rejected_and_counted() -> None:
    b, clock = mk(max_future_skew_ms=500)
    b.apply_rule(rule(threshold()))
    res = b.ingest("default", [{"t": 40, "timestamp": ts} for ts in (1_500, 1_501, 2**62)])
    assert res.accepted == 1
    assert [r["index"] for r in res.rejected] == [1, 2]
    assert all("ahead of the clock" in r["reason"] for r in res.rejected)
    assert b.info()["rejected"] == 2
    clock.advance(1)
    assert b.ingest("default", [{"t": 40, "timestamp": 1_501}]).accepted == 1
    b, _ = mk(max_future_skew_ms=None)
    assert b.ingest("default", [{"t": 40, "timestamp": 2**62}]).accepted == 1


def test_processing_time_window_uses_the_clock() -> None:
    window = {"type": "sliding", "size_ms": 60_000}
    pattern = {"kind": "window", "window": window, "field": "t", "agg": "max"}
    b, clock = mk()
    b.apply_rule(rule(threshold(pattern={**pattern, "op": ">", "value": 80})))
    b.ingest("default", [{"t": 99, "timestamp": 1_800_000}])
    clock.advance(61_000)
    b.ingest("default", [{"t": 10}])
    (only,) = b.alerts().query()
    assert only["ts_ms"] == 1_000


def test_the_clock_is_read_for_every_event_of_a_batch() -> None:
    class Ticking(ManualClock):
        def now_ms(self) -> int:
            self.advance(100)
            return super().now_ms()

    window = {"type": "sliding", "size_ms": 60_000}
    pattern = {
        "kind": "window",
        "window": window,
        "field": "v",
        "agg": "rate",
        "op": ">",
        "value": 5,
    }
    b = EmbeddedBackend(clock=Ticking(1000))
    b.apply_rule(Rule.model_validate({"id": "r", "name": "r", "pattern": pattern}))
    b.ingest("default", [{"v": 1}] * 10)
    assert b.info()["alerts"] == 9


def _rate_alerts(
    events: list[tuple[int, dict[str, Any]]],
    window: dict[str, Any],
    event_time: EventTimeWatermark | None = None,
) -> int:
    """Alerts of ``rate > 50`` for ``(clock, event)`` pairs."""
    clock = ManualClock(events[0][0])
    pattern = {"kind": "window", "window": window, "field": "v", "agg": "rate"}
    pattern["emit"] = "every_event"  # an alert at each reading of the burst
    b = EmbeddedBackend(clock=clock, event_time=event_time)
    b.apply_rule(
        Rule.model_validate({"id": "r", "name": "r", "pattern": pattern | {"op": ">", "value": 50}})
    )
    for now, event in events:
        clock.advance(now - clock.now_ms())
        b.ingest("default", [event])
    return int(b.info()["alerts"])


NOW = 1_700_000_040_000
RATE_WINDOWS: list[dict[str, Any]] = [
    {"type": "sliding", "size_ms": 60_000},
    {"type": "tumbling", "size_ms": 60_000},
    {"type": "session", "gap_ms": 30_000},
]


@pytest.mark.parametrize("window", RATE_WINDOWS, ids=lambda w: w["type"])
@pytest.mark.parametrize("clocks", ["correct", "one old", "two devices", "one has none"])
def test_wrong_event_times_do_not_hide_a_burst(window: dict[str, Any], clocks: str) -> None:
    """500 readings at 100/s."""
    events = []
    for i in range(500):
        now = NOW + i * 10
        event = {"v": 1, "timestamp": now}
        if clocks == "one old" and i == 0:
            event["timestamp"] = now - 3_600_000
        elif clocks != "correct" and clocks != "one old" and i % 2:
            event["timestamp"] = now - 120_000
        elif clocks == "one has none":
            del event["timestamp"]
        events.append((now, event))
    assert _rate_alerts(events, window) == 499


@pytest.mark.parametrize("window", RATE_WINDOWS, ids=lambda w: w["type"])
def test_readings_sent_in_a_batch_are_a_burst_in_processing_time(window: dict[str, Any]) -> None:
    """One reading a second, ten at a time. The timestamps cannot settle it: a batch of one device
    looks the same as ten devices whose clocks differ by a second and that really send at once.
    In processing time they are a burst (docs/runtime.md, Backlog)."""
    batch = [(NOW + i, {"v": 1, "timestamp": NOW - 10_000 + i * 1000}) for i in range(10)]
    assert _rate_alerts(batch, window) == 9


@pytest.mark.parametrize("window", RATE_WINDOWS, ids=lambda w: w["type"])
def test_readings_sent_in_a_batch_are_not_a_burst_in_event_time(window: dict[str, Any]) -> None:
    """The same batch with event time: the readings keep their seconds, and only a real burst
    (the same ten readings 10 ms apart) alerts."""
    batch = [(NOW + i, {"v": 1, "timestamp": NOW - 10_000 + i * 1000}) for i in range(10)]
    burst = [(NOW + i, {"v": 1, "timestamp": NOW - 10_000 + i * 10}) for i in range(10)]
    assert _rate_alerts(batch, window, EventTimeWatermark()) == 0
    assert _rate_alerts(burst, window, EventTimeWatermark()) == 9


def test_an_equal_rule_keeps_the_open_windows() -> None:
    def rule_of(value: int = 4, **extra: Any) -> Rule:
        window = {"type": "sliding", "size_ms": 600_000}
        pattern = {"kind": "window", "window": window, "field": "v", "agg": "count"}
        pattern |= {"op": ">=", "value": value}
        return Rule.model_validate({"id": "r", "name": "r", "pattern": pattern, **extra})

    b, _ = mk()
    for _ in range(8):
        b.apply_rule(rule_of())
        b.ingest("default", [{"v": 1}])
    assert b.info()["alerts"] == 5
    b.apply_rule(rule_of(value=3))  # a change starts again
    b.ingest("default", [{"v": 1}] * 3)
    assert b.info()["alerts"] == 6
    b.apply_rule(rule_of(value=3, enabled=False))  # and so does off and on
    b.apply_rule(rule_of(value=3))
    b.ingest("default", [{"v": 1}] * 3)
    assert b.info()["alerts"] == 7

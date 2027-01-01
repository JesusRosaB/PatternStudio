"""Tumbling and session windows that alert once, when they close (R8 of 3.0).

A new tumbling or session window has ``emit: on_close``: no alert while it is open, and one when it
closes if its final value meets the condition, with ``ts_ms`` = the end of the window (tumbling:
bucket start + ``size_ms``; session: last event + ``gap_ms``). The close is a deadline that can
alert: in processing time the watermark (the clock) fires it at the end, in event time once the
watermark reaches end + ``allowed_lateness_ms`` (P7). Upgraded 2.1 rules keep ``every_event`` (D2).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from patternstudio.engine.engine import Engine
from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule
from patternstudio.ir.upgrade import upgrade
from patternstudio.runtime.serialize import match_to_dict
from tests.rules import window

SIZE = 60_000
GAP = 10_000
LATENESS = LATENESS_MS = 5000
FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "v2_1" / "snapshots"


def _rule(
    kind: str,
    time: str = "processing",
    *,
    agg: str = "count",
    op: str = ">=",
    value: Any = 3,
    emit: str | None = None,
    lateness: int = 0,
) -> Rule:
    spec = {"size_ms": SIZE} if kind == "tumbling" else {"gap_ms": GAP}
    extra: dict[str, Any] = {"emit": emit} if emit else {}
    if time == "event":
        extra |= {"time_semantics": "event", "allowed_lateness_ms": lateness}
    return Rule.model_validate(window(kind, "v", agg, op, value, **spec, **extra))


def _engine(rule: Rule) -> Engine:
    engine = Engine(strict=True)
    engine.add_rule(rule)
    return engine


def _end(kind: str, first: int, last: int) -> int:
    return first - first % SIZE + SIZE if kind == "tumbling" else last + GAP


def _alerts(matches: list[Match]) -> list[dict[str, Any]]:
    return [match_to_dict(m) for m in matches]


def _feed(engine: Engine, events: list[tuple[int, Any]]) -> list[Match]:
    """Each event after the watermark of the moment before it, as a worker in broker time does."""
    found: list[Match] = []
    for ts, value in events:
        found += engine.on_watermark(ts - 1)
        found += engine.on_event({"v": value}, ts, event_id=f"t:0:{ts}")
    return found


FIVE = [(61_000 + i * 1000, 10) for i in range(5)]  # in the bucket [60 000, 120 000)


# ------------------------------------------------------------------ one alert, at the end
@pytest.mark.parametrize("kind", ["tumbling", "session"])
@pytest.mark.parametrize("time", ["processing", "event"])
def test_one_alert_at_close(kind: str, time: str) -> None:
    engine = _engine(_rule(kind, time))
    end = _end(kind, FIVE[0][0], FIVE[-1][0])
    alerts_before_close = _alerts(_feed(engine, FIVE) + engine.on_watermark(end - 1))
    alerts_at_close = _alerts(engine.on_watermark(end))
    assert alerts_before_close == []
    assert [a["ts_ms"] for a in alerts_at_close] == [end]
    assert alerts_at_close[0]["details"]["value"] == 5
    assert alerts_at_close[0]["details"] == {"agg": "count", "value": 5.0, "count": 5}
    # the last event of the window is bound, so the id is that of one window and its events
    assert alerts_at_close[0]["event_ids"] == [f"t:0:{FIVE[-1][0]}"]
    assert engine.on_watermark(end + 10 * SIZE) == []  # once
    assert engine.state_size() == 0


@pytest.mark.parametrize("kind", ["tumbling", "session"])
def test_final_value_decides(kind: str) -> None:
    """The average is above 50 after the first events, and 40 when the window closes."""
    engine = _engine(_rule(kind, agg="avg", op=">", value=50))
    events = [(61_000, 80), (62_000, 70), (63_000, 30), (64_000, 0), (65_000, 20)]
    alerts = _feed(engine, events) + engine.on_watermark(10 * SIZE)
    assert alerts == []
    every = _engine(_rule(kind, agg="avg", op=">", value=50, emit="every_event"))
    assert len(_feed(every, events)) == 3  # 2.1 alerted at 80, 75 and 60


@pytest.mark.parametrize("kind", ["tumbling", "session"])
def test_a_window_that_never_meets_the_condition_closes_quietly(kind: str) -> None:
    engine = _engine(_rule(kind, value=10))
    _feed(engine, FIVE)
    assert engine.on_watermark(10 * SIZE) == []
    assert engine.state_size() == 0


# ------------------------------------------------------------------ every_event is 2.1
def _fixture(name: str) -> dict[str, Any]:
    data: dict[str, Any] = json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))
    return data


FIXTURE_2_1 = {
    "window_every_event": {
        name: [m["match_id"] for m in _fixture(name)["matches_before"]]
        + [m["match_id"] for m in _fixture(name)["matches_after"]]
        for name in ("tumbling", "session")
    }
}


def match_ids(*, emit: str) -> dict[str, list[str]]:
    """The match ids of the rules of the 2.1 window fixtures, run from their first event."""
    out: dict[str, list[str]] = {}
    for name in ("tumbling", "session"):
        data = _fixture(name)
        rule = upgrade(data["rule"])
        assert rule.pattern.emit == "every_event"  # type: ignore[union-attr]  # D2
        pattern = rule.pattern.model_copy(update={"emit": emit})
        engine = _engine(rule.model_copy(update={"pattern": pattern}))
        events = data["events_before"] + data["events_after"]
        found: list[Match] = []
        for n, e in enumerate(events):
            found += engine.on_event(e["event"], e["ts_ms"], e["stream"], f"t:0:{n}")
        found += engine.on_watermark(data["final_watermark_ms"])
        out[name] = [m.match_id for m in found]
    return out


def test_every_event_is_2_1() -> None:
    assert match_ids(emit="every_event") == FIXTURE_2_1["window_every_event"]


def test_on_close_alerts_less_often_than_every_event() -> None:
    every, close = match_ids(emit="every_event"), match_ids(emit="on_close")
    for name in ("tumbling", "session"):
        assert 0 < len(close[name]) < len(every[name])


# ------------------------------------------------------------------ the deadline
def test_session_event_moves_the_close() -> None:
    engine = _engine(_rule("session"))
    t1, t2 = 1000, 7000
    engine.on_event({"v": 1}, t1)
    assert engine.next_alert_deadline() == engine.next_deadline() == t1 + GAP
    engine.on_event({"v": 1}, t2)
    deadlines = [end for _, _, end in engine.snapshot()["closes"]]
    assert deadlines == [t1 + GAP, t2 + GAP][-1:]
    assert engine.next_alert_deadline() == t2 + GAP


def test_an_event_exactly_gap_later_still_joins_the_session() -> None:
    engine = _engine(_rule("session", value=2))
    found = _feed(engine, [(1000, 1), (1000 + GAP, 1)])
    found += engine.on_watermark(1000 + 2 * GAP)
    assert [m.ts_ms for m in found] == [1000 + 2 * GAP]
    assert found[0].details["count"] == 2


def test_a_tumbling_close_is_the_end_of_its_bucket() -> None:
    engine = _engine(_rule("tumbling"))
    engine.on_event({"v": 1}, 61_000)
    engine.on_event({"v": 1}, 125_000)
    assert engine.next_alert_deadline() == 120_000
    assert [end for _, _, end in engine.snapshot()["closes"]] == [120_000, 180_000]


def test_each_bucket_closes_on_its_own() -> None:
    engine = _engine(_rule("tumbling", value=1))
    found = _feed(engine, [(61_000, 1), (62_000, 1), (121_000, 1), (250_000, 1)])
    found += engine.on_watermark(10 * SIZE)
    assert [m.ts_ms for m in found] == [120_000, 180_000, 300_000]
    assert [m.details["count"] for m in found] == [2, 1, 1]


def test_values_that_are_no_number_are_not_counted() -> None:
    engine = _engine(_rule("tumbling", value=2))
    found = _feed(engine, [(61_000, 1), (62_000, "7"), (63_000, None)])
    assert found + engine.on_watermark(120_000) == []


def test_a_rule_without_close_has_no_alert_deadline() -> None:
    every = _engine(_rule("tumbling", emit="every_event"))
    every.on_event({"v": 1}, 61_000)
    assert every.next_alert_deadline() is None
    assert every.snapshot()["closes"] == []


# ------------------------------------------------------------------ snapshots
@pytest.mark.parametrize("kind", ["tumbling", "session"])
def test_close_survives_a_snapshot(kind: str) -> None:
    engine = _engine(_rule(kind))
    end = _end(kind, FIVE[0][0], FIVE[-1][0])
    _feed(engine, FIVE)
    snap = json.loads(json.dumps(engine.snapshot()))
    assert snap["closes"] == [["r1", [], end]]
    restored = Engine(strict=True)
    restored.restore(snap)
    assert restored.next_alert_deadline() == end
    alerts_after_restore_and_close = restored.on_watermark(end)
    assert len(alerts_after_restore_and_close) == 1
    assert alerts_after_restore_and_close[0].match_id == engine.on_watermark(end)[0].match_id


def test_closes_name_the_rule_the_key_and_the_end() -> None:
    rule = Rule.model_validate(
        window("tumbling", "v", "count", ">=", 1, size_ms=SIZE, partition_by=["d"])
    )
    engine = _engine(rule)
    engine.on_event({"v": 1, "d": "b"}, 61_000)
    engine.on_event({"v": 1, "d": "a"}, 1000)
    assert engine.snapshot()["closes"] == [["r1", ["b"], 120_000], ["r1", ["a"], 60_000]]


@pytest.mark.parametrize("closes", [None, [], [["r1", [], 5]]], ids=["missing", "empty", "other"])
def test_the_state_decides_not_the_list_of_closes(closes: Any) -> None:
    engine = _engine(_rule("tumbling"))
    _feed(engine, FIVE)
    snap = engine.snapshot()
    if closes is None:
        del snap["closes"]
    else:
        snap["closes"] = closes
    restored = Engine(strict=True)
    restored.restore(snap)
    assert restored.next_alert_deadline() == 120_000


@pytest.mark.parametrize("closes", [5, [5], [["r1", [], "5"]], [["r1", 5, 5]], [[1, [], 5]]])
def test_malformed_closes_are_refused(closes: Any) -> None:
    engine = _engine(_rule("tumbling"))
    _feed(engine, FIVE)
    snap = engine.snapshot() | {"closes": closes}
    with pytest.raises(ValueError, match="invalid snapshot"):
        Engine().restore(snap)


# ------------------------------------------------------------------ event time (P7)
@pytest.mark.parametrize("kind", ["tumbling", "session"])
def test_event_time_close_waits_for_lateness(kind: str) -> None:
    engine = _engine(_rule(kind, "event", lateness=LATENESS))
    end = _end(kind, FIVE[0][0], FIVE[-1][0])
    for ts, value in FIVE:
        engine.on_event({"v": value}, ts)
    fires_at_watermark = None
    for wm in range(end - 100, end + LATENESS + 100):
        if engine.on_watermark(wm):
            fires_at_watermark = wm
            break
    assert fires_at_watermark == end + LATENESS_MS
    assert engine.next_alert_deadline() is None


def test_a_late_event_before_the_close_counts() -> None:
    engine = _engine(_rule("tumbling", "event", lateness=LATENESS))
    engine.on_event({"v": 1}, 61_000)
    engine.on_event({"v": 1}, 125_000)  # the watermark has not moved
    engine.on_watermark(122_000)
    engine.on_event({"v": 1}, 119_000)  # late, but within the lateness
    engine.on_event({"v": 1}, 118_000)
    [match] = engine.on_watermark(120_000 + LATENESS)
    assert (match.ts_ms, match.details["count"]) == (120_000, 3)


def test_an_event_after_the_close_is_late_and_counted() -> None:
    engine = _engine(_rule("tumbling", "event", value=1, lateness=LATENESS))
    engine.on_event({"v": 1}, 61_000)
    assert len(engine.on_watermark(120_000 + LATENESS)) == 1
    engine.on_event({"v": 1}, 119_000)
    assert engine.stats["late_dropped"] == 1
    assert engine.on_watermark(10 * SIZE) == []


def test_out_of_order_sessions_close_in_order() -> None:
    engine = _engine(_rule("session", "event", value=1, lateness=LATENESS))
    engine.on_event({"v": 1}, 50_000)
    engine.on_event({"v": 2}, 1000)
    engine.on_event({"v": 3}, 2000)
    found = engine.on_watermark(10 * SIZE)
    assert [(m.ts_ms, m.details["count"]) for m in found] == [(2000 + GAP, 2), (50_000 + GAP, 1)]
    assert [m.events["_"][0]["v"] for m in found] == [3, 1]


def test_a_late_event_joins_two_sessions() -> None:
    engine = _engine(_rule("session", "event", value=3, lateness=60_000))
    engine.on_event({"v": 1}, 1000)
    engine.on_event({"v": 1}, 1000 + 2 * GAP)
    engine.on_event({"v": 1}, 1000 + GAP)  # joins both
    assert [end for _, _, end in engine.snapshot()["closes"]] == [1000 + 3 * GAP]
    [match] = engine.on_watermark(10 * SIZE)
    assert (match.ts_ms, match.details["count"]) == (1000 + 3 * GAP, 3)
    assert match.events["_"][0]["v"] == 1 and match.event_ts["_"] == [1000 + 2 * GAP]


# ------------------------------------------------------------------ composites and cooldown
def test_a_close_inside_any_of() -> None:
    child = window("tumbling", "v", "count", ">=", 2, size_ms=SIZE)["pattern"]
    rule = Rule.model_validate(
        {"ir_version": 3, "id": "c", "name": "c", "pattern": {"kind": "any_of", "items": [child]}}
    )
    engine = _engine(rule)
    _feed(engine, [(61_000, 1), (62_000, 1)])
    assert engine.next_alert_deadline() == 120_000
    assert engine.snapshot()["closes"] == [["c", [], 120_000]]
    [match] = engine.on_watermark(120_000)
    assert match.details["branch"] == 0 and match.ts_ms == 120_000
    assert engine.snapshot()["closes"] == []


def test_a_close_waits_for_the_cooldown() -> None:
    rule = _rule("tumbling", value=1).model_copy(update={"cooldown_ms": 2 * SIZE})
    engine = _engine(rule)
    found = _feed(engine, [(61_000, 1), (121_000, 1), (181_000, 1), (241_000, 1)])
    found += engine.on_watermark(10 * SIZE)
    assert [m.ts_ms for m in found] == [120_000, 240_000]


# ------------------------------------------------------------------ a clock that steps back
def test_after_a_step_back_a_window_closes_when_the_clock_is_past_the_watermark() -> None:
    """In processing time an event of a window that has closed opens it again (the clock went
    back). Its close is due already, and fires at the next watermark, which never goes back."""
    engine = _engine(_rule("tumbling", value=1))
    found = _feed(engine, [(61_000, 1), (200_000, 1)])
    assert [m.ts_ms for m in found] == [120_000]
    found = engine.on_event({"v": 1}, 62_000)  # the clock was corrected backwards
    found += engine.on_watermark(150_000)  # below the watermark: nothing happens
    assert found == []
    [again] = engine.on_watermark(200_001)
    assert (again.ts_ms, again.event_ts["_"]) == (120_000, [62_000])


# ------------------------------------------------------------------ the id of a close (R24)
@pytest.mark.parametrize("kind", ["tumbling", "session"])
def test_the_id_of_a_close_names_the_end(kind: str) -> None:
    """The same close raised again (a restart from a snapshot) keeps its id, so the consumers drop
    it; an every-event alert that bound the same last event has another one."""
    rule = _rule(kind)
    first, again = _engine(rule), Engine(strict=True)
    end = _end(kind, FIVE[0][0], FIVE[-1][0])
    _feed(first, FIVE)
    snapshot = first.snapshot()
    [close] = first.on_watermark(end)
    again.restore(snapshot)
    [repeat] = again.on_watermark(end)
    assert repeat.match_id == close.match_id and close.branch == f"close@{end}"
    every = _engine(_rule(kind, emit="every_event"))
    bound = [m.match_id for m in _feed(every, FIVE)]
    assert close.match_id not in bound and close.event_ids == (f"t:0:{FIVE[-1][0]}",)

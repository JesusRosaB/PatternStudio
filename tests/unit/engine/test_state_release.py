"""State goes away when it can no longer matter, not only when the TTL says so (2.0.1).

A counting window over one key per order kept the state of every finished order for the whole TTL.
"""

from __future__ import annotations

import json
import random
from typing import Any

import pytest

from patternstudio.engine import engine as engine_module
from patternstudio.engine.engine import Engine
from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule

MIN = 60_000
HOUR = 60 * MIN
DAY = 24 * HOUR
START = 20_000 * DAY


def _ev(t: str, **extra: Any) -> dict[str, Any]:
    where = {"kind": "cmp", "field": "t", "op": "==", "value": t}
    return {"kind": "event", "where": where, **extra}


def _window(
    size_ms: int, kind: str = "sliding", value: int = 3, emit: str = "every_event"
) -> dict[str, Any]:
    window = {"type": kind, "gap_ms" if kind == "session" else "size_ms": size_ms}
    return {
        "kind": "window",
        "where": {"kind": "cmp", "field": "t", "op": "==", "value": "C"},
        "window": window,
        "field": "v",
        "agg": "count",
        "op": ">=",
        "value": value,
        "emit": emit,
    }


def _sequence(*steps: str, absent: str | None = None, **extra: Any) -> dict[str, Any]:
    parts: list[dict[str, Any]] = [{"event": _ev(t)} for t in steps]
    if absent:
        parts.append({"event": _ev(absent), "mode": "not"})
    return {"kind": "sequence", "steps": parts, **extra}


def _rule(rule_id: str, pattern: dict[str, Any], **extra: Any) -> Rule:
    data = {"id": rule_id, "name": rule_id, "partition_by": ["o"], "pattern": pattern, **extra}
    return Rule.model_validate(data)


def _engine(*rules: Rule, ttl: int | None = None) -> Engine:
    engine = Engine(state_ttl_ms=ttl, strict=True)
    for rule in rules:
        engine.add_rule(rule)
    return engine


ENDS = [
    (_window(HOUR), {}, HOUR),
    (_window(HOUR, "tumbling"), {}, HOUR),
    (_window(HOUR, "session"), {}, HOUR),
    ({"kind": "any_of", "items": [_window(HOUR), _ev("X")]}, {}, HOUR),
    (
        {"kind": "all_of", "items": [_window(HOUR), _ev("X", alias="x")], "within_ms": MIN},
        {},
        HOUR,
    ),
    (_ev("C"), {"cooldown_ms": HOUR}, HOUR),
    (_sequence("C", "D", within_ms=MIN), {"cooldown_ms": HOUR}, MIN),
]


@pytest.mark.parametrize("ttl", [None, DAY])
@pytest.mark.parametrize(("pattern", "extra", "size"), ENDS)
def test_state_is_released_when_it_can_no_longer_matter(
    pattern: dict[str, Any], extra: dict[str, Any], size: int, ttl: int | None
) -> None:
    engine = _engine(_rule("r", pattern, **extra), ttl=ttl)
    engine.on_event({"o": 1, "t": "C", "v": 1}, START, now_ms=START)
    assert engine.state_size() == 1
    engine.on_watermark(START + size - 1)
    assert engine.state_size() == 1
    engine.on_watermark(START + size + MIN + 1)  # a minute more, for corrections of the clock
    assert engine.state_size() == 0
    assert engine._idle == {}
    assert engine.stats["evicted_partitions"] == 0


@pytest.mark.parametrize("pattern", [_sequence("C", "D"), {**ENDS[4][0], "within_ms": None}])
def test_state_without_a_limit_stays_until_the_ttl(pattern: dict[str, Any]) -> None:
    engine = _engine(_rule("r", pattern), ttl=DAY)
    for _ in range(3):
        engine.on_event({"o": 1, "t": "C", "v": 1}, START, now_ms=START)
    engine.on_watermark(START + DAY)
    assert engine.state_size() == 1
    engine.on_watermark(START + DAY + 1)
    assert engine.state_size() == 0
    assert engine.stats["evicted_partitions"] == 1


@pytest.mark.parametrize(
    ("kind", "emit"),
    [
        ("sliding", "every_event"),
        ("tumbling", "every_event"),
        ("session", "every_event"),
        ("tumbling", "on_close"),
        ("session", "on_close"),
    ],
)
def test_an_event_time_window_waits_for_the_late_events(kind: str, emit: str) -> None:
    pattern = _window(HOUR, kind, 2, emit)
    rule = _rule("r", pattern, time_semantics="event", allowed_lateness_ms=10 * MIN)
    engine = _engine(rule)
    start = START  # the start of a bucket too
    engine.on_event({"o": 1, "t": "C", "v": 1}, start)
    assert engine.on_watermark(start + HOUR + 10 * MIN - 1) == []
    assert engine.state_size() == 1
    late = engine.on_event({"o": 1, "t": "C", "v": 1}, start + HOUR - 1)
    closed = engine.on_watermark(start + 2 * HOUR + 10 * MIN)
    assert (len(late), len(closed)) == ((1, 0) if emit == "every_event" else (0, 1))
    assert engine.state_size() == 0


def test_a_day_of_new_keys_costs_an_hour_of_state() -> None:
    """The load of the 24 h run: one key per order, a window of an hour, a TTL of a day."""
    rules = [
        _rule("three", _window(HOUR)),
        _rule("pair", _sequence("A", "B", within_ms=20_000)),
        _rule("absent", _sequence("A", absent="B", within_ms=20_000)),
    ]
    engine = _engine(*rules, ttl=DAY)
    now, most, matches = START, 0, 0
    for order in range(24 * 60):  # one a minute
        for t in ("A", "C", "C", "C", *(["B"] if order % 5 else [])):
            matches += len(engine.on_event({"o": order, "t": t, "v": 1}, now, now_ms=now))
        now += MIN
        matches += len(engine.on_watermark(now))
        most = max(most, engine.state_size())
    assert matches == 24 * 60 * 2
    assert most <= 62
    assert sum(map(len, engine._idle.values())) <= 2 * most + 64


def test_release_and_the_next_alert_agree_in_a_rule_with_both() -> None:
    """A window has no deadline and an absence has one: the state goes after the later end."""
    items = [_window(HOUR), _sequence("A", absent="B", within_ms=2 * HOUR)]
    engine = _engine(_rule("r", {"kind": "any_of", "items": items}))
    for order, t in ((1, "C"), (2, "C"), (2, "A")):
        engine.on_event({"o": order, "t": t, "v": 1}, START, now_ms=START)
    assert engine.next_alert_deadline() == engine.next_deadline() == START + 2 * HOUR
    assert engine.on_watermark(START + HOUR + MIN) == []
    assert engine.state_size() == 1  # order 1 is gone, order 2 waits for its absence
    assert engine.next_alert_deadline() == START + 2 * HOUR
    assert len(engine.on_watermark(START + 2 * HOUR)) == 1
    assert engine.next_alert_deadline() is engine.next_deadline() is None
    engine.on_watermark(START + 2 * HOUR + 1)
    assert engine.state_size() == 0 and engine._alerts == engine._idle == {}


def test_finished_runs_do_not_pile_up_in_the_ttl_queue() -> None:
    engine = _engine(_rule("r", _sequence("A", "B")), ttl=DAY)
    for order in range(5000):
        for t in "AB":
            engine.on_event({"o": order, "t": t}, START, now_ms=START)
    engine.on_event({"o": -1, "t": "A"}, START, now_ms=START)
    assert sum(map(len, engine._idle.values())) <= 66


def test_the_dead_state_of_an_old_snapshot_is_left_out(monkeypatch: pytest.MonkeyPatch) -> None:
    """2.0.0 saved the state of every key of the last day."""
    engine = _engine(_rule("r", _window(HOUR)), ttl=DAY)
    with monkeypatch.context() as patch:
        _never_release(patch)
        for order in range(300):
            now = START + order * MIN
            engine.on_event({"o": order, "t": "C", "v": 1}, now, now_ms=now)
            engine.on_watermark(now)
        old = json.loads(json.dumps(engine.snapshot()))
    assert len(old["partitions"]["r"]) == 300
    restored = Engine(state_ttl_ms=DAY, strict=True)
    restored.restore(old)
    assert restored.state_size() == 300  # the watermark may be ahead of the clock
    restored.restore(old, now_ms=START + 299 * MIN)
    assert restored.state_size() == 61
    restored.on_watermark(START + 299 * MIN + HOUR + MIN)
    assert restored.state_size() == 0


def test_a_small_step_back_of_the_clock_changes_nothing() -> None:
    engine = _engine(_rule("r", _window(HOUR, value=2)))
    engine.on_event({"o": 1, "t": "C", "v": 1}, START, now_ms=START)
    engine.on_watermark(START + HOUR + 30_000)
    now = START + HOUR - 1000
    assert len(engine.on_event({"o": 1, "t": "C", "v": 1}, now, now_ms=now)) == 1


def _never_release(patch: pytest.MonkeyPatch) -> None:
    """What 2.0.0 did: state ends with its deadline or the TTL."""
    times = engine_module._idle_times

    def only_ttl(*args: Any) -> tuple[int | None, int | None]:
        return None, times(*args)[1]

    patch.setattr(engine_module, "_idle_times", only_ttl)


def _random_rule(rng: random.Random, i: int) -> Rule:
    size = rng.choice([50, 500, 3000])
    leaves = [
        _window(size, rng.choice(["sliding", "tumbling", "session"]), rng.choice([1, 2, 3])),
        _sequence("A", "B", within_ms=size),
        _sequence("A", absent="B", within_ms=size),
        _sequence("A", "C"),
        _ev("A"),
    ]
    pattern = rng.choice(leaves)
    if rng.random() < 0.3:
        pattern = {"kind": "any_of", "items": rng.sample(leaves, 2)}
    elif rng.random() < 0.3:
        items = [leaves[0], _ev(rng.choice("AB"), alias="x")]
        pattern = {"kind": "all_of", "items": items, "within_ms": rng.choice([None, size])}
    extra: dict[str, Any] = {"cooldown_ms": rng.choice([0, 0, 200])}
    if rng.random() < 0.5:
        extra |= {"time_semantics": "event", "allowed_lateness_ms": rng.choice([0, 100])}
    return _rule(f"r{i}", pattern, **extra)


def _play(seed: int, ttl: int | None) -> tuple[list[tuple[Any, ...]], int]:
    rng = random.Random(seed)
    engine = _engine(*(_random_rule(rng, i) for i in range(8)), ttl=ttl)
    now, wm, out, most = START, START, [], 0

    def keep(step: int, matches: list[Match]) -> None:
        out.extend(
            sorted(
                (step, m.match_id, m.ts_ms, json.dumps(m.details, sort_keys=True)) for m in matches
            )
        )

    for step in range(1000):
        now += rng.choice([0, 1, 5, 20, 20, 400 if rng.random() < 0.05 else 3])
        event = {
            "o": rng.randrange(30) if rng.random() < 0.5 else step,
            "t": rng.choice("ABC"),
            "v": 1,
        }
        # event time may be late; nothing is offered at or below what the watermark promised,
        # but for the lateness, which the engine checks
        ts = now - (rng.randrange(150) if rng.random() < 0.2 else 0)
        keep(step, engine.on_event(event, ts, event_id=step, now_ms=now))
        if rng.random() < 0.3:
            wm = max(wm, now)
            alert = engine.next_alert_deadline()
            fired = engine.on_watermark(wm, evict=rng.random() < 0.5)
            assert not fired or (alert is not None and alert <= wm)
            keep(step, fired)
        if rng.random() < 0.005:
            snapshot = json.loads(json.dumps(engine.snapshot()))
            engine = Engine(state_ttl_ms=ttl, strict=True)
            engine.restore(snapshot)
        if rng.random() < 0.005:
            pause = rng.choice([700, 5000])
            now += pause
            engine.shift_time(pause)
        # a state that was released had no deadline: the answers are the same without the release
        out.append((step, engine.next_alert_deadline(), engine.next_deadline()))
        most = max(most, engine.state_size())
    return out, most


@pytest.mark.parametrize("ttl", [None, 4000])
@pytest.mark.parametrize("seed", range(12))
def test_the_alerts_are_the_same_as_without_the_release(
    seed: int, ttl: int | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    new, size = _play(seed, ttl)
    _never_release(monkeypatch)
    old, old_size = _play(seed, ttl)
    assert new == old
    assert size <= old_size


@pytest.mark.parametrize("kind", ["any_of", "all_of"])
def test_a_child_that_does_not_say_when_it_is_over_keeps_the_state(
    kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``expires_at`` is optional for a matcher of a plugin, also inside a composite."""

    class _Silent:
        def __init__(self, inner: Any) -> None:
            self._inner = inner

        def __getattr__(self, name: str) -> Any:
            if name == "expires_at":
                raise AttributeError(name)
            return getattr(self._inner, name)

    engine = Engine(strict=True)
    engine.add_rule(_rule("r", {"kind": kind, "items": [_window(1000), _window(2000)]}))
    composite: Any = engine._matchers["r"]
    children = (_Silent(composite.children[0]), composite.children[1])
    object.__setattr__(composite, "children", children)  # it is frozen
    engine.on_event({"t": "C", "v": 1, "o": 1}, 1000)
    engine.on_watermark(10**9)
    assert engine.state_size() == 1


def _mixed_engine() -> Engine:
    engine = _engine(
        _rule("window", _window(1000)),
        _rule("cooldown", _ev("C"), cooldown_ms=1000),
        _rule("open", _sequence("C", absent="B", within_ms=1000)),
        _rule("endless", _sequence("C", "B")),
        ttl=10_000,
    )
    engine.on_event({"t": "C", "v": 1, "o": 1}, START)
    return engine


def _last_seen(engine: Engine) -> dict[str, int]:
    parts = engine.snapshot()["partitions"]
    return {rule_id: slots[0]["last_seen_ts"] - START for rule_id, slots in parts.items() if slots}


def test_a_shift_of_the_runs_only() -> None:
    engine = _mixed_engine()
    engine.shift_time(500, runs_only=True)
    assert _last_seen(engine) == {"window": 0, "cooldown": 0, "open": 500, "endless": 500}
    engine.shift_time(100)
    assert _last_seen(engine) == {"window": 100, "cooldown": 100, "open": 600, "endless": 600}
    engine.shift_time(-300)  # windows do not move back
    assert _last_seen(engine) == {"window": 100, "cooldown": 100, "open": 300, "endless": 300}
    assert engine.next_deadline() == START + 1300


def test_another_clock_holds_back_only_the_states_that_are_ahead_of_it() -> None:
    engine = _mixed_engine()
    engine.on_watermark(START + 100)
    engine.change_clock()
    assert engine.newest_state_ms() == START
    assert engine.on_watermark(START - 60_001) == []  # the old watermark is forgotten
    assert engine.state_size() == 4
    found = engine.on_event({"t": "B", "v": 1, "o": 1}, START - 60_000)
    assert ("endless", START) in {(m.rule_id, m.ts_ms) for m in found}
    found = engine.on_event({"t": "C", "v": 1, "o": 2}, START - 50_000)
    assert ("cooldown", START - 50_000) in {(m.rule_id, m.ts_ms) for m in found}
    # the first order was paid, the second one not
    due = engine.on_watermark(START + 5000)
    assert [(m.rule_id, m.partition_key, m.ts_ms - START) for m in due] == [("open", (2,), -49_000)]

"""``Engine.next_alert_deadline`` / ``next_deadline``: when time alone can change something."""

import json
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from patternstudio.engine import engine as engine_module
from patternstudio.engine.engine import Engine
from patternstudio.engine.matcher import MatchContext
from patternstudio.ir.models import Rule


def _event(t: str, k: str = "x") -> dict[str, Any]:
    return {"t": t, "k": k}


def _step(t: str, mode: str = "match") -> dict[str, Any]:
    where = {"kind": "cmp", "field": "t", "op": "==", "value": t}
    event: dict[str, Any] = {"kind": "event", "where": where}
    if mode == "match":
        event["alias"] = t
    return {"event": event, "mode": mode}


def _sequence(*types: str, within: int | None = 600) -> dict[str, Any]:
    """``"a", "!b"``: a, then no b."""
    steps = [_step(t[1:], "not") if t.startswith("!") else _step(t) for t in types]
    return {"kind": "sequence", "steps": steps, "within_ms": within}


def _rule(pattern: dict[str, Any], rule_id: str = "r", **extra: Any) -> Rule:
    data = {"id": rule_id, "name": rule_id, "pattern": pattern, "partition_by": ["k"]}
    return Rule.model_validate({**data, **extra})


def _not_b(within: int = 600, **extra: Any) -> Rule:
    return _rule(_sequence("a", "!b", within=within), **extra)


def _engine(*rules: Rule, **kw: Any) -> Engine:
    e = Engine(strict=True, **kw)
    for rule in rules:
        e.add_rule(rule)
    return e


def _both(e: Engine) -> tuple[int | None, int | None]:
    return e.next_alert_deadline(), e.next_deadline()


def test_nothing_open() -> None:
    assert _both(_engine()) == (None, None)
    assert _both(_engine(_not_b())) == (None, None)


def test_absence() -> None:
    e = _engine(_not_b())
    e.on_event(_event("a"), 1000)
    assert _both(e) == (1600, 1600)
    assert e.on_watermark(1599) == []
    assert len(e.on_watermark(1600)) == 1
    assert _both(e) == (None, None)


def test_plain_sequence_has_none() -> None:
    e = _engine(_rule(_sequence("a", "b")))
    e.on_event(_event("a"), 1000)
    assert _both(e) == (None, 1600)


def test_run_that_can_only_expire_does_not_count() -> None:
    """``a, b, no c``: a lone ``a`` expires at 1600; the absence of the other key is later."""
    e = _engine(_rule(_sequence("a", "b", "!c")))
    e.on_event(_event("a", "x"), 1000)
    assert _both(e) == (None, 1600)
    e.on_event(_event("a", "y"), 1100)
    e.on_event(_event("b", "y"), 1200)
    assert _both(e) == (1700, 1600)
    assert e.on_watermark(1699) == []
    assert len(e.on_watermark(1700)) == 1


def test_waiting_run_older_than_the_pending_one_in_one_partition() -> None:
    e = _engine(_rule(_sequence("a", "b", "!c"), skip="no_skip"))
    e.on_event(_event("a"), 1000)
    e.on_event(_event("b"), 1100)  # the run of 1000 is pending
    e.on_event(_event("a"), 1200)  # this one only waits
    assert _both(e) == (1600, 1600)
    assert len(e.on_watermark(1600)) == 1
    assert _both(e) == (None, 1800)


def test_event_time_adds_the_lateness() -> None:
    e = _engine(_not_b(time_semantics="event", allowed_lateness_ms=50))
    e.on_event(_event("a"), 1000)
    assert _both(e) == (1650, 1650)


def test_cancelled_absence_has_none() -> None:
    e = _engine(_not_b())
    e.on_event(_event("a", "x"), 1000)
    e.on_event(_event("a", "y"), 1100)
    assert _both(e) == (1600, 1600)
    e.on_event(_event("b", "x"), 1200)  # the heap entry of x is stale now
    assert _both(e) == (1700, 1700)
    e.on_event(_event("b", "y"), 1300)
    assert _both(e) == (None, None)


def test_removed_disabled_and_replaced_rules_have_none() -> None:
    rule = _not_b()
    e = _engine(rule)
    for change in (
        lambda: e.remove_rule(rule.id),
        lambda: e.add_rule(rule.model_copy(update={"enabled": False})),
        lambda: e.add_rule(_not_b(within=900)),
    ):
        e.add_rule(rule)
        e.on_event(_event("a"), 1000)
        assert _both(e) == (1600, 1600)
        change()
        assert _both(e) == (None, None)


def test_disabled_rule_of_a_snapshot_has_none() -> None:
    e = _engine(_not_b())
    e.on_event(_event("a"), 1000)
    snap = e.snapshot()
    snap["rules"][0]["enabled"] = False
    restored = Engine(strict=True)
    restored.restore(snap)
    assert _both(restored) == (None, None)  # on_watermark does not fire a disabled rule


def test_earliest_of_several_rules() -> None:
    e = _engine(_not_b(within=900, rule_id="slow"), _not_b(within=300, rule_id="fast"))
    e.add_rule(_rule(_sequence("a", "b", within=100), "expiry"))
    e.on_event(_event("a"), 1000)
    assert _both(e) == (1300, 1100)


def test_evicted_partition_has_none() -> None:
    e = _engine(_rule(_sequence("a", "b", "!c", within=600)), state_ttl_ms=10)
    e.on_event(_event("a"), 1000)
    e.on_watermark(1700)
    assert _both(e) == (None, None)


def test_restored_engine_gives_the_same() -> None:
    rules = (_not_b(), _rule(_sequence("a", "b", within=100), "expiry"))
    e = _engine(*rules)
    e.on_event(_event("a", "x"), 1000)
    e.on_event(_event("a", "y"), 1100)
    e.on_event(_event("b", "x"), 1150)
    restored = Engine(strict=True)
    restored.restore(json.loads(json.dumps(e.snapshot())))
    assert _both(restored) == _both(e) == (1700, 1200)


def test_shift_time_moves_the_deadline() -> None:
    e = _engine(_not_b())
    e.on_event(_event("a"), 1000)
    assert _both(e) == (1600, 1600)
    e.shift_time(50)
    assert _both(e) == (1650, 1650)
    e.shift_time(-100)
    assert _both(e) == (1550, 1550)


def _absence_and(t: str) -> list[dict[str, Any]]:
    return [_sequence("a", "!b"), {"kind": "event", "where": _step(t)["event"]["where"]}]


@pytest.mark.parametrize(
    "pattern",
    [
        {"kind": "any_of", "items": _absence_and("c")},
        {"kind": "all_of", "items": _absence_and("c"), "within_ms": 100},
    ],
)
def test_composite_asks_its_children(pattern: dict[str, Any]) -> None:
    e = _engine(_rule(pattern))
    e.on_event(_event("a"), 1000)
    assert e.next_alert_deadline() == 1600


def test_composite_memory_is_not_an_alert() -> None:
    items = _absence_and("c")
    e = _engine(_rule({"kind": "all_of", "items": items, "within_ms": 100}))
    e.on_event(_event("c"), 1000)  # remembered until 1101
    assert _both(e) == (None, 1101)


class _UnknownMatcher:
    """A matcher that does not say which of its deadlines can alert: all of them may."""

    streams = frozenset({"default"})

    def new_state(self) -> dict[str, Any]:
        return {"at": None}

    def on_event(
        self,
        state: dict[str, Any],
        event: dict[str, Any],
        ts_ms: int,
        stream: str,
        ctx: MatchContext,
    ) -> list[Any]:
        state["at"] = ts_ms + 5
        return []

    def next_deadline(self, state: dict[str, Any]) -> int | None:
        return state["at"]

    def is_empty(self, state: dict[str, Any]) -> bool:
        return state["at"] is None


def test_matcher_without_the_method(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(engine_module, "build_matcher", lambda rule: _UnknownMatcher())
    e = _engine(_not_b())
    e.on_event(_event("a"), 1000)
    assert _both(e) == (1005, 1005)


class _CountingHeap(list[Any]):
    reads = 0

    def __getitem__(self, index: Any) -> Any:
        _CountingHeap.reads += 1
        return super().__getitem__(index)


def _cost(runs: int, pattern: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> int:
    e = _engine(_rule(pattern, skip="no_skip"))
    for i in range(runs):
        e.on_event(_event("a", f"k{i % (runs // 10 or 1)}"), 1000 + i)
    for heaps in (e._deadlines, e._alerts):
        for rule_id, heap in heaps.items():
            heaps[rule_id] = _CountingHeap(heap)
    matcher = e._matchers["r"]

    def boom(*args: Any) -> Any:
        raise AssertionError("asking must not look at any state")

    for name in ("next_deadline", "next_alert_deadline", "is_empty"):
        monkeypatch.setattr(type(matcher), name, boom)
    _CountingHeap.reads = 0
    e.next_alert_deadline()
    e.next_deadline()
    monkeypatch.undo()
    return _CountingHeap.reads


@pytest.mark.parametrize("types", [("a", "!b"), ("a", "b"), ("a", "b", "!c")])
def test_cost_does_not_depend_on_runs(
    types: tuple[str, ...], monkeypatch: pytest.MonkeyPatch
) -> None:
    pattern = _sequence(*types, within=10**9)  # no run expires: no stale entry to drop
    few = _cost(10, pattern, monkeypatch)
    assert _cost(10_000, pattern, monkeypatch) == few <= 2


def test_stale_entries_are_dropped_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """Asked after every event, the work of all the questions grows with the events only."""
    pops = 0
    pop = engine_module.heapq.heappop

    def counting(heap: list[Any]) -> Any:
        nonlocal pops
        pops += 1
        return pop(heap)

    e = _engine(_not_b(within=600))
    monkeypatch.setattr(engine_module.heapq, "heappop", counting)
    for i in range(2000):
        e.on_event(_event("a", f"k{i % 50}"), 3 * i)
        e.on_event(_event("b", f"k{(i + 7) % 50}"), 3 * i + 1)
        e.next_alert_deadline()
        e.next_deadline()
    assert pops <= 2 * 2000  # at most one push per event and heap


def test_rule_that_cannot_alert_keeps_no_alert_heap() -> None:
    e = _engine(_rule(_sequence("a", "b")))
    e.on_event(_event("a"), 1000)
    assert e._alerts == {}


def test_alert_heap_is_bounded_without_questions() -> None:
    e = _engine(_not_b())
    for i in range(5000):
        e.on_event(_event("a"), 2 * i)
        e.on_event(_event("b"), 2 * i + 1)
        e.on_event(_event("a", "other"), 2 * i + 1)
    assert len(e._alerts["r"]) <= 2 * e.state_size() + 64


_PATTERNS: dict[str, dict[str, Any]] = {
    "absence": _sequence("a", "!b", within=50),
    "later": _sequence("a", "c", "!b", within=80),
    "plain": _sequence("a", "c", within=30),
    "any": {"kind": "any_of", "items": _absence_and("c")},
    "all": {"kind": "all_of", "items": _absence_and("c"), "within_ms": 40},
}

_events = st.lists(
    st.tuples(st.sampled_from("abc"), st.sampled_from("xy"), st.integers(0, 300), st.booleans()),
    max_size=30,
)


@settings(deadline=None, max_examples=200)
@given(
    events=_events,
    names=st.sets(st.sampled_from(sorted(_PATTERNS)), min_size=1),
    skip=st.sampled_from(["no_skip", "skip_to_next", "skip_past_last"]),
)
def test_never_late(events: list[Any], names: set[str], skip: str) -> None:
    e = _engine(*(_rule(_PATTERNS[n], n, skip=skip) for n in sorted(names)))
    now = 0
    for t, k, gap, tick in events:
        now += gap
        if tick:
            e.on_watermark(now - 1)
        e.on_event(_event(t, k), now)
    while (due := e.next_deadline()) is not None:
        alert = e.next_alert_deadline()
        if alert is None or due < alert:
            assert e.on_watermark(due) == []  # changes something, alerts nobody
            assert e.next_deadline() != due
            continue
        assert e.on_watermark(alert - 1) == []
        matches = e.on_watermark(alert)
        fired = {m.rule_id for m in matches}
        # an all_of may still wait for its other child
        assert fired or "all" in names
        assert e.next_alert_deadline() is None or e.next_alert_deadline() > alert
    assert e.next_alert_deadline() is None
    assert e.on_watermark(now + 10_000) == []


@pytest.mark.parametrize("paid", [False, True])
def test_time_that_passes_a_deadline_drops_its_entry(paid: bool) -> None:
    """Also if nobody asks for the next one: many keys at once must not cost memory for good."""
    e = _engine(_not_b(cooldown_ms=10**6))  # which keeps the state of the keys that alerted
    for i in range(1000):
        e.on_event(_event("a", f"k{i}"), 1000)
        if paid and i % 2:
            e.on_event(_event("b", f"k{i}"), 1001)
    e.on_event(_event("a", "late"), 1500)
    assert len(e.on_watermark(1600)) == (500 if paid else 1000)
    assert [entry[0] for entry in e._alerts["r"]] == [2100]
    assert e.next_alert_deadline() == 2100

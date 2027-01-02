"""``SharedKeys``: one bound of keys over the event-dedup states of a worker's partitions.

The partitions of a rebalance join one after the other. The keys of all states are ordered once,
when the bound is next used, not once per partition: twelve partitions of 200 000 keys took up to
1.2 s each on an Orange Pi 5 Plus (Task 43). The order and what is forgotten are those of a join that
orders every key at once, as :func:`_reference` does.
"""

from __future__ import annotations

import random

import pytest

from patternstudio.runtime.event_dedup import EventDedup, SharedKeys

BASE_MS = 1_700_000_000_000


def _state(keys: list[tuple[str, int]]) -> EventDedup:
    state = EventDedup(window_ms=10**9, max_keys=10**6)
    for key, at in keys:
        state.seen((key, 0), BASE_MS + at)
    return state


def _reference(states: list[EventDedup], max_keys: int) -> tuple[list[str], int]:
    """The order and the number shed when the keys of every state are ordered at once: by the
    time each was last seen in any state, on equal times in the order of the states and of their
    keys; then the oldest are forgotten until ``max_keys`` are left."""
    newest: dict[str, int] = {}
    held: dict[str, int] = {}
    for state in states:
        for key, entry in state._keys.items():
            held[key] = held.get(key, 0) + 1
            if newest.get(key, entry.last_ms) <= entry.last_ms:
                newest[key] = entry.last_ms
    order = sorted(newest, key=lambda key: newest[key])
    shed = max(0, len(order) - max_keys)
    return order[shed:], shed


@pytest.mark.parametrize("seed", range(20))
def test_the_order_and_what_is_forgotten_are_those_of_a_join_of_every_key(seed: int) -> None:
    rng = random.Random(seed)
    pool = [f"k{n}" for n in range(60)]
    states = [
        _state([(rng.choice(pool), rng.randrange(50)) for _ in range(rng.randrange(1, 25))])
        for _ in range(rng.randrange(2, 7))
    ]
    max_keys = rng.randrange(5, 50)
    want, shed = _reference(states, max_keys)
    shared = SharedKeys(max_keys)
    for state in states:
        shared.join(state)
    assert len(shared) == len(want)
    assert list(shared._order) == want
    assert shared.shed == shed
    for state in states:  # a forgotten key is gone from every state, a kept one from none
        assert set(state.keys()) <= set(want)


def test_partitions_that_join_together_are_ordered_once(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = 0
    order = SharedKeys._order_all

    def counted(self: SharedKeys) -> None:
        nonlocal calls
        calls += 1
        order(self)

    monkeypatch.setattr(SharedKeys, "_order_all", counted)
    shared = SharedKeys(1000)
    states = [_state([(f"{s}-{n}", n) for n in range(30)]) for s in range(12)]
    for state in states:
        shared.join(state)
    assert calls == 0
    assert len(shared) == 360
    assert calls == 1
    states[0].seen(("0-1", 0), BASE_MS + 99)  # a read after the joins orders nothing again
    assert calls == 1


def test_a_read_in_a_state_that_joined_counts_its_keys_first() -> None:
    """An expiry or a new key in a state that joined, before the keys were ordered, is counted
    against the order of every key, as if the join had ordered them at once."""
    shared = SharedKeys(3)
    a = _state([("a1", 10), ("a2", 20)])
    b = _state([("b1", 5), ("b2", 30)])
    shared.join(a)
    shared.join(b)
    b.seen(("b3", 0), BASE_MS + 40)
    # b1 (5) and a1 (10) are the oldest of the five
    assert list(shared._order) == ["a2", "b2", "b3"]
    assert shared.shed == 2
    assert set(a.keys()) == {"a2"} and set(b.keys()) == {"b2", "b3"}


def test_a_state_that_leaves_before_the_keys_are_ordered_takes_its_keys_along() -> None:
    shared = SharedKeys(10)
    a = _state([("x", 1), ("a", 2)])
    b = _state([("x", 3), ("b", 4)])
    shared.join(a)
    shared.join(b)
    shared.leave(a)
    assert list(shared._order) == ["x", "b"]
    assert shared._order["x"] == 1

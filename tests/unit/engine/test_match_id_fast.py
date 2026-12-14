"""``make_match_id`` (hot-path formulation) always equals the plain formulation of Task 6."""

from __future__ import annotations

import enum
import hashlib
import json
import random
from typing import Any

import pytest

from patternstudio.engine.match import EventId, EventTs, make_match_id


def _canonical_part(value: Any) -> Any:
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return value


def _reference(
    rule_id: str,
    partition_key: tuple[Any, ...],
    event_ts: EventTs,
    event_ids: tuple[EventId, ...] = (),
) -> str:
    """Verbatim ``make_match_id`` of commit e2c4496 (generator expressions, ``json.dumps``)."""
    key = partition_key
    if any(isinstance(p, float) for p in key):
        key = tuple(_canonical_part(p) for p in key)
    if event_ids and all(i is not None for i in event_ids):
        ids = "ids=" + json.dumps(sorted(event_ids, key=json.dumps))
    else:
        ids = str(sorted(t for values in event_ts.values() for t in values))
    raw = f"{rule_id}|{key!r}|{ids}"
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()


class _Color(enum.IntEnum):
    RED = 1


class _Str(str):
    pass


def _rand_str(rng: random.Random) -> str:
    pool = 'ab1 "\\\n\t/é☃\U0001f600\ud800\x00\x7f'
    return "".join(rng.choice(pool) for _ in range(rng.randint(0, 6)))


def _rand_scalar(rng: random.Random) -> Any:
    choice = rng.randrange(12)
    if choice == 0:
        return _rand_str(rng)
    if choice == 1:
        return rng.randint(-(10**20), 10**20)
    if choice == 2:
        return rng.choice([0, 1, -1, 2**63])
    if choice == 3:
        return rng.choice([1.0, -0.0, 0.5, 2.5e300, float("inf"), float("nan")])
    if choice == 4:
        return rng.choice([True, False])
    if choice == 5:
        return None
    if choice == 6:
        return _Color.RED
    if choice == 7:
        return _Str(_rand_str(rng))
    if choice == 8:
        return "[1]"
    return f"sensor-{rng.randrange(50)}"


def _rand_id(rng: random.Random) -> Any:
    choice = rng.randrange(10)
    if choice < 4:
        return f"t:{rng.randrange(8)}:{rng.randrange(10**6)}"
    if choice < 7:
        return rng.randint(-5, 10**12)
    if choice == 7:
        return None
    return _rand_scalar(rng)


def _rand_ts(rng: random.Random) -> EventTs:
    out: dict[str, list[int]] = {}
    for alias in rng.sample(["_", "a", "b", "c"], rng.randint(0, 3)):
        out[alias] = [rng.choice([1, 2, 1_700_000_000_025, rng.randrange(10**13)])
                      for _ in range(rng.randint(0, 3))]  # fmt: skip
    return out


def _outcome(fn: Any, *args: Any) -> tuple[str, str]:
    try:
        return ("ok", fn(*args))
    except Exception as exc:  # noqa: BLE001  (both formulations must fail alike)
        return ("raise", type(exc).__name__)


def test_fast_equals_reference_on_random_inputs() -> None:
    rng = random.Random(20261214)
    for _ in range(20_000):
        key = tuple(_rand_scalar(rng) for _ in range(rng.randint(0, 3)))
        ts = _rand_ts(rng)
        n = sum(len(v) for v in ts.values())
        mode = rng.randrange(4)
        if mode == 0:
            ids: tuple[Any, ...] = ()
        elif mode == 1:
            ids = (None,) * n
        else:
            ids = tuple(_rand_id(rng) for _ in range(n if mode == 2 else rng.randint(1, 4)))
        rule_id = rng.choice(["r", "P-STATIC-0000", "é|x", ""])
        args = (rule_id, key, ts, ids)
        assert _outcome(make_match_id, *args) == _outcome(_reference, *args), args


@pytest.mark.parametrize(
    "args",
    [
        ("r", ("sensor-0",), {"_": [1_700_000_000_025]}, (None,)),
        ("r", ("sensor-0",), {"_": [1_700_000_000_025]}, ()),
        ("r", ("s",), {"_": [5]}, ("t:0:1",)),
        ("r", ("s",), {"_": [5]}, (7,)),
        ("r", ("s",), {"a": [3, 1], "b": [2]}, ("x", 1, "☃")),
        ("r", ("s",), {"a": [3, 1], "b": [2]}, ("x", None, 1)),
        ("r", (1.0, True, None), {}, ()),
        ("r", (), {"_": []}, ()),
        ("r", ("s",), {"_": [1]}, (True,)),
        ("r", ("s",), {"_": [1]}, (_Color.RED,)),
        ("r", ("s",), {"_": [1]}, (_Str("x"),)),
        ("r", ("s",), {"_": [1]}, ("\ud800",)),
        ("r", ("s",), {"_": [1]}, (1.5,)),
        ("r", ("s",), {"_": (2, 1)}, ()),
        ("r", ("s",), {"_": ["x"]}, ()),  # off-contract ts: repr, as str() of a list
        ("r", ("s",), {"_": [None]}, ()),
    ],
)
def test_fast_equals_reference_on_edge_cases(args: tuple[Any, ...]) -> None:
    assert _outcome(make_match_id, *args) == _outcome(_reference, *args)


def test_unserializable_id_raises_like_reference() -> None:
    args = ("r", ("s",), {"_": [1]}, (object(),))
    assert _outcome(make_match_id, *args) == ("raise", "TypeError")
    assert _outcome(_reference, *args) == ("raise", "TypeError")

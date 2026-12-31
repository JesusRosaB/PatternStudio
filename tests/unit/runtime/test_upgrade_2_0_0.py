"""The state that 2.0.0 saved goes on in this release, and gives the alerts that 2.0.0 gave.

``snapshot_2_0_0.json`` was written by ``record()`` with the code of the tag v2.0.0: a partition
snapshot in the middle of :func:`play`, and the matches of 2.0.0 from there on.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from patternstudio.ir import Rule, upgrade
from patternstudio.runtime import FileSnapshotStore
from patternstudio.runtime.partition import PartitionRuntime

FILE = Path(__file__).with_name("snapshot_2_0_0.json")
START = 1_798_000_000_000
TTL = 24 * 3_600_000
HALF, STEPS = 400, 800


def _ev(t: str, **extra: Any) -> dict[str, Any]:
    where = {"kind": "cmp", "field": "t", "op": "==", "value": t}
    return {"kind": "event", "where": where, **extra}


def _window(kind: str, **length: int) -> dict[str, Any]:
    window = {"type": kind, **length}
    where = _ev("C")["where"]
    aggregate = {"field": "n", "agg": "count", "op": ">=", "value": 2}
    return {"kind": "window", "where": where, "window": window, **aggregate}


def _sequence(second: dict[str, Any], **extra: Any) -> dict[str, Any]:
    return {"kind": "sequence", "steps": [{"event": _ev("A")}, second], **extra}


PATTERNS: dict[str, tuple[dict[str, Any], dict[str, Any]]] = {
    "sliding": (_window("sliding", size_ms=60_000), {}),
    "tumbling": (_window("tumbling", size_ms=60_000), {}),
    "session": (_window("session", gap_ms=20_000), {}),
    "pair": (_sequence({"event": _ev("B")}, within_ms=20_000), {}),
    "absent": (_sequence({"event": _ev("B"), "mode": "not"}, within_ms=20_000), {}),
    "endless": (_sequence({"event": _ev("B")}), {}),
    "cooled": (_ev("A"), {"cooldown_ms": 45_000}),
    "both": (
        {
            "kind": "all_of",
            "items": [_ev("A", alias="a"), _window("sliding", size_ms=60_000)],
            "within_ms": 30_000,
        },
        {},
    ),
}


def rules() -> dict[str, Rule]:
    """The rules as 2.0.0 stored them (format 2), read by this release."""
    return {
        i: upgrade(
            {
                "ir_version": 2,
                "id": i,
                "name": i,
                "partition_by": ["o"],
                "pattern": pattern,
                **extra,
            }
        )
        for i, (pattern, extra) in PATTERNS.items()
    }


def play(runtime: PartitionRuntime, steps: range) -> list[str]:
    """One event a second; most keys come for some seconds and never again."""
    out = []
    for i in steps:
        now = START + i * 1000
        key = i // 4 if i % 3 else i % 7
        event = {"o": key, "t": "ABC"[(i * i + i // 5) % 3], "n": i}
        event_id = f"events:0:{i}"
        matches = runtime.engine.on_event(event, now, event_id=event_id, now_ms=now)
        runtime.next_offset = i + 1
        out += [m.match_id for m in matches]
        out += sorted(m.match_id for m in runtime.advance_watermark(now))
    return out


def record() -> None:
    runtime = PartitionRuntime("events", 0, rules(), TTL)
    play(runtime, range(HALF))
    snapshot = json.loads(json.dumps(runtime.snapshot(START + (HALF - 1) * 1000)))
    after = play(runtime, range(HALF, STEPS))
    text = json.dumps({"snapshot": snapshot, "after": after}, separators=(",", ":"))
    FILE.write_text(text + "\n", encoding="utf-8")


@pytest.fixture
def old() -> dict[str, Any]:
    data: dict[str, Any] = json.loads(FILE.read_text(encoding="utf-8"))
    return data


def test_the_alerts_go_on_as_in_2_0_0(old: dict[str, Any], tmp_path: Path) -> None:
    store = FileSnapshotStore(tmp_path)
    store.save("events", 0, old["snapshot"])
    data = store.load("events", 0)
    assert data is not None
    runtime = PartitionRuntime.restore(data, rules(), TTL)
    runtime.start_timers(START + (HALF - 1) * 1000)
    assert play(runtime, range(HALF, STEPS)) == old["after"]
    assert len(old["after"]) > 300


def test_the_alerts_go_on_when_the_partition_switches_to_broker_time(old: dict[str, Any]) -> None:
    """With append times equal to the times at which 2.0.0 read the events."""
    runtime = PartitionRuntime.restore(old["snapshot"], rules(), TTL)
    runtime.enter_broker_time(START + (HALF - 1) * 1000, START + HALF * 1000)
    out = []
    for i in range(HALF, STEPS):
        key = i // 4 if i % 3 else i % 7
        event = {"o": key, "t": "ABC"[(i * i + i // 5) % 3], "n": i}
        now, due = runtime.advance_to(START + i * 1000)
        out += sorted(m.match_id for m in due)
        matches = runtime.engine.on_event(event, now, event_id=f"events:0:{i}", now_ms=now)
        out += [m.match_id for m in matches]
    out += sorted(m.match_id for m in runtime.advance_to(START + (STEPS - 1) * 1000 + 1)[1])
    assert out == old["after"]


def test_the_state_that_no_longer_matters_is_not_taken_over(old: dict[str, Any]) -> None:
    saved = {k: len(v) for k, v in old["snapshot"]["engine"]["partitions"].items()}
    runtime = PartitionRuntime.restore(old["snapshot"], rules(), TTL)
    kept = {k: len(v) for k, v in runtime.engine.snapshot()["partitions"].items()}
    assert saved["sliding"] > 40 and saved["cooled"] > 40
    assert kept["sliding"] < saved["sliding"] / 2 and kept["cooled"] < saved["cooled"] / 2
    assert kept["endless"] == saved["endless"]  # only the TTL ends it

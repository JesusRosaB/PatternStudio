"""PatternStudio as a library: match events in your own process, with no server and no Kafka.

Needs only the core package (``pip install -e .`` from a clone)::

    python examples/embedded_library.py

You own the clock: every event comes with its time in epoch milliseconds, and ``on_watermark``
says how far time has moved on. Absence rules can only fire when the watermark passes their
deadline, so a live program calls it regularly, not only at the end as here.
"""

from __future__ import annotations

import sys
from collections.abc import Iterable
from typing import Any

from patternstudio import Engine, Match, Rule

# ``kind`` is required on every pattern and predicate node
OVERHEATING = {
    "ir_version": 3,
    "id": "overheating",
    "name": "Three hot readings in a row",
    "severity": "critical",
    "partition_by": ["sensor_id"],
    "pattern": {
        "kind": "sequence",
        "within_ms": 60_000,
        "steps": [
            {
                "event": {
                    "kind": "event",
                    "alias": "hot",
                    "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80},
                },
                "quantifier": {"min": 3, "max": 3},
            }
        ],
    },
}

UNPAID_ORDER = {
    "ir_version": 3,
    "id": "unpaid-order",
    "name": "Order without payment in 10 minutes",
    "severity": "warning",
    "partition_by": ["order_id"],
    "pattern": {
        "kind": "sequence",
        "within_ms": 600_000,
        "steps": [
            {
                "event": {
                    "kind": "event",
                    "alias": "order",
                    "where": {"kind": "cmp", "field": "type", "op": "==", "value": "order"},
                }
            },
            {
                "event": {
                    "kind": "event",
                    "where": {"kind": "cmp", "field": "type", "op": "==", "value": "payment"},
                },
                "mode": "not",
            },
        ],
    },
}

EVENTS: list[tuple[int, dict[str, Any]]] = [
    (1_000, {"sensor_id": "s1", "temp": 85}),
    (2_000, {"type": "order", "order_id": "A"}),
    (3_000, {"sensor_id": "s1", "temp": 88}),
    (4_000, {"sensor_id": "s2", "temp": 90}),  # another sensor: counted apart
    (5_000, {"type": "order", "order_id": "B"}),
    (6_000, {"type": "payment", "order_id": "A"}),
    (7_000, {"sensor_id": "s1", "temp": 91}),  # the third of s1
]


def show(matches: Iterable[Match]) -> int:
    count = 0
    for m in matches:
        print(f"{m.ts_ms:>7} ms  {m.severity:<8}  {m.rule_name}  {m.partition_key}")
        count += 1
    return count


def main() -> int:
    engine = Engine()
    for doc in (OVERHEATING, UNPAID_ORDER):
        engine.add_rule(Rule.model_validate(doc))
    found = 0
    for n, (ts_ms, event) in enumerate(EVENTS):
        # the event id makes match_id unique and stable, for deduplication
        found += show(engine.on_event(event, ts_ms=ts_ms, event_id=f"demo:{n}"))
    found += show(engine.on_watermark(700_000))  # past the deadline of order B
    print(f"{found} matches")
    return 0 if found == 2 else 1


if __name__ == "__main__":
    sys.exit(main())

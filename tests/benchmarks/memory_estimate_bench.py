"""How close the estimate of the state bytes comes to the memory the process really takes (R30).

    python tests/benchmarks/memory_estimate_bench.py --keys 100000 --out tests/benchmarks/results/memory_estimate.csv

A worker and one server bound their engine state by ``--max-state-bytes``
(``PATTERNSTUDIO_API_MAX_STATE_BYTES``), which is compared with an *estimate*:
:class:`~patternstudio.engine.engine.StateBudget` adds up ``Matcher.state_bytes`` and a constant per
state, as the engines tell it after each change. This benchmark fills one engine, in a process of
its own, with ``--keys`` partition keys and compares the estimate with the growth of the resident
memory of the process (RSS, ``psutil``) over the same load:

* rules: a sliding window of ``--window-ms`` (60 s) that counts a number, and a sequence ``a ->
  b`` within 10 min that no event completes, both by ``partition_by: ["k"]``;
* each key gets ``--events`` events (default 2) of type ``a``, a few ms apart: every key holds a
  small window (one entry per event) and open sequences (one run per event), as a load whose
  keys never come back does. Each event is decoded from JSON text, as a worker decodes a record,
  with five fields and an event id ``topic:partition:offset``;
* the engine joins a budget without a limit, so nothing is shed and the estimate covers every key.

``error`` is ``(estimate - rss_growth) / rss_growth``. The unit test
``tests/unit/engine/test_state_shedding.py`` runs this with 100 000 keys and wants ``|error| <=
0.20``. ``--json`` prints the row as JSON (for that test); ``--out`` writes a CSV and, next to it, a
``.env.json`` with the machine and the parameters.
"""

from __future__ import annotations

import argparse
import csv
import gc
import json
import platform
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import psutil

if __package__ in (None, ""):  # run as a script: make the repository importable
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from patternstudio.engine.engine import Engine, StateBudget
from patternstudio.ir.models import Rule

COLUMNS = [
    "keys",
    "events_per_key",
    "window_ms",
    "states",
    "estimate_bytes",
    "rss_growth_bytes",
    "error",
    "estimate_per_key",
    "rss_per_key",
]
START_MS = 1_700_000_000_000


def _where(t: str) -> dict[str, Any]:
    return {"kind": "cmp", "field": "type", "op": "==", "value": t}


def rules(window_ms: int) -> list[Rule]:
    window = {
        "kind": "window",
        "window": {"type": "sliding", "size_ms": window_ms},
        "field": "value",
        "agg": "count",
        "op": ">",
        "value": 1_000_000,
    }
    sequence = {
        "kind": "sequence",
        "steps": [
            {"event": {"kind": "event", "alias": "a", "where": _where("a")}},
            {"event": {"kind": "event", "alias": "b", "where": _where("b")}},
        ],
        "within_ms": 600_000,
    }
    return [
        Rule.model_validate({"id": rule_id, "name": rule_id, "pattern": p, "partition_by": ["k"]})
        for rule_id, p in (("window", window), ("sequence", sequence))
    ]


def _rss() -> int:
    gc.collect()
    return int(psutil.Process().memory_info().rss)


def measure(keys: int, events_per_key: int = 2, window_ms: int = 60_000) -> dict[str, Any]:
    """Fill one engine with ``keys`` keys; the estimate and the growth of the RSS."""
    budget = StateBudget(None)
    engine = Engine(state_budget=budget)
    for rule in rules(window_ms):
        engine.add_rule(rule)
    offset = 0
    before = _rss()
    for i in range(keys):
        for j in range(events_per_key):
            text = json.dumps(
                {"k": f"device-{i:07d}", "type": "a", "value": 20.5 + j, "site": "plant-3", "n": i}
            )
            offset += 1
            engine.on_event(json.loads(text), START_MS + i + j, event_id=f"events:0:{offset}")
    growth = _rss() - before
    estimate = budget.used
    return {
        "keys": keys,
        "events_per_key": events_per_key,
        "window_ms": window_ms,
        "states": engine.state_size(),
        "estimate_bytes": estimate,
        "rss_growth_bytes": growth,
        "error": round((estimate - growth) / growth, 4) if growth > 0 else None,
        "estimate_per_key": round(estimate / keys, 1),
        "rss_per_key": round(growth / keys, 1),
    }


def main(argv: Sequence[str] | None = None) -> dict[str, Any]:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--keys", type=int, default=100_000)
    parser.add_argument("--events", type=int, default=2, help="events per key")
    parser.add_argument("--window-ms", type=int, default=60_000)
    parser.add_argument("--json", action="store_true", help="print the row as JSON")
    parser.add_argument("--out", type=Path, help="CSV to write")
    args = parser.parse_args(argv)
    if min(args.keys, args.events, args.window_ms) < 1:
        parser.error("keys, events and window must be at least 1")
    row = measure(args.keys, args.events, args.window_ms)
    if args.json:
        print(json.dumps(row))
    else:
        for column in COLUMNS:
            print(f"{column:>18} {row[column]}")
    if args.out is not None:
        with args.out.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=COLUMNS)
            writer.writeheader()
            writer.writerow(row)
        env = {
            "python": sys.version,
            "platform": platform.platform(),
            "machine": platform.machine(),
            "parameters": vars(args) | {"out": str(args.out)},
        }
        args.out.with_suffix(".env.json").write_text(json.dumps(env, indent=2), encoding="utf-8")
    return row


if __name__ == "__main__":
    main()

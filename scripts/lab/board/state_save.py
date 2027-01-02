"""The default bound of the engine state in a container with a memory limit, and one save at it.

    python scripts/lab/board/state_save.py [default|BYTES]   # runtime image, docker run -m 512m

One engine (one partition, the worst case of docs/runtime.md) is filled with new keys until 2 000
keys were shed, then its snapshot is made and packed as a worker's snapshot store does (strict
JSON, zlib level 1). If the save does not fit the limit, the container is stopped (exit 137) before
``saved=yes``. Prints ``KEY=VALUE`` lines.
"""

import json
import resource
import sys
import zlib
from typing import Any

from patternstudio.engine.engine import Engine, StateBudget
from patternstudio.ir.models import Rule
from patternstudio.runtime.process_memory import container_limit, default_state_limit
from patternstudio.runtime.snapshot import _dumps

START_MS = 1_700_000_000_000


def _where(t: str) -> dict[str, Any]:
    return {"kind": "cmp", "field": "type", "op": "==", "value": t}


def rules(window_ms: int) -> list[Rule]:
    """Those of ``tests/benchmarks/memory_estimate_bench.py`` (which needs psutil): a sliding
    window that counts, and a sequence a -> b that no event completes, by ``partition_by: k``."""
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


def _peak() -> int:
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024


def main() -> None:
    wanted = sys.argv[1] if len(sys.argv) > 1 else "default"
    bound = default_state_limit() if wanted == "default" else int(wanted)
    print(f"container_limit={container_limit()}")
    print(f"state_bound={bound}", flush=True)
    budget = StateBudget(bound)
    engine = Engine(state_budget=budget)
    for rule in rules(600_000):
        engine.add_rule(rule)
    i = offset = 0
    while budget.keys_shed < 2000:
        for j in range(2):
            event = {"k": f"device-{i:08d}", "type": "a", "value": 20.5 + j, "site": "p", "n": i}
            offset += 1
            engine.on_event(
                json.loads(json.dumps(event)), START_MS + i + j, event_id=f"events:0:{offset}"
            )
        i += 1
    print(f"keys_fed={i}")
    print(f"state_estimate={budget.used}")
    print(f"peak_rss_before_save={_peak()}", flush=True)
    packed = zlib.compress(_dumps(engine.snapshot()).encode(), 1)
    print(f"snapshot_packed_bytes={len(packed)}")
    print(f"peak_rss_after_save={_peak()}")
    print("saved=yes")


if __name__ == "__main__":
    main()

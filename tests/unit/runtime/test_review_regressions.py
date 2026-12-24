"""Worker-level regressions of the v2 engine review: dedup of any_of branches."""

from __future__ import annotations

import json
from typing import Any

from patternstudio.ir.models import Rule
from patternstudio.runtime import (
    DedupSink,
    ManualClock,
    MemoryBroker,
    MemoryRuleFeed,
    MemorySink,
    MemorySnapshotStore,
    RuleUpdate,
    Worker,
    WorkerConfig,
)


def _val(**event: Any) -> bytes:
    return json.dumps(event).encode()


def test_dedup_sink_keeps_both_any_of_branches_of_one_event() -> None:
    def over(field: str, alias: str) -> dict[str, Any]:
        where = {"kind": "cmp", "field": field, "op": ">", "value": 90}
        return {"kind": "event", "alias": alias, "where": where}

    pattern = {"kind": "any_of", "items": [over("cpu", "cpu"), over("memory", "mem")]}
    rule = Rule.model_validate({"id": "r", "name": "r", "pattern": pattern})
    broker = MemoryBroker({"t": 1})
    broker.publish_rule(RuleUpdate("r", rule, 1))
    sink = MemorySink()
    worker = Worker(
        broker.join("g", "w"),
        MemoryRuleFeed(broker),
        DedupSink(sink),
        MemorySnapshotStore(),
        ManualClock(),
        WorkerConfig(topics={"t": "default"}),
    )
    broker.produce("t", None, _val(cpu=99, memory=99))
    worker.step()
    assert [set(m.events) for m in sink.matches] == [{"cpu"}, {"mem"}]

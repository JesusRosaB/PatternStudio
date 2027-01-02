"""PatternStudio 2.0: complex-event-pattern rules (IR v2) and an embedded matching engine.

Quickstart::

    from patternstudio import Engine, Rule

    rule = Rule.model_validate({
        "id": "hot",
        "name": "Hot sensor",
        "severity": "warning",
        "pattern": {
            "kind": "event",
            "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80},
        },
        "partition_by": ["sensor_id"],
    })
    engine = Engine()
    engine.add_rule(rule)
    # event_id is optional; pass one (e.g. Kafka "topic:partition:offset") if you dedup by
    # match_id: without it, same-millisecond events of one partition share a match_id
    [match] = engine.on_event({"sensor_id": "s1", "temp": 91}, ts_ms=1_000, event_id="t:0:42")
    assert (match.rule_id, match.partition_key) == ("hot", ("s1",))
    assert match.event_ids == ("t:0:42",)  # match.match_id is computed on first read
    engine.on_watermark(2_000)  # advance time: fires absences / expiries of sequence rules

The IR node and predicate classes live in :mod:`patternstudio.ir`. A reader of the alerts topic
of the runtime drops repeated alerts (the same ``match_id`` again after a worker restart) with
:class:`patternstudio.runtime.dedup.AlertDedup`, the rule that the API applies.
"""

from patternstudio.engine import Engine, Match
from patternstudio.ir import Rule, RuleValidationError

__version__ = "3.0.0b1"

__all__ = ["Engine", "Match", "Rule", "RuleValidationError", "__version__"]

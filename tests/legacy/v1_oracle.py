"""Differential oracle: runs the REAL v1 evaluator (``flink_job/job.py``) without Flink.

The v1 source is taken from ``git show v1.0.0:flink_job/job.py`` when git and the tag are
available, else from the working file ``flink_job/job.py`` (unchanged on the v2 branch).
``pyflink.*`` is replaced by stub modules only while the source is executed; ``sys.modules`` is
restored afterwards.

Driving mirrors ``EnhancedPatternEngine.process_element``:

* the event goes through a JSON round trip (v1 receives JSON text from Kafka);
* ``ts_ms = int(event.get("timestamp", time.time()) * 1000)``;
* keyed state is per ``event.get(key_field, "global")`` (v1 ``key_by``); each key gets its own
  dict-backed ``buffer_state`` / ``session_state`` / ``sequence_state`` with ``get/put/remove``
  that copy values like Flink's serializing MapState does;
* rules are visited in the given (broadcast-state) order, rules with ``enabled == False`` are
  skipped, and an exception while evaluating a rule is swallowed (v1 prints and moves on);
* a truthy ``_evaluate_pattern`` result is an alert ``(rule_id, ts_ms)``.

Import path: ``from tests.legacy.v1_oracle import run`` with the repository root on
``sys.path`` (pytest does this because ``tests`` is a package; scripts under ``tests/`` must
insert the repo root themselves).
"""

from __future__ import annotations

import contextlib
import copy
import io
import json
import subprocess
import sys
import time
import types
from pathlib import Path
from typing import Any
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parents[2]
JOB_PATH = REPO_ROOT / "flink_job" / "job.py"

SOURCE_ORIGIN: str = ""  # "git:v1.0.0" or "file:flink_job/job.py", set by _load_source


def _load_source() -> str:
    global SOURCE_ORIGIN
    try:
        proc = subprocess.run(
            ["git", "show", "v1.0.0:flink_job/job.py"],
            cwd=REPO_ROOT,
            capture_output=True,
            check=True,
        )
        SOURCE_ORIGIN = "git:v1.0.0"
        return proc.stdout.decode("utf-8")
    except (OSError, subprocess.CalledProcessError):
        SOURCE_ORIGIN = "file:flink_job/job.py"
        return JOB_PATH.read_text(encoding="utf-8")


class _KeyedBroadcastProcessFunction:
    """Stand-in base class (the real one is a pyflink class)."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        pass


def _stub_modules() -> dict[str, types.ModuleType]:
    names = [
        "pyflink",
        "pyflink.common",
        "pyflink.datastream",
        "pyflink.datastream.connectors",
        "pyflink.datastream.connectors.kafka",
        "pyflink.datastream.functions",
        "pyflink.datastream.state",
    ]
    mods = {name: types.ModuleType(name) for name in names}
    common = mods["pyflink.common"]
    common.Types = mock.MagicMock(name="Types")  # type: ignore[attr-defined]
    common.SimpleStringSchema = mock.MagicMock(name="SimpleStringSchema")  # type: ignore[attr-defined]
    ds = mods["pyflink.datastream"]
    ds.StreamExecutionEnvironment = mock.MagicMock(name="StreamExecutionEnvironment")  # type: ignore[attr-defined]
    kafka = mods["pyflink.datastream.connectors.kafka"]
    kafka.FlinkKafkaConsumer = mock.MagicMock(name="FlinkKafkaConsumer")  # type: ignore[attr-defined]
    kafka.FlinkKafkaProducer = mock.MagicMock(name="FlinkKafkaProducer")  # type: ignore[attr-defined]
    funcs = mods["pyflink.datastream.functions"]
    funcs.KeyedBroadcastProcessFunction = _KeyedBroadcastProcessFunction  # type: ignore[attr-defined]
    state = mods["pyflink.datastream.state"]
    state.MapStateDescriptor = mock.MagicMock(name="MapStateDescriptor")  # type: ignore[attr-defined]
    return mods


_ENGINE_CLS: Any = None


def _engine_class() -> Any:
    """Execute the v1 job module once (with pyflink stubbed) and return the engine class."""
    global _ENGINE_CLS
    if _ENGINE_CLS is None:
        source = _load_source()
        namespace: dict[str, Any] = {"__name__": "v1_flink_job", "__file__": str(JOB_PATH)}
        with mock.patch.dict(sys.modules, _stub_modules()):
            exec(compile(source, str(JOB_PATH), "exec"), namespace)  # noqa: S102  (trusted repo file)
        _ENGINE_CLS = namespace["EnhancedPatternEngine"]
    return _ENGINE_CLS


class FakeMapState:
    """Dict-backed MapState; copies on get/put like Flink's (de)serializing state."""

    def __init__(self) -> None:
        self.data: dict[Any, Any] = {}

    def get(self, key: Any) -> Any:
        return copy.deepcopy(self.data.get(key))

    def put(self, key: Any, value: Any) -> None:
        self.data[key] = copy.deepcopy(value)

    def remove(self, key: Any) -> None:
        self.data.pop(key, None)

    def contains(self, key: Any) -> bool:
        return key in self.data


class _KeyedStates:
    def __init__(self) -> None:
        self.buffer_state = FakeMapState()
        self.session_state = FakeMapState()
        self.sequence_state = FakeMapState()


def run(
    rules: list[dict[str, Any]],
    events: list[dict[str, Any]],
    key_field: str = "sensor_id",
) -> list[tuple[str, int]]:
    """Feed ``events`` through the v1 evaluator; return ``(rule_id, ts_ms)`` alerts in order."""
    return run_traced(rules, events, key_field)[0]


_COND_ENGINE: Any = None


def v1_condition(event: dict[str, Any], condition: dict[str, Any]) -> bool:
    """Evaluate one v1 condition (simple or AND/OR/NOT) with v1's own ``_eval_simple``."""
    global _COND_ENGINE
    if _COND_ENGINE is None:
        _COND_ENGINE = _engine_class()(None)  # _eval_simple is stateless
    engine = _COND_ENGINE
    try:
        return bool(engine._eval_simple(json.loads(json.dumps(event)), condition))
    except Exception:  # noqa: BLE001  (an erroring v1 rule never alerts)
        return False


def _sequence_timed_out(states: _KeyedStates, rule: dict[str, Any], current_ts: int) -> bool:
    """Observe (read-only) whether v1's sequence cursor for ``rule`` resets at ``current_ts``.

    Same condition as ``_eval_sequence``: ``seq['start_ts'] and ts - start_ts > within_ms``.
    """
    raw = states.sequence_state.data.get(f"{rule['id']}:seq")
    if not raw:
        return False
    start_ts = json.loads(raw).get("start_ts")
    within_ms = rule["logic"]["within_seconds"] * 1000
    return bool(start_ts) and (current_ts - start_ts) > within_ms


def run_traced(
    rules: list[dict[str, Any]],
    events: list[dict[str, Any]],
    key_field: str = "sensor_id",
) -> tuple[list[tuple[str, int]], list[tuple[str, Any, int]]]:
    """Like :func:`run`, also returning v1 sequence cursor timeouts ``(rule_id, key, ts_ms)``.

    A timeout is recorded when an event arrives while the rule's cursor for that key is older
    than ``within`` (v1 then resets the cursor and re-evaluates the event against step 0).
    """
    engine = _engine_class()(None)
    timeouts: list[tuple[str, Any, int]] = []
    rule_dicts = [json.loads(json.dumps(r)) for r in rules]  # v1 json.loads(rule_str) per event
    keyed: dict[Any, _KeyedStates] = {}
    alerts: list[tuple[str, int]] = []
    sink = io.StringIO()
    with contextlib.redirect_stdout(sink):  # v1 prints warnings on errors
        for raw_event in events:
            event = json.loads(json.dumps(raw_event))
            current_ts = int(event.get("timestamp", time.time()) * 1000)
            key = event.get(key_field, "global")
            states = keyed.setdefault(key, _KeyedStates())
            engine.buffer_state = states.buffer_state
            engine.session_state = states.session_state
            engine.sequence_state = states.sequence_state
            for template in rule_dicts:
                rule = copy.deepcopy(template)
                if not rule.get("enabled", True):
                    continue
                try:
                    if rule.get("window_type") == "sequence" and _sequence_timed_out(
                        states, rule, current_ts
                    ):
                        timeouts.append((rule["id"], key, current_ts))
                    result = engine._evaluate_pattern(event, rule, current_ts)
                    if result:
                        alerts.append((rule["id"], current_ts))
                except Exception:  # noqa: BLE001, S110  (v1 process_element swallows rule errors)
                    pass
    return alerts, timeouts

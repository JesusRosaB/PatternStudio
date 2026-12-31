"""The 2.1.0 engine as an oracle (V9 of 3.0), run in a Python of its own.

:func:`oracle` sends a rule of format 2 and a list of steps to a child process: the interpreter
named by ``PATTERNSTUDIO_ORACLE_PYTHON``, a virtual environment with ``patternstudio==2.1.0``
installed. The child runs this same file as a script (``python -I oracle_2_1.py``), so it imports
the ``patternstudio`` of that environment and never the one of this checkout. One child serves every
call of a test session; it reads one JSON request per line and answers with one JSON line.

A step is ``{"event": {...}, "ts_ms": int, "stream": str}``, fed with ``Engine.on_event`` and the
id ``t:0:<number of the event, from 0>`` (as ``scripts/make_2_1_fixtures.py`` does), or
``{"watermark": int}``, fed with ``Engine.on_watermark``. Each match is reported with the index of
the step that returned it, so :meth:`OracleRun.match_ids_after` gives what a snapshot taken after a
given number of steps has still to give.

The oracle is never optional: without ``PATTERNSTUDIO_ORACLE_PYTHON``, or with a Python whose
``patternstudio`` is not 2.1.0, :func:`oracle` raises :class:`OracleMissing`, and the parity test
that called it fails.
"""

from __future__ import annotations

import atexit
import json
import os
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

ENV = "PATTERNSTUDIO_ORACLE_PYTHON"
VERSION = "2.1.0"
_HERE = Path(__file__).resolve()
_REPO = _HERE.parents[2]

Json = dict[str, Any]


class OracleMissing(RuntimeError):
    """No usable 2.1.0 oracle: the parity tests fail, they never skip."""


@dataclass(frozen=True)
class OracleRun:
    """What 2.1.0 did: ``valid`` is false when 2.1.0 refused the rule (then nothing ran)."""

    valid: bool
    match_ids: list[str] = field(default_factory=list)
    snapshot: Json | None = None
    steps: list[int] = field(default_factory=list)  # index of the step that gave each match
    error: str | None = None

    def match_ids_after(self, cut: int) -> list[str]:
        """The matches of the steps from ``cut`` on: what a snapshot after ``cut`` steps owes."""
        return [m for m, step in zip(self.match_ids, self.steps, strict=True) if step >= cut]


class _Child:
    def __init__(self, python: str) -> None:
        self.process = subprocess.Popen(
            [python, "-I", str(_HERE), "--serve"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            cwd=str(_HERE.parent),
        )
        hello = self.ask({"hello": True})
        self.version = hello.get("version")
        self.location = str(hello.get("file"))

    def ask(self, request: Json) -> Json:
        stdin, stdout = self.process.stdin, self.process.stdout
        assert stdin is not None and stdout is not None
        stdin.write(json.dumps(request) + "\n")
        stdin.flush()
        line = stdout.readline()
        if not line:
            raise OracleMissing(f"the oracle process ended (code {self.process.poll()})")
        answer: Json = json.loads(line)
        return answer

    def close(self) -> None:
        if self.process.poll() is None:
            assert self.process.stdin is not None
            self.process.stdin.close()
            try:
                self.process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.process.kill()


_child: _Child | None = None


def _start() -> _Child:
    global _child
    if _child is not None and _child.process.poll() is None:
        return _child
    python = os.environ.get(ENV)
    if not python:
        raise OracleMissing(
            f"{ENV} is not set: give it the python of a virtual environment with "
            f"patternstudio=={VERSION} (see the job parity of .github/workflows/ci.yml)"
        )
    if not Path(python).is_file():
        raise OracleMissing(f"{ENV}={python!r} is not a file")
    child = _Child(python)
    if child.version != VERSION:
        child.close()
        raise OracleMissing(f"{ENV} has patternstudio {child.version}, not {VERSION}")
    if Path(child.location).resolve().is_relative_to(_REPO):
        child.close()
        raise OracleMissing(
            f"the oracle imports the patternstudio of this checkout: {child.location}"
        )
    _child = child
    atexit.register(child.close)
    return child


def oracle_info() -> tuple[str, str]:
    """``(version, file of the package)`` of the oracle; starts it if needed."""
    child = _start()
    return str(child.version), child.location


def oracle(
    rule: Json,
    events: list[Json],
    snapshot_at: int | None = None,
    *,
    steps: list[Json] | None = None,
) -> OracleRun:
    """Run ``rule`` (format 2) in 2.1.0 over ``steps`` (by default: ``events``, then a final
    watermark two minutes after the last one). ``snapshot_at``: the snapshot of the engine after
    that many steps, as JSON."""
    if steps is None:
        steps = steps_of(events)
    answer = _start().ask({"rule": rule, "steps": steps, "snapshot_at": snapshot_at})
    if "crash" in answer:
        raise AssertionError(f"2.1.0 raised on a rule it accepted: {answer['crash']}")
    if not answer["valid"]:
        return OracleRun(valid=False, error=answer.get("error"))
    return OracleRun(
        valid=True,
        match_ids=[m for m, _ in answer["matches"]],
        steps=[s for _, s in answer["matches"]],
        snapshot=answer.get("snapshot"),
    )


FINAL_WATERMARK_AFTER_MS = 120_000  # as scripts/make_2_1_fixtures.py


def steps_of(events: list[Json], ticks: list[bool] | None = None) -> list[Json]:
    """``events`` as steps; with ``ticks[i]``, a watermark at the time of the event before event
    ``i`` comes first (as a worker moves time before it reads the next record); at the end, a
    watermark that fires whatever is still due."""
    steps: list[Json] = []
    last = 0
    for i, item in enumerate(events):
        if ticks is not None and ticks[i] and i:
            steps.append({"watermark": last})
        steps.append({"event": item["event"], "ts_ms": item["ts_ms"], "stream": item["stream"]})
        last = item["ts_ms"]
    steps.append({"watermark": last + FINAL_WATERMARK_AFTER_MS})
    return steps


# --- the child: runs with the Python of the oracle, imports only its patternstudio ----------------


def _run(request: Json) -> Json:  # pragma: no cover - runs in the oracle's Python
    import patternstudio
    from patternstudio.engine import Engine
    from patternstudio.ir.models import Rule

    if request.get("hello"):
        from importlib.metadata import version

        return {"version": version("patternstudio"), "file": patternstudio.__file__}
    try:
        rule = Rule.model_validate(request["rule"])
    except ValueError as exc:  # pydantic's ValidationError is a ValueError
        return {"valid": False, "error": str(exc)[:2000]}
    matches: list[list[Any]] = []
    snapshot = None
    try:
        engine = Engine()
        engine.add_rule(rule)
        number = 0
        for index, step in enumerate(request["steps"]):
            if request.get("snapshot_at") == index:
                snapshot = json.loads(json.dumps(engine.snapshot()))
            if "watermark" in step:
                found = engine.on_watermark(step["watermark"])
            else:
                found = engine.on_event(
                    step["event"], step["ts_ms"], step["stream"], f"t:0:{number}"
                )
                number += 1
            matches += [[m.match_id, index] for m in found]
        if snapshot is None and request.get("snapshot_at") is not None:
            snapshot = json.loads(json.dumps(engine.snapshot()))
    except Exception as exc:  # noqa: BLE001 - reported to the test, which fails
        return {"crash": f"{type(exc).__name__}: {exc}"}
    return {"valid": True, "matches": matches, "snapshot": snapshot}


def _serve() -> None:  # pragma: no cover - runs in the oracle's Python
    for line in sys.stdin:
        sys.stdout.write(json.dumps(_run(json.loads(line))) + "\n")
        sys.stdout.flush()


if __name__ == "__main__":  # pragma: no cover
    _serve()

"""``python -m patternstudio.api``, with a stop point for the tests, as ``python stopping_api.py serve ...``.

``PATTERNSTUDIO_TEST_STOP_AT=<step>`` names a step of a change (``config_writer``): 1 begin (at
``init_transactions`` if the change needs a new producer, else at ``begin_transaction``), 2 the
barrier, 3 wait for the reader, 4 ``work``, 5 the records of the change, 6 the commit. The writer
stops at the start of that step of the first change that begins after the file ``armed`` appears in
the directory ``PATTERNSTUDIO_TEST_STOP_DIR``. It removes ``armed``, writes ``reached`` and waits
until ``release`` is there; a test kills it or suspends it in between. Only this wrapper reads
these variables, never the product code.
"""

from __future__ import annotations

import os
import runpy
import sys
import time
from pathlib import Path
from typing import Any

STEPS = range(1, 7)


class Stops:
    def __init__(self, step: int, where: Path) -> None:
        self.step = step
        self.where = where
        self.phase = 0  # the step that the writer is in
        self.armed = False

    def at(self, step: int) -> None:
        self.phase = step
        if step == 1 and (self.where / "armed").exists():
            (self.where / "armed").unlink()
            self.armed = True
        if self.armed and step == self.step:
            self.armed = False
            (self.where / "reached").write_text(str(os.getpid()))
            while not (self.where / "release").exists():
                time.sleep(0.02)

    def producer(self, build: Any) -> Any:
        return lambda conf: _Producer(build(conf), self)

    def reader(self, reader: Any) -> Any:
        return _Reader(reader, self)


class _Producer:
    def __init__(self, inner: Any, stops: Stops) -> None:
        self._inner = inner
        self._stops = stops

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def init_transactions(self, *args: Any) -> None:
        self._stops.at(1)  # step 1 of a change that needs a new producer
        self._inner.init_transactions(*args)

    def begin_transaction(self) -> None:
        self._stops.at(1)
        self._inner.begin_transaction()

    def produce(self, *args: Any, **kw: Any) -> None:
        if self._stops.phase == 1:
            self._stops.at(2)
        elif self._stops.phase == 4:
            self._stops.at(5)
        self._inner.produce(*args, **kw)

    def flush(self, *args: Any) -> int:
        left = int(self._inner.flush(*args))
        if self._stops.phase == 2:
            self._stops.at(3)
        return left

    def commit_transaction(self, *args: Any) -> None:
        self._stops.at(6)
        self._stops.phase = 0
        self._inner.commit_transaction(*args)

    def abort_transaction(self, *args: Any) -> None:
        self._stops.phase = 0
        self._inner.abort_transaction(*args)


class _Reader:
    def __init__(self, inner: Any, stops: Stops) -> None:
        self._inner = inner
        self._stops = stops

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def wait_for(self, position: int, timeout: float) -> bool:
        done = bool(self._inner.wait_for(position, timeout))
        if self._stops.phase == 3:
            self._stops.at(4)
        return done


def main() -> None:
    from patternstudio.api import replica
    from patternstudio.api.config_writer import ConfigWriter
    from patternstudio.runtime.kafka import _clients

    step = int(os.environ["PATTERNSTUDIO_TEST_STOP_AT"])
    assert step in STEPS, f"PATTERNSTUDIO_TEST_STOP_AT must be 1 to 6, not {step}"
    stops = Stops(step, Path(os.environ["PATTERNSTUDIO_TEST_STOP_DIR"]))
    build, _ = _clients(None, None, "Producer")

    class StoppingWriter(ConfigWriter):
        def __init__(self, bootstrap: str, config: str, rules: str, reader: Any, **kw: Any) -> None:
            super().__init__(
                *(bootstrap, config, rules, stops.reader(reader)),
                producer_factory=stops.producer(build),
                **kw,
            )

    replica.ConfigWriter = StoppingWriter  # type: ignore[misc]
    sys.argv[0] = "patternstudio.api"
    runpy.run_module("patternstudio.api", run_name="__main__", alter_sys=True)


if __name__ == "__main__":
    main()

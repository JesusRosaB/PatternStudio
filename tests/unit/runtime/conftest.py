from __future__ import annotations

import time

import pytest


@pytest.fixture(autouse=True)
def _saving_costs_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """A worker saves less often the more processor time that takes. This time is real, also with a
    ``ManualClock``, which then never reaches the next save: on a busy computer 1 ms was enough. A
    test about the cost sets ``worker._cpu``."""
    monkeypatch.setattr(time, "thread_time", lambda: 0.0)

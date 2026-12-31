"""The parity tests of 3.0 with the 2.1.0 engine (V9): every test of this folder carries the marker
``parity``, and none of them skips for want of the oracle: :mod:`tests.parity.oracle_2_1` raises,
and the test fails. ``pytest tests/unit`` does not collect this folder; the job parity of CI runs
``pytest -m parity tests/parity`` with ``PATTERNSTUDIO_ORACLE_PYTHON``."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest

from tests.parity import oracle_2_1

HERE = Path(__file__).resolve().parent


@pytest.hookimpl(tryfirst=True)  # before ``-m`` deselects by marker
def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    for item in items:
        if item.path.resolve().is_relative_to(HERE):
            item.add_marker(pytest.mark.parity)


@pytest.fixture(scope="session", autouse=True)
def _close_the_oracle() -> Iterator[None]:
    yield
    if oracle_2_1._child is not None:
        oracle_2_1._child.close()

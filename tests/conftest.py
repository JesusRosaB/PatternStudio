"""Hypothesis profiles, the three brokers of the integration tests, and skips as failures.

By default every run tries the same inputs, so that a failure can be repeated anywhere.
``HYPOTHESIS_PROFILE=random`` tries new ones each time.

``PATTERNSTUDIO_NO_SKIPS=1`` makes every skip a failure, for the jobs of CI in which all must run.
"""

from __future__ import annotations

import os
from collections.abc import Generator, Iterator
from typing import TYPE_CHECKING, Any

import pytest
from hypothesis import settings

if TYPE_CHECKING:
    from cluster import Cluster

settings.register_profile("fixed", derandomize=True)
settings.register_profile("random", derandomize=False)
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "fixed"))

NO_SKIPS = os.environ.get("PATTERNSTUDIO_NO_SKIPS") == "1"


def _forbid_skip(report: Any) -> Any:
    # an expected failure is reported as skipped too, but it did run
    if NO_SKIPS and report.skipped and not hasattr(report, "wasxfail"):
        report.outcome = "failed"
        reason = report.longrepr[2] if isinstance(report.longrepr, tuple) else report.longrepr
        report.longrepr = f"skipped, and PATTERNSTUDIO_NO_SKIPS=1 forbids it: {reason}"
    return report


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport() -> Generator[None, Any, Any]:
    return _forbid_skip((yield))


@pytest.hookimpl(wrapper=True)
def pytest_make_collect_report() -> Generator[None, Any, Any]:
    """A module that skips itself never gets as far as the reports of tests."""
    return _forbid_skip((yield))


@pytest.fixture
def cluster() -> Iterator[Cluster]:
    """The brokers of ``tests/integration/docker-compose.three.yml``, all well before and after."""
    if os.environ.get("PATTERNSTUDIO_CLUSTER") != "1":
        pytest.skip("PATTERNSTUDIO_CLUSTER is not 1")
    from cluster import Cluster  # beside the tests that use it

    brokers = Cluster()
    brokers.heal_all()
    try:
        yield brokers
    finally:
        brokers.heal_all()

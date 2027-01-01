"""Hypothesis profiles, the three brokers of the integration tests, and skips as failures.

By default every run tries the same inputs, so that a failure can be repeated anywhere.
``HYPOTHESIS_PROFILE=random`` tries new ones each time.

``PATTERNSTUDIO_NO_SKIPS=1`` makes every skip a failure, for the jobs of CI in which all must run.
"""

from __future__ import annotations

import os
import sys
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
    # the suite has no expected failure (tests/unit/test_suite_markers.py): one that came back fails too
    if NO_SKIPS and report.skipped:
        report.outcome = "failed"
        reason = report.longrepr[2] if isinstance(report.longrepr, tuple) else report.longrepr
        report.longrepr = f"skipped, and PATTERNSTUDIO_NO_SKIPS=1 forbids it: {reason}"
        if hasattr(report, "wasxfail"):  # else pytest does not count the failure in its exit code
            del report.wasxfail
    return report


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport() -> Generator[None, Any, Any]:
    return _forbid_skip((yield))


@pytest.hookimpl(wrapper=True)
def pytest_make_collect_report() -> Generator[None, Any, Any]:
    """A module that skips itself never gets as far as the reports of tests."""
    return _forbid_skip((yield))


@pytest.fixture(autouse=True)
def _no_client_tier() -> Iterator[None]:
    """A command line that a test runs chooses the client id of its tier for the whole process
    (``patternstudio.runtime.tier_guard``): the next test starts without one."""
    yield
    tier_guard = sys.modules.get("patternstudio.runtime.tier_guard")  # imported only if used
    if tier_guard is not None:
        tier_guard.use(None)


@pytest.fixture
def cluster() -> Iterator[Cluster]:
    """The brokers of ``tests/integration/docker-compose.three.yml``, all well before and after."""
    if os.environ.get("PATTERNSTUDIO_CLUSTER") != "1":
        from tests.skips import (
            skip_for,  # here: tests/unit/test_no_skips.py copies this file elsewhere
        )

        skip_for("docker", "PATTERNSTUDIO_CLUSTER is not 1")
    from cluster import Cluster  # beside the tests that use it

    brokers = Cluster()
    brokers.heal_all()
    try:
        yield brokers
    finally:
        brokers.heal_all()

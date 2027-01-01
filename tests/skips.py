"""The only ways a test may be skipped (L12 of 3.0), each for a reason of ``ALLOWED_SKIPS``.

``skip_for`` skips the running test (or, at the top of a module, the whole module); ``skip_when`` is the same as a
mark. ``tests/unit/test_suite_markers.py`` reads every test file and fails on any other skip. An integration test
whose services are not there (no broker, no stack of Docker, its variable not set) is skipped for ``"docker"``;
``PATTERNSTUDIO_NO_SKIPS=1`` (tests/conftest.py) turns such a skip into a failure in the jobs of CI.
"""

from __future__ import annotations

from typing import Literal, NoReturn

import pytest

Reason = Literal["platform", "docker"]

ALLOWED_SKIPS: dict[str, str] = {
    "platform": "the operating system or the machine lacks what the test needs (POSIX permissions, "
    "symbolic links, bash, openssl, 1.5 GB of free memory), or the test cannot work as this user (root "
    "writes any directory)",
    "docker": "Docker, or the Kafka brokers or the stack that it runs, is not there for this run",
}


def _text(reason: Reason, detail: str) -> str:
    if reason not in ALLOWED_SKIPS:
        raise ValueError(f"not an allowed reason to skip: {reason!r}")
    return f"{reason}: {detail}"


def skip_for(reason: Reason, detail: str) -> NoReturn:
    """Skip the test now; at the top of a module, the module."""
    pytest.skip(_text(reason, detail), allow_module_level=True)


def skip_when(condition: bool, reason: Reason, detail: str) -> pytest.MarkDecorator:
    """A mark that skips the test when ``condition`` holds."""
    return pytest.mark.skipif(condition, reason=_text(reason, detail))

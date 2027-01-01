"""``docker_engine_ok`` of deploy/ha/init.sh and check-node.sh (R22): Docker Engine below 28 publishes ports of
127.0.0.1 to the other computers of the network segment, so both scripts refuse it."""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from tests.skips import skip_for

HA = Path(__file__).resolve().parents[2] / "deploy" / "ha"
SCRIPTS = ["init.sh", "check-node.sh"]
FUNCTION = re.compile(r"^docker_engine_ok\(\) \{\n.*?^\}\n", re.MULTILINE | re.DOTALL)


def _find_bash() -> str | None:
    if sys.platform != "win32":
        return shutil.which("bash")
    git = shutil.which("git")  # the bash of Windows itself starts a Linux machine
    found = [p / "usr/bin/bash.exe" for p in Path(git).parents] if git else []
    return next((str(p) for p in found if p.exists()), None)


BASH = _find_bash()
VERSIONS = [("27.5.1", False), ("28.0.0", True), ("28.1.1-rc1", True), ("29.0.0", True)]


def _bash() -> str:
    if BASH is None:
        skip_for("platform", "bash is not installed")
    return BASH


def _function(script: str) -> str:
    found = FUNCTION.search((HA / script).read_text(encoding="utf-8"))
    assert found is not None, script
    return found.group(0)


def _env(**extra: str) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("PATTERNSTUDIO_")}
    return env | extra


@pytest.mark.parametrize("script", SCRIPTS)
@pytest.mark.parametrize("version, ok", VERSIONS)
def test_docker_engine_check(script: str, version: str, ok: bool) -> None:
    done = subprocess.run(
        [_bash(), "-c", _function(script) + 'docker_engine_ok "$1"', "check", version],
        capture_output=True, text=True, timeout=60, check=False,
    )  # fmt: skip
    exit_code, err = done.returncode, done.stderr
    assert (exit_code == 0) is ok and (ok or "Docker Engine 28 or later" in err), (exit_code, err)
    assert ok or version in err
    assert ok or err.count("\n") == 1


@pytest.mark.parametrize("version", ["", "28", "abc", "v28.0.0", ".28"])
def test_a_version_that_cannot_be_read_is_refused(version: str) -> None:
    done = subprocess.run(
        [_bash(), "-c", _function("init.sh") + 'docker_engine_ok "$1"', "check", version],
        capture_output=True, text=True, timeout=60, check=False,
    )  # fmt: skip
    assert (done.returncode == 0) is (version == "28"), done.stderr
    assert version == "28" or "Docker Engine 28 or later" in done.stderr


def test_both_scripts_have_the_same_function() -> None:
    assert _function("init.sh") == _function("check-node.sh")


@pytest.mark.parametrize("script", SCRIPTS)
def test_each_script_refuses_an_old_engine_before_anything_else(script: str) -> None:
    """With the version that Compose passes (``PATTERNSTUDIO_DOCKER_ENGINE``), before the other checks, which would
    fail here for want of certificates and variables."""
    done = subprocess.run(
        [_bash(), (HA / script).as_posix(), "echo", "started"],
        capture_output=True, text=True, timeout=60, check=False,
        env=_env(PATTERNSTUDIO_DOCKER_ENGINE="27.5.1"),
    )  # fmt: skip
    assert done.returncode != 0 and done.stdout == ""
    assert "Docker Engine 28 or later" in done.stderr and "27.5.1" in done.stderr

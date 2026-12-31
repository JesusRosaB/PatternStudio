"""``PATTERNSTUDIO_NO_SKIPS=1``, for the jobs of CI in which every test must run."""

from __future__ import annotations

from pathlib import Path

import pytest

pytest_plugins = ["pytester"]

SKIPS = """
import pytest

def test_runs(): pass

def test_skips(): pytest.skip("no broker here")

@pytest.mark.skip(reason="marked")
def test_marked(): pass
"""
MODULE = """
import pytest

pytest.skip("no broker for the module", allow_module_level=True)
"""
XFAIL = """
import pytest

@pytest.mark.xfail(reason="known")
def test_known(): assert False
"""


@pytest.fixture(autouse=True)
def _utf8(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PYTHONUTF8", "1")  # pytester reads the output as UTF-8


def _run(pytester: pytest.Pytester, source: str) -> tuple[int, str]:
    conftest = Path(__file__).resolve().parents[1] / "conftest.py"
    pytester.makeconftest(conftest.read_text(encoding="utf-8"))
    pytester.makepyfile(source)
    result = pytester.runpytest_subprocess("-p", "no:cacheprovider")
    return int(result.ret), result.stdout.str()


@pytest.fixture
def forbidden(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PATTERNSTUDIO_NO_SKIPS", "1")


def test_a_skip_fails_when_skips_are_forbidden(pytester: pytest.Pytester, forbidden: None) -> None:
    ret, out = _run(pytester, SKIPS)
    assert ret == 1, out
    assert "skipped" in out and "no broker here" in out and "marked" in out
    assert "1 passed, 1 failed, 1 error" in out or "1 failed, 1 passed, 1 error" in out


def test_a_skipped_module_fails_too(pytester: pytest.Pytester, forbidden: None) -> None:
    ret, out = _run(pytester, MODULE)
    assert ret not in (pytest.ExitCode.OK, pytest.ExitCode.NO_TESTS_COLLECTED), out
    assert "no broker for the module" in out and "1 error" in out


def test_an_expected_failure_is_no_skip(pytester: pytest.Pytester, forbidden: None) -> None:
    ret, out = _run(pytester, XFAIL)
    assert ret == 0 and "1 xfailed" in out, out


@pytest.mark.parametrize("value", [None, "", "0"])
def test_skips_are_allowed_otherwise(
    pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, value: str | None
) -> None:
    monkeypatch.delenv("PATTERNSTUDIO_NO_SKIPS", raising=False)
    if value is not None:
        monkeypatch.setenv("PATTERNSTUDIO_NO_SKIPS", value)
    ret, out = _run(pytester, SKIPS)
    assert ret == 0 and "1 passed, 2 skipped" in out, out

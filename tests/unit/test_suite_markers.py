"""The suite has no xfail, and skips only through ``tests/skips.py`` for a reason of ``ALLOWED_SKIPS`` (L12, R33).

The search for the banned marker leaves out this file, which names it, and tests/conftest.py, which turns one that
came back into a failure in the jobs of CI.
"""

from __future__ import annotations

import ast
import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

import pytest

from tests.skips import ALLOWED_SKIPS, skip_for, skip_when

pytest_plugins = ["pytester"]

ROOT = Path(__file__).resolve().parents[2]
THIS = Path(__file__).resolve()
CONFTEST = ROOT / "tests" / "conftest.py"
SKIPS = ROOT / "tests" / "skips.py"
# the names of pytest that skip or expect a failure; only tests/skips.py may use them
BANNED = {"skip", "skipif", "importorskip", "xfail"}
HELPERS = {"skip_for": 0, "skip_when": 1}  # the position of the reason among the arguments


def _tracked(paths: list[str]) -> list[Path]:
    """The files of git under ``paths``, new ones too, as they are on disk."""
    done = subprocess.run(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z", "--", *paths],
        cwd=ROOT, capture_output=True, check=True,
    )  # fmt: skip
    names = [n for n in done.stdout.decode("utf-8").split("\0") if n]
    return [ROOT / n for n in names if (ROOT / n).is_file()]


def grep_tracked(pattern: str, paths: list[str]) -> dict[str, list[int]]:
    """``{file: [line, ...]}`` of the lines that match, in the files of git under ``paths`` but this one and
    tests/conftest.py."""
    found: dict[str, list[int]] = {}
    regex = re.compile(pattern)
    for path in _tracked(paths):
        if path.resolve() in {THIS, CONFTEST} or path.suffix in {".pyc", ".json"}:
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        lines = [n for n, line in enumerate(text.splitlines(), 1) if regex.search(line)]
        if lines:
            found[path.relative_to(ROOT).as_posix()] = lines
    return found


def collect_sources() -> dict[str, str]:
    """Every Python file of tests/ but tests/skips.py, which is where the skips of pytest are allowed, and this
    one, whose examples break the rule on purpose."""
    return {
        p.relative_to(ROOT).as_posix(): p.read_text(encoding="utf-8")
        for p in _tracked(["tests"])
        if p.suffix == ".py" and p.resolve() not in {SKIPS, THIS}
    }


@dataclass(frozen=True)
class SkipCall:
    path: str
    line: int
    reason: str  # a key of ALLOWED_SKIPS, or what the skip is when it is not allowed


def _dotted(node: ast.AST, aliases: dict[str, str] | None = None) -> str:
    """``a.b.c`` of an attribute, its first name read through ``aliases`` (``import pytest as pt``)."""
    parts: list[str] = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        parts.append((aliases or {}).get(node.id, node.id))
    return ".".join(reversed(parts))


# unittest's own skips and expected failures, as a name or as a method of a TestCase (self.skipTest)
UNITTEST = {"skip", "skipIf", "skipUnless", "expectedFailure", "SkipTest", "skipTest"}


def _aliases(tree: ast.AST) -> dict[str, str]:
    """The names under which the file imports pytest and unittest, or a module of them."""
    found: dict[str, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.partition(".")[0] in {"pytest", "_pytest", "unittest"}:
                    found[alias.asname or alias.name.partition(".")[0]] = alias.name
    return found


def skip_calls(sources: dict[str, str]) -> list[SkipCall]:
    """Each skip in the sources: a call of ``skip_for``/``skip_when`` with its reason, and every use of the skips
    and expected failures of pytest (any alias, or _pytest) and of unittest, with what it is as the reason, so that
    it is never allowed."""
    found: list[SkipCall] = []
    for path, text in sources.items():
        tree = ast.parse(text, path)
        aliases = _aliases(tree)
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute):
                dotted = _dotted(node, aliases)
                if (
                    node.attr in BANNED
                    and dotted.startswith(("pytest.", "_pytest."))
                    or node.attr in UNITTEST
                    and (dotted.startswith("unittest.") or node.attr == "skipTest")
                ):
                    found.append(SkipCall(path, node.lineno, dotted))
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name.partition(".")[0] == "_pytest":
                        found.append(SkipCall(path, node.lineno, f"import {alias.name}"))
            elif isinstance(node, ast.ImportFrom):
                module = node.module or ""
                for alias in node.names:
                    if (
                        module.startswith("_pytest")
                        or (module.startswith("pytest") and alias.name in BANNED | {"mark"})
                        or (module.startswith("unittest") and alias.name in UNITTEST)
                    ):
                        found.append(
                            SkipCall(path, node.lineno, f"from {module} import {alias.name}")
                        )
            elif isinstance(node, ast.Call):
                name = _dotted(node.func).rpartition(".")[2]
                if name not in HELPERS:
                    continue
                at = HELPERS[name]
                arg = node.args[at] if len(node.args) > at else None
                reason = arg.value if isinstance(arg, ast.Constant) else None
                found.append(
                    SkipCall(path, node.lineno, reason if isinstance(reason, str) else "?")
                )
    return found


COLLECT = """
import json, sys
import pytest

class Marks:
    def __init__(self):
        self.found = []
    def pytest_collection_modifyitems(self, items):
        self.found += [i.nodeid for i in items if i.get_closest_marker(sys.argv[1]) is not None]

marks = Marks()
code = pytest.main(["--collect-only", "-q", "-p", "no:cacheprovider", *sys.argv[2:]], plugins=[marks])
print("\\nMARKED " + json.dumps({"code": int(code), "items": marks.found}))
"""


def collect(warnings: list[str]) -> dict[str, object]:
    """The whole suite collected in a process of its own: the tests that carry the banned marker.

    ``warnings``: the options -W of this run, which the collection keeps (the job lower-bounds runs with
    -W default, as old versions of the dependencies warn when they are imported)."""
    # without PATTERNSTUDIO_NO_SKIPS: the modules that skip themselves would be errors of collection
    env = {k: v for k, v in os.environ.items() if k != "PATTERNSTUDIO_NO_SKIPS"}
    options = [f"-W{w}" for w in warnings]
    done = subprocess.run(
        [sys.executable, "-c", COLLECT, "xfail", *options, "tests/unit", "tests/integration", "tests/parity"],
        cwd=ROOT, capture_output=True, text=True, encoding="utf-8", timeout=600, check=False, env=env,
    )  # fmt: skip
    line = next((x for x in done.stdout.splitlines() if x.startswith("MARKED ")), None)
    assert line is not None, done.stdout[-3000:] + done.stderr[-3000:]
    result: dict[str, object] = json.loads(line.removeprefix("MARKED "))
    return result


def xfail_items(collected: dict[str, object]) -> list[str]:
    assert collected["code"] == 0, collected  # everything was collected
    items = collected["items"]
    assert isinstance(items, list)
    return [str(i) for i in items]


def test_no_xfail_anywhere(pytestconfig: pytest.Config) -> None:
    assert grep_tracked(r"xfail", paths=["tests"]) == {}
    assert xfail_items(collect(pytestconfig.getoption("pythonwarnings") or [])) == []


def test_skips_only_for_allowed_reasons() -> None:
    calls = skip_calls(collect_sources())
    assert [s for s in calls if s.reason not in ALLOWED_SKIPS] == []
    assert {s.reason for s in calls} == set(ALLOWED_SKIPS)  # the scan does find them


@pytest.mark.parametrize(
    "source, reason",
    [
        ("import pytest\npytest.skip('x')\n", "pytest.skip"),
        ("import pytest\n@pytest.mark.skip\ndef test(): pass\n", "pytest.mark.skip"),
        (
            "import pytest\n@pytest.mark.skipif(True, reason='x')\ndef test(): pass\n",
            "pytest.mark.skipif",
        ),
        ("import pytest\n@pytest.mark.xfail(strict=True)\ndef test(): pass\n", "pytest.mark.xfail"),
        ("import pytest\nck = pytest.importorskip('confluent_kafka')\n", "pytest.importorskip"),
        ("from pytest import skip\n", "from pytest import skip"),
        ("import pytest as pt\npt.skip('x')\n", "pytest.skip"),
        ("import pytest as pt\n@pt.mark.xfail\ndef test(): pass\n", "pytest.mark.xfail"),
        ("from _pytest.outcomes import skip\n", "from _pytest.outcomes import skip"),
        ("import _pytest.outcomes\n", "import _pytest.outcomes"),
        (
            "import _pytest.outcomes as o\no.skip('x')\n",
            "import _pytest.outcomes|_pytest.outcomes.skip",
        ),
        ("import unittest\n@unittest.skip('x')\ndef test(): pass\n", "unittest.skip"),
        ("import unittest as u\n@u.skipIf(True, 'x')\ndef test(): pass\n", "unittest.skipIf"),
        ("import unittest\n@unittest.expectedFailure\ndef t(): pass\n", "unittest.expectedFailure"),
        ("from unittest import skipUnless\n", "from unittest import skipUnless"),
        ("def test(self): self.skipTest('x')\n", "self.skipTest"),
        ("import unittest\nraise unittest.SkipTest('x')\n", "unittest.SkipTest"),
        ("from tests.skips import skip_for\nskip_for('docker', 'no broker')\n", "docker"),
        (
            "from tests.skips import skip_when\n@skip_when(True, 'platform', 'x')\ndef t(): pass\n",
            "platform",
        ),
        ("from tests.skips import skip_for\nskip_for(REASON, 'x')\n", "?"),
    ],
)
def test_the_scan_sees_each_kind_of_skip(source: str, reason: str) -> None:
    """``reason``: what the scan names, one or more with |, in no order."""
    assert sorted(s.reason for s in skip_calls({"t.py": source})) == sorted(reason.split("|"))


def test_the_helpers_refuse_another_reason() -> None:
    with pytest.raises(ValueError, match="not an allowed reason"):
        skip_for("slow", "x")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="not an allowed reason"):
        skip_when(True, "slow", "x")  # type: ignore[arg-type]
    with pytest.raises(pytest.skip.Exception, match="^docker: no broker$"):
        skip_for("docker", "no broker")


XFAIL = """
import pytest

@pytest.mark.xfail(reason="known")
def test_known(): assert False
"""


def test_an_expected_failure_fails_when_skips_are_forbidden(
    pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If one came back anyway, the jobs of CI (``PATTERNSTUDIO_NO_SKIPS=1``) would fail on it."""
    monkeypatch.setenv("PYTHONUTF8", "1")
    monkeypatch.setenv("PATTERNSTUDIO_NO_SKIPS", "1")
    pytester.makeconftest((ROOT / "tests" / "conftest.py").read_text(encoding="utf-8"))
    pytester.makepyfile(XFAIL)
    result = pytester.runpytest_subprocess("-p", "no:cacheprovider")
    assert result.ret == 1, result.stdout.str()
    assert "PATTERNSTUDIO_NO_SKIPS=1 forbids it" in result.stdout.str()

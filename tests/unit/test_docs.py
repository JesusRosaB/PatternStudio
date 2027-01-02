"""The documents make only the claims that the code and its tests hold (design R34, R35, P22 of 3.0).

Each line under "## Guarantees" of README.md (and "## Garantías" of README.es.md) links the tests that prove it, as
links into the repository at the tag of this version; every linked file must exist and define the test.
"""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
READMES = {"README.md": "Guarantees", "README.es.md": "Garantías"}
BANNED = {
    "README.md": ["exactly once", "unlimited", "any regex", "in containers", "one computer"],
    "README.es.md": [
        "exactamente una vez",
        "ilimitad",
        "cualquier regex",
        "en contenedores",
        "un solo ordenador",
    ],
}
TEST_LINK = re.compile(
    r"\[`?(?P<name>test_\w+)`?\]\(https://github\.com/JesusRosaB/PatternStudio/blob/[^/]+/(?P<path>[^)#\s]+)\)"
)


def _text(name: str) -> str:
    return (ROOT / name).read_text(encoding="utf-8")


def _section(text: str, heading: str, level: str = "## ") -> str:
    """The text under ``heading`` up to the next heading of the same level."""
    found = re.search(
        rf"^{level}{re.escape(heading)}[^\n]*\n(.*?)(?=^{level}|\Z)", text, re.MULTILINE | re.DOTALL
    )
    assert found, f"no section {heading!r}"
    return found.group(1)


def guarantee_lines(text: str, heading: str) -> list[str]:
    """The items of the list under the heading, each joined into one line."""
    items: list[str] = []
    for line in _section(text, heading).splitlines():
        if line.startswith("- "):
            items.append(line[2:])
        elif line.startswith("  ") and items:
            items[-1] += " " + line.strip()
    return items


def broken_links(lines: list[str]) -> list[str]:
    """The lines without a test link, and the links whose file or test does not exist."""
    wrong = []
    for line in lines:
        links = [(m["path"], m["name"]) for m in TEST_LINK.finditer(line)]
        if not links:
            wrong.append(f"no test link: {line[:60]}")
        for path, name in links:
            file = ROOT / path
            if not (file.is_file() and f"def {name}(" in file.read_text(encoding="utf-8")):
                wrong.append(f"{path}::{name}")
    return wrong


@pytest.mark.parametrize("name", sorted(BANNED))
def test_readmes_have_no_banned_phrase(name: str) -> None:
    text = _text(name).lower()
    assert [phrase for phrase in BANNED[name] if phrase in text] == []


@pytest.mark.parametrize("name", sorted(READMES))
def test_no_limits_section(name: str) -> None:
    text = _text(name)
    assert "## Limits and safety" not in text and "## Límites y seguridad" not in text
    assert f"\n## {READMES[name]}\n" in text


@pytest.mark.parametrize("name", sorted(READMES))
def test_every_guarantee_links_an_existing_test(name: str) -> None:
    lines = guarantee_lines(_text(name), READMES[name])
    assert lines and broken_links(lines) == []


def test_a_guarantee_that_links_a_missing_test_is_found() -> None:
    """The check itself: a link to a file or a test that is not there, or no link, is reported."""
    blob = "https://github.com/JesusRosaB/PatternStudio/blob/v0/"
    lines = [
        f"**A.** Proof: [`test_gone`]({blob}tests/x.py)",
        f"**B.** Proof: [`test_gone`]({blob}tests/unit/test_docs.py)",
        "**C.** No proof.",
        f"**D.** Proof: [`test_no_limits_section`]({blob}tests/unit/test_docs.py)",
    ]
    assert broken_links(lines) == [
        "tests/x.py::test_gone",
        "tests/unit/test_docs.py::test_gone",
        "no test link: **C.** No proof.",
    ]


@pytest.mark.parametrize("name", sorted(READMES))
def test_guarantees_are_those_of_design_12(name: str) -> None:
    """Rows 1-11, 13, 15 and 16 of design 12; row 12 (where speed was measured) comes with the boards."""
    assert len(guarantee_lines(_text(name), READMES[name])) == 14


def test_both_readmes_link_the_same_tests() -> None:
    found = [
        sorted(
            (m["path"], m["name"])
            for line in guarantee_lines(_text(n), h)
            for m in TEST_LINK.finditer(line)
        )
        for n, h in READMES.items()
    ]
    assert found[0] == found[1]


def _version() -> str:
    project = tomllib.loads(_text("pyproject.toml"))["project"]
    return str(project["version"])


def test_changelog_3_0_0() -> None:
    version = _version()
    section = _section(_text("CHANGELOG.md"), version)
    breaking = _section(section, "Breaking changes", "### ")
    items = [line for line in breaking.splitlines() if line.startswith("- ")]
    assert len(items) == 18
    assert "### Before you upgrade" in section


def test_security_supported_versions() -> None:
    table = _section(_text("SECURITY.md"), "Supported versions")
    rows = {}
    for line in table.splitlines():
        cells = [c.strip().strip("`") for c in line.strip().strip("|").split("|")]
        if (
            len(cells) == 2
            and cells[0]
            and not set(cells[0]) <= set("-: ")
            and cells[0] != "Version"
        ):
            rows[cells[0]] = cells[1]
    assert rows == {
        "3.0.x": "yes",
        "2.1.x": "security fixes until 6 months after 3.0.0",
        "2.0.x": "no",
        "1.x": "no",
    }


@pytest.mark.parametrize("name", sorted(READMES))
def test_status_line_is_factual(name: str) -> None:
    [status] = [ln for ln in _text(name).split("\n## ")[0].split("\n\n") if ln.startswith("> **")]
    status = status.lower()
    assert _version() in status
    assert not any(
        w in status for w in ("container", "computer", "sorry", "contenedor", "ordenador")
    )


def test_the_version_is_a_beta_before_the_boards() -> None:
    """The tree is 3.0.0b1, not published, with the classifier Beta; 3.0.0 comes after the boards, as
    Production/Stable. The release changes this test, the links to the tag and the CHANGELOG heading together."""
    assert _version() == "3.0.0b1"


@pytest.mark.parametrize("name", ["CHANGELOG.md", "docs/api.md", "SECURITY.md"])
def test_the_setting_that_signs_once_is_described_as_the_code_does(name: str) -> None:
    """config_repair._nothing_signed looks at the rules topic and at the routes, and a signed
    record ends the start with code 2 (review of 3.0)."""
    text = " ".join((ROOT / name).read_text(encoding="utf-8").split())
    part = text[text.index("PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once") :][:600]
    assert "no route" in part and "code 2" in part, part

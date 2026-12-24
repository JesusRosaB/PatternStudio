from __future__ import annotations

import re
import tomllib
from pathlib import Path

import patternstudio

ROOT = Path(__file__).resolve().parents[2]


def test_the_version_is_the_same_in_both_places() -> None:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    assert project["version"] == patternstudio.__version__


def test_the_links_of_the_readmes_work_outside_the_repository() -> None:
    """PyPI shows README.md as it is: relative links lead nowhere there."""
    blob = "https://github.com/JesusRosaB/PatternStudio/blob/master/"
    targets = []
    for name in ("README.md", "README.es.md"):
        text = (ROOT / name).read_text(encoding="utf-8")
        links = re.findall(r"\]\(([^)]+)\)", text)
        assert [link for link in links if not link.startswith(("https://", "#"))] == []
        local = {link.removeprefix(blob) for link in links if link.startswith(blob)}
        assert [p for p in local if not (ROOT / p.partition("#")[0]).exists()] == []
        targets.append(local - {"README.md", "README.es.md"})
    assert targets[0] == targets[1] and len(targets[0]) > 8

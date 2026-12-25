from __future__ import annotations

import re
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

import patternstudio

ROOT = Path(__file__).resolve().parents[2]


def test_the_version_is_the_same_in_both_places() -> None:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    assert project["version"] == patternstudio.__version__


def test_every_dependency_has_a_lower_bound_that_ci_installs() -> None:
    out = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "lower_bounds.py")],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()
    names = [line.partition("==")[0] for line in out]
    assert names == sorted(
        ["confluent-kafka", "fastapi", "google-genai", "httpx", "pydantic", "uvicorn"]
    )


def test_the_images_are_pinned_by_digest() -> None:
    files = [*ROOT.glob("Dockerfile.*"), ROOT / "docker-compose.runtime.yml"]
    lines = [line for p in files for line in p.read_text(encoding="utf-8").splitlines()]
    used = [s for s in map(str.strip, lines) if s.startswith(("FROM ", "image: apache"))]
    assert len(used) == 4
    assert all(re.search(r"@sha256:[0-9a-f]{64}$", s) for s in used)


def test_the_links_of_the_readmes_work_outside_the_repository() -> None:
    """PyPI shows README.md as it is: relative links lead nowhere there."""
    blob = "https://github.com/JesusRosaB/PatternStudio/blob/master/"
    raw = "https://raw.githubusercontent.com/JesusRosaB/PatternStudio/master/"  # pictures
    targets = []
    for name in ("README.md", "README.es.md"):
        text = (ROOT / name).read_text(encoding="utf-8")
        links = re.findall(r"\]\(([^)]+)\)", text)
        assert [link for link in links if not link.startswith(("https://", "#"))] == []
        local = {link.removeprefix(blob) for link in links if link.startswith(blob)}
        assert [p for p in local if not (ROOT / p.partition("#")[0]).exists()] == []
        pictures = {link.removeprefix(raw) for link in links if link.startswith(raw)}
        assert [p for p in pictures if not (ROOT / p).is_file()] == []
        assert pictures == {f"docs/images/{p.name}" for p in (ROOT / "docs/images").iterdir()}
        targets.append(local - {"README.md", "README.es.md"})
    assert targets[0] == targets[1] and len(targets[0]) > 8


@pytest.mark.parametrize("path", sorted(ROOT.glob("docker-compose*.yml")), ids=lambda p: p.name)
def test_kafka_is_advertised_with_the_address_it_is_published_on(path: Path) -> None:
    """``localhost`` can be ::1 first, where nothing listens: clients then fail now and then."""
    for line in path.read_text(encoding="utf-8").splitlines():
        if "ADVERTISED_LISTENERS:" in line:
            assert "//localhost" not in line


def test_the_workers_of_the_compose_file_forget_idle_keys_after_a_day() -> None:
    text = (ROOT / "docker-compose.runtime.yml").read_text(encoding="utf-8")
    assert re.findall(r"--state-ttl-ms=(\d+)", text) == ["86400000"] * 2

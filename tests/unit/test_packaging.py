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


COMPOSE_V2 = (
    "docker-compose.runtime.yml",
    "docker-compose.cluster.yml",
    "docker-compose.worker.yml",
)


def test_the_images_are_pinned_by_digest() -> None:
    files = [*ROOT.glob("Dockerfile.*"), *(ROOT / name for name in COMPOSE_V2)]
    lines = [line for p in files for line in p.read_text(encoding="utf-8").splitlines()]
    used = [s for s in map(str.strip, lines) if s.startswith(("FROM ", "image: apache"))]
    assert len(used) == 5
    assert all(re.search(r"@sha256:[0-9a-f]{64}$", s) for s in used)


def test_the_links_of_the_readmes_work_outside_the_repository() -> None:
    """PyPI shows README.md as it is: relative links lead nowhere there (pictures excepted)."""
    blob = "https://github.com/JesusRosaB/PatternStudio/blob/master/"
    targets = []
    for name in ("README.md", "README.es.md"):
        text = (ROOT / name).read_text(encoding="utf-8")
        links = re.findall(r"\]\(([^)]+)\)", text)
        pictures = {link for link in links if link.startswith("docs/images/")}
        others = [link for link in links if link not in pictures]
        assert [link for link in others if not link.startswith(("https://", "#"))] == []
        local = {link.removeprefix(blob) for link in links if link.startswith(blob)}
        assert [p for p in local if not (ROOT / p.partition("#")[0]).exists()] == []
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


def test_every_worker_of_the_compose_files_has_the_same_options() -> None:
    """A partition can move to any of them. Idle keys are forgotten after a day."""
    options = []
    for name in ("docker-compose.runtime.yml", "docker-compose.worker.yml"):
        text = (ROOT / name).read_text(encoding="utf-8")
        for command in re.findall(r"^      - worker\n((?:      - --.*\n)+)", text, re.MULTILINE):
            lines = [line.partition(" #")[0].strip(" -") for line in command.splitlines()]
            options.append([line for line in lines if not line.startswith("bootstrap=")])
    assert len(options) == 3 and options[0] == options[1] == options[2]
    assert {"state-ttl-ms=86400000", "state-topic=patternstudio.state"} <= set(options[0])


def test_the_compose_files_publish_on_this_computer_only() -> None:
    """Other machines reach one port, the one with a password, and only if an address is given."""
    ports = []
    for name in COMPOSE_V2:
        text = (ROOT / name).read_text(encoding="utf-8")
        for block in re.findall(r"^    ports:\n((?:      - .*\n)+)", text, re.MULTILINE):
            ports += re.findall(r'- "([^"]+)"', block)
    assert len(ports) == 6
    opened = [p for p in ports if not p.startswith("127.0.0.1:")]
    assert opened == ["${PATTERNSTUDIO_BIND_ADDRESS:-127.0.0.1}:9094:9094"]
    cluster = (ROOT / "docker-compose.cluster.yml").read_text(encoding="utf-8")
    assert "CLUSTER:SASL_SSL" in cluster
    assert "${PATTERNSTUDIO_CLUSTER_PASSWORD:?" in cluster  # no default


def test_the_kafka_client_excludes_the_versions_that_hang_after_a_broker_restart() -> None:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    assert project["optional-dependencies"]["kafka"] == ["confluent-kafka>=2.4,<2.16"]
    for name in ("Dockerfile.runtime", "Dockerfile.api"):
        assert '"confluent-kafka==2.15.1"' in (ROOT / name).read_text(encoding="utf-8")

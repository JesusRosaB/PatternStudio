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
    repo = "https://github.com/JesusRosaB/PatternStudio"
    tag = f"v{patternstudio.__version__}"
    blob = f"{repo}/blob/{tag}/"  # the default branch may hold another version
    targets = []
    for name in ("README.md", "README.es.md"):
        text = (ROOT / name).read_text(encoding="utf-8")
        links = re.findall(r"\]\(([^)]+)\)", text)
        assert [link for link in links if "/blob/" in link and not link.startswith(blob)] == []
        clones = re.findall(r"^git clone .*$", text, re.MULTILINE)
        assert clones == [f"git clone --branch {tag} {repo}.git"] * 2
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


def test_the_api_and_the_workers_of_the_compose_files_share_the_events_topic() -> None:
    """The API names the stream of every event, which only a worker with this option reads."""
    text = (ROOT / "docker-compose.runtime.yml").read_text(encoding="utf-8")
    assert "      - --shared-events-topic=patternstudio.events=default\n" in text
    assert text.count("      - --shared-events=patternstudio.events=default\n") == 2
    assert "--events-topic=patternstudio" not in text.replace("--shared-events-topic", "")


def test_the_events_topic_of_the_compose_file_has_append_times() -> None:
    text = (ROOT / "docker-compose.runtime.yml").read_text(encoding="utf-8")
    [create] = [ln for ln in text.splitlines() if "--topic patternstudio.events " in ln]
    assert "--if-not-exists" in create  # which leaves an existing topic as it is
    assert "--config message.timestamp.type=LogAppendTime" in create


def test_the_memory_of_the_workers_can_be_set_without_editing_a_file() -> None:
    limit = "${PATTERNSTUDIO_WORKER_MEMORY:-512m}"
    for name in ("docker-compose.runtime.yml", "docker-compose.worker.yml"):
        assert f"mem_limit: {limit}" in (ROOT / name).read_text(encoding="utf-8")
    assert "PATTERNSTUDIO_WORKER_MEMORY" in (ROOT / "docs/runtime.md").read_text(encoding="utf-8")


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


def _services(name: str) -> dict[str, str]:
    """The text of each service, and of the block that the workers share."""
    text = (ROOT / name).read_text(encoding="utf-8")
    body = text.partition("\nservices:\n")[2].partition("\nvolumes:\n")[0]
    found = re.findall(r"^  ([\w-]+):\n((?:(?:    .*)?\n)+)", body + "\n", re.MULTILINE)
    shared = re.search(r"^x-worker: &worker\n((?:  .*\n)+)", text, re.MULTILINE)
    return {k: v + (shared[1] if shared and "*worker" in v else "") for k, v in found}


def test_every_worker_of_the_compose_files_has_a_health_check() -> None:
    services = _services("docker-compose.runtime.yml") | _services("docker-compose.worker.yml")
    workers = {k: v for k, v in services.items() if "- worker\n" in v}
    assert set(workers) == {"worker-1", "worker-2", "worker"}
    assert all("healthcheck:" in v and ":9100/healthz" in v for v in workers.values())


def test_the_logs_of_the_services_that_stay_up_have_a_size_limit() -> None:
    services = _services("docker-compose.runtime.yml") | _services("docker-compose.worker.yml")
    stay = {k: v for k, v in services.items() if 'restart: "no"' not in v}
    assert set(stay) == {"kafka", "worker-1", "worker-2", "api", "worker"}
    assert all("logging: *logging" in v for v in stay.values())

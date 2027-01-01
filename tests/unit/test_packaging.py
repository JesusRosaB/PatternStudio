from __future__ import annotations

import argparse
import re
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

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
        [
            "confluent-kafka",
            "cryptography",
            "fastapi",
            "google-genai",
            "google-re2",
            "httpx",
            "pydantic",
            "uvicorn",
        ]
    )


COMPOSE_V2 = ("docker-compose.runtime.yml",)


def test_the_images_are_pinned_by_digest() -> None:
    files = [*ROOT.glob("Dockerfile.*"), *(ROOT / name for name in COMPOSE_V2)]
    lines = [line for p in files for line in p.read_text(encoding="utf-8").splitlines()]
    used = [s for s in map(str.strip, lines) if s.startswith("FROM ") or "apache/kafka:" in s]
    assert len(used) == 3  # the two Dockerfiles, and the anchor of Kafka in the compose file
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


def _documents() -> dict[str, str]:
    """The guides that users read: those at the top, in docs/ (not its plans) and the Compose files."""
    paths = [
        *ROOT.glob("*.md"),
        *(ROOT / "docs").glob("*.md"),
        *ROOT.glob("docker-compose*.yml"),
        ROOT / "pyproject.toml",
    ]
    return {p.relative_to(ROOT).as_posix(): p.read_text(encoding="utf-8") for p in paths}


def _options(parser: argparse.ArgumentParser) -> set[str]:
    found = set()
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            for sub in action.choices.values():
                found |= _options(sub)
        found |= {o for o in action.option_strings if o.startswith("--") and o != "--help"}
    return found


class _Reads(dict[str, str]):
    """An empty environment that remembers what was asked of it."""

    def __init__(self) -> None:
        super().__init__()
        self.asked: set[str] = set()

    def get(self, key: str, default: Any = None) -> Any:
        self.asked.add(key)
        return default


def test_documents_name_this_version() -> None:
    from patternstudio.api.__main__ import build_parser as api_parser
    from patternstudio.api.settings import Settings
    from patternstudio.runtime.__main__ import build_parser as runtime_parser
    from patternstudio.runtime.worker import METRIC_NAMES

    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    version = project["version"]
    documents = _documents()
    named = {
        (name, found)
        for name, text in documents.items()
        for found in re.findall(r"(?:blob/|--branch )v(\d[\w.]*)", text)
    }
    assert {pair for pair in named if pair[1] != version} == set()
    assert re.search(rf"^## {re.escape(version)} ", documents["CHANGELOG.md"], re.MULTILINE)
    assert f'"version": "{version}"' in (ROOT / "docs/api/openapi.json").read_text(encoding="utf-8")

    text = "\n".join(documents.values())
    options = _options(api_parser()) | _options(runtime_parser())
    assert len(options) > 40
    assert sorted(o for o in options if not re.search(rf"{re.escape(o)}(?![\w-])", text)) == []
    env = _Reads()
    Settings.from_env(env)
    variables = {k for k in env.asked if k.startswith("PATTERNSTUDIO_API_")}
    assert len(variables) > 30
    # docs/api.md names most of them without the prefix, in a table headed by it
    missing = [
        v
        for v in variables
        if v not in text and f"`{v.removeprefix('PATTERNSTUDIO_API_')}`" not in text
    ]
    assert sorted(missing) == []
    assert [m for m in METRIC_NAMES if not re.search(rf"(?<![\w]){m}(?![\w])", text)] == []


def test_the_sdk_in_the_guides_of_three_machines_waits_longer_than_the_api() -> None:
    """The SDK gives up after ``timeout_s``; the API of docker-compose.ha.yml waits ``INGEST_TIMEOUT_S`` for the
    broker. A client that gives up first does not learn which events were stored, and sending them again can store
    them twice. Every example for three machines sets a longer ``timeout_s``, and the numbers in the text are those of
    the Compose file and of the SDK."""
    import inspect

    from patternstudio.sdk import Client

    compose = (ROOT / "docker-compose.ha.yml").read_text(encoding="utf-8")
    [server] = re.findall(r"PATTERNSTUDIO_API_INGEST_TIMEOUT_S: (\d+)", compose)
    default = inspect.signature(Client).parameters["timeout_s"].default
    documents = _documents()
    examples = {
        "docs/high-availability.md": r'Client\("https://api\.example\.org[^\n]*',
        "README.md": r"Client\(\[\"https://node1[^\n]*",
        "README.es.md": r"Client\(\[\"https://node1[^\n]*",
        "docs/api.md": r"Client\(addresses[^\n]*",
    }
    for name, pattern in examples.items():
        calls = re.findall(pattern, documents[name])
        assert calls, name
        for call in calls:
            found = re.search(r"timeout_s=(\d+)", call)
            assert found and int(found[1]) > int(server) + 5, (name, call)
    guide = documents["docs/high-availability.md"]
    stated = re.findall(r"`INGEST_TIMEOUT_S` \((\d+) s\)", guide)
    assert stated and set(stated) == {server}, stated
    sdk = re.findall(r"(?:SDK|default timeout)[^.]* is (\d+) s", guide)
    assert sdk and set(sdk) == {str(int(default))}, sdk


@pytest.mark.parametrize("path", sorted(ROOT.glob("docker-compose*.yml")), ids=lambda p: p.name)
def test_kafka_is_advertised_with_the_address_it_is_published_on(path: Path) -> None:
    """``localhost`` can be ::1 first, where nothing listens: clients then fail now and then."""
    for line in path.read_text(encoding="utf-8").splitlines():
        if "ADVERTISED_LISTENERS:" in line:
            assert "//localhost" not in line


def test_every_worker_of_the_compose_files_has_the_same_options() -> None:
    """The same options in both stacks: idle keys are forgotten after a day, and every worker needs a token for
    its metrics and runs only the rules that the API signed (R19, R20). Only the paths of the files differ, the
    certificate of the broker of the same machine, which only the three machines have, and ``--routed-events``: the
    API of one machine has no config topic, so no routes, and the stack no router (R28)."""
    options = []
    for name in ("docker-compose.runtime.yml", "docker-compose.ha.yml"):
        text = (ROOT / name).read_text(encoding="utf-8")
        for command in re.findall(r"^      - worker\n((?:      - --.*\n)+)", text, re.MULTILINE):
            lines = [line.partition(" #")[0].strip(" -") for line in command.splitlines()]
            lines = [re.sub(r"=/(secrets|certs)/", "=/", line) for line in lines]
            skip = ("bootstrap=", "certificate=", "routed-events=")
            options.append([line for line in lines if not line.startswith(skip)])
    assert len(options) == 4 and all(o == options[0] for o in options)
    ha = (ROOT / "docker-compose.ha.yml").read_text(encoding="utf-8")
    routed = ha.count("      - --routed-events=patternstudio.config")
    assert routed == 2  # both workers of the HA file
    assert {"state-ttl-ms=86400000", "state-topic=patternstudio.state"} <= set(options[0])
    assert {"metrics-token-file=/metrics.token", "rules-public-key=/rules-signing.pub"} <= set(
        options[0]
    )


def test_the_api_and_the_workers_of_the_compose_files_share_the_events_topic() -> None:
    """The API names the stream of every event, which only a worker with this option reads."""
    text = (ROOT / "docker-compose.runtime.yml").read_text(encoding="utf-8")
    assert "      - --shared-events-topic=patternstudio.events=default\n" in text
    assert text.count("      - --shared-events=patternstudio.events=default\n") == 2
    assert "--events-topic=patternstudio" not in text.replace("--shared-events-topic", "")


def test_the_events_topic_of_the_compose_file_has_append_times() -> None:
    """kafka-init of the runtime stack runs deploy/ha/init.sh with one broker, which leaves a topic that exists
    as it is."""
    text = (ROOT / "docker-compose.runtime.yml").read_text(encoding="utf-8")
    assert "      - ./deploy/ha/init.sh:/ha/init.sh:ro\n" in text and "      REPLICAS: 1\n" in text
    init = (ROOT / "deploy" / "ha" / "init.sh").read_text(encoding="utf-8")
    [events] = [ln for ln in init.splitlines() if 'echo "patternstudio.events ' in ln]
    assert "message.timestamp.type=LogAppendTime" in events


def test_the_memory_of_the_workers_can_be_set_without_editing_a_file() -> None:
    limit = "${PATTERNSTUDIO_WORKER_MEMORY:-512m}"
    for name in ("docker-compose.runtime.yml", "docker-compose.ha.yml"):
        assert f"mem_limit: {limit}" in (ROOT / name).read_text(encoding="utf-8")
    assert "PATTERNSTUDIO_WORKER_MEMORY" in (ROOT / "docs/runtime.md").read_text(encoding="utf-8")


def test_the_compose_files_publish_on_this_computer_only() -> None:
    """The stack of one machine publishes Kafka, the API and the metrics of the workers on 127.0.0.1 alone."""
    ports = []
    for name in COMPOSE_V2:
        text = (ROOT / name).read_text(encoding="utf-8")
        for block in re.findall(r"^    ports:\n((?:      (?:- |#).*\n)+)", text, re.MULTILINE):
            ports += re.findall(r'- "([^"]+)"', block)
    assert len(ports) == 4
    assert [p for p in ports if not p.startswith("127.0.0.1:")] == []


def test_the_kafka_client_excludes_the_versions_that_hang_after_a_broker_restart() -> None:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    kafka = project["optional-dependencies"]["kafka"]
    assert [d for d in kafka if d.startswith("confluent-kafka")] == ["confluent-kafka>=2.4,<2.16"]
    for name in ("Dockerfile.runtime", "Dockerfile.api"):
        assert '"confluent-kafka==2.15.1"' in (ROOT / name).read_text(encoding="utf-8")


def _services(name: str) -> dict[str, str]:
    """The text of each service, and of the block that the workers share."""
    text = (ROOT / name).read_text(encoding="utf-8")
    body = re.split(r"\n(?=\S)", text.partition("\nservices:\n")[2])[0]
    found = re.findall(r"^  ([\w-]+):\n((?:(?:    .*)?\n)+)", body + "\n", re.MULTILINE)
    shared = re.search(r"^x-worker: &worker\n((?:  .*\n)+)", text, re.MULTILINE)
    return {k: v + (shared[1] if shared and "*worker" in v else "") for k, v in found}


STACKS = ("docker-compose.runtime.yml", "docker-compose.ha.yml")


def test_every_worker_of_the_compose_files_has_a_health_check() -> None:
    workers = {(f, k): v for f in STACKS for k, v in _services(f).items() if "- worker\n" in v}
    assert {k for _, k in workers} == {"worker-1", "worker-2", "worker", "worker-extra"}
    assert all("healthcheck:" in v and ":9100/healthz" in v for v in workers.values())


def test_the_logs_of_the_services_that_stay_up_have_a_size_limit() -> None:
    stay = {(f, k): v for f in STACKS for k, v in _services(f).items() if 'restart: "no"' not in v}
    assert set(stay) == {
        *(("docker-compose.runtime.yml", k) for k in ("kafka", "worker-1", "worker-2", "api")),
        *(
            ("docker-compose.ha.yml", k)
            for k in ("kafka", "worker", "worker-extra", "router", "api")
        ),
    }
    assert all("logging: *logging" in v for v in stay.values())


def _tracked() -> list[str]:
    done = subprocess.run(
        ["git", "ls-files", "-z"], cwd=ROOT, capture_output=True, check=True, timeout=60
    )
    return [name for name in done.stdout.decode("utf-8").split("\0") if name]


def test_status_is_beta_until_the_boards_have_run() -> None:
    """2.1.0 is published as Beta; the classifier goes to Production/Stable when version 3.0 has passed the lab programme
    on the physical machines. Both READMEs say the same as the classifier."""
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    status = [c for c in project["classifiers"] if c.startswith("Development Status ::")]
    assert status == ["Development Status :: 4 - Beta"]
    assert "Beta" in (ROOT / "README.md").read_text(encoding="utf-8").split("\n## ")[0]
    assert "Beta" in (ROOT / "README.es.md").read_text(encoding="utf-8").split("\n## ")[0]

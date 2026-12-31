"""The jobs of .github/workflows/ci.yml: every integration test runs in exactly one of them, with no skip allowed,
and every job that starts containers has a time limit and keeps its logs when it fails."""

from __future__ import annotations

import shlex
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]
INTEGRATION = ROOT / "tests" / "integration"
# the jobs that own the files of tests/integration: each file runs in one of them
OWNERS = ("integration", "integration-tls", "upgrade", "move", "ha-faults", "stack")
# files that no job of CI runs, only the lab or a person; each with the reason
MANUAL_ONLY: dict[str, str] = {
    "test_v3_facts.py": "spike of version 3.0; needs the 2.1.0 tag and the HA stack, run by hand",
    "test_router_transactions.py": "spike V4 of version 3.0; restarts brokers for many minutes, run by hand",
}


def _jobs() -> dict[str, Any]:
    text = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    jobs: dict[str, Any] = yaml.safe_load(text)["jobs"]
    return jobs


def _runs(job: dict[str, Any]) -> list[str]:
    return [step["run"] for step in job["steps"] if "run" in step]


def _integration_files(job: dict[str, Any]) -> set[str]:
    """The test files that the ``pytest -m integration`` commands of a job collect."""
    every = {p.name for p in INTEGRATION.glob("test_*.py")}
    found: set[str] = set()
    for run in _runs(job):
        words = shlex.split(run)
        if "pytest" not in words or "integration" not in words:
            continue
        words = words[words.index("pytest") + 1 :]
        ignored = {
            w.removeprefix("--ignore=tests/integration/")
            for w in words
            if w.startswith("--ignore=")
        }
        assert ignored <= every, ignored - every
        for word in words:
            if word.rstrip("/") == "tests/integration":
                found |= every - ignored
            elif word.startswith("tests/integration/"):
                name = word.removeprefix("tests/integration/")
                assert name in every, name
                found.add(name)
    return found


def test_every_integration_file_runs_in_exactly_one_job() -> None:
    jobs = _jobs()
    every = {p.name for p in INTEGRATION.glob("test_*.py")}
    owners = {name: _integration_files(jobs[name]) for name in OWNERS}
    assert all(owners.values()), owners
    counted = [f for files in owners.values() for f in files] + list(MANUAL_ONLY)
    assert sorted(counted) == sorted(every)
    # Kafka 4 repeats the job of three brokers; the producers of examples/ run a part of a file of it
    assert _integration_files(jobs["integration-kafka4"]) == owners["integration"]
    assert _integration_files(jobs["producer-examples"]) <= owners["integration"]
    others = set(jobs) - set(OWNERS) - {"integration-kafka4", "producer-examples"}
    assert [n for n in sorted(others) if _integration_files(jobs[n])] == []


def test_the_integration_jobs_forbid_skips_and_have_time_limits() -> None:
    jobs = _jobs()
    for name, job in jobs.items():
        if not _integration_files(job):
            continue
        assert job.get("env", {}).get("PATTERNSTUDIO_NO_SKIPS") == "1" or any(
            step.get("env", {}).get("PATTERNSTUDIO_NO_SKIPS") == "1" for step in job["steps"]
        ), name
    for name, job in jobs.items():
        if any("docker" in run for run in _runs(job)) or name in OWNERS:
            limit = job.get("timeout-minutes")
            assert isinstance(limit, int) and limit <= 360, name
            # a step stops first, so that the steps after it still collect the logs
            steps = [s["timeout-minutes"] for s in job["steps"] if "timeout-minutes" in s]
            assert all(s < limit for s in steps), name
        for needed in job.get("needs", []):
            assert needed in jobs, (name, needed)


def test_the_jobs_of_three_nodes_keep_their_logs_when_they_fail() -> None:
    jobs = _jobs()
    for name in (
        "integration",
        "integration-tls",
        "integration-kafka4",
        "upgrade",
        "move",
        "ha-faults",
        "stack",
    ):
        uploads = [
            s
            for s in jobs[name]["steps"]
            if str(s.get("uses", "")).startswith("actions/upload-artifact")
        ]
        assert uploads and all(s.get("if") == "failure() || cancelled()" for s in uploads), name


def test_the_cut_finds_its_image() -> None:
    """test_ha_faults.py runs ``alpine:latest`` with ``--pull=never``."""
    runs = _runs(_jobs()["ha-faults"])
    pull = runs.index("docker pull alpine:latest")
    assert any("test_ha_faults.py" in run for run in runs[pull + 1 :])
    assert 'ROUTES_IMAGE = "alpine:latest"' in (INTEGRATION / "test_ha_faults.py").read_text(
        "utf-8"
    )


def test_both_images_are_built_for_both_platforms() -> None:
    script = "\n".join(_runs(_jobs()["images"]))
    assert "for platform in linux/amd64 linux/arm64" in script
    assert "for image in runtime api" in script
    assert {p.name for p in ROOT.glob("Dockerfile.*")} == {"Dockerfile.runtime", "Dockerfile.api"}


def test_the_parity_tests_run_in_their_own_job_against_2_1_0() -> None:
    """tests/parity (V9 of 3.0) runs in the job parity only, with an oracle built from the tag
    v2.1.0 (or the fallback ref while the tag is missing), and no skip allowed; the quick jobs
    and the default test paths leave it out."""
    jobs = _jobs()
    runners = {
        name
        for name, job in jobs.items()
        for run in _runs(job)
        if "tests/parity" in shlex.split(run.replace("\n", " "))
    }
    assert runners == {"parity"}
    job = jobs["parity"]
    runs = _runs(job)
    assert "python -m pytest -m parity tests/parity --hypothesis-show-statistics" in runs
    assert job["env"]["PATTERNSTUDIO_NO_SKIPS"] == "1"
    fallback = job["env"]["PATTERNSTUDIO_ORACLE_FALLBACK_REF"]
    assert fallback == "origin/v2.1"
    checkout = next(
        s for s in job["steps"] if str(s.get("uses", "")).startswith("actions/checkout")
    )
    assert checkout["with"]["fetch-depth"] == 0 and checkout["with"]["fetch-tags"] is True
    oracle = next(run for run in runs if "PATTERNSTUDIO_ORACLE_PYTHON=" in run)
    assert "ref=v2.1.0" in oracle and '"refs/tags/$ref^{commit}"' in oracle
    assert 'ref="$PATTERNSTUDIO_ORACLE_FALLBACK_REF"' in oracle
    assert isinstance(job.get("timeout-minutes"), int)
    assert "pytest tests/unit" in _runs(jobs["test"])
    pyproject = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert 'testpaths = ["tests/unit", "tests/integration"]' in pyproject
    assert '"parity: ' in pyproject

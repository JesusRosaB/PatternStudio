"""The jobs of .github/workflows/ci.yml: every integration test runs in exactly one of them, with no skip allowed,
and every job that starts containers has a time limit and keeps its logs when it fails."""

from __future__ import annotations

import re
import shlex
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
INTEGRATION = ROOT / "tests" / "integration"
# the jobs that own the files of tests/integration: each file runs in one of them
OWNERS = (
    "integration",
    "integration-2",
    "integration-tls",
    "renewal",
    "upgrade",
    "move",
    "ha-faults",
    "stack",
    "faults",
)
# files that no job of CI runs, only the lab or a person; each with the reason
MANUAL_ONLY: dict[str, str] = {
    "test_v3_facts.py": "spike of version 3.0; needs the 2.1.0 tag and the HA stack, run by hand",
    "test_router_transactions.py": "spike V4 of version 3.0; restarts brokers for many minutes, run by hand",
}


def dockerfiles_of_the_repository(root: Path) -> set[Path]:
    """The Dockerfiles that git has or would add (new ones too), not those of ignored folders."""
    done = subprocess.run(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"],
        cwd=root, capture_output=True, check=True, timeout=60,
    )  # fmt: skip
    names = [n for n in done.stdout.decode("utf-8").split("\0") if n]
    return {
        root / n
        for n in names
        if Path(n).name.startswith("Dockerfile")
        and "node_modules" not in Path(n).parts
        and (root / n).is_file()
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
    assert (
        _integration_files(jobs["integration-kafka4"])
        == owners["integration"] | owners["integration-2"]
    )
    assert _integration_files(jobs["producer-examples"]) <= owners["integration"]
    others = set(jobs) - set(OWNERS) - {"integration-kafka4", "producer-examples"}
    assert [n for n in sorted(others) if _integration_files(jobs[n])] == []


def test_each_file_runs_in_a_job_that_gives_what_it_skips_without() -> None:
    """A file that skips itself without a variable ("PATTERNSTUDIO_STACK is not 1") runs in a job that sets it:
    under PATTERNSTUDIO_NO_SKIPS=1 the skip is an error of collection, which stops the whole job. A file that
    reads a tag (git archive v2.1.0) runs in a job whose checkout has the tags."""
    jobs = _jobs()
    for name in OWNERS:
        job = jobs[name]
        checkout = next(
            s for s in job["steps"] if str(s.get("uses", "")).startswith("actions/checkout")
        )
        for file in sorted(_integration_files(job)):
            text = (INTEGRATION / file).read_text(encoding="utf-8")
            for variable, value in re.findall(
                r'skip_for\("docker", "(PATTERNSTUDIO_\w+) is not (1|set)"\)', text
            ):
                given = job.get("env", {}).get(variable)
                assert given == "1" if value == "1" else bool(given), (name, file, variable)
            if '"git", "-C", str(REPO), "archive"' in text:
                with_ = checkout.get("with", {})
                assert with_.get("fetch-depth") == 0 and with_.get("fetch-tags") is True, (
                    name,
                    file,
                )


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
        "integration-2",
        "integration-tls",
        "integration-kafka4",
        "renewal",
        "upgrade",
        "move",
        "ha-faults",
        "stack",
        "faults",
    ):
        uploads = [
            s
            for s in jobs[name]["steps"]
            if str(s.get("uses", "")).startswith("actions/upload-artifact")
        ]
        assert uploads and all(s.get("if") == "failure() || cancelled()" for s in uploads), name


def test_the_cut_finds_its_image() -> None:
    """test_ha_faults.py runs its alpine with ``--pull=never``: the one that CI pulls."""
    runs = _runs(_jobs()["ha-faults"])
    [pull] = [r for r in runs if r.startswith("docker pull alpine")]
    assert any("test_ha_faults.py" in run for run in runs[runs.index(pull) + 1 :])
    image = pull.removeprefix("docker pull ")
    assert f'ROUTES_IMAGE = "{image}"' in (INTEGRATION / "test_ha_faults.py").read_text("utf-8")


def test_every_image_that_ci_pulls_is_pinned_by_digest() -> None:
    """As the actions and the images of the Compose files (security review of 3.0, M6)."""
    pulls = [r for job in _jobs().values() for r in _runs(job) if "docker pull" in r]
    assert pulls
    assert [p for p in pulls if not re.search(r"docker pull \S+@sha256:[0-9a-f]{64}$", p)] == []
    java = (INTEGRATION / "test_shared_topic.py").read_text("utf-8")
    assert re.search(r'JAVA_IMAGE = "eclipse-temurin@sha256:[0-9a-f]{64}"', java)
    text = (ROOT / ".github" / "workflows" / "ci.yml").read_text("utf-8")
    assert "not pinned" not in " ".join(text.lower().split()), "a comment says otherwise"


def test_no_checkout_keeps_the_token() -> None:
    """No job needs git credentials after the checkout (security review of 3.0, M6)."""
    for name, job in _jobs().items():
        for step in job.get("steps", []):
            if str(step.get("uses", "")).startswith("actions/checkout@"):
                assert step.get("with", {}).get("persist-credentials") is False, name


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


# ------------------------------------------------------------ R22 and R33 of 3.0
WORKFLOWS = ROOT / ".github" / "workflows"
# the jobs that never ran on GitHub in 2.1: they run at each push of the branch of 3.0, and at night
ON_PUSH_OF_3_0 = ("move", "renewal", "upgrade", "faults")
# the flags with which test_certificate_files.py runs its container: a bind mount inside it (renewal job)
MOUNT_FLAGS = '"--cap-add", "SYS_ADMIN", "--security-opt", "apparmor=unconfined"'


def uses_lines() -> list[str]:
    """What follows ``uses:`` on each line of every workflow, with its comment."""
    return [
        line.split("uses:", 1)[1].strip()
        for path in sorted(WORKFLOWS.glob("*.y*ml"))
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.lstrip().removeprefix("- ").startswith("uses:")
    ]


def _on() -> dict[str, Any]:
    text = (WORKFLOWS / "ci.yml").read_text(encoding="utf-8")
    loaded = yaml.safe_load(text)
    on: dict[str, Any] = loaded.get("on", loaded.get(True))  # YAML 1.1 reads the key on as True
    return on


def test_every_action_is_pinned_by_sha() -> None:
    uses = uses_lines()
    assert len(uses) >= 6
    assert [u for u in uses if not re.fullmatch(r"[^@]+@[0-9a-f]{40} # v\S+", u)] == []


def test_dependabot_covers_four_ecosystems() -> None:
    config = yaml.safe_load((ROOT / ".github" / "dependabot.yml").read_text(encoding="utf-8"))
    updates = config["updates"]
    ecosystems = {u["package-ecosystem"] for u in updates}
    assert ecosystems == {"github-actions", "docker", "pip", "npm"}
    for update in updates:
        assert update["schedule"]["interval"] == "weekly", update
        groups = update.get("groups", {}).values()
        assert [g["update-types"] for g in groups] == [["minor", "patch"]], update
        dirs = update.get("directories") or [update["directory"]]
        # each directory holds what the ecosystem reads
        for d in dirs:
            names = {p.name for p in (ROOT / d.strip("/")).iterdir()}
            wanted = {
                "github-actions": lambda n: n == ".github",
                "docker": lambda n: n.startswith("Dockerfile"),
                "pip": lambda n: n in {"pyproject.toml", "requirements.txt"},
                "npm": lambda n: n == "package.json",
            }[update["package-ecosystem"]]
            assert any(wanted(n) for n in names), (update["package-ecosystem"], d)
    dockerfiles = {p.parent for p in dockerfiles_of_the_repository(ROOT)}
    docker = next(u for u in updates if u["package-ecosystem"] == "docker")
    assert {ROOT / d.strip("/") for d in docker["directories"]} == dockerfiles


def test_only_the_dockerfiles_of_the_repository_count(tmp_path: Path) -> None:
    """A copy of the tree in a folder that git ignores (as the lab keeps one) is not the repository."""
    git = ["git", "-c", "init.defaultBranch=main", "-C", str(tmp_path)]
    subprocess.run([*git, "init", "-q"], check=True)
    (tmp_path / ".gitignore").write_text("copies/\n", encoding="utf-8")
    for name in ("Dockerfile.api", "copies/3.0/Dockerfile.api", "node_modules/x/Dockerfile"):
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text("FROM scratch\n", encoding="utf-8")
    (tmp_path / "new").mkdir()
    (tmp_path / "new" / "Dockerfile").write_text("FROM scratch\n", encoding="utf-8")
    subprocess.run([*git, "add", "Dockerfile.api", ".gitignore"], check=True)
    found = dockerfiles_of_the_repository(tmp_path)
    assert found == {tmp_path / "Dockerfile.api", tmp_path / "new" / "Dockerfile"}


def test_the_jobs_that_never_ran_run_on_each_push_of_3_0_and_at_night() -> None:
    on = _on()
    assert on["push"] is None or "v3.0" in on["push"].get(
        "branches", ["v3.0"]
    )  # every branch, or v3.0 named
    assert on["schedule"] and "workflow_dispatch" in on
    jobs = _jobs()
    for name in ON_PUSH_OF_3_0:
        condition = " ".join(str(jobs[name]["if"]).split())
        assert "github.event_name == 'schedule'" in condition, name
        assert "github.event_name == 'workflow_dispatch'" in condition, name
        assert "(github.event_name == 'push' && github.ref == 'refs/heads/v3.0')" in condition, name


def test_the_certificate_files_run_in_the_renewal_job_with_a_mount_inside_the_container() -> None:
    jobs = _jobs()
    assert _integration_files(jobs["renewal"]) == {
        "test_certificate_files.py",
        "test_certificate_renewal.py",
    }
    assert "test_certificate_files.py" not in _integration_files(jobs["integration"])
    assert "test_certificate_renewal.py" not in _integration_files(jobs["integration-tls"])
    source = (INTEGRATION / "test_certificate_files.py").read_text(encoding="utf-8")
    assert (
        MOUNT_FLAGS in source
    )  # a runner of GitHub allows them: the job has no step of its own for that


# the second half of the suite of the three brokers: with them the job integration took more than its 75 minutes
SECOND_HALF = {
    "test_one_server_crash.py",
    "test_replicated_faults.py",
    "test_routed_rules.py",
    "test_shared_writer.py",
}


def test_the_suite_of_the_three_brokers_runs_in_two_jobs_alike() -> None:
    """The job integration reached its limit of 75 minutes at 84 % of 3.0's files (run 53273005760; 63 min for
    2.1's). integration-2 runs the files of SECOND_HALF on the same cluster, with the same variables, the same
    events and the same logs; Kafka 4 runs both halves, one step each."""
    jobs = _jobs()
    first, second = jobs["integration"], jobs["integration-2"]
    assert _integration_files(second) == SECOND_HALF
    assert not _integration_files(first) & SECOND_HALF
    assert second["env"] == first["env"] and second["if"] == first["if"]
    assert second["timeout-minutes"] == first["timeout-minutes"]
    up = [
        "docker compose -f tests/integration/docker-compose.three.yml up -d",
        "python tests/integration/cluster.py",
    ]
    for job in (first, second):
        runs = _runs(job)
        assert runs[runs.index(up[0]) : runs.index(up[0]) + 2] == up
    # Kafka 4: the second half runs also when the first failed
    steps = [s for s in jobs["integration-kafka4"]["steps"] if "pytest" in s.get("run", "")]
    assert len(steps) == 2 and steps[1].get("if") == "success() || failure()"
    assert _integration_files({"steps": [steps[1]]}) == SECOND_HALF


def test_the_fault_tests_of_3_0_run_in_a_job_of_their_own() -> None:
    """test_v3_faults.py takes some 16 minutes: the job integration (and Kafka 4, which repeats it)
    leaves it out, like test_v3_facts.py, and the job faults runs it alone on the three brokers."""
    jobs = _jobs()
    for name in ("integration", "integration-kafka4"):
        files = _integration_files(jobs[name])
        assert "test_v3_faults.py" not in files and "test_v3_facts.py" not in files, name
    assert _integration_files(jobs["faults"]) == {"test_v3_faults.py"}
    job = jobs["faults"]
    assert job["env"]["PATTERNSTUDIO_CLUSTER"] == "1"  # the cut needs the listener PROXIED
    assert job["env"]["PATTERNSTUDIO_KAFKA"] == jobs["integration"]["env"]["PATTERNSTUDIO_KAFKA"]
    runs = _runs(job)
    up = runs.index("docker compose -f tests/integration/docker-compose.three.yml up -d")
    assert runs[up + 1] == "python tests/integration/cluster.py"
    step = next(s for s in job["steps"] if "test_v3_faults.py" in s.get("run", ""))
    assert step["timeout-minutes"] < job["timeout-minutes"]


def test_the_jobs_of_the_unit_tests_have_the_tags() -> None:
    """tests/unit/api/test_config_transfer.py reads modules of v2.0.0, and fails without the tag: it never skips."""
    jobs = _jobs()
    for name, job in jobs.items():
        if not any(re.search(r"\bpytest tests/unit\b", run) for run in _runs(job)):
            continue
        checkout = next(
            s for s in job["steps"] if str(s.get("uses", "")).startswith("actions/checkout")
        )
        assert checkout["with"]["fetch-depth"] == 0 and checkout["with"]["fetch-tags"] is True, name


EVENTS = [
    (event, ref)
    for event in ("push", "pull_request", "schedule", "workflow_dispatch")
    for ref in (
        "refs/heads/v3.0",
        "refs/heads/v2.1",
        "refs/heads/release/3.0",
        "refs/heads/feature",
    )
]


def runs_on(job: dict[str, Any], event: str, ref: str) -> bool:
    """The ``if`` of a job for one event and ref. It knows only what ci.yml uses: ==, !=, &&, ||, startsWith."""
    condition = str(job.get("if", "true"))
    if re.search(r"[^=!]![^=]|\$\{\{", condition):
        raise AssertionError(f"a condition that this test cannot read: {condition}")
    text = condition.replace("&&", " and ").replace("||", " or ").replace("startsWith(", "_starts(")
    text = text.replace("github.event_name", repr(event)).replace("github.ref", repr(ref))
    value = eval(text, {"__builtins__": {}, "_starts": str.startswith, "true": True})
    return bool(value)


@pytest.mark.parametrize(
    "name", ["integration", "integration-2", "integration-tls", "stack", "images"]
)
def test_the_jobs_of_the_release_criteria_run_on_each_push_of_3_0(name: str) -> None:
    """A push of v3.0 runs the Kafka integration suite, the TLS one, the stacks as shipped and
    both images (review of 3.0, I3), where they ran before too: at night, and on pushes of v2.1
    and of release branches."""
    job = _jobs()[name]
    for event, ref in EVENTS:
        wanted = (
            event == "schedule"
            or (name == "stack" and event == "workflow_dispatch")
            or (event == "push" and ref != "refs/heads/feature")
        )
        assert runs_on(job, event, ref) == wanted, (event, ref)


def test_the_certificate_tests_run_wherever_they_ran_before_and_on_3_0() -> None:
    """Before 3.0 test_certificate_files.py ran in the job integration and test_certificate_renewal.py in
    integration-tls: on release branches and v2.1 too. The job renewal keeps all of those and adds v3.0 and a run
    by hand."""
    jobs = _jobs()
    for event, ref in EVENTS:
        before = runs_on(jobs["integration"], event, ref) or runs_on(
            jobs["integration-tls"], event, ref
        )
        # and by hand, as the other nightly jobs
        wanted = (
            before or event == "workflow_dispatch" or (event, ref) == ("push", "refs/heads/v3.0")
        )
        assert runs_on(jobs["renewal"], event, ref) == wanted, (event, ref)
    assert runs_on(jobs["renewal"], "push", "refs/heads/release/3.0")
    assert runs_on(jobs["renewal"], "push", "refs/heads/v2.1")


def test_move_runs_where_it_ran_before_and_on_3_0() -> None:
    """In 2.1 the job move ran at night and by hand only."""
    for event, ref in EVENTS:
        wanted = event in ("schedule", "workflow_dispatch") or (event, ref) == (
            "push",
            "refs/heads/v3.0",
        )
        assert runs_on(_jobs()["move"], event, ref) == wanted, (event, ref)


def test_upgrade_runs_where_it_ran_before_and_on_3_0() -> None:
    """In 2.1 the job upgrade ran at night and by hand only (R38 of 3.0: on each push of 3.0 too)."""
    for event, ref in EVENTS:
        wanted = event in ("schedule", "workflow_dispatch") or (event, ref) == (
            "push",
            "refs/heads/v3.0",
        )
        assert runs_on(_jobs()["upgrade"], event, ref) == wanted, (event, ref)


def test_the_upgrade_job_runs_every_upgrade_from_the_tags() -> None:
    """From 2.0.0, from 2.1.0 (three machines and one server), and the files of both, with the images and wheels
    of the tags built once (scripts/upgrade_images.sh) and named to the tests, which then leave them."""
    job = _jobs()["upgrade"]
    assert _integration_files(job) == {
        "test_upgrade_from_2_0.py",
        "test_upgrade_from_2_1.py",
        "test_open_2_x_files.py",
    }
    checkout = next(
        s for s in job["steps"] if str(s.get("uses", "")).startswith("actions/checkout")
    )
    assert checkout["with"]["fetch-depth"] == 0 and checkout["with"]["fetch-tags"] is True
    env = job["env"]
    assert env["PATTERNSTUDIO_UPGRADE"] == "1" and env["PATTERNSTUDIO_NO_SKIPS"] == "1"
    runs = _runs(job)
    build = runs.index(
        f"bash scripts/upgrade_images.sh {env['PATTERNSTUDIO_UPGRADE_IMAGES']} 2.0.0 2.1.0 tree"
    )
    assert any("pytest" in run for run in runs[build + 1 :])
    assert env["PATTERNSTUDIO_UPGRADE_WHEELS"] and env["PATTERNSTUDIO_UPGRADE_IMAGES"].startswith(
        env["PATTERNSTUDIO_UPGRADE_PREFIX"] + "-"
    )
    # the logs of what a time limit left behind: the names of the tests' containers
    assert f"--filter name={env['PATTERNSTUDIO_UPGRADE_PREFIX']}-" in "\n".join(runs)


def test_a_push_of_3_0_does_not_cancel_the_long_jobs_of_the_one_before() -> None:
    text = (WORKFLOWS / "ci.yml").read_text(encoding="utf-8")
    cancel = yaml.safe_load(text)["concurrency"]["cancel-in-progress"]
    assert cancel == "${{ github.ref != 'refs/heads/v3.0' }}"


def test_an_empty_array_of_the_image_script_is_no_error_in_old_bash() -> None:
    """Under ``set -u`` bash before 4.4 (that of macOS) takes ``"${a[@]}"`` of an empty array for an unset
    variable: an array that may stay empty is expanded as ``${a[@]+"${a[@]}"}``."""
    script = (ROOT / "scripts" / "upgrade_images.sh").read_text(encoding="utf-8")
    assert "set -euo pipefail" in script
    may_be_empty = set(re.findall(r"^\s*(\w+)=\(\)", script, re.MULTILINE))
    assert may_be_empty == {"isolation"}
    for name in may_be_empty:
        bare = re.findall(rf'(?<!\+)"\$\{{{name}\[@\]\}}"', script)
        assert bare == [], name

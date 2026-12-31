"""Version 1 is gone from the repository and from the packages (design R1, R5, P10 of 3.0)."""

from __future__ import annotations

import subprocess
import tarfile
import tomllib
import zipfile
from dataclasses import dataclass
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]

GONE = [
    "api",
    "flink_job",
    "frontend",
    "datagen",
    "persistence/patterns_db.json",
    "docker-compose.yml",
    "docker-compose-master.yml",
    "docker-compose-slave.yml",
    "docs/v1-compat-notes.md",
    "patternstudio/ir/compat_v1.py",
    "tests/legacy",
    "tests/unit/test_v1_parity.py",
    "tests/unit/ir/test_compat_v1.py",
    # the benchmarks of version 1 and their results
    "tests/benchmarks/README.md",
    "tests/benchmarks/benchmark.py",
    "tests/benchmarks/benchmark_graphs.py",
    "tests/benchmarks/benchmark_distributed_runtime.csv",
    "tests/benchmarks/benchmark_distributed_runtime.json",
    "tests/benchmarks/benchmark_raw_data.json",
    "tests/benchmarks/benchmark_results_paper.csv",
    "tests/benchmarks/benchmark_single_runtime.csv",
    "tests/benchmarks/benchmark_single_runtime.json",
    "tests/benchmarks/env.distributed.example",
    "tests/benchmarks/env.single.example",
    "tests/benchmarks/model_eval_runs",
    "tests/benchmarks/model_eval_summary_5prompt.json",
    "tests/benchmarks/model_eval_summary_round2.json",
    "tests/benchmarks/nl_translation_eval.py",
    "tests/benchmarks/nl_translation_eval_5.json",
    "tests/benchmarks/nl_translation_eval_single.json",
    "tests/benchmarks/nl_translation_goldset.json",
    "tests/benchmarks/nl_translation_goldset_5.json",
    "tests/benchmarks/openrouter_gpt_oss_120b_free.json",
    "tests/benchmarks/phi4_eval.json",
    "tests/benchmarks/prepare_static_rules.py",
    "tests/benchmarks/rule_update_latency.py",
    "tests/benchmarks/rule_update_latency_distributed.json",
    "tests/benchmarks/rule_update_latency_single.json",
    "tests/benchmarks/run_nl_model_suite.py",
    "tests/benchmarks/static_benchmark.py",
    "tests/benchmarks/static_benchmark_250.csv",
    "tests/benchmarks/static_rules_250.json",
]
# Task 21 of 3.0 deletes these two; until then they are only kept out of the packages
GONE_IN_TASK_21 = ["docker-compose.cluster.yml", "docker-compose.worker.yml"]

# the semantics that version 1 did not have, as rules of docs/runtime.md
KEPT = [
    "### Each start of a sequence has its own `within`",
    "### Windows count finite numbers only",
    "### A tumbling window keeps the recent buckets",
    "### Sliding and session windows place an event by its timestamp",
    "### `between` needs two ordered numbers",
    "### An invalid regular expression is refused",
    "### `==` and `!=` compare two texts, or two integers, exactly",
]


def starts_with_any(name: str, paths: list[str]) -> bool:
    name = name.strip("/")
    return any(name == p or name.startswith(p + "/") for p in paths)


@dataclass
class Built:
    names: list[str]  # the paths in the sdist (without its top folder) and in the wheel


@pytest.fixture(scope="module")
def built(tmp_path_factory: pytest.TempPathFactory) -> Built:
    from hatchling.builders.sdist import SdistBuilder
    from hatchling.builders.wheel import WheelBuilder

    out = tmp_path_factory.mktemp("dist")
    (sdist,) = SdistBuilder(str(ROOT)).build(directory=str(out), versions=["standard"])
    (wheel,) = WheelBuilder(str(ROOT)).build(directory=str(out), versions=["standard"])
    with tarfile.open(sdist) as tar:
        names = [m.name.partition("/")[2] for m in tar.getmembers()]
    with zipfile.ZipFile(wheel) as whl:
        names += whl.namelist()
    return Built(names)


def grep_tracked(pattern: str, exclude: list[str]) -> dict[str, list[str]]:
    """The lines of the tracked text files that match ``pattern``, by file."""
    done = subprocess.run(
        ["git", "grep", "-I", "-n", "-E", "-e", pattern.removeprefix("(?i)"), "-i", "--", ".",
         *(f":(exclude,glob){p}" for p in exclude)],
        cwd=ROOT, capture_output=True, text=True, encoding="utf-8", timeout=60, check=False,
    )  # fmt: skip
    assert done.returncode in (0, 1), done.stderr
    hits: dict[str, list[str]] = {}
    for line in done.stdout.splitlines():
        name, _, rest = line.partition(":")
        hits.setdefault(name, []).append(rest.partition(":")[2])
    return hits


def section(text: str, title: str) -> str:
    head = f"\n## {title}\n"
    assert head in text, title
    return text.split(head, 1)[1].split("\n## ", 1)[0]


def test_v1_paths_are_gone() -> None:
    assert [p for p in GONE if (ROOT / p).exists()] == []


def test_v1_paths_are_not_in_sdist_or_wheel(built: Built) -> None:
    gone = GONE + GONE_IN_TASK_21
    assert [n for n in built.names if starts_with_any(n, gone)] == []
    include = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["tool"]["hatch"][
        "build"
    ]["targets"]["sdist"]["include"]
    assert [p for p in include if starts_with_any(p, gone)] == []
    assert "patternstudio/__init__.py" in built.names  # the check looks at real names


def test_only_one_readme_line_names_flink() -> None:
    hits = grep_tracked(
        r"(?i)flink",
        exclude=["CHANGELOG.md", "docs/superpowers/**", "tests/unit/test_no_v1.py"],
    )
    assert {f: len(lines) for f, lines in hits.items()} == {"README.md": 1, "README.es.md": 1}
    assert all("v1.0.0" in line for lines in hits.values() for line in lines)


def test_runtime_md_states_the_kept_semantics() -> None:
    runtime_md = (ROOT / "docs" / "runtime.md").read_text(encoding="utf-8")
    semantics = section(runtime_md, "Semantics")
    assert [heading for heading in KEPT if heading not in semantics] == []
    assert "v1" not in semantics

"""The default memory limit of the state (R30): 60 % of the limit of the container."""

from __future__ import annotations

from pathlib import Path

import pytest

from patternstudio.runtime.process_memory import default_state_limit


@pytest.mark.parametrize(
    "files, limit",
    [
        ({"memory.max": "max"}, None),
        ({"memory.max": "1073741824"}, 644245094),
        ({"memory/memory.limit_in_bytes": "9223372036854771712"}, None),
        ({}, None),
    ],
)
def test_default_limit_from_the_cgroup(
    tmp_path: Path, files: dict[str, str], limit: int | None
) -> None:
    for name, text in files.items():
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text + "\n")
    assert default_state_limit(tmp_path) == limit


def test_version_1_with_a_limit(tmp_path: Path) -> None:
    (tmp_path / "memory").mkdir()
    (tmp_path / "memory" / "memory.limit_in_bytes").write_text("2147483648\n")
    assert default_state_limit(tmp_path) == 1288490188


def test_version_2_wins_and_a_bad_file_is_no_limit(tmp_path: Path) -> None:
    (tmp_path / "memory").mkdir()
    (tmp_path / "memory" / "memory.limit_in_bytes").write_text("2147483648\n")
    (tmp_path / "memory.max").write_text("1073741824\n")
    assert default_state_limit(tmp_path) == 644245094
    (tmp_path / "memory.max").write_text("garbage\n")
    (tmp_path / "memory" / "memory.limit_in_bytes").write_text("0\n")
    assert default_state_limit(tmp_path) is None


def test_the_default_root_is_the_cgroup_of_linux() -> None:
    assert default_state_limit.__defaults__ == (Path("/sys/fs/cgroup"),)

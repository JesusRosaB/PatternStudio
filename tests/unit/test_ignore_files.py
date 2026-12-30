"""Local files with secrets or machine state stay out of git and out of the Docker build context on every
clone, not only on one where .git/info/exclude names them."""

from __future__ import annotations

from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def _patterns(name: str) -> set[str]:
    lines = (ROOT / name).read_text(encoding="utf-8").splitlines()
    return {line.strip() for line in lines if line.strip() and not line.startswith("#")}


@pytest.mark.parametrize("name", [".gitignore", ".dockerignore"])
@pytest.mark.parametrize("local", ["devices.json", ".claude"])
def test_local_files_are_ignored(name: str, local: str) -> None:
    patterns = _patterns(name)
    assert local in patterns or f"/{local}" in patterns or f"{local}/" in patterns

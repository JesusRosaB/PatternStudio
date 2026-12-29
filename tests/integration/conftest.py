"""Fixtures that several integration tests share."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest


@pytest.fixture
def three_apis(tmp_path: Path) -> Iterator[Any]:
    """Three instances of the replicated API on fresh topics (``replicated.ThreeApis``)."""
    from replicated import ThreeApis, Topics

    topics = Topics()
    apis = None
    try:
        apis = ThreeApis(topics, tmp_path)
        yield apis
    finally:
        if apis is not None:
            apis.close()
        topics.delete("config", "rules", "rules2", "events", "alerts", "webhooks")

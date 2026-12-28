"""How the probe asks a broker. What it does with the answers is in ``test_health.py``."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from patternstudio.runtime.kafka_probe import ask_broker


def test_asking_about_a_topic_never_creates_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """An admin client is a producer inside, so it creates a missing topic that it asks about: a
    config topic that somebody deleted came back empty, and only because of the probe."""
    admin = pytest.importorskip("confluent_kafka.admin")
    asked: list[dict[str, Any]] = []

    class Admin:
        def __init__(self, conf: dict[str, Any]) -> None:
            asked.append(conf)

        def list_topics(self, topic: str, timeout: float) -> Any:
            return SimpleNamespace(brokers={1: SimpleNamespace(host="k1", port=9092)})

        def describe_topics(self, topics: Any, **_: Any) -> Any:
            raise RuntimeError("an old broker")

    monkeypatch.setattr(admin, "AdminClient", Admin)
    answer = ask_broker({}, "patternstudio.config", 1.0)("k1:9092", [])
    assert answer.brokers == {"k1:9092"}
    assert [conf["allow.auto.create.topics"] for conf in asked] == [False]

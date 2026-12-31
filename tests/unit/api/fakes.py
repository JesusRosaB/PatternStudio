"""Fakes and rule bodies shared by the tests of the API and of the client."""

from __future__ import annotations

import json
from typing import Any

from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.deploy import DeployError
from patternstudio.api.settings import Settings
from patternstudio.api.store import StoredRule

from .conftest import TOKEN

H = {"Authorization": f"Bearer {TOKEN}"}
GOOD_RULE: dict[str, Any] = {
    "ir_version": 2,
    "id": "hot",
    "name": "Hot",
    "pattern": {"kind": "event", "where": {"kind": "cmp", "field": "t", "op": ">", "value": 80}},
}
GOOD = json.dumps(GOOD_RULE)


class FakeDeployer:
    def __init__(self) -> None:
        self.applied: list[StoredRule] = []
        self.removed: list[str] = []
        self.fail: str | None = None

    def apply(self, stored: StoredRule) -> None:
        if self.fail:
            raise DeployError(self.fail)
        self.applied.append(stored)

    def remove(self, rule_id: str) -> None:
        if self.fail:
            raise DeployError(self.fail)
        self.removed.append(rule_id)


def mk(
    settings: Settings | None = None, store: Any = None, deployer: Any = None
) -> tuple[TestClient, FakeDeployer]:
    d = deployer or FakeDeployer()
    app = create_app(settings or Settings(tokens=(TOKEN,)), store=store, deployer=d)
    return TestClient(app, raise_server_exceptions=False, headers=H), d


def mk_ai(nl: Any = None, deployer: Any = None, **settings: Any) -> tuple[TestClient, FakeDeployer]:
    d = deployer or FakeDeployer()
    tokens = settings.pop("tokens", (TOKEN,))
    app = create_app(Settings(tokens=tokens, **settings), nl=nl, deployer=d)
    return TestClient(app, raise_server_exceptions=False, headers=H), d


class Fake:
    def __init__(self, *outputs: str, error: Exception | None = None) -> None:
        self.outputs = list(outputs) or [GOOD]
        self.error = error
        self.calls: list[tuple[str, str, float]] = []

    def complete(self, system: str, user: str, *, timeout_s: float) -> str:
        self.calls.append((system, user, timeout_s))
        if self.error is not None:
            raise self.error
        return self.outputs[min(len(self.calls) - 1, len(self.outputs) - 1)]


def v2(rid: str = "r1", name: str | None = None, **extra: Any) -> dict[str, Any]:
    return {
        "ir_version": 2,
        "id": rid,
        "name": name or f"name-{rid}",
        "pattern": {"kind": "event", "where": {"kind": "cmp", "field": "t", "op": ">", "value": 1}},
        **extra,
    }


def seq_rule(rid: str = "seq") -> dict[str, Any]:
    def step(t: str, alias: str) -> dict[str, Any]:
        return {
            "event": {
                "kind": "event",
                "alias": alias,
                "where": {"kind": "cmp", "field": "t", "op": "==", "value": t},
            }
        }

    return {
        "ir_version": 2,
        "id": rid,
        "name": f"n-{rid}",
        "partition_by": ["k"],
        "pattern": {"kind": "sequence", "steps": [step("a", "a"), step("b", "b")]},
    }

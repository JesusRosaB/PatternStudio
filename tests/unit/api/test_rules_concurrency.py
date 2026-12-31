"""Store write + deploy are serialised: the runtime always ends equal to the store."""

from __future__ import annotations

import threading
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.settings import Settings
from patternstudio.api.store import MemoryRuleStore, StoredRule

from .conftest import TOKEN

H = {"Authorization": f"Bearer {TOKEN}"}


class BlockingDeployer:
    """Records the last thing the 'runtime' was told; can hold one apply() of a description."""

    def __init__(self) -> None:
        self.state: dict[str, str | None] = {}  # rule id -> description, None = removed
        self.hold: str | None = None
        self.entered = threading.Event()
        self.release = threading.Event()

    def apply(self, stored: StoredRule) -> None:
        if self.hold is not None and stored.rule.description == self.hold:
            self.entered.set()
            assert self.release.wait(10)
        self.state[stored.rule.id] = stored.rule.description

    def remove(self, rule_id: str) -> None:
        self.state[rule_id] = None


def body(desc: str) -> dict[str, Any]:
    return {
        "ir_version": 3,
        "id": "a",
        "name": "a",
        "description": desc,
        "pattern": {"kind": "event"},
    }


def setup(**settings: Any) -> tuple[TestClient, BlockingDeployer, MemoryRuleStore]:
    store = MemoryRuleStore()
    d = BlockingDeployer()
    app = create_app(Settings(tokens=(TOKEN,), **settings), store=store, deployer=d)
    c = TestClient(app, raise_server_exceptions=False, headers=H)
    assert c.post("/v2/rules", json=body("base")).status_code == 201
    d.hold = "A"
    return c, d, store


def race(
    c: TestClient, d: BlockingDeployer, first: tuple[str, str, Any], second: tuple[str, str, Any]
) -> tuple[int, int]:
    codes: dict[str, int] = {}

    def run(tag: str, spec: tuple[str, str, Any]) -> None:
        method, url, js = spec
        codes[tag] = c.request(method, url, json=js).status_code

    t1 = threading.Thread(target=run, args=("first", first))
    t1.start()
    assert d.entered.wait(10)  # first request is inside deployer.apply
    t2 = threading.Thread(target=run, args=("second", second))
    t2.start()
    t2.join(0.4)
    assert t2.is_alive()  # the second request simply waits
    d.release.set()
    t1.join(10)
    t2.join(10)
    assert not t1.is_alive() and not t2.is_alive()
    return codes["first"], codes["second"]


def test_a_write_that_waits_too_long_gets_503_and_changes_nothing() -> None:
    c, d, store = setup(rule_lock_timeout_s=0.2)
    codes: list[int] = []
    t = threading.Thread(
        target=lambda: codes.append(c.put("/v2/rules/a", json=body("A")).status_code)
    )
    t.start()
    try:
        assert d.entered.wait(10)
        for method, url, js in [
            ("PUT", "/v2/rules/a", body("B")),
            ("DELETE", "/v2/rules/a", None),
            ("POST", "/v2/rules/a/disable", None),
            ("POST", "/v2/rules", body("C") | {"id": "c", "name": "c"}),
            ("POST", "/v2/rules/a/versions/1/restore", None),
        ]:
            r = c.request(method, url, json=js)
            assert (r.status_code, r.json()["error"]["code"]) == (503, "rules_busy")
            assert r.headers["Retry-After"] == "5"
        assert c.get("/v2/rules/a").status_code == 200  # reads do not wait
        assert store.get("a").rule.description == "A" and store.count() == 1
    finally:
        d.release.set()
        t.join(10)
    assert codes == [200]
    assert c.put("/v2/rules/a", json=body("D")).status_code == 200  # the lock is free again


def test_put_blocked_vs_delete() -> None:
    c, d, store = setup()
    race(c, d, ("PUT", "/v2/rules/a", body("A")), ("DELETE", "/v2/rules/a", None))
    assert store.count() == 0
    assert d.state["a"] is None


def test_put_a_blocked_vs_put_b() -> None:
    c, d, store = setup()
    race(c, d, ("PUT", "/v2/rules/a", body("A")), ("PUT", "/v2/rules/a", body("B")))
    assert store.get("a").rule.description == "B"
    assert d.state["a"] == "B"


def test_put_blocked_vs_disable() -> None:
    c, d, store = setup()
    race(c, d, ("PUT", "/v2/rules/a", body("A")), ("POST", "/v2/rules/a/disable", None))
    assert store.get("a").rule.enabled is False
    assert d.state["a"] is None


def test_put_blocked_vs_restore_and_enable() -> None:
    c, d, store = setup()
    race(c, d, ("PUT", "/v2/rules/a", body("A")), ("POST", "/v2/rules/a/versions/1/restore", None))
    assert d.state["a"] == store.get("a").rule.description == "base"


@pytest.mark.parametrize("bad", [0, -1, 1e10, float("inf"), float("nan")])
def test_the_wait_for_the_lock_has_limits(bad: float) -> None:
    with pytest.raises(ValueError, match="rule_lock_timeout_s"):
        Settings(rule_lock_timeout_s=bad)

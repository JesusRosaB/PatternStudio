"""Changes as functions: the lock and order of 2.0, and routes whose changes can be repeated."""

from __future__ import annotations

import ast
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Any, ClassVar

import pytest
from fastapi.testclient import TestClient

import patternstudio.api
from patternstudio.api.app import create_app
from patternstudio.api.changes import Change, Done, LocalChanges
from patternstudio.api.config_records import WebhookDefinition
from patternstudio.api.deploy import DeployError
from patternstudio.api.errors import ApiError
from patternstudio.api.settings import Settings
from patternstudio.api.store import MemoryRuleStore, StoredRule
from patternstudio.api.streams import MemoryStreamRegistry, StreamSchema
from patternstudio.api.webhooks import WebhookLimit, WebhookNotFound, WebhookRegistry

from .conftest import TOKEN
from .live_rules import rule, threshold
from .test_webhooks_api import Recorder, public

H = {"Authorization": f"Bearer {TOKEN}"}
URL = "https://hooks.example.com:8443/secret-path"


class SpyDeployer:
    def __init__(self) -> None:
        self.calls: list[str] = []
        self.fail = False

    def apply(self, stored: StoredRule) -> None:
        self._note(f"apply {stored.rule.id}")

    def remove(self, rule_id: str) -> None:
        self._note(f"remove {rule_id}")

    def _note(self, call: str) -> None:
        self.calls.append(call)
        if self.fail:
            raise DeployError("no broker")


class Local:
    def __init__(self, *, timeout_s: float = 5.0, max_webhooks: int = 20) -> None:
        self.store = MemoryRuleStore()
        self.streams = MemoryStreamRegistry()
        self.deployer = SpyDeployer()
        self.webhooks = WebhookRegistry(
            resolver=public, sender=Recorder(), max_webhooks=max_webhooks
        )
        self.changes = LocalChanges(
            self.store, self.deployer, self.streams, self.webhooks, timeout_s=timeout_s
        )


@contextmanager
def held(changes: LocalChanges) -> Iterator[threading.Event]:
    """Another thread is inside a rule change, until the block or the event ends it."""
    entered, release = threading.Event(), threading.Event()

    def work(change: Change) -> None:
        entered.set()
        assert release.wait(30)

    t = threading.Thread(target=lambda: changes.run(work))
    t.start()
    try:
        assert entered.wait(30)
        yield release
    finally:
        release.set()
        t.join(30)
    assert not t.is_alive()


# ------------------------------------------------------------------------- the local changes


def test_run_calls_work_once_and_returns_its_value() -> None:
    local, calls = Local(), []

    def work(change: Change) -> str:
        calls.append(change)
        return change.rules.create(rule(threshold())).rule.id

    done = local.changes.run(work)
    assert done == Done(threshold()["id"], config_position=None, rules_position=None)
    assert len(calls) == 1 and local.store.count() == 1


def test_a_change_that_waits_too_long_is_refused_and_its_work_never_runs() -> None:
    local, calls = Local(timeout_s=0.05), []
    with held(local.changes), pytest.raises(ApiError) as exc:
        local.changes.run(calls.append)
    assert (exc.value.status, exc.value.code) == (503, "rules_busy")
    assert exc.value.headers == {"Retry-After": "5"}
    assert calls == []
    local.changes.run(calls.append)  # the lock is free again
    assert len(calls) == 1


def test_the_start_waits_as_long_as_it_takes() -> None:
    local, ran = Local(timeout_s=0.01), threading.Event()
    with held(local.changes) as release:
        t = threading.Thread(
            target=lambda: local.changes.run(lambda change: ran.set(), wait_forever=True)
        )
        t.start()
        assert not ran.wait(0.2)
        release.set()
        assert ran.wait(30)
        t.join(30)


def test_an_error_of_work_is_raised_and_frees_the_lock() -> None:
    local = Local(timeout_s=0.05)

    def work(change: Change) -> None:
        raise KeyError("x")

    with pytest.raises(KeyError):
        local.changes.run(work)
    out: list[Done[int]] = []
    t = threading.Thread(target=lambda: out.append(local.changes.run(lambda change: 1)))
    t.start()
    t.join(30)
    assert out == [Done(1)]


def test_a_change_without_rules_does_not_wait_and_cannot_touch_them() -> None:
    local = Local(timeout_s=0.05)
    schema = StreamSchema({"t": "number"})
    with held(local.changes):
        done = local.changes.run(lambda change: change.streams.put("s", schema), rules=False)
    assert done.value is True and local.streams.get("s") == schema
    stored = local.store.create(rule(threshold()))
    works: list[Callable[[Change], Any]] = [
        lambda change: change.rules.count(),
        lambda change: change.publish(stored),
        lambda change: change.unpublish("a"),
    ]
    for work in works:
        with pytest.raises(RuntimeError, match="rules=False"):
            local.changes.run(work, rules=False)
    assert local.deployer.calls == []


def test_a_failed_deploy_leaves_the_rule_saved_and_marked() -> None:
    local = Local()
    local.deployer.fail = True

    def work(change: Change) -> StoredRule:
        return change.publish(change.rules.create(rule(threshold())))

    with pytest.raises(ApiError) as exc:
        local.changes.run(work)
    rule_id = threshold()["id"]
    assert (exc.value.status, exc.value.code) == (502, "deploy_failed")
    assert exc.value.details == {"rule_id": rule_id, "saved": True, "version": 1}
    saved = local.store.get(rule_id)
    assert (saved.deploy_status, saved.deploy_error) == ("failed", "no broker")


def test_publish_and_unpublish_record_the_outcome() -> None:
    local = Local()
    rule_id = threshold()["id"]
    stored = local.changes.run(
        lambda change: change.publish(change.rules.create(rule(threshold())))
    ).value
    assert stored.deploy_status == "deployed"

    def delete(change: Change) -> None:
        if not change.rules.pending_removals():
            change.rules.delete(rule_id)
        change.unpublish(rule_id)

    local.deployer.fail = True
    with pytest.raises(DeployError):
        local.changes.run(delete)
    assert local.store.pending_removals() == [rule_id]
    local.deployer.fail = False
    local.changes.run(delete)
    assert local.store.pending_removals() == []
    assert local.deployer.calls == [f"apply {rule_id}"] + [f"remove {rule_id}"] * 2


def test_webhooks_are_added_by_definition() -> None:
    local = Local(max_webhooks=1)
    first = local.webhooks.define(URL, headers={"X-Key": "v"}, rule_ids=["a"], description="d")
    assert isinstance(first, WebhookDefinition)
    assert local.webhooks.list() == []  # nothing is registered yet
    try:
        local.changes.run(lambda change: change.webhooks.add(first), rules=False)
        assert [w.id for w in local.webhooks.list()] == [first.id]
        second = local.webhooks.define(URL)
        with pytest.raises(WebhookLimit):
            local.changes.run(lambda change: change.webhooks.add(second), rules=False)
        local.changes.run(lambda change: change.webhooks.remove(first.id), rules=False)
        with pytest.raises(WebhookNotFound):
            local.changes.run(lambda change: change.webhooks.remove(first.id), rules=False)
    finally:
        local.webhooks.stop(0)


# ------------------------------------------------------------------------------- the routes


def client(deployer: Any = None, **settings: Any) -> TestClient:
    app = create_app(
        Settings(tokens=(TOKEN,), **settings),
        store=MemoryRuleStore(),
        deployer=deployer or SpyDeployer(),
        webhooks=WebhookRegistry(resolver=public, sender=Recorder()),
    )
    return TestClient(app, raise_server_exceptions=False, headers=H)


def test_streams_and_webhooks_do_not_wait_for_a_rule_change() -> None:
    entered, release = threading.Event(), threading.Event()

    class Blocking(SpyDeployer):
        def apply(self, stored: StoredRule) -> None:
            entered.set()
            assert release.wait(30)

    c = client(Blocking(), rule_lock_timeout_s=0.05)
    t = threading.Thread(target=lambda: c.post("/v2/rules", json=threshold()))
    t.start()
    try:
        assert entered.wait(30)
        assert c.put("/v2/streams/s", json={"fields": {}}).status_code == 201
        assert c.delete("/v2/streams/s").status_code == 204
        made = c.post("/v2/webhooks", json={"url": URL})
        assert made.status_code == 201
        assert c.delete(f"/v2/webhooks/{made.json()['id']}").status_code == 204
    finally:
        release.set()
        t.join(30)


class Watched:
    """A store or registry of the context. ``work`` must not touch it: it would see another state
    than its ``Change``."""

    in_work = False
    touched: ClassVar[list[str]] = []

    def __init__(self, real: Any) -> None:
        self.real = real

    def __getattr__(self, name: str) -> Any:
        if Watched.in_work:
            Watched.touched.append(name)
        return getattr(self.real, name)


class Repeating(LocalChanges):
    """Runs ``work`` twice, as a writer that was fenced does: first on a copy of the state that
    nobody will ever see, whatever comes out of it, and then for good."""

    discarded = 0

    def __init__(self, store: Any, deployer: Any, streams: Any, webhooks: Any, **kw: Any) -> None:
        self._real = store.real, streams.real, webhooks.real
        super().__init__(store.real, deployer, streams.real, webhooks.real, **kw)

    def run(
        self, work: Callable[[Change], Any], *, wait_forever: bool = False, rules: bool = True
    ) -> Done[Any]:
        scratch = Local()
        store, streams, webhooks = self._real
        for stored in store.list():
            assert isinstance(stored, StoredRule)
            scratch.store.create(stored.rule)
        for name, schema in streams.list():
            scratch.streams.put(name, schema)
        for webhook in webhooks.list():
            scratch.webhooks.register(webhook.definition)
        Watched.in_work = True
        try:
            with suppress(Exception):  # its answer is thrown away, also when it is an error
                scratch.changes.run(work, rules=rules)
            type(self).discarded += 1
            return super().run(work, wait_forever=wait_forever, rules=rules)
        finally:
            Watched.in_work = False
            scratch.webhooks.stop(0)


@pytest.fixture
def repeating(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("patternstudio.api.app.LocalChanges", Repeating)
    monkeypatch.setattr(Repeating, "discarded", 0)
    monkeypatch.setattr(Watched, "touched", [])


def watched_client(deployer: Any, **settings: Any) -> TestClient:
    app = create_app(
        Settings(tokens=(TOKEN,), **settings),
        store=Watched(MemoryRuleStore()),  # type: ignore[arg-type]
        streams=Watched(MemoryStreamRegistry()),  # type: ignore[arg-type]
        deployer=deployer,
        webhooks=Watched(WebhookRegistry(resolver=public, sender=Recorder())),  # type: ignore[arg-type]
    )
    return TestClient(app, raise_server_exceptions=False, headers=H)


def test_reading_the_context_in_a_change_is_noticed(repeating: None) -> None:
    local = Local()
    parts = [Watched(p) for p in (local.store, local.streams, local.webhooks)]
    changes = Repeating(parts[0], local.deployer, parts[1], parts[2], timeout_s=5)
    parts[0].count()
    assert Watched.touched == []
    changes.run(lambda change: parts[0].count())
    assert Watched.touched == ["count", "count"]


def test_the_discarded_run_finds_a_copy_of_the_state(repeating: None) -> None:
    local = Local()
    local.store.create(rule(threshold()))
    local.streams.put("s", StreamSchema())
    added = local.webhooks.add(URL)
    parts = [Watched(p) for p in (local.store, local.streams, local.webhooks)]
    changes = Repeating(parts[0], local.deployer, parts[1], parts[2], timeout_s=5)
    outcomes: list[Any] = []

    def work(change: Change) -> None:
        change.webhooks.remove(added.id)
        outcomes.append((change.rules.ids(), change.streams.delete("s")))

    changes.run(work)
    assert outcomes == [([threshold()["id"]], True)] * 2


def test_every_change_of_the_routes_can_be_repeated(repeating: None) -> None:
    deployer = SpyDeployer()
    c = watched_client(deployer, max_rules=1)
    doc = threshold()
    one = f"/v2/rules/{doc['id']}"

    def status(method: str, path: str, body: Any = None) -> tuple[int, str | None]:
        r = c.request(method, path, json=body)
        failed = r.status_code >= 400
        return r.status_code, r.json()["error"]["code"] if failed else None

    assert status("POST", "/v2/rules", doc) == (201, None)
    assert status("POST", "/v2/rules", doc | {"id": "b", "name": "b"}) == (409, "rule_limit")
    changed = doc | {"description": "new"}
    assert status("PUT", f"{one}?expected_version=1", changed) == (200, None)
    other = doc | {"description": "other"}
    assert status("PUT", f"{one}?expected_version=1", other) == (409, "version_conflict")
    assert status("POST", f"{one}/disable") == (200, None)
    assert status("POST", f"{one}/versions/1/restore") == (200, None)
    assert status("POST", f"{one}/enable") == (200, None)
    assert c.get(one).json()["version"] == 3
    assert status("DELETE", one) == (204, None)
    assert status("DELETE", one) == (404, "rule_not_found")
    i = doc["id"]
    assert deployer.calls == [f"apply {i}"] * 2 + [f"remove {i}"] * 2 + [
        f"apply {i}",
        f"remove {i}",
    ]

    assert status("PUT", "/v2/streams/s", {"fields": {}}) == (201, None)
    assert status("PUT", "/v2/streams/s", {"fields": {}}) == (200, None)
    assert status("DELETE", "/v2/streams/s") == (204, None)
    made = c.post("/v2/webhooks", json={"url": URL})
    hook = f"/v2/webhooks/{made.json()['id']}"
    shown = {k: v for k, v in made.json().items() if k != "secret"}
    assert made.status_code == 201 and c.get(hook).json() == shown
    assert len(c.get("/v2/webhooks").json()["webhooks"]) == 1
    assert status("POST", f"{hook}/secret") == (200, None)
    assert status("POST", "/v2/webhooks/wh_0/secret") == (404, "webhook_not_found")
    assert status("DELETE", hook) == (204, None)
    assert Repeating.discarded == 16
    assert Watched.touched == []


# ------------------------------------------------- R3: the state changes only through changes

CHANGING = {
    *("create", "replace", "set_enabled", "delete", "mark_deploy", "clear_removal"),  # rules
    *("put", "add", "register", "remove"),  # streams and webhooks, and the deployer
    *("apply", "apply_rule", "remove_rule", "publish", "unpublish"),
}
STATE = {"store", "streams", "webhooks", "deployer"}  # of the context
FUNCTIONS = (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)


def _root(node: ast.expr) -> str | None:
    while isinstance(node, (ast.Attribute, ast.Call, ast.Subscript)):
        node = node.func if isinstance(node, ast.Call) else node.value
    return node.id if isinstance(node, ast.Name) else None


def _is_run(node: ast.AST) -> bool:
    return (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "run"
        and isinstance(node.func.value, ast.Attribute)
        and node.func.value.attr == "changes"
    )


def changes_outside_run(source: str) -> list[str]:
    """What a route module does to the state other than through the ``Change`` of a function that
    it gives to ``changes.run``. Inside of one, the state of the context may not be read either,
    nor by the functions of the module that it calls."""
    found: list[str] = []
    calls: dict[ast.AST, list[ast.AST]] = {}  # a function, and those of the module that it names
    works: dict[ast.AST, str] = {}  # a function given to run, and the name of its parameter

    def collect(scope: ast.AST, local: dict[str, ast.AST]) -> None:
        body = list(ast.iter_child_nodes(scope))
        local = local | {n.name: n for n in body if isinstance(n, FUNCTIONS[:2])}
        if isinstance(scope, FUNCTIONS):
            names = {n.id for n in ast.walk(scope) if isinstance(n, ast.Name)}
            calls[scope] = [local[name] for name in names if name in local]
        for node in body:
            if _is_run(node):
                assert isinstance(node, ast.Call)
                given: Any = node.args[0] if node.args else None
                work = local.get(given.id) if isinstance(given, ast.Name) else given
                if isinstance(work, FUNCTIONS) and work.args.args:
                    works[work] = work.args.args[0].arg
                else:
                    found.append(f"{node.lineno}: run() of an unknown function")
            collect(node, local)

    def check(node: ast.AST, change: str | None) -> None:
        change = works.get(node, change)
        if isinstance(node, ast.Attribute):
            root = _root(node.value)
            if node.attr in CHANGING and root not in ("router", change):
                found.append(f"{node.lineno}: .{node.attr}")
            if change is not None and root == "ctx" and node.attr in STATE:
                found.append(f"{node.lineno}: ctx.{node.attr} inside of a change")
        for child in ast.iter_child_nodes(node):
            check(child, change)

    def check_helpers() -> None:
        todo, seen = [h for work in works for h in calls[work]], set(works)
        while todo:
            helper = todo.pop()
            if helper in seen:
                continue
            seen.add(helper)
            todo += calls[helper]
            for node in ast.walk(helper):
                read = isinstance(node, ast.Attribute) and node.attr in STATE
                if read and _root(node.value) == "ctx":
                    found.append(f"{node.lineno}: ctx.{node.attr} in a helper of a change")

    tree = ast.parse(source)
    collect(tree, {})
    check(tree, None)
    check_helpers()
    return found


def test_routes_change_state_only_through_changes() -> None:
    modules = sorted(Path(patternstudio.api.__file__).parent.glob("routes_*.py"))
    assert len(modules) >= 9
    found = {m.name: changes_outside_run(m.read_text(encoding="utf-8")) for m in modules}
    assert {name: lines for name, lines in found.items() if lines} == {}
    runs = {
        m.name: sum(map(_is_run, ast.walk(ast.parse(m.read_text(encoding="utf-8")))))
        for m in modules
    }
    assert {name for name, n in runs.items() if n} == {
        "routes_rules.py",
        "routes_streams.py",
        "routes_webhooks.py",
    }


@pytest.mark.parametrize(
    ("source", "bad"),
    [
        ("def r():\n def work(c):\n  c.rules.create(1)\n ctx.changes.run(work)", 0),
        ("ctx.changes.run(lambda c: c.streams.put(1))", 0),
        ("@router.put('/x')\ndef r(): return ctx.store.get(1)", 0),
        ("def r(): ctx.store.create(1)", 1),
        ("def r(): save = ctx.webhooks.add", 1),
        ("def r(store): store.delete(1)", 1),
        ("def r():\n def work(c):\n  ctx.streams.put(1)\n ctx.changes.run(work)", 2),
        ("ctx.changes.run(lambda c: ctx.store.count())", 1),
        ("def r():\n def work(c): c.rules.delete(1)\n work(ctx)", 1),
        # the name means another function in each scope
        (
            "def a():\n def work(c): c.rules.delete(1)\n ctx.changes.run(work)\n\n"
            + "def b():\n def work(c): c.rules.delete(1)",
            1,
        ),
        ("ctx.changes.run(make())", 1),
        # what a change calls
        ("def h(): return ctx.store.get(1)\nctx.changes.run(lambda c: h())", 1),
        (
            "def h(): return ctx.streams.list()\ndef g(): return h()\n"
            + "def r():\n def work(c): return g()\n ctx.changes.run(work)",
            1,
        ),
        ("def h(rules): return rules.get(1)\nctx.changes.run(lambda c: h(c.rules))", 0),
        ("def h(): return ctx.store.get(1)\ndef r():\n h()\n ctx.changes.run(lambda c: 1)", 0),
    ],
)
def test_the_check_of_the_routes_finds_changes(source: str, bad: int) -> None:
    assert len(changes_outside_run(source)) == bad

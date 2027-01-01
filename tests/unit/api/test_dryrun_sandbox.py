from __future__ import annotations

import multiprocessing
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from dataclasses import replace
from multiprocessing.process import BaseProcess
from typing import Any, cast
from unittest.mock import MagicMock

import psutil
import pytest
from fastapi.testclient import TestClient

from patternstudio.api.errors import ApiError
from patternstudio.api.sandbox import DryRunSandbox, _reap
from patternstudio.api.settings import Settings

from ..timing import join_all, within
from . import dryrun_hooks
from .conftest import TOKEN
from .fakes import mk, seq_rule, v2
from .serving import wait_until


def _client(**kw: Any) -> TestClient:
    return mk(replace(Settings(tokens=(TOKEN,)), **kw))[0]


@pytest.fixture
def no_new_child() -> Iterator[None]:
    """The test leaves no child process behind (one left by an earlier test does not count)."""
    before = set(multiprocessing.active_children())
    yield
    assert set(multiprocessing.active_children()) <= before


def _children() -> list[int]:
    return [p.pid for p in psutil.Process().children(recursive=True)]


@pytest.mark.usefixtures("no_new_child")
def test_a_regex_that_backtracked_in_re_ends_in_time_on_re2() -> None:
    """2.1 took about 15 ms per event here (1000 events: a timeout); RE2 takes microseconds (R29).
    The timeout itself: ``test_timeout_via_hook_kills_child``."""
    cl = _client(dryrun_timeout_s=1.5)
    rule = v2()
    rule["pattern"]["where"] = {"kind": "cmp", "field": "s", "op": "regex", "value": "a*a*$b"}
    # different texts: the engine remembers the result for the last one
    events = [{"s": "a" * (250 + i % 7)} for i in range(1000)]
    t0 = time.monotonic()
    r = cl.post("/v2/dry-run", json={"rule": rule, "events": events})
    assert r.status_code == 200, r.text
    assert r.json()["matches"] == []
    assert within(time.monotonic() - t0, 1.5 + 3)
    assert cl.get("/v2/health").status_code == 200


@pytest.mark.usefixtures("no_new_child")
def test_timeout_via_hook_kills_child() -> None:
    cl = _client(dryrun_timeout_s=1.0, dryrun_child_target=dryrun_hooks.sleep_forever)
    before = set(_children())
    r = cl.post("/v2/dry-run", json={"rule": seq_rule(), "events": []})
    assert r.status_code == 422 and r.json()["error"]["code"] == "dryrun_timeout"
    time.sleep(0.2)
    assert set(_children()) <= before


@pytest.mark.usefixtures("no_new_child")
def test_child_crash_is_502_without_zombie() -> None:
    cl = _client(dryrun_child_target=dryrun_hooks.crash)
    r = cl.post("/v2/dry-run", json={"rule": seq_rule(), "events": []})
    assert r.status_code == 502 and r.json()["error"]["code"] == "dryrun_failed"


def test_second_concurrent_request_gets_429() -> None:
    cl = _client(dryrun_max_concurrent=1, dryrun_child_target=dryrun_hooks.sleep_then_empty)
    first: list[Any] = []
    t = threading.Thread(
        target=lambda: first.append(cl.post("/v2/dry-run", json={"rule": seq_rule(), "events": []}))
    )
    before = set(multiprocessing.active_children())
    t.start()
    # the slot is taken before the child starts, and kept until it ends (it sleeps 2 s)
    wait_until(lambda: bool(set(multiprocessing.active_children()) - before))
    r = cl.post("/v2/dry-run", json={"rule": seq_rule(), "events": []})
    assert r.status_code == 429 and r.json()["error"]["code"] == "busy"
    assert r.headers["retry-after"] == "1"
    join_all([t])
    assert first[0].status_code == 200
    # the slot is released afterwards
    assert cl.post("/v2/dry-run", json={"rule": seq_rule(), "events": []}).status_code == 200


def test_child_entry_module_does_not_import_fastapi() -> None:
    code = (
        "import sys\n"
        "class B:\n"
        "    def find_spec(self, name, path=None, target=None):\n"
        "        if name.split('.')[0] in ('fastapi', 'starlette', 'uvicorn', 'httpx'):\n"
        "            raise ImportError('blocked ' + name)\n"
        "sys.meta_path.insert(0, B())\n"
        "import patternstudio.api.dryrun_child\n"
        "assert not any(m.split('.')[0] in ('fastapi', 'starlette') for m in sys.modules)\n"
    )
    out = subprocess.run(
        [sys.executable, "-c", code], check=False, capture_output=True, text=True, timeout=60
    )
    assert out.returncode == 0, out.stderr


def _deep(n: int) -> dict[str, Any]:
    d: Any = {"x": 1}
    for _ in range(n):
        d = {"n": d}
    return d


@pytest.mark.usefixtures("no_new_child")
def test_deep_events_reported_by_index_and_no_children_leak() -> None:
    cl = _client()
    for _ in range(10):
        evs = [{"t": "a", "k": "x"}, _deep(900), {"t": "b", "k": "x"}]
        r = cl.post("/v2/dry-run", json={"rule": seq_rule(), "events": evs})
        assert r.status_code == 200
        body = r.json()
        assert [e["index"] for e in body["event_errors"]] == [1]
        assert body["event_errors"][0]["reason"] == "value is nested too deeply"
        assert len(body["matches"]) == 1


@pytest.mark.usefixtures("no_new_child")
def test_start_failure_releases_everything(monkeypatch: pytest.MonkeyPatch) -> None:
    sb = DryRunSandbox(5.0, 1)

    class Boom(sb._ctx.Process):  # type: ignore[name-defined,misc]
        def start(self) -> None:
            raise OSError("cannot spawn")

    monkeypatch.setattr(sb._ctx, "Process", Boom, raising=False)
    with pytest.raises(ApiError) as ei:
        sb.run(
            rule={},
            events=[],
            final_watermark_ms=None,
            stream="default",
            max_event_bytes=10,
            max_string_len=10,
        )
    assert ei.value.status == 502
    assert sb._sem.acquire(blocking=False)
    sb._sem.release()


def _refuse(self: Any) -> None:
    """What Windows answers when asked to end a process that is already ending."""
    raise PermissionError(5, "Access is denied")


def _sandbox_refusing_terminate(
    monkeypatch: pytest.MonkeyPatch, timeout_s: float, target: Any
) -> DryRunSandbox:
    sb = DryRunSandbox(timeout_s, 1, target)

    # on the class: the process object is pickled for spawn, so a local subclass will not start
    monkeypatch.setattr(sb._ctx.Process, "terminate", _refuse)
    return sb


def _run_empty(sb: DryRunSandbox) -> dict[str, Any]:
    return sb.run(
        rule={},
        events=[],
        final_watermark_ms=None,
        stream="default",
        max_event_bytes=10,
        max_string_len=10,
    )


@pytest.mark.usefixtures("no_new_child")
def test_refused_terminate_does_not_lose_a_good_result(monkeypatch: pytest.MonkeyPatch) -> None:
    sb = _sandbox_refusing_terminate(monkeypatch, 30.0, dryrun_hooks.send_then_linger)
    assert _run_empty(sb)["matches"] == []


@pytest.mark.usefixtures("no_new_child")
def test_refused_terminate_still_kills_a_hung_child(monkeypatch: pytest.MonkeyPatch) -> None:
    sb = _sandbox_refusing_terminate(monkeypatch, 1.0, dryrun_hooks.sleep_forever)
    with pytest.raises(ApiError) as ei:
        _run_empty(sb)
    assert ei.value.code == "dryrun_timeout"


class _FakeChild:
    """A started process that ends on the first ``join``, or never (``ends=False``)."""

    _popen = object()

    def __init__(self, *, ends: bool) -> None:
        self.ends = ends
        self.alive = True
        self.calls: list[str] = []

    def is_alive(self) -> bool:
        return self.alive

    def join(self, timeout: float | None = None) -> None:
        self.alive = not self.ends

    def terminate(self) -> None:
        self.calls.append("terminate")
        _refuse(self)

    def kill(self) -> None:
        self.calls.append("kill")
        _refuse(self)

    def close(self) -> None:
        if self.alive:
            raise ValueError("still running")


def test_child_that_is_ending_is_joined_not_terminated() -> None:
    child = _FakeChild(ends=True)
    _reap(cast(BaseProcess, child), MagicMock())
    assert child.calls == []


def test_clean_up_does_not_raise_when_everything_is_refused() -> None:
    child = _FakeChild(ends=False)
    conn = MagicMock()
    conn.close.side_effect = OSError("handle is closed")
    _reap(cast(BaseProcess, child), conn)
    assert child.calls == ["terminate", "kill"]

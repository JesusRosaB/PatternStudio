from __future__ import annotations

import multiprocessing
import subprocess
import sys
import threading
import time
from dataclasses import replace
from typing import Any

import psutil
from fastapi.testclient import TestClient

from patternstudio.api.settings import Settings

from . import dryrun_hooks
from .conftest import TOKEN
from .test_dryrun import seq_rule
from .test_rules_api import mk, v2


def _client(**kw: Any) -> TestClient:
    return mk(replace(Settings(tokens=(TOKEN,)), **kw))[0]


def _children() -> list[int]:
    return [p.pid for p in psutil.Process().children(recursive=True)]


def test_pathological_regex_times_out_and_api_survives() -> None:
    cl = _client(dryrun_timeout_s=1.5)
    rule = v2()
    rule["pattern"]["where"] = {"kind": "cmp", "field": "s", "op": "regex", "value": "a*a*a*b"}
    events = [{"s": "a" * 256}] * 300
    t0 = time.monotonic()
    r = cl.post("/v2/dry-run", json={"rule": rule, "events": events})
    assert r.status_code == 422 and r.json()["error"]["code"] == "dryrun_timeout"
    assert "1.5 seconds" in r.json()["error"]["message"]
    assert time.monotonic() - t0 < 1.5 + 3
    assert cl.get("/v2/health").status_code == 200
    assert multiprocessing.active_children() == []


def test_timeout_via_hook_kills_child() -> None:
    cl = _client(dryrun_timeout_s=1.0, dryrun_child_target=dryrun_hooks.sleep_forever)
    before = set(_children())
    r = cl.post("/v2/dry-run", json={"rule": seq_rule(), "events": []})
    assert r.status_code == 422 and r.json()["error"]["code"] == "dryrun_timeout"
    time.sleep(0.2)
    assert set(_children()) <= before
    assert multiprocessing.active_children() == []


def test_child_crash_is_502_without_zombie() -> None:
    cl = _client(dryrun_child_target=dryrun_hooks.crash)
    r = cl.post("/v2/dry-run", json={"rule": seq_rule(), "events": []})
    assert r.status_code == 502 and r.json()["error"]["code"] == "dryrun_failed"
    assert multiprocessing.active_children() == []


def test_second_concurrent_request_gets_429() -> None:
    cl = _client(dryrun_max_concurrent=1, dryrun_child_target=dryrun_hooks.sleep_then_empty)
    first: list[Any] = []
    t = threading.Thread(
        target=lambda: first.append(cl.post("/v2/dry-run", json={"rule": seq_rule(), "events": []}))
    )
    t.start()
    time.sleep(1.0)
    r = cl.post("/v2/dry-run", json={"rule": seq_rule(), "events": []})
    assert r.status_code == 429 and r.json()["error"]["code"] == "busy"
    assert r.headers["retry-after"] == "1"
    t.join()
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
    out = subprocess.run([sys.executable, "-c", code], check=False, capture_output=True, text=True)
    assert out.returncode == 0, out.stderr

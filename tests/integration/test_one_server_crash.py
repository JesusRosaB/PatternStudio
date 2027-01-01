"""V12: one server (``serve --embedded --db``) killed at random moments keeps what R23 promises.

Each round runs the server under 200 events/s with rules of every kind, a webhook and a reader of
``GET /v2/alerts``, kills it at a random moment in 0-10 s (SIGKILL; on Windows TerminateProcess of
the interpreter, which is as abrupt: no handler, no ``finally``) and starts it again on the same
file. The claim checked is the one of R23: "After a crash, rules, webhooks and every alert that
anybody received are kept; open windows and sequences go back at most 5 s."

* Rules and webhooks after the start are those of before the kill.
* Every alert that the webhook receiver or the reader got is in the alert log after the kill.
* Open state: a sequence opened by a marker event more than ``5 s + BATCH_MS`` before the kill
  completes after the start (the open state of that moment was kept), and the snapshot in the file
  is at most that old when the run wrote one.

No Docker and no network beyond loopback. ``PATTERNSTUDIO_CRASH_ROUNDS`` sets the rounds (100).
"""

from __future__ import annotations

import http.client
import http.server
import json
import os
import random
import socket
import sqlite3
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from patternstudio.api.embedded import BATCH_WAIT_S

pytestmark = pytest.mark.integration

REPO = Path(__file__).resolve().parents[2]
TOKEN = "crash-test-token"
H = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}
ROUNDS = int(os.environ.get("PATTERNSTUDIO_CRASH_ROUNDS", "100"))
EVENTS_PER_S = 200
BATCH = 20  # events per request: 10 requests a second
KEYS = 20
SNAPSHOT_MS = 5_000
BATCH_MS = int(BATCH_WAIT_S * 1000)
TOLERANCE_MS = 250
"""Measurement slack: the test reads its clock before the kill, the server reads its own when it
takes the snapshot, and a thread may wake late while the server is busy."""


def cmp(field: str, op: str, value: Any) -> dict[str, Any]:
    return {"kind": "cmp", "field": field, "op": op, "value": value}


def ev(t: str) -> dict[str, Any]:
    return {"kind": "event", "where": cmp("t", "==", t)}


def doc(rid: str, pattern: dict[str, Any], **more: Any) -> dict[str, Any]:
    return {"ir_version": 3, "id": rid, "name": rid, "pattern": pattern, **more}


def window(rid: str, win: dict[str, Any], agg: str, op: str, value: Any) -> dict[str, Any]:
    pattern = {"kind": "window", "window": win, "field": "n", "agg": agg, "op": op, "value": value}
    return doc(rid, pattern, partition_by=["k"])


RULES = [
    doc("hot", {"kind": "event", "where": cmp("n", ">", 97)}),
    doc(
        "seq",
        {"kind": "sequence", "within_ms": 2_000, "steps": [{"event": ev("a")}, {"event": ev("b")}]},
        partition_by=["k"],
        cooldown_ms=1_000,
    ),
    doc(
        "absent",
        {
            "kind": "sequence",
            "within_ms": 300,
            "steps": [{"event": ev("a")}, {"event": ev("b"), "mode": "not"}],
        },
        partition_by=["k"],
    ),
    window("tumbling", {"type": "tumbling", "size_ms": 2_000}, "count", ">=", 5),
    window("session", {"type": "session", "gap_ms": 1_500}, "max", ">", 95),
    window("sliding", {"type": "sliding", "size_ms": 1_000}, "avg", ">", 80),
    doc(
        "both",
        {"kind": "all_of", "within_ms": 1_000, "items": [ev("a"), ev("c")]},
        partition_by=["k"],
    ),
    doc("either", {"kind": "any_of", "items": [ev("x"), ev("y")]}),
    doc(
        "marker",
        {"kind": "sequence", "steps": [{"event": ev("open")}, {"event": ev("close")}]},
        partition_by=["m"],
    ),
]


# ------------------------------------------------------------------------------------- helpers
def free_port() -> int:
    with socket.create_server(("127.0.0.1", 0)) as sock:
        return int(sock.getsockname()[1])


def call(port: int, method: str, path: str, body: Any = None, timeout: float = 10) -> Any:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(method, path, None if body is None else json.dumps(body), H)
        response = conn.getresponse()
        data = response.read()
        if response.status >= 300:
            raise OSError(f"{method} {path}: {response.status}")
        return json.loads(data) if data else None
    finally:
        conn.close()


class Receiver:
    """A webhook receiver on loopback: the match ids that it got."""

    def __init__(self) -> None:
        got: set[str] = set()
        lock = threading.Lock()

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                with lock:
                    got.add(json.loads(body)["match_id"])
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *args: Any) -> None:
                pass

        class Quiet(http.server.ThreadingHTTPServer):
            def handle_error(self, request: Any, client_address: Any) -> None:
                pass  # the sender was killed in the middle of a request

        self.got, self.lock = got, lock
        self.server = Quiet(("127.0.0.1", 0), Handler)
        self.port = int(self.server.server_address[1])
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def ids(self) -> set[str]:
        with self.lock:
            return set(self.got)

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class Server:
    """``serve --embedded --db`` in a process of its own."""

    def __init__(self, db: Path, logs: Path) -> None:
        self.db, self.logs, self.port = db, logs, free_port()
        self.proc: subprocess.Popen[bytes] | None = None
        self.pids: list[int] = []
        self.starts = 0

    def start(self) -> float:
        """Start and wait until it answers; the wall time (ms) of the start."""
        env = {k: v for k, v in os.environ.items() if not k.startswith("PATTERNSTUDIO_")}
        env |= {
            "PYTHONPATH": os.pathsep.join(
                [str(REPO), *filter(None, [os.environ.get("PYTHONPATH")])]
            ),
            "PATTERNSTUDIO_API_TOKENS": TOKEN,
            "PATTERNSTUDIO_API_ALLOW_PRIVATE_WEBHOOKS": "1",
            "PATTERNSTUDIO_API_ALERT_LOG_MAX": "1000000",
            "PATTERNSTUDIO_API_CONSOLE": "0",
        }
        cmd = [
            sys.executable, "-m", "patternstudio.api", "serve", "--embedded",
            "--db", str(self.db), "--port", str(self.port),
        ]  # fmt: skip
        flags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
        self.starts += 1
        started_ms = time.time() * 1000
        with (self.logs / f"serve-{self.starts}.log").open("wb") as out:
            self.proc = subprocess.Popen(
                cmd, stdout=out, stderr=subprocess.STDOUT, env=env, cwd=REPO, creationflags=flags
            )
        end = time.monotonic() + 60
        while True:
            assert self.proc.poll() is None, f"serve ended: see serve-{self.starts}.log"
            try:
                call(self.port, "GET", "/v2/ready", timeout=2)
                break
            except OSError:
                assert time.monotonic() < end, "serve did not become ready"
                time.sleep(0.05)
        self.pids = self._interpreters()
        return started_ms

    def _interpreters(self) -> list[int]:
        """The processes to kill: on Windows the ``python.exe`` of a virtual environment starts the
        real interpreter as its child."""
        assert self.proc is not None
        if sys.platform != "win32":
            return [self.proc.pid]
        sys.path.insert(0, str(Path(__file__).parent))
        from processes import children

        return [*children(self.proc.pid), self.proc.pid]

    def kill(self) -> float:
        """Kill without warning; the wall time (ms) just before."""
        assert self.proc is not None
        at_ms = time.time() * 1000
        if sys.platform == "win32":
            for pid in self.pids:  # the interpreter first: TerminateProcess, exit code 1
                subprocess.run(
                    ["taskkill", "/F", "/PID", str(pid)], capture_output=True, check=False
                )
        else:
            self.proc.kill()  # SIGKILL
        self.proc.wait(30)
        return at_ms

    def stop(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.kill()


class Load:
    """200 events/s, and a reader of ``GET /v2/alerts``: the match ids that it got."""

    def __init__(self, port: int, rng: random.Random) -> None:
        self.port, self.rng = port, rng
        self.read: set[str] = set()
        self.stopping = threading.Event()
        self.threads = [
            threading.Thread(target=self._send, daemon=True),
            threading.Thread(target=self._read, daemon=True),
        ]
        for thread in self.threads:
            thread.start()

    def _event(self) -> dict[str, Any]:
        t = self.rng.choice("aaabbbccxy")
        return {"t": t, "k": self.rng.randrange(KEYS), "n": self.rng.randrange(100)}

    def _send(self) -> None:
        next_at = time.monotonic()
        while not self.stopping.is_set():
            events = [self._event() for _ in range(BATCH)]
            try:
                call(self.port, "POST", "/v2/events", {"events": events}, timeout=5)
            except OSError:
                return  # killed
            next_at += BATCH / EVENTS_PER_S
            self.stopping.wait(max(0.0, next_at - time.monotonic()))

    def _read(self) -> None:
        while not self.stopping.wait(0.2):
            try:
                alerts = call(self.port, "GET", "/v2/alerts?limit=1000", timeout=5)["alerts"]
            except OSError:
                return
            self.read |= {a["match_id"] for a in alerts}

    def stop(self) -> None:
        self.stopping.set()
        for thread in self.threads:
            thread.join(10)


def logged_ids(db: Path) -> set[str]:
    conn = sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)
    try:
        return {row[0] for row in conn.execute("SELECT match_id FROM alert_log")}
    finally:
        conn.close()


def snapshot_written_ms(db: Path) -> int | None:
    conn = sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)
    try:
        row = conn.execute("SELECT written_ms FROM engine_snapshot").fetchone()
    finally:
        conn.close()
    return None if row is None else int(row[0])


def config(port: int) -> dict[str, Any]:
    rules = call(port, "GET", "/v2/rules?limit=1000")
    webhooks = call(port, "GET", "/v2/webhooks")["webhooks"]
    return {"rules": rules, "webhooks": [w | {"stats": None} for w in webhooks]}


def marker_fired(port: int, m: int) -> bool:
    alerts = call(port, "GET", "/v2/alerts?limit=1000&rule_id=marker")["alerts"]
    return any(a["rule_id"] == "marker" and a["partition_key"] == [m] for a in alerts)


@pytest.fixture
def server(tmp_path: Path) -> Iterator[Server]:
    one = Server(tmp_path / "one.db", tmp_path)
    try:
        yield one
    finally:
        one.stop()


# --------------------------------------------------------------------------------------- test
def test_crash_keeps_what_was_promised(server: Server) -> None:
    rng = random.Random(int(os.environ.get("PATTERNSTUDIO_CRASH_SEED", "23")))
    receiver = Receiver()
    try:
        started_ms = server.start()
        for rule in RULES:
            call(server.port, "POST", "/v2/rules", rule)
        url = f"http://127.0.0.1:{receiver.port}/hook"
        call(server.port, "POST", "/v2/webhooks", {"url": url})
        before = config(server.port)
        worst_ms = 0.0
        checked = 0
        for round_no in range(ROUNDS):
            call(server.port, "POST", "/v2/events", {"events": [{"t": "open", "m": round_no}]})
            opened_ms = time.time() * 1000
            load = Load(server.port, rng)
            time.sleep(rng.uniform(0, 10))
            killed_ms = server.kill()
            load.stop()
            received = load.read | receiver.ids()
            alert_log_after = logged_ids(server.db)
            written_ms = snapshot_written_ms(server.db)
            run_started_ms, started_ms = started_ms, server.start()

            rules_and_webhooks_equal = config(server.port) == before
            assert rules_and_webhooks_equal, f"round {round_no}"
            missing = received - alert_log_after
            assert not missing, f"round {round_no}: {len(missing)} alerts received, not logged"

            limit_ms = SNAPSHOT_MS + BATCH_MS + TOLERANCE_MS
            if written_ms is not None and written_ms >= run_started_ms:  # this run wrote one
                lost_ms = killed_ms - written_ms
                worst_ms = max(worst_ms, lost_ms)
                assert lost_ms <= limit_ms, (
                    f"round {round_no}: the snapshot is {lost_ms:.0f} ms old"
                )
            call(server.port, "POST", "/v2/events", {"events": [{"t": "close", "m": round_no}]})
            if killed_ms - opened_ms > limit_ms:  # the open sequence must be back
                checked += 1
                end = time.monotonic() + 10
                while not marker_fired(server.port, round_no):
                    assert time.monotonic() < end, f"round {round_no}: the open sequence was lost"
                    time.sleep(0.05)
        webhook, read = len(receiver.ids()), len(load.read)
        print(
            f"rounds {ROUNDS}, open state checked in {checked}, oldest snapshot {worst_ms:.0f} ms,"
            f" alerts to the webhook {webhook}, read in the last round {read}"
        )
    finally:
        receiver.close()

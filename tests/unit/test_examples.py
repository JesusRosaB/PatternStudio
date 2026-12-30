"""The scripts of ``examples/`` run as a user runs them: each in its own process.

The API example talks to a real ``python -m patternstudio.api serve --embedded`` on a free
loopback port. Every wait is bounded and the server is stopped whatever happens.
"""

from __future__ import annotations

import http.client
import secrets
import socket
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from .envs import clean_env

REPO = Path(__file__).resolve().parents[2]
EXAMPLES = REPO / "examples"
START_TIMEOUT_S = 60.0
RUN_TIMEOUT_S = 60.0
STOP_TIMEOUT_S = 20.0
START_ATTEMPTS = 3  # another process can take the free port before the server binds it


def _env(**extra: str) -> dict[str, str]:
    return clean_env(**({"PYTHONPATH": str(REPO), "PYTHONIOENCODING": "utf-8"} | extra))


def _run(name: str, cwd: Path, **env: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # kills the child itself when the timeout runs out
        [sys.executable, str(EXAMPLES / name)],
        cwd=cwd,
        env=_env(**env),
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        timeout=RUN_TIMEOUT_S,
        check=False,
    )


def _healthy(port: int) -> bool:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
    try:
        conn.request("GET", "/v2/health")
        return conn.getresponse().status == 200
    except (OSError, http.client.HTTPException):
        return False
    finally:
        conn.close()


def _stop(proc: subprocess.Popen[bytes]) -> None:
    if proc.poll() is None:
        proc.terminate()
    try:
        proc.wait(STOP_TIMEOUT_S)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(STOP_TIMEOUT_S)


def _wait_healthy(proc: subprocess.Popen[bytes], port: int) -> bool:
    deadline = time.monotonic() + START_TIMEOUT_S
    while time.monotonic() < deadline and proc.poll() is None:
        # checked after the answer: another server on the port must not pass for ours
        if _healthy(port) and proc.poll() is None:
            return True
        time.sleep(0.05)
    return False


@contextmanager
def _embedded_server(tmp_path: Path, token: str) -> Iterator[str]:
    log = tmp_path / "server.log"
    for _ in range(START_ATTEMPTS):
        with socket.create_server(("127.0.0.1", 0)) as s:
            port = int(s.getsockname()[1])
        with log.open("wb") as out:
            proc = subprocess.Popen(
                [sys.executable, "-m", "patternstudio.api", "serve", "--embedded"]
                + ["--port", str(port), "--db", str(tmp_path / "rules.db")],
                cwd=tmp_path,
                env=_env(PATTERNSTUDIO_API_TOKENS=token),
                stdin=subprocess.DEVNULL,
                stdout=out,
                stderr=subprocess.STDOUT,
            )
        try:
            if _wait_healthy(proc, port):
                yield f"http://127.0.0.1:{port}"
                return
        finally:
            _stop(proc)
    pytest.fail("the server did not start:\n" + log.read_text("utf-8", errors="replace"))


def test_embedded_library_example(tmp_path: Path) -> None:
    done = _run("embedded_library.py", tmp_path)
    assert done.returncode == 0, done.stdout + done.stderr
    assert "Three hot readings in a row  ('s1',)" in done.stdout
    assert "Order without payment in 10 minutes  ('B',)" in done.stdout
    assert done.stdout.rstrip().endswith("2 matches")


def test_api_quickstart_example(tmp_path: Path) -> None:
    pytest.importorskip("fastapi")
    pytest.importorskip("uvicorn")
    pytest.importorskip("httpx")
    token = secrets.token_hex(16)
    with _embedded_server(tmp_path, token) as url:
        done = _run("api_quickstart.py", tmp_path, PATTERNSTUDIO_URL=url, PATTERNSTUDIO_TOKEN=token)
    assert done.returncode == 0, done.stdout + done.stderr
    for line in (
        "dry-run: 1 match",
        "version 1, deployed",
        "events: 4 accepted, 0 rejected",
        "alert: critical, sensor s1, [85, 91]",
        "rule deleted",
    ):
        assert line in done.stdout, done.stdout + done.stderr
    log = (tmp_path / "server.log").read_text("utf-8", errors="replace")
    assert token not in done.stdout + done.stderr + log


def test_api_quickstart_takes_several_addresses(tmp_path: Path) -> None:
    pytest.importorskip("fastapi")
    pytest.importorskip("uvicorn")
    pytest.importorskip("httpx")
    token = secrets.token_hex(16)
    with socket.create_server(("127.0.0.1", 0)) as closed:
        nobody = f"http://127.0.0.1:{closed.getsockname()[1]}"
    with _embedded_server(tmp_path, token) as url:
        urls = f"{nobody}, {url}"
        done = _run(
            "api_quickstart.py", tmp_path, PATTERNSTUDIO_URL=urls, PATTERNSTUDIO_TOKEN=token
        )
    assert done.returncode == 0, done.stdout + done.stderr
    assert f"answered by {url}" in done.stdout and "rule deleted" in done.stdout, done.stdout


def test_api_quickstart_without_a_token_says_what_to_set(tmp_path: Path) -> None:
    pytest.importorskip("httpx")
    done = _run("api_quickstart.py", tmp_path)
    assert done.returncode == 2 and "PATTERNSTUDIO_TOKEN" in done.stderr


KEY_VALUES = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(),
    st.floats(allow_nan=False, allow_infinity=False),
    st.text(),  # hypothesis makes no lone surrogates, which are not UTF-8
)


@given(
    event=st.dictionaries(st.sampled_from("abc"), KEY_VALUES),
    fields=st.lists(st.sampled_from("abc"), unique=True),
)
def test_the_shared_topic_producer_makes_the_keys_of_the_api(
    event: dict[str, Any], fields: list[str]
) -> None:
    pytest.importorskip("confluent_kafka")
    from examples import shared_topic_producer as example
    from patternstudio.api.kafka_backend import event_key

    assert example.event_key(event, fields) == event_key(event, fields)


@pytest.mark.parametrize("value", [[1], {"a": 1}, float("inf"), "\ud800"])
def test_the_shared_topic_producer_refuses_a_key_that_it_cannot_make(value: Any) -> None:
    pytest.importorskip("confluent_kafka")
    from examples import shared_topic_producer as example

    for fields in (["a"], ["a", "b"]):
        with pytest.raises(ValueError):
            example.event_key({"a": value}, fields)


def test_the_shared_topic_producer_says_how_it_is_called(tmp_path: Path) -> None:
    pytest.importorskip("confluent_kafka")
    done = _run("shared_topic_producer.py", tmp_path)
    assert done.returncode == 2 and "usage:" in done.stderr

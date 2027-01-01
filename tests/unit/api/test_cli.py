"""``python -m patternstudio.api serve``."""

from __future__ import annotations

import http.client
import json
import logging
import os
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.__main__ import (
    EXIT_FAILURE,
    EXIT_NO_EXTRA,
    EXIT_USAGE,
    SafeFormatter,
    build_backend,
    build_delivery,
    build_incidents,
    build_parser,
    build_replica,
    graceful_timeout_s,
    main,
    serve,
)
from patternstudio.api.embedded import EmbeddedBackend
from patternstudio.api.settings import Settings
from patternstudio.runtime.topic_checks import ClusterAnswer, Replication

from ..certs import TestCerts, make_test_certs
from ..envs import clean_env
from .conftest import TOKEN
from .fake_log import FakeLog
from .kafka_changes import BOX, key_file, replica
from .live_rules import threshold

# Windows has no SIGTERM to send: Ctrl+Break, which reaches the whole process group
STOP: int = getattr(signal, "CTRL_BREAK_EVENT", signal.SIGTERM)
NEW_GROUP: int = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
REPO = Path(__file__).resolve().parents[3]


def env(**extra: str) -> dict[str, str]:
    base = {"PYTHONPATH": str(REPO), "PATTERNSTUDIO_API_TOKENS": TOKEN}
    return clean_env(**(base | extra))


def request(port: int, method: str, path: str, body: Any = None) -> tuple[int, Any]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    try:
        payload = None if body is None else json.dumps(body)
        headers = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}
        conn.request(method, path, payload, headers)
        response = conn.getresponse()
        text = response.read()
        return response.status, json.loads(text) if text else None
    finally:
        conn.close()


@contextmanager
def served(tmp_path: Path, *args: str) -> Iterator[tuple[subprocess.Popen[bytes], int, Path]]:
    with socket.create_server(("127.0.0.1", 0)) as s:
        port = int(s.getsockname()[1])
    log = tmp_path / "api.log"
    with log.open("wb") as out:
        proc = subprocess.Popen(
            [sys.executable, "-m", "patternstudio.api", "serve", "--port", str(port), *args],
            stdout=out,
            stderr=subprocess.STDOUT,
            env=env(),
            cwd=tmp_path,
            creationflags=NEW_GROUP,
        )
    try:
        deadline = time.monotonic() + 30
        while True:
            assert proc.poll() is None, log.read_text(errors="replace")
            assert time.monotonic() < deadline, log.read_text(errors="replace")
            try:
                assert request(port, "GET", "/v2/health")[0] == 200
                break
            except OSError:
                time.sleep(0.05)
        yield proc, port, log
    finally:
        if proc.poll() is None:
            proc.terminate()
        proc.wait(20)


def test_cli_embedded_starts_and_serves_health(tmp_path: Path) -> None:
    db = tmp_path / "rules.db"
    with served(tmp_path, "--embedded", "--db", str(db)) as (proc, port, log):
        assert request(port, "GET", "/v2/health")[1]["status"] == "ok"
        assert request(port, "POST", "/v2/rules", threshold())[0] == 201
        # the dry-run child is spawned: it imports the main module of the server again
        body = {"rule": threshold(), "events": [{"t": 50, "timestamp": 1}]}
        status, result = request(port, "POST", "/v2/dry-run", body)
        assert status == 200 and len(result["matches"]) == 1, result
        proc.send_signal(STOP)
        assert proc.wait(20) == 0
    assert db.exists() and TOKEN not in log.read_text(errors="replace")


@pytest.mark.parametrize(
    "argv",
    [
        [],
        ["serve"],
        ["serve", "--embedded", "--bootstrap", "k:9092"],
        ["serve", "--embedded", "--port", "70000"],
        ["serve", "--bootstrap", "k:9092", "--events-topic", "=x"],
        ["serve", "--bootstrap", "k:9092", "--events-topic", "a", "--shared-events-topic", "b"],
        ["serve", "--embedded", "--tls-cert", "server.crt"],
        ["serve", "--embedded", "--tls-key", "server.key"],
    ],
)
def test_usage_errors_exit_2(argv: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as info:
        main(argv)
    assert info.value.code == EXIT_USAGE and "error" in capsys.readouterr().err


def test_bad_environment_exits_2_naming_the_variable(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("PATTERNSTUDIO_API_MAX_RULES", "many")
    with pytest.raises(SystemExit) as info:
        main(["serve", "--embedded"])
    assert info.value.code == EXIT_USAGE
    assert "PATTERNSTUDIO_API_MAX_RULES" in capsys.readouterr().err


POSITIVE = [
    "MAX_BODY_BYTES",
    "MAX_INGEST_BATCH",
    "MAX_DRYRUN_EVENTS",
    "MAX_RULE_BYTES",
    "MAX_EVENT_BYTES",
    "MAX_EVENT_STRING_LEN",
    "MAX_RULES",
    "MAX_RULE_VERSIONS",
    "MAX_CONNECTIONS",
    "KEEP_ALIVE_S",
    "ALERT_BUFFER",
]


@pytest.mark.parametrize("value", ["0", "-1"])
@pytest.mark.parametrize("name", POSITIVE)
def test_limits_below_1_are_refused_naming_the_setting(
    name: str, value: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(ValueError, match=f"^{name.lower()} must be >= 1$"):
        Settings(**{name.lower(): int(value)})
    monkeypatch.setattr("patternstudio.api.__main__.serve", lambda *_: 0)
    monkeypatch.setenv(f"PATTERNSTUDIO_API_{name}", value)
    with pytest.raises(SystemExit) as info:
        main(["serve", "--embedded"])
    assert info.value.code == EXIT_USAGE
    assert f"{name.lower()} must be >= 1" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("args", "extra"),
    [
        (["--embedded"], {"PATTERNSTUDIO_API_ALERT_BUFFER": "0"}),
        (["--embedded"], {"PATTERNSTUDIO_API_MAX_EVENT_STRING_LEN": "0"}),
        (["--bootstrap", " "], {}),
    ],
)
def test_bad_configuration_exits_2_without_a_traceback(
    args: list[str], extra: dict[str, str]
) -> None:
    out = subprocess.run(
        [sys.executable, "-m", "patternstudio.api", "serve", "--port", "0", *args],
        check=False,
        capture_output=True,
        text=True,
        env=env(**extra),
        timeout=60,
    )
    assert out.returncode == EXIT_USAGE == 2, out.stderr
    assert "error" in out.stderr
    assert "Traceback" not in out.stderr and ".py" not in out.stderr


@pytest.mark.parametrize(
    "flags",
    [
        ["--bootstrap", ""],
        ["--bootstrap", "  "],
        ["--bootstrap", "k:9092", "--events-topic", "ev=bad stream"],
        ["--bootstrap", "k:9092", "--events-topic", "ev=" + "s" * 65],
        ["--bootstrap", "k:9092", "--events-topic", "a/b"],
        ["--bootstrap", "k:9092", "--shared-events-topic", "ev=bad stream"],
        ["--bootstrap", "k:9092", "--shared-events-topic", "a/b"],
        ["--bootstrap", "k:9092", "--events-topic", "t" * 250],
        ["--bootstrap", "k:9092", "--rules-topic", ""],
        ["--bootstrap", "k:9092", "--alerts-topic", "a b"],
    ],
)
def test_bad_kafka_names_exit_2(
    flags: list[str], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr("patternstudio.api.__main__.serve", lambda *_: 0)
    with pytest.raises(SystemExit) as info:
        main(["serve", *flags])
    err = capsys.readouterr().err
    assert info.value.code == EXIT_USAGE and flags[-2] in err and "Traceback" not in err


def test_longest_valid_names_are_accepted() -> None:
    topic, stream = "t" * 249, "s" * 64
    argv = ["serve", "--bootstrap", "k:9092", "--events-topic", f"{topic}={stream}"]
    assert build_parser().parse_args(argv).events_topic == (topic, stream)


@pytest.mark.parametrize(
    ("missing", "args", "hint"),
    [
        ("confluent_kafka", ["--bootstrap", "k:9092"], "patternstudio[kafka]"),
        ("fastapi", ["--embedded"], "patternstudio[api]"),
        ("uvicorn", ["--embedded"], "patternstudio[api]"),
    ],
)
def test_cli_missing_kafka_extra_exit_3(missing: str, args: list[str], hint: str) -> None:
    code = (
        "import sys\n"
        f"sys.modules[{missing!r}] = None\n"
        "from patternstudio.api.__main__ import main\n"
        f"sys.exit(main(['serve', *{args!r}]))\n"
    )
    out = subprocess.run(
        [sys.executable, "-c", code],
        check=False,
        capture_output=True,
        text=True,
        env=env(),
        timeout=60,
    )
    assert out.returncode == EXIT_NO_EXTRA == 3 and hint in out.stderr
    assert "Traceback" not in out.stderr


@pytest.mark.parametrize(
    ("variable", "shown"),
    [("SECURITY_PROTOCOL", "security.protocol"), ("ACKS", "PATTERNSTUDIO_KAFKA_ACKS")],
)
def test_bad_kafka_options_exit_2_without_their_values(variable: str, shown: str) -> None:
    pytest.importorskip("confluent_kafka")
    out = subprocess.run(
        [sys.executable, "-m", "patternstudio.api", "serve", "--bootstrap", "127.0.0.1:1"],
        check=False,
        capture_output=True,
        text=True,
        env=env() | {f"PATTERNSTUDIO_KAFKA_{variable}": "hunter2"},
        timeout=60,
    )
    assert out.returncode == 2, out.stderr
    assert shown in out.stderr
    assert "hunter2" not in out.stderr and "Traceback" not in out.stderr


def test_a_stop_signal_ends_a_start_that_waits_for_kafka(tmp_path: Path) -> None:
    pytest.importorskip("confluent_kafka")
    log = tmp_path / "api.log"
    options = ["--port", "0", "--bootstrap", "127.0.0.1:1", "--config-topic", "cfg"]
    with log.open("wb") as out:
        proc = subprocess.Popen(
            [sys.executable, "-m", "patternstudio.api", "serve", *options],
            stdout=out,
            stderr=subprocess.STDOUT,
            env=env(PATTERNSTUDIO_API_SECRET_KEY_FILE=key_file(tmp_path)),
            cwd=tmp_path,
            creationflags=NEW_GROUP,
        )
    try:
        deadline = time.monotonic() + 60
        while "trying again" not in log.read_text(errors="replace"):  # it has asked once
            assert proc.poll() is None and time.monotonic() < deadline, log.read_text()
            time.sleep(0.05)
        proc.send_signal(STOP)
        assert proc.wait(30) == 0, log.read_text(errors="replace")
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(20)
    text = log.read_text(errors="replace")
    assert "stopped before the start was complete" in text and "cannot start" not in text


@pytest.mark.parametrize("raises", [True, False])
def test_a_signal_before_uvicorn_listens_for_it_ends_the_start(
    monkeypatch: pytest.MonkeyPatch, raises: bool
) -> None:
    """uvicorn has handlers of its own, but only from its start on. When the start fails, newer
    versions of uvicorn raise SystemExit(3); older ones, like 0.30, the lowest that pyproject.toml
    allows, return from ``run`` without having started."""
    handlers: dict[int, Any] = {}
    monkeypatch.setattr("patternstudio.api.__main__._configure_logging", lambda: None)
    monkeypatch.setattr("patternstudio.api.__main__.signal.signal", handlers.__setitem__)
    made = replica(FakeLog())
    monkeypatch.setattr("patternstudio.api.__main__.build_replica", lambda *_: made)
    monkeypatch.setattr("patternstudio.api.__main__.build_backend", lambda *_: EmbeddedBackend())

    def run(server: Any) -> None:
        handlers[signal.SIGINT](signal.SIGINT, None)
        assert made.cancelled
        if raises:
            raise SystemExit(3)  # as uvicorn does when the start fails

    monkeypatch.setattr("patternstudio.api.server.ApiServer.run", run)
    args = build_parser().parse_args(["serve", *REPLICATED])
    assert serve(args, Settings(tokens=("t" * 32,))) == 0


def test_unusable_database_exits_1_without_its_path(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    out = subprocess.run(
        [sys.executable, "-m", "patternstudio.api", "serve", "--embedded"]
        + ["--db", str(tmp_path / "secretdir" / "x.db")],
        check=False,
        capture_output=True,
        text=True,
        env=env(),
        timeout=60,
    )
    assert out.returncode == EXIT_FAILURE
    assert "database" in out.stderr and "secretdir" not in out.stderr


def test_kafka_flags_reach_the_backend(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}

    class Spy:
        def __init__(self, bootstrap: str, **kw: Any) -> None:
            seen.update(kw, bootstrap=bootstrap)

    monkeypatch.setattr("patternstudio.api.kafka_backend.KafkaBackend", Spy)
    argv = ["serve", "--bootstrap", "k:9092", "--events-topic", "ev=alarms"]
    argv += ["--rules-topic", "ru", "--alerts-topic", "al"]
    args = build_parser().parse_args(argv)
    build_backend(args, Settings(event_key_fields=("k",), alert_buffer=7, ingest_timeout_s=30))
    assert (seen["bootstrap"], seen["events_topic"], seen["stream"]) == ("k:9092", "ev", "alarms")
    assert (seen["rules_topic"], seen["alerts_topic"]) == ("ru", "al")
    assert (seen["event_key_fields"], seen["alert_buffer"]) == (("k",), 7)
    assert (seen["ingest_timeout_s"], seen["max_late_requests"]) == (30, 64)
    args = build_parser().parse_args(["serve", "--bootstrap", "k:9092"])
    build_backend(args, Settings())
    assert (seen["events_topic"], seen["stream"]) == ("patternstudio.events", "default")
    assert seen["shared"] is False
    assert build_backend(build_parser().parse_args(["serve", "--embedded"]), Settings()) is None


@pytest.mark.parametrize(("given", "stream"), [("all", "default"), ("all=alarms", "alarms")])
def test_a_shared_events_topic_reaches_the_backend_and_the_replica(
    given: str, stream: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: dict[str, dict[str, Any]] = {}
    for name, where in (
        ("backend", "patternstudio.api.kafka_backend.KafkaBackend"),
        ("replica", "patternstudio.api.replica.connect"),
    ):
        monkeypatch.setattr(where, lambda _, name=name, **kw: seen.update({name: kw}))
    args = build_parser().parse_args(["serve", *REPLICATED, "--shared-events-topic", given])
    build_backend(args, Settings())
    build_replica(args, Settings(secret_key_file=key_file(tmp_path)))
    backend, replicated = seen["backend"], seen["replica"]
    assert (backend["events_topic"], backend["stream"], backend["shared"]) == ("all", stream, True)
    assert (replicated["events_topic"], replicated["default_stream"]) == ("all", stream)
    assert replicated["shared"] is True


REPLICATED = ["--bootstrap", "k:9092", "--config-topic", "cfg"]


@pytest.mark.parametrize(
    ("args", "extra", "shown"),
    [
        (["--embedded", "--config-topic", "cfg"], {}, "needs --bootstrap"),
        ([*REPLICATED, "--db", "rules.db"], {}, "--db"),
        ([*REPLICATED, "--db", ":memory:"], {}, "--db"),
        (REPLICATED, {"PATTERNSTUDIO_API_DB": "rules.db"}, "PATTERNSTUDIO_API_DB"),
        (["--bootstrap", "k:9092", "--config-topic", "a b"], {}, "a topic must match"),
        ([*REPLICATED, "--webhooks-topic", "a b"], {}, "a topic must match"),
        ([*REPLICATED, "--rules-topic", "cfg"], {}, "--rules-topic name the same topic"),
        ([*REPLICATED, "--events-topic", "cfg=s"], {}, "--events-topic name the same topic"),
        ([*REPLICATED, "--shared-events-topic", "cfg"], {}, "--shared-events-topic name the same"),
        ([*REPLICATED, "--webhooks-topic", "cfg"], {}, "--webhooks-topic name the same topic"),
        ([*REPLICATED, "--webhooks-topic", "ru", "--rules-topic", "ru"], {}, "--webhooks-topic"),
        ([*REPLICATED, "--webhooks-topic", "patternstudio.alerts"], {}, "--webhooks-topic"),
    ],
)
def test_a_config_topic_that_does_not_fit_exits_2(
    args: list[str],
    extra: dict[str, str],
    shown: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr("patternstudio.api.__main__.serve", lambda *_: 0)
    monkeypatch.delenv("PATTERNSTUDIO_API_DB", raising=False)
    for name, value in extra.items():
        monkeypatch.setenv(name, value)
    with pytest.raises(SystemExit) as info:
        main(["serve", *args])
    assert info.value.code == EXIT_USAGE and shown in capsys.readouterr().err


@pytest.mark.parametrize("db", [None, "", ":memory:"])
def test_a_config_topic_without_a_database_is_accepted(
    db: str | None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[Any] = []
    monkeypatch.setenv("PATTERNSTUDIO_API_SECRET_KEY_FILE", key_file(tmp_path))
    monkeypatch.setattr("patternstudio.api.__main__.serve", lambda args, _: seen.append(args) or 0)
    monkeypatch.delenv("PATTERNSTUDIO_API_DB", raising=False)
    if db is not None:
        monkeypatch.setenv("PATTERNSTUDIO_API_DB", db)
    assert main(["serve", *REPLICATED]) == 0
    assert (seen[0].config_topic, seen[0].webhooks_topic) == ("cfg", "patternstudio.webhooks")


def test_config_flags_reach_the_replica(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}

    def connect(bootstrap: str, **kw: Any) -> str:
        seen.update(kw, bootstrap=bootstrap)
        return "made"

    monkeypatch.setattr("patternstudio.api.replica.connect", connect)
    argv = ["serve", *REPLICATED, "--events-topic", "ev=alarms", "--rules-topic", "ru"]
    settings = Settings(
        event_key_fields=("k",),
        max_rule_versions=7,
        rule_lock_timeout_s=3,
        secret_key_file=key_file(tmp_path),
    )
    assert build_replica(build_parser().parse_args(argv), settings) == "made"
    names = ("bootstrap", "config_topic", "rules_topic", "events_topic", "default_stream")
    assert [seen[n] for n in names] == ["k:9092", "cfg", "ru", "ev", "alarms"]
    assert seen["shared"] is False
    assert (seen["event_key_fields"], seen["max_versions"], seen["timeout_s"]) == (("k",), 7, 3)
    assert build_replica(build_parser().parse_args(["serve", "--embedded"]), settings) is None


def test_webhooks_are_delivered_with_a_config_topic(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = Settings(
        allow_private_webhooks=True,
        webhook_use_env_proxy=True,
        secret_key_file=key_file(tmp_path),
    )
    parser = build_parser()
    args = parser.parse_args(["serve", *REPLICATED, "--webhooks-topic", "wh"])
    replica = build_replica(args, settings)
    backend = build_backend(args, settings, replica)
    seen: list[Any] = []

    def made(*given: Any, **kw: Any) -> str:
        seen.extend([given, kw])
        return "made"

    monkeypatch.setattr("patternstudio.api.webhook_delivery.WebhookDelivery", made)
    assert replica is not None and backend is not None
    assert build_delivery(args, settings, replica, backend) == "made"
    assert seen[0] == ("k:9092", "wh", backend.alerts(), replica.state)
    assert (seen[1]["allow_private"], seen[1]["use_env_proxy"]) == (True, True)
    args = parser.parse_args(["serve", "--bootstrap", "k:9092"])
    assert build_delivery(args, settings, None, backend) is None


@pytest.mark.parametrize(
    ("settings", "warning"),
    [
        (Settings(auth_disabled=True, tokens=("t" * 32,)), "every route is open"),
        (
            Settings(tokens=("a:read:" + "t" * 32, "b:read:short-token")),
            "shorter than 16 characters",
        ),
        (Settings(), "every request but health gets 401"),
        (Settings(tokens=("t" * 32,)), "a name and scopes"),  # D4: a token as in 2.1
        (Settings(tokens=("a:read:" + "t" * 32,)), None),
    ],
)
def test_weak_authentication_is_logged(
    settings: Settings,
    warning: str | None,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr("patternstudio.api.server.ApiServer.run", lambda self: None)
    monkeypatch.setattr("patternstudio.api.__main__._configure_logging", lambda: None)
    monkeypatch.setattr("patternstudio.api.__main__.signal.signal", lambda *_: None)
    serve(build_parser().parse_args(["serve", "--embedded"]), settings)
    messages = [r.getMessage() for r in caplog.records if "--db" not in r.getMessage()]
    assert "short-token" not in caplog.text
    if warning is None:
        assert messages == []
    else:
        assert len(messages) == 1 and warning in messages[0]


def test_the_log_names_the_user_of_kafka_and_not_its_password(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def refuse(*_: Any) -> None:
        raise ValueError("enough")

    monkeypatch.setenv("PATTERNSTUDIO_KAFKA_SASL_USERNAME", "api")
    monkeypatch.setenv("PATTERNSTUDIO_KAFKA_SASL_PASSWORD", "hunter2")
    monkeypatch.setenv("PATTERNSTUDIO_API_SECRET_KEY_FILE", key_file(tmp_path))
    monkeypatch.setattr("patternstudio.api.__main__._configure_logging", lambda: None)
    monkeypatch.setattr("patternstudio.api.__main__.build_replica", refuse)
    with caplog.at_level("INFO"):
        assert main(["serve", *REPLICATED]) == 2
    assert "connecting to Kafka at k:9092 as the user 'api'" in caplog.text
    assert "hunter2" not in caplog.text


def test_graceful_timeout_outlasts_a_dry_run_and_an_ingestion() -> None:
    assert graceful_timeout_s(Settings()) == 15
    assert graceful_timeout_s(Settings(dryrun_timeout_s=30.5)) == 36
    assert graceful_timeout_s(Settings(ingest_timeout_s=30)) == 35


@pytest.mark.parametrize("step", ["start", "stop"])
def test_a_failing_backend_logs_neither_traceback_nor_error_text(step: str) -> None:
    code = (
        "import sys, threading, time\n"
        "import patternstudio.api.__main__ as m\n"
        "from patternstudio.api.embedded import EmbeddedBackend\n"
        "from patternstudio.api.server import ApiServer\n"
        "from patternstudio.api.settings import Settings\n"
        "def fail(self): raise RuntimeError('broker-7:9092 password=hunter2')\n"
        f"setattr(EmbeddedBackend, {step!r}, fail)\n"
        "run = ApiServer.run\n"
        "def run_briefly(self):\n"
        "    def leave():\n"
        "        while not self.started: time.sleep(0.01)\n"
        "        self.should_exit = True\n"
        "    threading.Thread(target=leave, daemon=True).start()\n"
        "    run(self)\n"
        "ApiServer.run = run_briefly\n"
        "args = m.build_parser().parse_args(['serve', '--embedded', '--port', '0'])\n"
        "sys.exit(m.serve(args, Settings(tokens=('t',))))\n"
    )
    out = subprocess.run(
        [sys.executable, "-c", code],
        check=False,
        capture_output=True,
        text=True,
        env=env(),
        timeout=60,
    )
    text = out.stdout + out.stderr
    if step == "start":
        assert out.returncode == EXIT_FAILURE == 1, text
    assert f"backend {step} failed: RuntimeError" in text
    for leak in ("hunter2", "broker-7", "Traceback", ".py", "site-packages"):
        assert leak not in text, text


def test_a_traceback_in_the_message_itself_is_dropped() -> None:
    message = "oops\n  + Exception Group Traceback (most recent call last):\n  File C:/x.py"
    record = logging.LogRecord("uvicorn.error", logging.ERROR, __file__, 1, "%s", (message,), None)
    line = SafeFormatter().format(record)
    assert "x.py" not in line and "Traceback" not in line and "traceback omitted" in line


def test_log_lines_hold_the_error_type_but_no_traceback() -> None:
    try:
        raise ValueError("body: 4111-1111")
    except ValueError:
        info = sys.exc_info()
    record = logging.LogRecord(
        "uvicorn.error", logging.ERROR, __file__, 1, "Exception in ASGI application\n", (), info
    )
    logging.Formatter().format(record)  # another handler has cached the traceback
    record.stack_info = "Stack (most recent call last): secret"
    line = SafeFormatter().format(record)
    assert "Exception in ASGI application" in line and "[ValueError]" in line
    assert "4111" not in line and "Traceback" not in line and "secret" not in line
    assert "\n" not in line
    assert record.exc_text is not None  # the record itself is left alone


# ------------------------------------------------------------ topics and a lost broker
def _served_metrics(
    monkeypatch: pytest.MonkeyPatch, describe: Any, argv: list[str], done: Callable[[], bool]
) -> tuple[str, list[Any]]:
    """What ``GET /v2/metrics`` says once ``done()``, and which clusters were asked."""
    asked: list[Any] = []
    shown: list[str] = []

    def ask_cluster(bootstrap: str, config: Any, timeout_s: float) -> Any:
        asked.append((bootstrap, dict(config)))
        return describe

    def run(server: Any) -> None:
        deadline = time.monotonic() + 30
        while not done():
            assert time.monotonic() < deadline
            time.sleep(0.01)
        client = TestClient(server.config.app)  # without its lifespan: no broker is needed
        shown.append(client.get("/v2/metrics").text)
        server.started = True

    monkeypatch.setattr("patternstudio.runtime.topic_checks.ask_cluster", ask_cluster)
    monkeypatch.setattr("patternstudio.api.server.ApiServer.run", run)
    monkeypatch.setattr("patternstudio.api.__main__._configure_logging", lambda: None)
    monkeypatch.setattr("patternstudio.api.__main__.signal.signal", lambda *_: None)
    monkeypatch.setattr("patternstudio.api.__main__.secret_box", lambda _: BOX)
    settings = Settings(auth_disabled=True)
    assert serve(build_parser().parse_args(["serve", *argv]), settings) == 0
    return shown[0], asked


def _check_ended() -> bool:
    return not any(t.name == "durability" for t in threading.enumerate())


def test_topics_that_do_not_survive_a_lost_broker_are_in_the_metrics(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    pytest.importorskip("confluent_kafka")
    topics: list[list[str]] = []

    def describe(names: Any) -> ClusterAnswer:
        topics.append(list(names))
        strong = {name: Replication(3, 2) for name in names}
        return ClusterAnswer(3, strong | {"al": Replication(1, 1)})

    argv = [*REPLICATED, "--shared-events-topic", "ev", "--rules-topic", "ru"]
    argv += ["--alerts-topic", "al"]
    text, asked = _served_metrics(monkeypatch, describe, argv, _check_ended)
    assert "patternstudio_topics_not_durable 1\n" in text
    assert topics == [["ev", "ru", "al", "cfg", "patternstudio.webhooks"]]
    assert asked == [("k:9092", {})]
    warnings = [r.getMessage() for r in caplog.records if "min.insync.replicas" in r.getMessage()]
    assert len(warnings) == 1 and "'al' (replicas 1, min.insync.replicas 1)" in warnings[0]


def test_no_answer_about_the_topics_does_not_stop_the_api(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    pytest.importorskip("confluent_kafka")

    def describe(names: Any) -> ClusterAnswer:
        raise RuntimeError("no broker")

    argv = ["--bootstrap", "k:9092", "--events-topic", "ev"]
    text, _ = _served_metrics(monkeypatch, describe, argv, _check_ended)
    assert "topics_not_durable" not in text
    [warning] = [r.getMessage() for r in caplog.records if "no broker" in r.getMessage()]
    assert "'ev'" in warning and "'patternstudio.rules'" in warning


def test_the_api_does_not_wait_for_the_answer(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("confluent_kafka")
    asked, release = threading.Event(), threading.Event()

    def describe(names: Any) -> ClusterAnswer:
        asked.set()
        assert release.wait(30)
        return ClusterAnswer(1, {})

    try:
        text, _ = _served_metrics(monkeypatch, describe, ["--bootstrap", "k:9092"], asked.is_set)
        assert "topics_not_durable" not in text
    finally:
        release.set()


def test_the_embedded_api_asks_no_cluster(monkeypatch: pytest.MonkeyPatch) -> None:
    text, asked = _served_metrics(monkeypatch, None, ["--embedded"], lambda: True)
    assert asked == [] and "topics_not_durable" not in text


# ------------------------------------------------------------------------------------- TLS
@pytest.fixture(scope="module")
def certs(tmp_path_factory: pytest.TempPathFactory) -> TestCerts:
    return make_test_certs(tmp_path_factory.mktemp("certs"), ["127.0.0.1"])


@pytest.fixture
def no_logging_setup(monkeypatch: pytest.MonkeyPatch) -> None:
    """``serve`` in this process: its handlers would stay on the root logger for later tests."""
    monkeypatch.setattr("patternstudio.api.__main__._configure_logging", lambda: None)


@pytest.fixture(scope="module")
def other_certs(tmp_path_factory: pytest.TempPathFactory) -> TestCerts:
    return make_test_certs(tmp_path_factory.mktemp("other"), ["127.0.0.1"])


def _key_lines(key: Path) -> list[str]:
    return [line for line in key.read_text().splitlines() if line and "-----" not in line]


@pytest.mark.parametrize(
    "cert, key, named, why",
    [
        ("missing", "key", "missing", "cannot be read"),
        ("cert", "missing", "missing", "cannot be read"),
        ("key", "key", "key", "no certificate"),
        ("cert", "cert", "cert", "no private key"),
        ("cert", "other_key", "other_key", "does not match"),
        ("cert", "rsa_key", "rsa_key", "does not match"),  # a good key of another type
    ],
)
@pytest.mark.usefixtures("no_logging_setup")
def test_tls_files_that_cannot_serve_exit_1_naming_the_file(
    certs: TestCerts,
    other_certs: TestCerts,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    cert: str,
    key: str,
    named: str,
    why: str,
) -> None:
    rsa_key = tmp_path / "rsa.key"
    openssl = shutil.which("openssl")
    assert openssl is not None  # make_test_certs had it
    subprocess.run(
        [openssl, "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048",
         "-out", str(rsa_key)],
        check=True, capture_output=True, timeout=60, stdin=subprocess.DEVNULL,
    )  # fmt: skip
    files = {
        "rsa_key": rsa_key,
        "cert": certs.cert,
        "key": certs.key,
        "other_key": other_certs.key,
        "missing": tmp_path / "missing.pem",
    }
    code = main(
        ["serve", "--embedded", "--tls-cert", str(files[cert]), "--tls-key", str(files[key])]
    )
    err = capsys.readouterr().err
    assert code == EXIT_FAILURE, err
    assert str(files[named]) in err and why in err, err
    for line in _key_lines(certs.key) + _key_lines(other_certs.key) + _key_lines(rsa_key):
        assert line not in err


@pytest.mark.usefixtures("no_logging_setup")
def test_an_encrypted_key_is_refused_without_asking_for_its_password(
    certs: TestCerts, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    openssl = shutil.which("openssl")
    assert openssl is not None  # make_test_certs had it
    locked = tmp_path / "locked.key"
    subprocess.run(
        [openssl, "pkey", "-in", str(certs.key), "-aes256", "-passout", "pass:secret-word",
         "-out", str(locked)],
        check=True, capture_output=True, timeout=60, stdin=subprocess.DEVNULL,
    )  # fmt: skip
    code = main(["serve", "--embedded", "--tls-cert", str(certs.cert), "--tls-key", str(locked)])
    err = capsys.readouterr().err
    assert code == EXIT_FAILURE and str(locked) in err and "password" in err, err


def test_a_key_that_everyone_can_read_is_warned_about(
    certs: TestCerts,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from patternstudio.api import server

    key = tmp_path / "open.key"
    shutil.copyfile(certs.key, key)
    key.chmod(0o644)  # on Windows only the read-only bit changes, and every file looks open
    monkeypatch.setattr(server, "POSIX", True)
    caplog.set_level(logging.WARNING, "patternstudio.api")
    server.tls_context(certs.cert, key)
    [warning] = [r.getMessage() for r in caplog.records if str(key) in r.getMessage()]
    assert "every user" in warning
    if os.name == "posix":
        caplog.clear()
        key.chmod(0o600)
        server.tls_context(certs.cert, key)
        assert not [r for r in caplog.records if str(key) in r.getMessage()]


def test_a_key_the_user_cannot_read_names_the_user_the_owner_and_the_mode(
    certs: TestCerts, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """As deploy/ha/check-node.sh does for the broker: who runs the API, and whose the file is."""
    import pathlib

    from patternstudio.api import server

    key = tmp_path / "node.key"
    shutil.copyfile(certs.key, key)
    opened = pathlib.Path.open

    def refused(self: Path, *args: Any, **kwargs: Any) -> Any:
        if self == key:
            raise PermissionError(13, "Permission denied", str(self))
        return opened(self, *args, **kwargs)

    monkeypatch.setattr(pathlib.Path, "open", refused)
    monkeypatch.setattr(server, "POSIX", True)
    monkeypatch.setattr(os, "geteuid", lambda: 4242, raising=False)
    with pytest.raises(server.TlsFileError) as caught:
        server.tls_context(certs.cert, key)
    text = str(caught.value)
    mode = oct(key.stat().st_mode & 0o777)[2:]
    assert str(key) in text and "Permission denied" in text
    assert "user 4242" in text and f"user {key.stat().st_uid}, mode {mode}" in text, text
    assert "chown 4242" in text


def test_tls_is_at_least_1_2(certs: TestCerts) -> None:
    from patternstudio.api.server import tls_context

    context = tls_context(certs.cert, certs.key)
    assert context.minimum_version >= ssl.TLSVersion.TLSv1_2
    assert context.verify_mode == ssl.CERT_NONE  # clients have tokens, not certificates


def test_cli_serves_https_with_tls(certs: TestCerts, tmp_path: Path) -> None:
    with socket.create_server(("127.0.0.1", 0)) as s:
        port = int(s.getsockname()[1])
    log = tmp_path / "api.log"
    args = ["--embedded", "--tls-cert", str(certs.cert), "--tls-key", str(certs.key)]
    with log.open("wb") as out:
        proc = subprocess.Popen(
            [sys.executable, "-m", "patternstudio.api", "serve", "--port", str(port), *args],
            stdout=out,
            stderr=subprocess.STDOUT,
            env=env(),
            cwd=tmp_path,
            creationflags=NEW_GROUP,
        )
    context = ssl.create_default_context(cafile=str(certs.ca))
    try:
        deadline = time.monotonic() + 30
        while True:
            assert proc.poll() is None, log.read_text(errors="replace")
            assert time.monotonic() < deadline, log.read_text(errors="replace")
            conn = http.client.HTTPSConnection("127.0.0.1", port, timeout=10, context=context)
            try:
                conn.request("GET", "/v2/ready")
                assert conn.getresponse().status == 200
                break
            except OSError:
                time.sleep(0.05)
            finally:
                conn.close()
        with pytest.raises(http.client.RemoteDisconnected):  # plain HTTP is not answered
            request(port, "GET", "/v2/health")
        proc.send_signal(STOP)
        assert proc.wait(20) == 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(20)
    text = log.read_text(errors="replace")
    assert f"https://127.0.0.1:{port}" in text
    assert not any(line in text for line in _key_lines(certs.key))


def test_the_dead_letter_topic_gives_a_reader_of_the_overflows() -> None:
    parser = build_parser()
    assert build_incidents(parser.parse_args(["serve", "--bootstrap", "k:9092"])) is None
    reader = build_incidents(
        parser.parse_args(["serve", "--bootstrap", "k:9092", "--dead-letter-topic", "dl"])
    )
    assert reader is not None and reader.topic == "dl"
    with pytest.raises(ValueError, match="needs --bootstrap"):
        build_incidents(parser.parse_args(["serve", "--embedded", "--dead-letter-topic", "dl"]))

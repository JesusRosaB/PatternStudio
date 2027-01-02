"""``serve`` refuses plain HTTP beyond loopback (R15): the option matrix."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from patternstudio.api.__main__ import EXIT_USAGE, main
from patternstudio.api.tls import is_loopback

CERT_AND_KEY = ["--tls-cert", "server.crt", "--tls-key", "server.key"]


def _run(
    argv: list[str], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> tuple[int, str]:
    """``main`` with ``serve`` replaced: the exit code and what was written to stderr."""
    monkeypatch.setattr("patternstudio.api.__main__.serve", lambda *_: 0)
    try:
        code = main(argv)
    except SystemExit as exc:
        code = int(exc.code or 0)
    return code, capsys.readouterr().err


@pytest.mark.parametrize(
    "host, opts, code",
    [
        ("127.0.0.1", [], 0),
        ("::1", [], 0),
        ("localhost", [], 0),
        ("0.0.0.0", [], 2),
        ("::", [], 2),
        ("192.0.2.10", [], 2),
        ("0.0.0.0", ["--insecure-http"], 0),
        ("0.0.0.0", ["--tls-self-signed"], 0),
        ("0.0.0.0", CERT_AND_KEY, 0),
        ("0.0.0.0", ["--tls-self-signed", *CERT_AND_KEY], 2),
        ("0.0.0.0", ["--insecure-http", "--tls-self-signed"], 2),
    ],
)
def test_option_matrix(
    host: str,
    opts: list[str],
    code: int,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    argv = ["serve", "--embedded", "--db", str(tmp_path / "rules.db"), "--host", host, *opts]
    exit_code, stderr = _run(argv, monkeypatch, capsys)
    assert exit_code == code and (code == 0 or "--insecure-http" in stderr), stderr


@pytest.mark.parametrize(
    "opts, said",
    [
        (["--insecure-http", *CERT_AND_KEY], "--tls-cert"),
        (["--tls-dir", "certs"], "--tls-dir needs --tls-self-signed"),
        (["--tls-name", "api.example"], "--tls-name needs --tls-self-signed"),
    ],
)
def test_options_that_do_not_go_together_exit_2(
    opts: list[str],
    said: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    argv = ["serve", "--embedded", "--db", str(tmp_path / "rules.db"), *opts]
    code, stderr = _run(argv, monkeypatch, capsys)
    assert code == EXIT_USAGE and said in stderr, stderr


@pytest.mark.parametrize(
    "host, opts, code",
    [
        ("127.0.0.1", [], 0),
        ("0.0.0.0", ["--tls-self-signed"], 2),
        ("0.0.0.0", ["--insecure-http"], 2),
    ],
)
def test_without_tokens_the_api_listens_only_on_loopback(
    host: str,
    opts: list[str],
    code: int,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """PATTERNSTUDIO_API_AUTH_DISABLED opens every route: not to the network, even over HTTPS."""
    monkeypatch.setenv("PATTERNSTUDIO_API_AUTH_DISABLED", "true")
    argv = ["serve", "--embedded", "--db", str(tmp_path / "rules.db"), "--host", host, *opts]
    exit_code, stderr = _run(argv, monkeypatch, capsys)
    assert exit_code == code and (code == 0 or "PATTERNSTUDIO_API_AUTH_DISABLED" in stderr), stderr


def test_a_self_signed_certificate_needs_a_place(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Without --db (rules in memory) and without --tls-dir there is no directory to keep it in."""
    monkeypatch.delenv("PATTERNSTUDIO_API_DB", raising=False)
    code, stderr = _run(
        ["serve", "--embedded", "--host", "0.0.0.0", "--tls-self-signed"], monkeypatch, capsys
    )
    assert code == EXIT_USAGE and "--tls-dir" in stderr, stderr


def test_the_directory_is_next_to_the_database_unless_given(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[Path] = []

    def serve(args: Any, settings: Any) -> int:
        seen.append(args.tls_dir)
        return 0

    monkeypatch.setattr("patternstudio.api.__main__.serve", serve)
    db = tmp_path / "data" / "rules.db"
    assert main(["serve", "--embedded", "--db", str(db), "--tls-self-signed"]) == 0
    other = tmp_path / "certs"
    argv = ["serve", "--embedded", "--db", str(db), "--tls-self-signed", "--tls-dir", str(other)]
    assert main(argv) == 0
    assert seen == [db.parent, other]


@pytest.mark.parametrize(
    "host, loopback",
    [
        ("127.0.0.1", True),
        ("127.8.9.10", True),
        ("::1", True),
        ("[::1]", True),
        ("localhost", True),
        ("0.0.0.0", False),
        ("::", False),
        ("", False),
        ("192.0.2.10", False),
        ("2001:db8::1", False),
    ],
)
def test_is_loopback(host: str, loopback: bool) -> None:
    assert is_loopback(host) is loopback


def test_a_name_is_loopback_only_if_every_address_is(monkeypatch: pytest.MonkeyPatch) -> None:
    import socket

    answers = {
        "mixed.example": ["127.0.0.1", "192.0.2.10"],
        "local.example": ["127.0.0.1", "::1"],
    }

    def getaddrinfo(host: str, *_: object, **__: object) -> list[tuple[object, ...]]:
        if host not in answers:
            raise socket.gaierror(socket.EAI_NONAME, "unknown")
        return [(0, 0, 0, "", (address, 0)) for address in answers[host]]

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    assert is_loopback("local.example")
    assert not is_loopback("mixed.example")
    assert not is_loopback("unknown.example")  # unknown: not loopback, so TLS is asked for


def _dockerfile_json(prefix: str) -> list[str]:
    """The JSON array of the instruction that starts with ``prefix`` in Dockerfile.api."""
    import json

    text = (Path(__file__).resolve().parents[3] / "Dockerfile.api").read_text(encoding="utf-8")
    joined = text.replace("\\\n", " ")  # continuation lines
    [line] = [line for line in joined.splitlines() if line.startswith(prefix)]
    value: list[str] = json.loads(line[line.index("[") :])
    return value


def test_the_image_serves_https_and_its_health_check_tries_https_first(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    command = _dockerfile_json("CMD ")
    assert command[0] == "serve" and "--tls-self-signed" in command
    assert "--host=0.0.0.0" in command and "--tls-dir=/data" in command
    code, stderr = _run(command, monkeypatch, capsys)  # the arguments are valid
    assert code == 0, stderr
    check = _dockerfile_json("HEALTHCHECK ")
    script = check[check.index("-c") + 1]
    assert 0 <= script.index("'https'") < script.index("'http'"), script
    compile(script, "healthcheck", "exec")

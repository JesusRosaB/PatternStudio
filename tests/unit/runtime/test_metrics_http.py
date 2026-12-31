"""The metrics endpoint of a worker with a token and TLS (R20)."""

from __future__ import annotations

import json
import socket
import ssl
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from patternstudio.runtime.__main__ import EXIT_USAGE, build_parser, metrics_access
from patternstudio.runtime.metrics_http import MetricsServer
from tests.unit.certs import TestCerts, make_test_certs

TOKEN = "s3cret-token"


def _code(host: str, opts: list[str]) -> int:
    args = build_parser().parse_args(
        [
            "worker",
            "--bootstrap",
            "b:1",
            "--state-dir",
            "s",
            "--metrics-port",
            "0",
            "--metrics-host",
            host,
            *opts,
        ]
    )
    try:
        metrics_access(args)
    except ValueError:
        return EXIT_USAGE
    return 0


@pytest.fixture
def token_file(tmp_path: Path) -> Path:
    path = tmp_path / "metrics.token"
    path.write_text(TOKEN + "\n", encoding="utf-8")
    return path


@pytest.mark.parametrize(
    "host, opts, code",
    [
        ("127.0.0.1", [], 0),
        ("localhost", [], 0),
        ("::1", [], 0),
        ("0.0.0.0", [], 2),
        ("192.168.1.11", [], 2),
        ("0.0.0.0", ["--metrics-token-file", "TOKEN"], 0),
        ("0.0.0.0", ["--metrics-insecure"], 0),
    ],
)
def test_metrics_bind_matrix(host: str, opts: list[str], code: int, token_file: Path) -> None:
    """Loopback needs nothing; any other address a token, unless the operator says it is insecure."""
    opts = [str(token_file) if o == "TOKEN" else o for o in opts]
    assert _code(host, opts) == code


@pytest.mark.parametrize("content", ["", "  \n", "two words\n"])
def test_a_token_file_without_one_token_is_refused(tmp_path: Path, content: str) -> None:
    path = tmp_path / "token"
    path.write_text(content, encoding="utf-8")
    assert _code("0.0.0.0", ["--metrics-token-file", str(path)]) == EXIT_USAGE
    assert _code("0.0.0.0", ["--metrics-token-file", str(tmp_path / "missing")]) == EXIT_USAGE


def test_a_certificate_needs_its_key(certs: TestCerts) -> None:
    assert _code("127.0.0.1", ["--metrics-tls-cert", str(certs.cert)]) == EXIT_USAGE
    assert _code("127.0.0.1", ["--metrics-tls-key", str(certs.key)]) == EXIT_USAGE
    both = ["--metrics-tls-cert", str(certs.cert), "--metrics-tls-key", str(certs.key)]
    assert _code("127.0.0.1", both) == 0
    wrong = ["--metrics-tls-cert", str(certs.key), "--metrics-tls-key", str(certs.key)]
    with pytest.raises(ValueError, match="metrics"):
        metrics_access(
            build_parser().parse_args(
                ["worker", "--bootstrap", "b:1", "--state-dir", "s", "--metrics-port", "0", *wrong]
            )
        )


def _ask(
    url: str, token: str | None = None, context: ssl.SSLContext | None = None
) -> tuple[int, str]:
    request = urllib.request.Request(url)
    if token is not None:
        request.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(request, timeout=10, context=context) as answer:
            return int(answer.status), answer.read().decode()
    except urllib.error.HTTPError as exc:
        with exc:
            return exc.code, exc.read().decode()


@pytest.fixture
def server() -> Iterator[MetricsServer]:
    state = ["events: no progress: t[0] cannot be read (for 70 s)"]
    started = MetricsServer(
        lambda: "patternstudio_up 1\n", "127.0.0.1", 0, health=lambda: state[0], token=TOKEN
    )
    started.start()
    yield started
    started.stop()


def test_metrics_need_the_token(server: MetricsServer) -> None:
    url = f"http://127.0.0.1:{server.port}/metrics"
    no_header, wrong, right = (_ask(url, token)[0] for token in (None, "nope", TOKEN))
    assert (no_header, wrong, right) == (401, 401, 200)
    assert _ask(url, TOKEN)[1] == "patternstudio_up 1\n"
    assert "patternstudio_up" not in _ask(url, "nope")[1]
    assert _ask(f"http://127.0.0.1:{server.port}/", None)[0] == 401
    basic = urllib.request.Request(url, headers={"Authorization": f"Basic {TOKEN}"})
    with pytest.raises(urllib.error.HTTPError) as caught:
        urllib.request.urlopen(basic, timeout=10)
    assert caught.value.code == 401 and caught.value.headers["WWW-Authenticate"] == "Bearer"
    caught.value.close()


def test_healthz_reasons_need_the_token(server: MetricsServer) -> None:
    url = f"http://127.0.0.1:{server.port}/healthz"
    status_code_without, text_without = _ask(url)
    status_code_with, text_with = _ask(url, TOKEN)
    body_without, body_with = json.loads(text_without), json.loads(text_with)
    assert set(body_without) == {"status"} and status_code_without == status_code_with
    assert "reasons" in body_with
    assert body_with == {
        "status": "unhealthy",
        "reasons": ["events: no progress: t[0] cannot be read (for 70 s)"],
    }
    assert status_code_with == 503 and body_without == {"status": "unhealthy"}
    assert set(json.loads(_ask(url, "nope")[1])) == {"status"}


@pytest.mark.parametrize(
    "state, code, body",
    [
        ("ok", 200, {"status": "ok", "reasons": []}),
        ("starting", 503, {"status": "starting", "reasons": []}),
        ("no progress for 70 s", 503, {"status": "unhealthy", "reasons": ["no progress for 70 s"]}),
    ],
)
def test_healthz_without_a_token_configured(state: str, code: int, body: dict[str, Any]) -> None:
    """On loopback without a token, everyone may see the reasons."""
    server = MetricsServer(lambda: "", "127.0.0.1", 0, health=lambda: state)
    server.start()
    try:
        answer = _ask(f"http://127.0.0.1:{server.port}/healthz")
        assert (answer[0], json.loads(answer[1])) == (code, body)
    finally:
        server.stop()


@pytest.fixture(scope="module")
def certs(tmp_path_factory: pytest.TempPathFactory) -> TestCerts:
    return make_test_certs(tmp_path_factory.mktemp("certs"), ["127.0.0.1"])


def test_metrics_over_tls(certs: TestCerts) -> None:
    args = build_parser().parse_args(
        ["worker", "--bootstrap", "b:1", "--state-dir", "s", "--metrics-port", "0",
         "--metrics-tls-cert", str(certs.cert), "--metrics-tls-key", str(certs.key)]
    )  # fmt: skip
    token, tls = metrics_access(args)
    assert token is None and tls is not None
    assert tls.minimum_version >= ssl.TLSVersion.TLSv1_2
    server = MetricsServer(lambda: "x 1\n", "127.0.0.1", 0, tls=tls)
    server.start()
    try:
        trusted = ssl.create_default_context(cafile=str(certs.ca))
        assert _ask(f"https://127.0.0.1:{server.port}/metrics", context=trusted) == (200, "x 1\n")
        # plain HTTP gets no metrics
        with pytest.raises((urllib.error.URLError, ConnectionError, OSError)):
            urllib.request.urlopen(f"http://127.0.0.1:{server.port}/metrics", timeout=10)
        # a client that never ends its handshake does not keep others waiting
        with socket.create_connection(("127.0.0.1", server.port), timeout=10):
            started = time.monotonic()
            answer = _ask(f"https://127.0.0.1:{server.port}/metrics", context=trusted)
            assert answer == (200, "x 1\n") and time.monotonic() - started < 3
    finally:
        server.stop()

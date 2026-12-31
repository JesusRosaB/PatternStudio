"""``serve --tls-self-signed``: the certificate is made once, reused, renewed and named (R15, P17)."""

from __future__ import annotations

import os
import re
import socket
import subprocess
import sys
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import load_pem_private_key

from patternstudio.api.__main__ import build_parser, serve
from patternstudio.api.settings import Settings
from patternstudio.api.tls import (
    RENEW_DAYS,
    SELF_SIGNED_CERT,
    SELF_SIGNED_KEY,
    VALIDITY_DAYS,
    certificate_name,
    default_names,
    ensure_self_signed,
)
from patternstudio.sdk.client import Client
from patternstudio.sdk.errors import ApiConnectionError

from ..envs import clean_env
from .conftest import TOKEN

NOW = datetime(2027, 1, 15, 12, 0, tzinfo=UTC)
REPO = Path(__file__).resolve().parents[3]
STOP_GROUP: int = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)


def _cert(path: Path) -> x509.Certificate:
    return x509.load_pem_x509_certificate(path.read_bytes())


def test_created_once_then_reused(tmp_path: Path) -> None:
    first = ensure_self_signed(tmp_path, ["localhost"], NOW)
    assert first.renewed and first.cert == tmp_path / SELF_SIGNED_CERT
    assert first.key == tmp_path / SELF_SIGNED_KEY
    key_bytes = first.key.read_bytes()
    second = ensure_self_signed(tmp_path, ["localhost"], NOW + timedelta(days=100))
    assert second.fingerprint_sha256 == first.fingerprint_sha256 and not second.renewed
    assert second.key.read_bytes() == key_bytes


@pytest.mark.parametrize("days_left, renewed", [(31, False), (30, True), (29, True)])
def test_renewed_30_days_before_expiry(tmp_path: Path, days_left: int, renewed: bool) -> None:
    first = ensure_self_signed(tmp_path, ["localhost"], NOW)
    ends = _cert(first.cert).not_valid_after_utc
    later = ensure_self_signed(tmp_path, ["localhost"], ends - timedelta(days=days_left))
    assert later.renewed is renewed
    assert (later.fingerprint_sha256 != first.fingerprint_sha256) is renewed
    if renewed:
        assert _cert(later.cert).not_valid_after_utc - ends > timedelta(days=VALIDITY_DAYS - 31)
    assert RENEW_DAYS == 30


def test_names_and_key(tmp_path: Path) -> None:
    made = ensure_self_signed(tmp_path, default_names(), NOW)
    cert = _cert(made.cert)
    alt = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    san = set(alt.get_values_for_type(x509.DNSName))
    key = load_pem_private_key(made.key.read_bytes(), password=None)
    assert isinstance(key, ec.EllipticCurvePrivateKey)
    curve = key.curve.name
    validity_days = (cert.not_valid_after_utc - cert.not_valid_before_utc).days
    # a machine name with letters beyond ASCII is written in its xn-- form (as on the PC that
    # wrote this test)
    assert san == {certificate_name(socket.gethostname()), "localhost"} and curve == "secp256r1"
    assert validity_days == VALIDITY_DAYS == 365
    assert cert.public_key().public_numbers() == key.public_key().public_numbers()
    # it cannot sign other certificates, and is good for a server only
    constraints = cert.extensions.get_extension_for_class(x509.BasicConstraints).value
    usage = cert.extensions.get_extension_for_class(x509.ExtendedKeyUsage).value
    assert not constraints.ca and list(usage) == [x509.oid.ExtendedKeyUsageOID.SERVER_AUTH]
    assert cert.not_valid_before_utc <= NOW
    assert made.fingerprint_sha256 == cert.fingerprint(hashes.SHA256()).hex(":").upper()
    if os.name == "posix":  # elsewhere the mode does not say who can read a file
        mode = made.key.stat().st_mode & 0o777
        assert mode == 0o600


@pytest.mark.parametrize(
    "name, written",
    [("jesús-pc", "xn--jess-pc-81a"), ("API.example", "API.example"), ("::1", "::1")],
)
def test_names_beyond_ascii_are_written_as_a_labels(
    tmp_path: Path, name: str, written: str
) -> None:
    assert certificate_name(name) == written
    made = ensure_self_signed(tmp_path, [name], NOW)
    alt = _cert(made.cert).extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    assert [str(value.value) for value in alt] == [written]
    assert not ensure_self_signed(tmp_path, [name], NOW).renewed


@pytest.mark.parametrize("name", ["", "a b", "https://x", "a..b"])
def test_a_name_that_cannot_be_in_a_certificate_is_refused(name: str) -> None:
    with pytest.raises(ValueError):
        certificate_name(name)


def test_an_address_is_an_ip_name_and_other_names_change_the_certificate(
    tmp_path: Path,
) -> None:
    first = ensure_self_signed(tmp_path, ["127.0.0.1", "api.example"], NOW)
    alt = _cert(first.cert).extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    assert [str(a) for a in alt.get_values_for_type(x509.IPAddress)] == ["127.0.0.1"]
    assert alt.get_values_for_type(x509.DNSName) == ["api.example"]
    same = ensure_self_signed(tmp_path, ["api.example", "127.0.0.1"], NOW)
    assert not same.renewed
    other = ensure_self_signed(tmp_path, ["api.example"], NOW)
    assert other.renewed and other.fingerprint_sha256 != first.fingerprint_sha256


def test_the_default_names_keep_a_certificate_for_other_names(tmp_path: Path) -> None:
    """A container made anew has another host name: its clients keep the certificate they trust."""
    first = ensure_self_signed(tmp_path, ["0ca87d6a900a", "localhost"], NOW)
    again = ensure_self_signed(tmp_path, ["5e1f00c3b2aa", "localhost"], NOW, keep_other_names=True)
    assert not again.renewed and again.fingerprint_sha256 == first.fingerprint_sha256
    assert again.names == ("0ca87d6a900a", "localhost")  # the names it holds, not those asked
    ends = _cert(first.cert).not_valid_after_utc
    late = ensure_self_signed(
        tmp_path, ["5e1f00c3b2aa"], ends - timedelta(days=30), keep_other_names=True
    )
    assert late.renewed  # its time still counts


@pytest.mark.parametrize("broken", ["cert", "key", "other_key"])
def test_files_that_do_not_fit_are_made_again(tmp_path: Path, broken: str) -> None:
    first = ensure_self_signed(tmp_path, ["localhost"], NOW)
    if broken == "cert":
        first.cert.write_text("not a certificate\n")
    elif broken == "key":
        first.key.write_text("not a key\n")
    else:
        elsewhere = ensure_self_signed(tmp_path / "other", ["localhost"], NOW)
        first.key.write_bytes(elsewhere.key.read_bytes())
    again = ensure_self_signed(tmp_path, ["localhost"], NOW)
    assert again.renewed and again.fingerprint_sha256 != first.fingerprint_sha256
    key = load_pem_private_key(again.key.read_bytes(), password=None)
    assert _cert(again.cert).public_key().public_numbers() == key.public_key().public_numbers()


def test_fingerprint_printed_at_every_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    started: list[Any] = []

    def run(server: Any) -> None:
        started.append(server._tls)  # the context of the certificate
        server.started = True

    monkeypatch.setattr("patternstudio.api.server.ApiServer.run", run)
    monkeypatch.setattr("patternstudio.api.__main__._configure_logging", lambda: None)
    monkeypatch.setattr("patternstudio.api.__main__.signal.signal", lambda *_: None)
    argv = ["serve", "--embedded", "--host", "0.0.0.0", "--tls-self-signed"]
    argv += ["--tls-dir", str(tmp_path)]
    settings = Settings(tokens=(TOKEN,))
    assert serve(build_parser().parse_args(argv), settings) == 0
    out_first = capsys.readouterr().out
    fingerprint = _cert(tmp_path / SELF_SIGNED_CERT).fingerprint(hashes.SHA256()).hex(":").upper()
    assert serve(build_parser().parse_args(argv), settings) == 0
    out_second = capsys.readouterr().out
    assert fingerprint in out_first and fingerprint in out_second
    assert str(tmp_path / SELF_SIGNED_CERT) in out_second
    assert len(started) == 2 and all(context is not None for context in started)


@pytest.fixture
def served(tmp_path: Path) -> Iterator[tuple[str, Path, str]]:
    """A server on 127.0.0.1 with a self-signed certificate for that address: its URL, the
    certificate and what it printed."""
    with socket.create_server(("127.0.0.1", 0)) as s:
        port = int(s.getsockname()[1])
    log = tmp_path / "api.log"
    certs = tmp_path / "certs"
    argv = ["serve", "--embedded", "--port", str(port), "--tls-self-signed"]
    argv += ["--tls-dir", str(certs), "--tls-name", "127.0.0.1"]
    with log.open("wb") as out:
        proc = subprocess.Popen(
            [sys.executable, "-m", "patternstudio.api", *argv],
            stdout=out,
            stderr=subprocess.STDOUT,
            env=clean_env(PYTHONPATH=str(REPO), PATTERNSTUDIO_API_TOKENS=TOKEN),
            cwd=tmp_path,
            creationflags=STOP_GROUP,
        )
    try:
        deadline = time.monotonic() + 30
        while True:
            assert proc.poll() is None, log.read_text(errors="replace")
            assert time.monotonic() < deadline, log.read_text(errors="replace")
            try:
                socket.create_connection(("127.0.0.1", port), timeout=5).close()
                break
            except OSError:
                time.sleep(0.05)
        yield f"https://127.0.0.1:{port}", certs / SELF_SIGNED_CERT, log.read_text()
    finally:
        proc.terminate()
        proc.wait(20)


def test_sdk_connects_with_the_printed_certificate(served: tuple[str, Path, str]) -> None:
    url, cert, printed = served
    shown = re.search(
        r"certificate (.+?) \(made now\).*SHA-256 fingerprint ([0-9A-F:]{95})", printed
    )
    assert shown is not None, printed
    assert Path(shown[1]) == cert
    assert shown[2] == _cert(cert).fingerprint(hashes.SHA256()).hex(":").upper()
    with Client(url, TOKEN, verify=shown[1], max_attempts=1) as client:
        assert client.whoami()
    with Client(url, TOKEN, max_attempts=1) as client, pytest.raises(ApiConnectionError):
        client.whoami()  # the system's CAs do not know it


def test_a_directory_that_cannot_be_written_exits_1_naming_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    where = tmp_path / "locked" / SELF_SIGNED_KEY

    def refused(*_: Any, **__: Any) -> Any:
        raise PermissionError(13, "Permission denied", str(where))

    monkeypatch.setattr("patternstudio.api.tls.ensure_self_signed", refused)
    monkeypatch.setattr("patternstudio.api.__main__._configure_logging", lambda: None)
    argv = ["serve", "--embedded", "--tls-self-signed", "--tls-dir", str(where.parent)]
    assert serve(build_parser().parse_args(argv), Settings(tokens=(TOKEN,))) == 1
    err = capsys.readouterr().err
    assert str(where) in err and "Permission denied" in err and "Traceback" not in err, err

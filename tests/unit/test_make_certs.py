"""deploy/ha/make-certs.sh: the CA of the HTTP endpoints, apart from the CA of the brokers (R17)."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest
from cryptography import x509
from cryptography.x509.oid import ExtendedKeyUsageOID

from tests.unit.test_ha_files import BASH, HA, needs_bash

pytestmark = needs_bash
NAMES = {
    ExtendedKeyUsageOID.SERVER_AUTH: "serverAuth",
    ExtendedKeyUsageOID.CLIENT_AUTH: "clientAuth",
}


def _run(*args: str) -> subprocess.CompletedProcess[str]:
    assert BASH
    return subprocess.run(
        [BASH, (HA / "make-certs.sh").as_posix(), *args],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        timeout=120,
        check=False,
    )


def _certificate(path: Path) -> x509.Certificate:
    return x509.load_pem_x509_certificate(path.read_bytes())


def test_api_certificate(tmp_path: Path) -> None:
    brokers, http = tmp_path / "pki", tmp_path / "api-pki"
    assert _run("ca", brokers.as_posix()).returncode == 0
    made = _run("api-ca", http.as_posix())
    assert made.returncode == 0, made.stderr
    assert {p.name for p in http.iterdir()} == {"api-ca.key", "api-ca.pem"}
    made = _run("api", http.as_posix(), "node1", "192.168.1.11", "api.example.org")
    assert made.returncode == 0, made.stderr
    out = http / "node1"
    assert {p.name for p in out.iterdir()} == {"api.key", "api.crt", "api-ca.pem"}

    cert = _certificate(out / "api.crt")
    api_ca, broker_ca = _certificate(http / "api-ca.pem"), _certificate(brokers / "ca.pem")
    usages = cert.extensions.get_extension_for_class(x509.ExtendedKeyUsage).value
    eku = [NAMES.get(usage, usage.dotted_string) for usage in usages]
    assert eku == ["serverAuth"]
    issuer, api_ca_subject, broker_ca_subject = cert.issuer, api_ca.subject, broker_ca.subject
    assert issuer == api_ca_subject != broker_ca_subject
    cert.verify_directly_issued_by(api_ca)
    names = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    assert [str(ip) for ip in names.get_values_for_type(x509.IPAddress)] == ["192.168.1.11"]
    assert names.get_values_for_type(x509.DNSName) == ["api.example.org"]
    assert (out / "api-ca.pem").read_bytes() == (http / "api-ca.pem").read_bytes()
    if sys.platform != "win32":
        assert (http / "api-ca.key").stat().st_mode & 0o777 == 0o600
        assert (out / "api.key").stat().st_mode & 0o777 == 0o600


def test_without_addresses_the_name_is_the_address(tmp_path: Path) -> None:
    assert _run("api-ca", tmp_path.as_posix()).returncode == 0
    assert _run("api", tmp_path.as_posix(), "metrics.lan").returncode == 0
    cert = _certificate(tmp_path / "metrics.lan" / "api.crt")
    names = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    assert names.get_values_for_type(x509.DNSName) == ["metrics.lan"]


@pytest.mark.parametrize(
    "before, args, said",
    [
        ([], ["api", "node1", "10.0.0.1"], "api-ca.key does not exist"),
        (["api-ca"], ["api-ca"], "has an API CA already"),
        (["api-ca", "node1"], ["api", "node1", "10.0.0.2"], "exists already"),
        (["api-ca"], ["api", "node 2", "10.0.0.2"], "a name has letters"),
        (["api-ca"], ["api", "node2", "10.0.0.2;x"], "not an address"),
    ],
)
def test_refusals(tmp_path: Path, before: list[str], args: list[str], said: str) -> None:
    """Nothing is overwritten, and the broker CA in the same directory makes no API certificate."""
    assert _run("ca", tmp_path.as_posix()).returncode == 0
    if "api-ca" in before:
        assert _run("api-ca", tmp_path.as_posix()).returncode == 0
    if "node1" in before:
        assert _run("api", tmp_path.as_posix(), "node1", "10.0.0.1").returncode == 0
    files = {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
    done = _run(args[0], tmp_path.as_posix(), *args[1:])
    assert done.returncode != 0 and said in done.stderr, done.stderr
    assert {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()} == files

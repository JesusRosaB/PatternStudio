"""Certificates for tests with TLS: a private CA and one certificate that it signs.

They are made with the ``openssl`` program, as ``deploy/ha/make-certs.sh`` does. Without it the
test is skipped, and fails in CI.
"""

from __future__ import annotations

import ipaddress
import os
import shutil
import subprocess
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import pytest

from tests.skips import skip_for


@dataclass(frozen=True)
class TestCerts:
    """The files, all PEM: the CA to trust, and the certificate and key of the server."""

    __test__ = False  # not a class of tests, although pytest would take its name for one

    ca: Path
    cert: Path
    key: Path


def make_test_certs(directory: Path, names: Sequence[str], days: int = 30) -> TestCerts:
    """A CA and a certificate for ``names`` (host names or IP addresses), in ``directory``.

    The certificate is good for a server and for a client.
    """
    openssl = shutil.which("openssl")
    if openssl is None:
        if os.environ.get("CI"):
            pytest.fail("the openssl program is needed to make certificates")
        skip_for("platform", "no openssl program")
    if not names:
        raise ValueError("a certificate needs at least one name")

    def run(*args: str) -> None:
        command = [openssl, *args]
        done = subprocess.run(
            command, cwd=directory, capture_output=True, text=True, timeout=60, check=False
        )
        assert done.returncode == 0, done.stderr

    def new_key(name: str) -> None:
        run("genpkey", "-algorithm", "EC", "-pkeyopt", "ec_paramgen_curve:P-256", "-out", name)

    directory.mkdir(parents=True, exist_ok=True)
    # a config of our own: some builds of openssl do not find the one they are installed with
    (directory / "openssl.cnf").write_text(
        "[req]\ndistinguished_name = name\nprompt = no\n"
        "[name]\nCN = PatternStudio test\n"
        "[ca]\nbasicConstraints = critical, CA:true, pathlen:0\n"
        "keyUsage = critical, keyCertSign, cRLSign\nsubjectKeyIdentifier = hash\n"
        "[leaf]\nbasicConstraints = critical, CA:false\n"
        "keyUsage = critical, digitalSignature\nextendedKeyUsage = serverAuth, clientAuth\n"
        "subjectKeyIdentifier = hash\nauthorityKeyIdentifier = keyid\n"
        f"subjectAltName = {','.join(_alt_name(name) for name in names)}\n",
        encoding="ascii",
    )
    new_key("ca.key")
    run("req", "-x509", "-new", "-sha256", "-config", "openssl.cnf", "-extensions", "ca",
        "-subj", "/CN=PatternStudio test CA", "-key", "ca.key", "-days", str(days),
        "-out", "ca.pem")  # fmt: skip
    new_key("server.key")
    run("req", "-new", "-sha256", "-config", "openssl.cnf", "-key", "server.key",
        "-out", "server.csr")  # fmt: skip
    run("x509", "-req", "-sha256", "-in", "server.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
        "-set_serial", "1", "-days", str(days), "-extfile", "openssl.cnf", "-extensions", "leaf",
        "-out", "server.crt")  # fmt: skip
    return TestCerts(directory / "ca.pem", directory / "server.crt", directory / "server.key")


def _alt_name(name: str) -> str:
    try:
        ipaddress.ip_address(name)
    except ValueError:
        return f"DNS:{name}"
    return f"IP:{name}"

"""The certificate files as the containers of docker-compose.ha.yml see them, with Docker but without Kafka running.

* A file mounted alone (the worker mounts ``ca.pem`` and ``node.crt`` so): a ``cp`` over it is seen by the running
  process, a ``mv`` in its place is not. Docker mounts such a file with a bind mount of Linux; the test makes the same
  bind mount inside a container, because a file of Windows or macOS shared with Docker behaves otherwise.
* ``check-node.sh`` with the real ``keytool`` of the Kafka image, so that the dates that it reads are those of
  ``openssl``.

Skipped without Docker; it takes about a minute.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import time
import uuid
from calendar import timegm
from pathlib import Path

import pytest

from tests.skips import skip_for

pytestmark = pytest.mark.integration

REPO = Path(__file__).resolve().parents[2]
PYTHON = "python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76"
KAFKA = "apache/kafka:3.8.0@sha256:c89f315cff967322c5d2021434b32271393cb193aa7ec1d43e97341924e57069"
PREFIX = os.environ.get("PATTERNSTUDIO_HA_PREFIX", "ps-ha")


def _docker_works() -> bool:
    if shutil.which("docker") is None:
        return False
    done = subprocess.run(["docker", "info"], capture_output=True, timeout=60, check=False)
    return done.returncode == 0


if not _docker_works():
    skip_for("docker", "Docker is not running")

from scripts.lab.labels import with_label  # labelled only under the lab runner
from tests.unit.certs import make_test_certs


def _run(*args: str) -> subprocess.CompletedProcess[str]:
    name = f"{PREFIX}-certs-{uuid.uuid4().hex[:8]}"
    command = ["docker", *with_label(["run", "--rm", "--name", name, *args])]
    try:
        return subprocess.run(
            command,
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            timeout=300,
            check=False,
        )
    except subprocess.TimeoutExpired:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, timeout=60, check=False)
        raise


def _openssl_end(path: Path) -> str:
    openssl = shutil.which("openssl")
    assert openssl
    done = subprocess.run(
        [openssl, "x509", "-in", str(path), "-noout", "-enddate"],
        capture_output=True, text=True, timeout=60, check=True,
    )  # fmt: skip
    text = " ".join(done.stdout.strip().partition("=")[2].split())
    return time.strftime("%Y-%m-%d %H:%M:%S", time.strptime(text, "%b %d %H:%M:%S %Y GMT"))


DAYS = """
import importlib.util, sys, time
spec = importlib.util.spec_from_file_location("certificates", "/src/certificates.py")
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
print("days:", round(module.days_left(sys.argv[1], time.time_ns() // 1_000_000)))
"""

# /host stands for the directory of the machine, /certs/node.crt for the file in the container
MOUNTED = """
set -e
mkdir -p /host /certs
cp /in/old.crt /host/node.crt
touch /certs/node.crt
mount --bind /host/node.crt /certs/node.crt
python /in/days.py /certs/node.crt
cp /in/new.crt /host/node.crt          # writes into the same file
python /in/days.py /certs/node.crt
cp /in/old.crt /host/node.crt.new
mv /host/node.crt.new /host/node.crt   # a new file in its place, as scp, install or an editor do
python /in/days.py /certs/node.crt
python /in/days.py /host/node.crt
"""


def test_a_file_mounted_alone_sees_cp_and_not_mv(tmp_path: Path) -> None:
    old = make_test_certs(tmp_path / "old", ["node1.test"], days=20)
    new = make_test_certs(tmp_path / "new", ["node1.test"], days=400)
    files = tmp_path / "in"
    files.mkdir()
    shutil.copyfile(old.cert, files / "old.crt")
    shutil.copyfile(new.cert, files / "new.crt")
    (files / "days.py").write_text(DAYS, encoding="utf-8")
    source = REPO / "patternstudio" / "runtime" / "certificates.py"
    done = _run(
        "--cap-add", "SYS_ADMIN", "--security-opt", "apparmor=unconfined",
        "-v", f"{files}:/in:ro", "-v", f"{source}:/src/certificates.py:ro",
        "--entrypoint", "bash", PYTHON, "-c", MOUNTED,
    )  # fmt: skip
    assert done.returncode == 0, done.stdout + done.stderr
    days = [int(n) for n in re.findall(r"^days: (-?\d+)$", done.stdout, re.MULTILINE)]
    # the old file; after cp the new one; after mv still the new one, though the machine has the old
    assert days == [20, 400, 400, 20]


def test_check_node_reads_the_dates_of_keytool(tmp_path: Path) -> None:
    """Of a leaf, and of a trust file with a CA that ends soon and one after 2049 (GeneralizedTime)."""
    soon = make_test_certs(tmp_path / "soon", ["node1.test"], days=10)
    late = make_test_certs(tmp_path / "late", ["node1.test"], days=10_000)
    certs = tmp_path / "certs"
    certs.mkdir()
    shutil.copyfile(soon.cert, certs / "node.crt")
    shutil.copyfile(soon.key, certs / "node.key")
    (certs / "ca.pem").write_text(late.ca.read_text() + soon.ca.read_text(), encoding="utf-8")
    script = REPO / "deploy" / "ha" / "check-node.sh"
    before = int(time.time())  # check-node counts in whole seconds
    done = _run(
        "-v", f"{certs}:/certs:ro", "-v", f"{script}:/ha/check-node.sh:ro", "--tmpfs", "/data",
        "-e", "KAFKA_LOG_DIRS=/data", "-e", "KAFKA_SSL_KEYSTORE_LOCATION=/tmp/node.pem",
        "-e", "PATTERNSTUDIO_NODE=1", "-e", "PATTERNSTUDIO_HOST=a", "-e", "PATTERNSTUDIO_HOSTS=a b c",
        "-e", "PATTERNSTUDIO_CLOCK_CHECK=warn",
        "--entrypoint", "sh", KAFKA, "/ha/check-node.sh", "echo", "started",
    )  # fmt: skip
    after = int(time.time())
    assert (done.returncode, done.stdout) == (0, "started\n"), done.stderr
    warnings = re.findall(r"^check-node: WARNING: a certificate in (\S+) ends in (\d+) days, on (.*?) UTC:",
                          done.stderr, re.MULTILINE)  # fmt: skip
    end = _openssl_end(soon.cert)
    expected = [("/certs/node.crt", end), ("/certs/ca.pem", _openssl_end(soon.ca))]
    assert [(path, on) for path, _, on in warnings] == expected
    for (_, days, on), (path, _) in zip(warnings, expected, strict=True):
        # 10 days less a few seconds: 9, or 10 if the check ran in the second the file was made
        end_s = timegm(time.strptime(on, "%Y-%m-%d %H:%M:%S"))
        assert (end_s - after) // 86_400 <= int(days) <= (end_s - before) // 86_400, (path, days)
    left = (timegm(time.strptime(end, "%Y-%m-%d %H:%M:%S")) - time.time()) / 86_400
    assert 9 < left < 10
    assert done.stderr.rstrip().endswith("check-node: ok")

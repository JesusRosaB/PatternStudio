"""Run commands and integration tests on the lab machines over SSH.

The machines come from an inventory, ``devices.json`` at the root of the repository or the file
named by ``PATTERNSTUDIO_LAB_INVENTORY``: ``{"devices": [{"hostname": ..., "user": ..., "pass": ...,
"soc": ...}, ...]}``. They are only ever called ``node1``, ``node2``, ... and ``helper1``, ...: a
device with a ``"lab"`` field gets that name; without any such field, the Raspberry Pi 5
(``soc`` BCM2712) is ``node1`` and the Orange Pi 5 Plus (RK3588) are ``node2`` and ``node3``, in
the order of the inventory. Other devices are never contacted.

Whatever is printed or returned passes through :func:`redact`: no address, user or password of the
inventory, and no IPv4 address other than loopback, ever shows. Host keys are kept by node name in
``.superpowers/lab/known_hosts``; a key that changes is refused before any password is sent.

On a machine everything happens in ``~/patternstudio-lab/runner``, a folder this script made, and
only containers, networks and volumes with the label ``patternstudio-lab=1`` are removed.

    python scripts/lab/remote.py facts                    # into .superpowers/lab/facts.json
    python scripts/lab/remote.py sync node2               # git ls-files: nothing ignored goes
    python scripts/lab/remote.py run node2 -- docker ps   # in ~/patternstudio-lab/runner/src
    python scripts/lab/remote.py test tests/integration/test_x.py --node node1
    python scripts/lab/remote.py down node1               # what carries the label goes

Needs ``paramiko`` (``scripts/lab/requirements.txt``).
"""

from __future__ import annotations

import argparse
import concurrent.futures
import io
import json
import os
import re
import shlex
import subprocess
import sys
import tarfile
import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
INVENTORY_ENV = "PATTERNSTUDIO_LAB_INVENTORY"
LABEL = "patternstudio-lab=1"
REMOTE_DIR = "~/patternstudio-lab/runner"
REMOTE_SRC = REMOTE_DIR + "/src"
MARKER = ".made-by-remote-py"
BOARDS = ("BCM2712", "RK3588")  # Raspberry Pi 5, then Orange Pi 5 Plus
NEVER_SYNCED = frozenset({"devices.json", ".env"})
TEST_IMAGE = "patternstudio-lab-tests"
THREE = "tests/integration/docker-compose.three.yml"
CONNECT_S = 15.0


class LabError(Exception):
    """A lab machine could not be used. The message names the node, never the machine."""


@dataclass(frozen=True)
class Result:
    code: int
    out: str  # standard output and error together, redacted


# --- redaction ------------------------------------------------------------------------------------

_hidden: dict[str, str] = {}  # value of the inventory -> what is shown instead
_hidden_lock = threading.Lock()
_IPV4 = re.compile(r"(?<![\d.])(?:\d{1,3}\.){3}\d{1,3}(?![\d.])")


def _hide(value: object, shown: str) -> None:
    if isinstance(value, str) and len(value) >= 2:
        with _hidden_lock:
            _hidden.setdefault(value, shown)


def _alternatives(values: list[str]) -> str:
    return "|".join(re.escape(v) for v in sorted(values, key=len, reverse=True))


def redact(text: str) -> str:
    """``text`` without the addresses, users and passwords of every inventory read so far.

    Passwords go wherever they are; addresses and users only as whole words, so that a user ``pi``
    leaves ``pip`` alone. IPv4 addresses other than loopback go too.
    """
    with _hidden_lock:
        hidden = dict(_hidden)
    passwords = [v for v, shown in hidden.items() if shown == "[password]"]
    words = [v for v, shown in hidden.items() if shown != "[password]"]
    if passwords:
        text = re.sub(_alternatives(passwords), "[password]", text)
    if words:
        pattern = rf"(?<![A-Za-z0-9])(?:{_alternatives(words)})(?![A-Za-z0-9])"
        text = re.sub(pattern, lambda m: hidden[m.group(0)], text)
    return _IPV4.sub(lambda m: m.group(0) if _local(m.group(0)) else "[address]", text)


def _local(address: str) -> bool:
    return address.startswith("127.") or address == "0.0.0.0"


# --- inventory and host keys ----------------------------------------------------------------------


def _order(name: str) -> tuple[str, int]:
    match = re.fullmatch(r"([a-z]+)(\d+)", name)
    return (match.group(1), int(match.group(2))) if match else (name, 0)


def assign_names(devices: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Lab name -> device. ``"lab"`` fields win; otherwise the boards of the lab, by kind."""
    named = {str(d["lab"]): d for d in devices if d.get("lab")}
    if named:
        return named
    boards = [d for soc in BOARDS for d in devices if d.get("soc") == soc]
    return {f"node{i}": d for i, d in enumerate(boards, 1)}


class KnownHosts:
    """Host keys by node name: the first one is kept, any other is refused."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock = threading.Lock()

    def check(self, node: str, kind: str, key: str) -> None:
        with self._lock:
            lines = self.path.read_text(encoding="utf-8").splitlines() if self.path.exists() else []
            for line in lines:
                parts = line.split()
                if len(parts) == 3 and parts[0] == node:
                    if parts[1:] != [kind, key]:
                        raise LabError(
                            f"{node}: its host key is not the one in {self.path.name}; refused. If "
                            "the machine was really reinstalled, delete its line there."
                        )
                    return
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with self.path.open("a", encoding="utf-8", newline="\n") as out:
                out.write(f"{node} {kind} {key}\n")


class _KeyCheck:
    """A paramiko host key policy: called with the server's key before the password goes."""

    def __init__(self, known: KnownHosts, node: str) -> None:
        self.known, self.node = known, node

    def missing_host_key(self, client: Any, hostname: str, key: Any) -> None:
        self.known.check(self.node, key.get_name(), key.get_base64())


def _paramiko_client() -> Any:
    try:
        import paramiko
    except ImportError as exc:  # pragma: no cover - depends on the machine
        raise LabError("paramiko is missing: pip install -r scripts/lab/requirements.txt") from exc
    return paramiko.SSHClient()


# --- what is sent --------------------------------------------------------------------------------


def files_to_sync(repo: Path) -> list[str]:
    """The files of ``git ls-files``, also new ones that are not ignored: ignored files never go."""
    listed = subprocess.run(
        ["git", "-C", str(repo), "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        check=True,
        capture_output=True,
    ).stdout.decode("utf-8")
    names = sorted({name for name in listed.split("\0") if name})
    return [n for n in names if Path(n).name not in NEVER_SYNCED and (repo / n).is_file()]


def _executables(repo: Path) -> set[str]:
    staged = subprocess.run(
        ["git", "-C", str(repo), "ls-files", "-s", "-z"], check=True, capture_output=True
    ).stdout.decode("utf-8")
    entries = (entry.split("\t", 1) for entry in staged.split("\0") if "\t" in entry)
    return {name for meta, name in entries if meta.startswith("100755")}


def archive(repo: Path) -> bytes:
    """A gzipped tar of :func:`files_to_sync`, with no owner and the modes of git."""
    executables = _executables(repo)
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        for name in files_to_sync(repo):
            data = (repo / name).read_bytes()
            info = tarfile.TarInfo(name)
            info.size, info.mode = len(data), 0o755 if name in executables else 0o644
            tar.addfile(info, io.BytesIO(data))
    return buffer.getvalue()


def _in_lab(script: str) -> str:
    """``script`` in the source folder, after checking that the runner's folder is its own."""
    return (
        f"d={REMOTE_DIR}; if [ -e $d ] && [ ! -e $d/{MARKER} ]; then "
        f"echo 'the folder runner was not made by remote.py; not touched' >&2; exit 97; fi; "
        f"mkdir -p {REMOTE_SRC} && touch $d/{MARKER} && cd {REMOTE_SRC} && exec 2>&1 && {script}"
    )


def _remove_labelled() -> str:
    return (
        f"ids=$(docker ps -aq --filter label={LABEL}); "
        f'if [ -n "$ids" ]; then docker rm -f -v $ids; fi; '
        f"nets=$(docker network ls -q --filter label={LABEL}); "
        f'if [ -n "$nets" ]; then docker network rm $nets; fi; '
        f"vols=$(docker volume ls -q --filter label={LABEL}); "
        f'if [ -n "$vols" ]; then docker volume rm $vols; fi; true'
    )


def _test_script(test_file: str) -> str:
    environment = {
        "PATTERNSTUDIO_CLUSTER": "1",
        "PATTERNSTUDIO_KAFKA": "127.0.0.1:39092,127.0.0.1:39093,127.0.0.1:39094",
        "PATTERNSTUDIO_NO_SKIPS": "1",
        "PATTERNSTUDIO_TEST_KAFKA_RESTART": "docker restart patternstudio-three-kafka2-1",
        "HOME": "/tmp",
        "PYTHONPATH": "$PWD",
    }
    env = " ".join(f'-e {k}="{v}"' for k, v in environment.items())
    pytest = ["python", "-m", "pytest", "-p", "no:cacheprovider", "-m", "integration", test_file]
    inner = f"python tests/integration/cluster.py && {shlex.join(pytest)}"
    return (
        f"docker build -q -t {TEST_IMAGE} --label {LABEL} -f scripts/lab/Dockerfile.tests . && "
        f"docker compose -f {THREE} up -d && "
        f"docker run --rm --label {LABEL} --network host "
        f'--user "$(id -u):$(stat -c %g /var/run/docker.sock)" '
        f'-v /var/run/docker.sock:/var/run/docker.sock -v "$PWD:$PWD" -w "$PWD" {env} '
        f"{TEST_IMAGE} sh -c {shlex.quote(inner)}"
    )


# --- the lab -------------------------------------------------------------------------------------


class Lab:
    def __init__(
        self,
        repo: Path = ROOT,
        inventory: Path | None = None,
        client: Callable[[], Any] = _paramiko_client,
    ) -> None:
        self.repo = repo
        path = inventory or Path(os.environ.get(INVENTORY_ENV) or repo / "devices.json")
        devices = json.loads(path.read_text(encoding="utf-8-sig"))["devices"]
        for device in devices:
            _hide(device.get("pass"), "[password]")
            _hide(device.get("user"), "[user]")
            for key in ("hostname", "address"):
                _hide(device.get(key), "[address]")
        self._devices = assign_names(devices)
        self._client = client
        self.known = KnownHosts(self.repo / ".superpowers" / "lab" / "known_hosts")

    def nodes(self) -> list[str]:
        return sorted((n for n in self._devices if n.startswith("node")), key=_order)

    def helpers(self) -> list[str]:
        return sorted((n for n in self._devices if n.startswith("helper")), key=_order)

    def host(self, node: str) -> str:
        """The address of ``node``: for connecting, never for printing."""
        device = self._devices.get(node)
        if device is None:
            raise LabError(f"{node}: not in the inventory (known: {', '.join(self._devices)})")
        return str(device.get("address") or device["hostname"])

    def _connect(self, node: str) -> Any:
        host = self.host(node)
        device = self._devices[node]
        errors = []
        for name in (host, host + ".local"):
            client = self._client()
            client.set_missing_host_key_policy(_KeyCheck(self.known, node))
            try:
                client.connect(
                    name,
                    username=device["user"],
                    password=device["pass"],
                    timeout=CONNECT_S,
                    allow_agent=False,
                    look_for_keys=False,
                )
            except LabError:
                client.close()
                raise
            except Exception as exc:  # noqa: BLE001 - any failure: try the next name, then report
                client.close()
                errors.append(f"{type(exc).__name__}: {exc}")
                continue
            transport = client.get_transport() if hasattr(client, "get_transport") else None
            if transport is not None:
                _hide(str(transport.getpeername()[0]), "[address]")
            return client
        raise LabError(f"{node}: cannot connect: " + redact("; ".join(errors)))

    def _shell(self, node: str, script: str, timeout_s: float, data: bytes | None = None) -> Result:
        client = self._connect(node)
        try:
            stdin, stdout, _ = client.exec_command(script, timeout=timeout_s)
            if data is not None:
                stdin.write(data)
                stdin.channel.shutdown_write()
            out = stdout.read().decode("utf-8", "replace")
            code = stdout.channel.recv_exit_status()
        except TimeoutError as exc:
            raise LabError(f"{node}: no output for {timeout_s:g} s") from exc
        finally:
            client.close()
        return Result(code, redact(out))

    def run(self, node: str, command: Sequence[str], timeout_s: float = 600.0) -> Result:
        """``command`` in ``~/patternstudio-lab/runner/src``; fails if silent for ``timeout_s``."""
        return self._shell(node, _in_lab(shlex.join(command)), timeout_s)

    def sync(self, node: str, timeout_s: float = 300.0) -> Result:
        """Replaces the source folder on ``node`` with the files of :func:`files_to_sync`."""
        # tar -m: the clock of this machine and that of the node need not agree
        script = (
            f"rm -rf {REMOTE_SRC} && mkdir -p {REMOTE_SRC} && tar -xzf - -m -C {REMOTE_SRC} "
            f"&& echo synced $(find {REMOTE_SRC} -type f | wc -l) files"
        )
        return self._shell(node, _in_lab(script), timeout_s, archive(self.repo))

    def test(self, node: str, test_file: str, timeout_s: float = 1800.0) -> Result:
        """Sync, the three brokers if they are not up, then ``pytest -m integration test_file``."""
        synced = self.sync(node)
        if synced.code:
            return synced
        return self._shell(node, _in_lab(_test_script(test_file)), timeout_s)

    def down(self, node: str, timeout_s: float = 300.0) -> Result:
        """Removes the containers, networks and volumes with the label ``patternstudio-lab=1``."""
        return self._shell(node, _in_lab(_remove_labelled()), timeout_s)

    def facts(self, node: str) -> dict[str, str]:
        result = self._shell(node, _in_lab(FACTS), 120.0)
        facts = dict(line.split("=", 1) for line in result.out.splitlines() if "=" in line)
        return {key.strip(): value.strip() for key, value in facts.items()}


# Each line KEY=VALUE. The model names the board; the disk is the one that holds Docker's data.
FACTS = r"""
echo "model=$(tr -d '\0' < /proc/device-tree/model 2>/dev/null)"
echo "os=$(. /etc/os-release && echo "$PRETTY_NAME")"
echo "kernel=$(uname -r)"
echo "arch=$(uname -m)"
echo "page_size=$(getconf PAGESIZE)"
echo "cpus=$(nproc)"
echo "memory_kib=$(awk '/MemTotal/ {print $2}' /proc/meminfo)"
echo "swap_kib=$(awk '/SwapTotal/ {print $2}' /proc/meminfo)"
root=$(docker info --format '{{.DockerRootDir}}' 2>/dev/null || echo /var/lib/docker)
echo "docker_root_free_bytes=$(df -B1 --output=avail "$root" | tail -1)"
echo "lab_free_bytes=$(df -B1 --output=avail ~ | tail -1)"
src=$(findmnt -no SOURCE --target "$root" 2>/dev/null || findmnt -no SOURCE /)
disk=$(lsblk -no PKNAME "$src" 2>/dev/null | head -1); disk=${disk:-$(basename "$src")}
echo "disk=$disk"
echo "disk_transport=$(lsblk -dno TRAN /dev/$disk 2>/dev/null)"
echo "disk_rotational=$(lsblk -dno ROTA /dev/$disk 2>/dev/null)"
echo "disk_mmc_type=$(cat /sys/block/$disk/device/type 2>/dev/null)"
echo "docker_server=$(docker version --format '{{.Server.Version}}' 2>/dev/null)"
echo "docker_client=$(docker version --format '{{.Client.Version}}' 2>/dev/null)"
echo "compose=$(docker compose version --short 2>/dev/null)"
echo "docker_storage_driver=$(docker info --format '{{.Driver}}' 2>/dev/null)"
echo "ntp_synchronized=$(timedatectl show -p NTPSynchronized --value 2>/dev/null)"
echo "ntp_service=$(timedatectl show -p NTP --value 2>/dev/null)"
echo "time_zone=$(timedatectl show -p Timezone --value 2>/dev/null)"
echo "labelled_containers=$(docker ps -aq --filter label=patternstudio-lab=1 | wc -l)"
"""


def _print(text: str) -> None:
    sys.stdout.buffer.write((text if text.endswith("\n") or not text else text + "\n").encode())
    sys.stdout.flush()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0] if __doc__ else None)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("facts", help="facts of every node, into .superpowers/lab/facts.json")
    sub.add_parser("sync", help="the files of git ls-files to the node").add_argument("node")
    run = sub.add_parser("run", help="a command on the node: run NODE -- COMMAND")
    run.add_argument("node")
    run.add_argument("words", nargs=argparse.REMAINDER)
    run.add_argument("--timeout", type=float, default=3600.0, help="seconds without output")
    test = sub.add_parser("test", help="an integration test file on a node")
    test.add_argument("file")
    test.add_argument("--node", default="node1")
    sub.add_parser("down", help="remove what carries the label").add_argument("node")
    args = parser.parse_args(argv)
    try:
        lab = Lab()
        if args.command == "facts":
            facts = _all_facts(lab)
            out = lab.repo / ".superpowers" / "lab" / "facts.json"
            out.parent.mkdir(parents=True, exist_ok=True)
            text = redact(json.dumps(facts, indent=2, sort_keys=True))
            out.write_text(text + "\n", encoding="utf-8")
            _print(text)
            return 0
        result: Result
        if args.command == "sync":
            result = lab.sync(args.node)
        elif args.command == "run":
            words = args.words[1:] if args.words[:1] == ["--"] else args.words
            if not words:
                parser.error("run NODE -- COMMAND")
            result = lab.run(args.node, words, timeout_s=args.timeout)
        elif args.command == "test":
            result = lab.test(args.node, args.file)
        else:
            result = lab.down(args.node)
    except LabError as exc:
        _print(f"error: {redact(str(exc))}")
        return 2
    _print(result.out)
    return result.code


def _all_facts(lab: Lab) -> dict[str, dict[str, str]]:
    def one(node: str) -> dict[str, str]:
        try:
            return lab.facts(node)
        except LabError as exc:
            return {"error": redact(str(exc))}

    with concurrent.futures.ThreadPoolExecutor(8) as pool:
        return dict(zip(lab.nodes(), pool.map(one, lab.nodes()), strict=True))


if __name__ == "__main__":
    sys.exit(main())

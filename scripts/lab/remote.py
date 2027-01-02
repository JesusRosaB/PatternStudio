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
import base64
import concurrent.futures
import hashlib
import io
import json
import logging
import math
import os
import re
import shlex
import subprocess
import sys
import tarfile
import threading
from collections.abc import Callable, Mapping, Sequence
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
TEST_IMAGE = "patternstudio-lab-tests"
THREE = "tests/integration/docker-compose.three.yml"
CONNECT_S = 15.0
KILL_AFTER_S = 30
TIMED_OUT = 124  # the exit code of timeout(1)
SILENCE_S = 1800.0  # without a byte of output, the connection is given up on
_LEFT_OVER = "what it started may still run: python scripts/lab/remote.py down {}"
_NOT_LAN = ("docker", "br-", "veth", "tailscale", "wg", "tun", "lo")  # interfaces of no LAN
_PRIVATE = ("10.", "192.168.") + tuple(f"172.{n}." for n in range(16, 32))
# a terminal, but no colours, bars or other drawing in what comes back
_PLAIN = (
    "export TERM=dumb NO_COLOR=1 COMPOSE_ANSI=never COMPOSE_PROGRESS=plain BUILDKIT_PROGRESS=plain"
)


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
_MAC = re.compile(r"(?<![0-9A-Fa-f:-])(?:[0-9A-Fa-f]{2}[:-]){5}[0-9A-Fa-f]{2}(?![0-9A-Fa-f:-])")
# candidates only: a time such as 12:30:45 has neither "::" nor five colons, so it stays
_IPV6 = re.compile(r"(?<![0-9A-Za-z:])(?:[0-9A-Fa-f]{0,4}:){2,7}[0-9A-Fa-f]{0,4}(?![0-9A-Za-z:])")


def _hide(value: object, shown: str) -> None:
    if isinstance(value, str) and len(value) >= 2:
        with _hidden_lock:
            _hidden.setdefault(value, shown)


def _alternatives(values: list[str]) -> str:
    return "|".join(re.escape(v) for v in sorted(values, key=len, reverse=True))


def redact(text: str) -> str:
    """``text`` without the addresses, users and passwords of every inventory read so far.

    Passwords go wherever they are; addresses and users only as whole words, so that a user ``pi``
    leaves ``pip`` alone. IPv4 and IPv6 addresses other than loopback, and MAC addresses, go too.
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
    text = _MAC.sub("[mac]", text)
    text = _IPV6.sub(_ipv6, text)
    return _IPV4.sub(lambda m: m.group(0) if _local(m.group(0)) else "[address]", text)


def _local(address: str) -> bool:
    return address.startswith("127.") or address == "0.0.0.0"


def _ipv6(match: re.Match[str]) -> str:
    found = match.group(0)
    if found in ("::", "::1") or ("::" not in found and found.count(":") < 5):
        return found
    return "[address]"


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


def fingerprint(key: str) -> str:
    """``SHA256:...`` of a key in base64, as ``ssh-keygen -lf`` prints it."""
    digest = hashlib.sha256(base64.b64decode(key)).digest()
    return "SHA256:" + base64.b64encode(digest).decode().rstrip("=")


class KnownHosts:
    """Host keys by node name: the first one is kept, and shown; any other is refused."""

    def __init__(self, path: Path, tell: Callable[[str], None] | None = None) -> None:
        self.path = path
        self.tell = tell or (lambda text: print(text, file=sys.stderr))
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
            self.tell(
                f"{node}: new host key {kind} {fingerprint(key)}, kept in {self.path.name}. "
                "Compare it on the board: ssh-keygen -lf "
                f"/etc/ssh/ssh_host_{_key_file(kind)}_key.pub"
            )


def _key_file(kind: str) -> str:
    return "ecdsa" if kind.startswith("ecdsa") else kind.removeprefix("ssh-")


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


def _private(name: str) -> bool:
    base = Path(name).name.lower()
    return base.startswith(("devices", ".env")) or base == "known_hosts"


def _staged(repo: Path) -> dict[str, str]:
    """Path -> mode of git, for every file in the index."""
    listed = subprocess.run(
        ["git", "-C", str(repo), "ls-files", "-s", "-z"], check=True, capture_output=True
    ).stdout.decode("utf-8")
    entries = (entry.split("\t", 1) for entry in listed.split("\0") if "\t" in entry)
    return {name: meta.split()[0] for meta, name in entries}


def files_to_sync(repo: Path) -> list[str]:
    """The files that git tracks and that exist, without links. Nothing untracked ever goes.

    A tracked name that looks private (``devices*``, ``.env*``, ``known_hosts``) is refused.
    """
    staged = _staged(repo)
    private = sorted(name for name in staged if _private(name))
    if private:
        raise LabError(f"git tracks files that look private, nothing synced: {', '.join(private)}")
    return sorted(
        name
        for name, mode in staged.items()
        if mode != "120000" and not (repo / name).is_symlink() and (repo / name).is_file()
    )


def archive(repo: Path) -> bytes:
    """A gzipped tar of :func:`files_to_sync`, with no owner and the modes of git.

    A file that holds a password of the inventory is refused, and then nothing is sent.
    """
    modes = _staged(repo)
    with _hidden_lock:
        passwords = [v.encode() for v, shown in _hidden.items() if shown == "[password]"]
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        for name in files_to_sync(repo):
            data = (repo / name).read_bytes()
            if any(password in data for password in passwords):
                raise LabError(f"{name} holds a password of the inventory; nothing synced")
            info = tarfile.TarInfo(name)
            info.size, info.mode = len(data), 0o755 if modes[name] == "100755" else 0o644
            tar.addfile(info, io.BytesIO(data))
    return buffer.getvalue()


def _in_lab(script: str, limit_s: float) -> str:
    """``script`` in the source folder, after checking that the runner's folder is its own.

    ``timeout`` ends it after ``limit_s`` in all (exit code 124), and kills it 30 s later if it
    does not end; it also passes on the hang-up that closing the terminal of the session sends.
    """
    return (
        f"d={REMOTE_DIR}; if [ -e $d ] && [ ! -e $d/{MARKER} ]; then "
        f"echo 'the folder runner was not made by remote.py; not touched' >&2; exit 97; fi; "
        f"mkdir -p {REMOTE_SRC} && touch $d/{MARKER} && cd {REMOTE_SRC} && exec 2>&1 && "
        f"{_PLAIN} && exec timeout -k {KILL_AFTER_S} {math.ceil(limit_s)} "
        f"sh -c {shlex.quote(script)}"
    )


def posix_path(path: str, repo: Path) -> str:
    """A path typed on Windows (``tests\\integration\\x.py`` or absolute) as the node needs it."""
    candidate = Path(path)
    if candidate.is_absolute():
        try:
            path = str(candidate.resolve().relative_to(repo.resolve()))
        except ValueError as exc:
            raise LabError(f"{path} is not inside the repository") from exc
    return path.replace("\\", "/")


def _remove_labelled() -> str:
    """Containers, networks, volumes and images with the label (the image of ``test`` stays), and
    the networks and volumes that Compose made for a project of which every container had it."""
    project, ours = '{{.Label "com.docker.compose.project"}}', '{{.Label "patternstudio-lab"}}'
    image = "{{.Repository}}:{{.Tag}}"
    return f"""
projects=$(docker ps -a --filter label={LABEL} --format '{project}' | sort -u)
others=$(docker ps -a --filter label=com.docker.compose.project --format '{project} {ours}' \\
    | awk '$2 != "1" {{print $1}}' | sort -u)
ids=$(docker ps -aq --filter label={LABEL})
if [ -n "$ids" ]; then docker rm -f -v $ids; fi
nets=$(docker network ls -q --filter label={LABEL})
if [ -n "$nets" ]; then docker network rm $nets; fi
vols=$(docker volume ls -q --filter label={LABEL})
if [ -n "$vols" ]; then docker volume rm $vols; fi
for p in $projects; do
    if echo "$others" | grep -qxF "$p"; then continue; fi
    nets=$(docker network ls -q --filter label=com.docker.compose.project=$p)
    if [ -n "$nets" ]; then docker network rm $nets; fi
    vols=$(docker volume ls -q --filter label=com.docker.compose.project=$p)
    if [ -n "$vols" ]; then docker volume rm $vols; fi
done
imgs=$(docker images --filter label={LABEL} --format '{image}' | grep -v '^{TEST_IMAGE}:')
if [ -n "$imgs" ]; then docker image rm $imgs; fi
true
"""


def _test_script(test_file: str, extra: Mapping[str, str] | None = None) -> str:
    """``extra``: more of the environment, such as ``PATTERNSTUDIO_HA=1`` of another job of CI."""
    environment = {
        "PATTERNSTUDIO_CLUSTER": "1",
        "PATTERNSTUDIO_KAFKA": "127.0.0.1:27092,127.0.0.1:27093,127.0.0.1:27094",
        "PATTERNSTUDIO_NO_SKIPS": "1",
        "PATTERNSTUDIO_TEST_KAFKA_RESTART": "docker restart patternstudio-three-kafka2-1",
        "PATTERNSTUDIO_LAB": "1",  # what the tests start carries the label (scripts/lab/labels.py)
        "HOME": "$R/tmp",
        "TMPDIR": "$R/tmp",
        "PYTHONPATH": "$PWD",
    }
    env = " ".join(f'-e {k}="{v}"' for k, v in environment.items())
    for key, value in (extra or {}).items():
        if not re.fullmatch(r"[A-Z_][A-Z0-9_]*", key):
            raise LabError(f"not a name for the environment: {key}")
        env += f" -e {shlex.quote(f'{key}={value}')}"
    # the temporary files of the tests on the machine's own path too: the daemon mounts them
    pytest = ["python", "-m", "pytest", "-p", "no:cacheprovider", "-m", "integration"]
    inner = (
        f"python tests/integration/cluster.py && "
        f'exec {shlex.join(pytest)} --basetemp="$TMPDIR/pytest" '
        f"{shlex.quote(test_file)}"
    )
    return (
        'R=$(cd .. && pwd) && mkdir -p "$R/tmp" && '
        f"docker build -q -t {TEST_IMAGE} --label {LABEL} -f scripts/lab/Dockerfile.tests . && "
        f"docker compose -f {THREE} up -d && "
        # --init: a hang-up or the time limit reaches pytest (signals to process 1 are dropped)
        f"docker run --rm --init --label {LABEL} --network host "
        f'--user "$(id -u):$(stat -c %g /var/run/docker.sock)" '
        f'-v /var/run/docker.sock:/var/run/docker.sock -v "$R:$R" -w "$PWD" {env} '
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
                name = device.get(key)
                _hide(name, "[address]")
                if isinstance(name, str) and "." in name and not _IPV4.fullmatch(name):
                    _hide(name.split(".", 1)[0], "[address]")  # the short name of the board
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
        """Only the address of the inventory: no other name (``.local``) may answer first."""
        host = self.host(node)
        device = self._devices[node]
        client = self._client()
        client.set_missing_host_key_policy(_KeyCheck(self.known, node))
        try:
            client.connect(
                host,
                username=device["user"],
                password=device["pass"],
                timeout=CONNECT_S,
                allow_agent=False,
                look_for_keys=False,
            )
        except LabError:
            client.close()
            raise
        except Exception as exc:  # noqa: BLE001 - whatever it is, named without the machine
            client.close()
            raise LabError(f"{node}: cannot connect: {type(exc).__name__}: {redact(str(exc))}")
        transport = client.get_transport() if hasattr(client, "get_transport") else None
        if transport is not None:
            _hide(str(transport.getpeername()[0]), "[address]")
        # the board's own name shows in many outputs (docker info, logs, prompts)
        _, out, _ = client.exec_command("uname -n", timeout=CONNECT_S)
        _hide(out.read().decode("utf-8", "replace").strip(), "[address]")
        return client

    def _shell(
        self,
        node: str,
        script: str,
        limit_s: float,
        data: bytes | None = None,
    ) -> Result:
        """``script`` within ``limit_s`` in all. Without ``data`` it gets a terminal, so that
        closing the connection (Ctrl-C here, or a dead link) hangs up the remote command too."""
        client = self._connect(node)
        try:
            silence = min(SILENCE_S, limit_s + KILL_AFTER_S + 30)
            stdin, stdout, _ = client.exec_command(
                _in_lab(script, limit_s), timeout=silence, get_pty=data is None
            )
            if data is not None:
                stdin.write(data)
                stdin.channel.shutdown_write()
            out = stdout.read().decode("utf-8", "replace").replace("\r\n", "\n")
            code = stdout.channel.recv_exit_status()
        except TimeoutError as exc:
            raise LabError(
                f"{node}: no output for {silence:g} s; {_LEFT_OVER.format(node)}"
            ) from exc
        finally:
            client.close()
        out = redact(out)
        if code == TIMED_OUT:
            out += f"\n{node}: time limit of {limit_s:g} s reached; {_LEFT_OVER.format(node)}\n"
        return Result(code, out)

    def shell(
        self, node: str, script: str, timeout_s: float = 3600.0, data: bytes | None = None
    ) -> Result:
        """``script`` (shell text) as :meth:`run` runs a command; ``data`` goes to its input."""
        return self._shell(node, script, timeout_s, data)

    def lan_address(self, node: str) -> str:
        """The private IPv4 address of ``node`` on its wired network (not Docker's, not a VPN):
        for the files of a cluster, never for printing. It is hidden from then on."""
        client = self._connect(node)
        try:
            _, out, _ = client.exec_command("ip -4 -o addr show scope global", timeout=CONNECT_S)
            text = str(out.read().decode("utf-8", "replace"))
        finally:
            client.close()
        for line in text.splitlines():
            parts = line.split()
            if len(parts) < 4 or parts[1].startswith(_NOT_LAN):
                continue
            address = str(parts[3].split("/")[0])
            if _IPV4.fullmatch(address) and address.startswith(_PRIVATE):
                _hide(address, "[address]")
                return address
        raise LabError(f"{node}: no private IPv4 address on a wired interface")

    def run(self, node: str, command: Sequence[str], timeout_s: float = 3600.0) -> Result:
        """``command`` in ``~/patternstudio-lab/runner/src``, ended after ``timeout_s`` in all."""
        return self._shell(node, shlex.join(command), timeout_s)

    def sync(self, node: str, timeout_s: float = 300.0) -> Result:
        """Replaces the source folder on ``node`` with the files of :func:`files_to_sync`."""
        # tar -m: the clock of this machine and that of the node need not agree
        script = (
            f"rm -rf {REMOTE_SRC} && mkdir -p {REMOTE_SRC} && tar -xzf - -m -C {REMOTE_SRC} "
            f"&& echo synced $(find {REMOTE_SRC} -type f | wc -l) files"
        )
        return self._shell(node, script, timeout_s, archive(self.repo))

    def test(
        self,
        node: str,
        test_file: str,
        timeout_s: float = 3 * 3600.0,
        env: Mapping[str, str] | None = None,
    ) -> Result:
        """Sync, the three brokers if they are not up, then ``pytest -m integration test_file``."""
        synced = self.sync(node)
        if synced.code:
            return synced
        script = _test_script(posix_path(test_file, self.repo), env)
        return self._shell(node, script, timeout_s)

    def down(self, node: str, timeout_s: float = 300.0) -> Result:
        """Removes the containers, networks and volumes with the label ``patternstudio-lab=1``."""
        return self._shell(node, _remove_labelled(), timeout_s)

    def facts(self, node: str) -> dict[str, str]:
        result = self._shell(node, FACTS, 120.0)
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
    run.add_argument("--timeout", type=float, default=3600.0, help="seconds in all, before NODE")
    test = sub.add_parser("test", help="an integration test file on a node")
    test.add_argument("file")
    test.add_argument("--node", default="node1")
    test.add_argument("--timeout", type=float, default=3 * 3600.0, help="seconds in all")
    test.add_argument(
        "--env", action="append", default=[], metavar="KEY=VALUE", help="more of the environment"
    )
    sub.add_parser("down", help="remove what carries the label").add_argument("node")
    args = parser.parse_args(argv)
    _quiet_paramiko()
    node = getattr(args, "node", None) or "every node"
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
            if any("=" not in pair for pair in args.env):
                parser.error("--env KEY=VALUE")
            env = dict(pair.split("=", 1) for pair in args.env)
            result = lab.test(args.node, args.file, timeout_s=args.timeout, env=env)
        else:
            result = lab.down(args.node)
    except LabError as exc:
        _print(f"error: {redact(str(exc))}")
        return 2
    except KeyboardInterrupt:
        _print(f"interrupted; the remote command was hung up. {_LEFT_OVER.format(node)}")
        return 130
    except Exception as exc:  # noqa: BLE001 - a traceback could show what redact hides
        _print(f"error: {type(exc).__name__}: {redact(str(exc))}")
        return 2
    _print(result.out)
    return result.code


class _Redacting(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.msg, record.args = redact(record.getMessage()), None
        record.exc_info = record.exc_text = None
        return True


def _quiet_paramiko() -> None:
    """paramiko's own warnings, redacted and without tracebacks, not by logging's last resort."""
    handler = logging.StreamHandler(sys.stderr)
    handler.addFilter(_Redacting())
    handler.setFormatter(logging.Formatter("paramiko: %(levelname)s %(message)s"))
    log = logging.getLogger("paramiko")
    log.handlers[:] = [handler]
    log.setLevel(logging.WARNING)
    log.propagate = False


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

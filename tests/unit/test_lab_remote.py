"""``scripts/lab/remote.py``: the lab machines over SSH, with a fake SSH client and an invented inventory.

Nothing here opens a connection, and paramiko need not be installed.
"""

from __future__ import annotations

import json
import shlex
import subprocess
from pathlib import Path
from typing import Any, ClassVar

import pytest

from scripts.lab import remote
from scripts.lab.remote import Lab, LabError, files_to_sync, redact

ADDRESS = "board-a.example"
USER = "labuser"
PASSWORD = "s3cret-Pa55"
DEVICES = [
    {"hostname": "desk.example", "user": "me", "pass": "desk-pass"},
    {"hostname": "old-pi.example", "user": "pi", "pass": "old-pass", "soc": "BCM2711"},
    {"hostname": "board-b.example", "user": "orange", "pass": "b-pass", "soc": "RK3588"},
    {"hostname": ADDRESS, "user": USER, "pass": PASSWORD, "soc": "BCM2712"},
    {"hostname": "board-c.example", "user": "orange", "pass": "c-pass", "soc": "RK3588"},
]


class FakeKey:
    def __init__(self, data: str) -> None:
        self.data = data

    def get_name(self) -> str:
        return "ssh-ed25519"

    def get_base64(self) -> str:
        return self.data


class FakeStream:
    def __init__(self, data: bytes, code: int = 0) -> None:
        self.data, self.channel = data, self
        self.code = code
        self.written = b""

    def read(self) -> bytes:
        return self.data

    def recv_exit_status(self) -> int:
        return self.code

    def write(self, data: bytes) -> None:
        self.written += data

    def close(self) -> None:
        pass

    def shutdown_write(self) -> None:
        pass


class FakeClient:
    """What paramiko's ``SSHClient`` does that matters: the policy sees the key before the password."""

    keys: ClassVar[dict[str, str]] = {}
    log: ClassVar[list[tuple[str, Any]]] = []

    def __init__(self) -> None:
        self.policy: Any = None

    def set_missing_host_key_policy(self, policy: Any) -> None:
        self.policy = policy

    def load_system_host_keys(self) -> None:  # pragma: no cover - the runner must not call it
        raise AssertionError("the keys of this machine's user must not decide")

    def connect(
        self, hostname: str, username: str, password: str, timeout: float, **_: Any
    ) -> None:
        if hostname not in self.keys:
            raise OSError(f"could not resolve {hostname}")
        self.policy.missing_host_key(self, hostname, FakeKey(self.keys[hostname]))
        self.log.append(("auth", (hostname, username, password)))

    def exec_command(self, command: str, timeout: float | None = None) -> tuple[Any, Any, Any]:
        self.log.append(("exec", command))
        last = shlex.split(command.rsplit("&& ", 1)[-1])
        out = " ".join(last[1:]).encode() if last[0] == "echo" else b""
        return FakeStream(b""), FakeStream(out), FakeStream(b"")

    def close(self) -> None:
        pass


@pytest.fixture
def lab(tmp_path: Path) -> Lab:
    inventory = tmp_path / "devices.json"
    inventory.write_text(json.dumps({"devices": DEVICES}), encoding="utf-8")
    FakeClient.keys = {d["hostname"]: "KEY-" + d["hostname"] for d in DEVICES}
    FakeClient.log = []
    return Lab(tmp_path, inventory=inventory, client=FakeClient)


def test_nodes_are_named_by_board_and_others_are_not_lab_nodes(lab: Lab) -> None:
    assert lab.nodes() == ["node1", "node2", "node3"]
    assert lab.host("node1") == ADDRESS  # the Raspberry Pi 5 first, then the Orange Pi 5 Plus
    assert [lab.host("node2"), lab.host("node3")] == ["board-b.example", "board-c.example"]
    with pytest.raises(LabError, match="node4"):
        lab.run("node4", ["true"])


def test_a_name_in_the_inventory_wins(tmp_path: Path) -> None:
    inventory = tmp_path / "inv.json"
    devices = [dict(DEVICES[0], lab="helper1"), dict(DEVICES[2], lab="node1")]
    inventory.write_text(json.dumps({"devices": devices}), encoding="utf-8")
    lab = Lab(tmp_path, inventory=inventory, client=FakeClient)
    assert lab.nodes() == ["node1"]
    assert lab.helpers() == ["helper1"]


def test_the_inventory_comes_from_the_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    inventory = tmp_path / "elsewhere.json"
    inventory.write_text(json.dumps({"devices": DEVICES}), encoding="utf-8")
    monkeypatch.setenv("PATTERNSTUDIO_LAB_INVENTORY", str(inventory))
    assert Lab(tmp_path, client=FakeClient).nodes() == ["node1", "node2", "node3"]


def test_output_never_shows_the_inventory(lab: Lab) -> None:
    assert lab.run("node1", ["echo", ADDRESS, USER, PASSWORD]).out == "[address] [user] [password]"


def test_other_machines_and_addresses_are_hidden_too(lab: Lab) -> None:
    text = "old-pi.example desk-pass b-pass 192.168.1.20 at 127.0.0.1 /home/labuser/x pip"
    assert lab.nodes()  # the inventory is read, and what it holds is hidden from then on
    assert redact(text) == (
        "[address] [password] [password] [address] at 127.0.0.1 /home/[user]/x pip"
    )


def test_errors_name_the_node_and_not_the_machine(lab: Lab) -> None:
    FakeClient.keys.pop(ADDRESS)
    with pytest.raises(LabError, match="node1") as caught:
        lab.run("node1", ["true"])
    assert ADDRESS not in str(caught.value)
    assert "board-a" not in str(caught.value)


def test_commands_run_in_the_lab_folder(lab: Lab) -> None:
    lab.run("node2", ["echo", "x y"])
    command = [entry for kind, entry in FakeClient.log if kind == "exec"][-1]
    assert "~/patternstudio-lab/" in command
    assert command.endswith("&& echo 'x y'")


def test_unknown_host_key_changes_are_refused(lab: Lab, tmp_path: Path) -> None:
    lab.run("node1", ["true"])  # the first key is kept, under the node's name only
    known = (tmp_path / ".superpowers" / "lab" / "known_hosts").read_text(encoding="utf-8")
    assert known.split() == ["node1", "ssh-ed25519", "KEY-" + ADDRESS]
    FakeClient.keys[ADDRESS] = "ANOTHER-KEY"
    FakeClient.log = []
    with pytest.raises(LabError, match="node1"):
        lab.run("node1", ["true"])
    assert not [entry for kind, entry in FakeClient.log if kind == "auth"]  # no password sent


def _git(repo: Path, *args: str) -> None:
    subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True)


@pytest.fixture
def repo_with_both(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    (repo / "pkg").mkdir(parents=True)
    _git(repo, "init", "-q")
    (repo / ".gitignore").write_text("devices.json\n.env\n", encoding="utf-8")
    (repo / "devices.json").write_text("{}", encoding="utf-8")
    (repo / ".env").write_text("SECRET=1", encoding="utf-8")
    (repo / "pkg" / "a.py").write_text("x = 1\n", encoding="utf-8")
    (repo / "new.py").write_text("y = 2\n", encoding="utf-8")  # not committed, not ignored
    _git(repo, "add", ".gitignore", "pkg/a.py")
    return repo


def test_sync_leaves_private_files_out(repo_with_both: Path) -> None:
    files = set(files_to_sync(repo_with_both))
    assert not {"devices.json", ".env"} & files
    assert {".gitignore", "pkg/a.py", "new.py"} <= files


def test_sync_skips_files_deleted_but_not_yet_committed(repo_with_both: Path) -> None:
    (repo_with_both / "pkg" / "a.py").unlink()
    assert "pkg/a.py" not in files_to_sync(repo_with_both)


def test_sync_sends_an_archive_into_its_own_folder(lab: Lab, repo_with_both: Path) -> None:
    lab.repo = repo_with_both
    lab.sync("node3")
    command = [entry for kind, entry in FakeClient.log if kind == "exec"][-1]
    assert "tar -xzf -" in command
    assert remote.REMOTE_SRC in command


def test_down_removes_only_what_carries_the_label(lab: Lab) -> None:
    lab.down("node2")
    command = " ".join(entry for kind, entry in FakeClient.log if kind == "exec")
    assert "label=patternstudio-lab=1" in command
    assert "docker rm -f $(" not in command  # never every container
    assert "prune" not in command

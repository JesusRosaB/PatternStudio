"""``scripts/lab/remote.py``: the lab machines over SSH, with a fake SSH client and an invented inventory.

Nothing here opens a connection, and paramiko need not be installed.
"""

from __future__ import annotations

import base64
import json
import shlex
import subprocess
from pathlib import Path
from typing import Any, ClassVar

import pytest

from scripts.lab import labels, remote
from scripts.lab.remote import Lab, LabError, archive, files_to_sync, posix_path, redact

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


def _key(text: str) -> str:
    return base64.b64encode(text.encode()).decode()


class FakeKey:
    def __init__(self, data: str) -> None:
        self.data = data

    def get_name(self) -> str:
        return "ssh-ed25519"

    def get_base64(self) -> str:
        return self.data


class FakeStream:
    def __init__(self, data: bytes, code: int = 0, fail: BaseException | None = None) -> None:
        self.data, self.channel = data, self
        self.code, self.fail = code, fail
        self.written = b""

    def read(self) -> bytes:
        if self.fail is not None:
            raise self.fail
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
    code: ClassVar[int] = 0
    fail: ClassVar[BaseException | None] = None
    board_name: ClassVar[str] = "lab-board-7"

    def __init__(self) -> None:
        self.policy: Any = None

    def set_missing_host_key_policy(self, policy: Any) -> None:
        self.policy = policy

    def load_system_host_keys(self) -> None:  # pragma: no cover - the runner must not call it
        raise AssertionError("the keys of this machine's user must not decide")

    def connect(
        self, hostname: str, username: str, password: str, timeout: float, **_: Any
    ) -> None:
        self.log.append(("connect", hostname))
        if hostname not in self.keys:
            raise OSError(f"could not resolve {hostname} via fe80::1ff:fe23:4567:890a")
        self.policy.missing_host_key(self, hostname, FakeKey(self.keys[hostname]))
        self.log.append(("auth", (hostname, username, password)))

    def exec_command(
        self, command: str, timeout: float | None = None, get_pty: bool = False
    ) -> tuple[Any, Any, Any]:
        if command == "uname -n":
            return FakeStream(b""), FakeStream(self.board_name.encode() + b"\n"), FakeStream(b"")
        self.log.append(("exec", command))
        self.log.append(("pty", get_pty))
        inner = shlex.split(shlex.split(command)[-1])  # the script given to sh -c
        out = " ".join(inner[1:]).encode() if inner[0] == "echo" else b""
        return FakeStream(b""), FakeStream(out, self.code, self.fail), FakeStream(b"")

    def close(self) -> None:
        pass


def _execs() -> list[str]:
    return [entry for kind, entry in FakeClient.log if kind == "exec"]


@pytest.fixture
def told() -> list[str]:
    return []


@pytest.fixture
def lab(tmp_path: Path, told: list[str]) -> Lab:
    inventory = tmp_path / "devices.json"
    inventory.write_text(json.dumps({"devices": DEVICES}), encoding="utf-8")
    FakeClient.keys = {d["hostname"]: _key("KEY-" + d["hostname"]) for d in DEVICES}
    FakeClient.log, FakeClient.code, FakeClient.fail = [], 0, None
    made = Lab(tmp_path, inventory=inventory, client=FakeClient)
    made.known.tell = told.append
    return made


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


# ------------------------------------------------------------ redaction


def test_output_never_shows_the_inventory(lab: Lab) -> None:
    assert lab.run("node1", ["echo", ADDRESS, USER, PASSWORD]).out == "[address] [user] [password]"


def test_other_machines_and_addresses_are_hidden_too(lab: Lab) -> None:
    text = "old-pi.example desk-pass b-pass 192.168.1.20 at 127.0.0.1 /home/labuser/x pip"
    assert lab.nodes()  # the inventory is read, and what it holds is hidden from then on
    assert redact(text) == (
        "[address] [password] [password] [address] at 127.0.0.1 /home/[user]/x pip"
    )


def test_ipv6_mac_and_short_names_are_hidden_but_times_are_not(lab: Lab) -> None:
    text = (
        "fd7a:115c:a1e0::1 and 2001:db8:0:0:0:0:2:1 via ::1, mac 2c:cf:67:0a:1b:2c, "
        "host board-b says hi at 12:30:45, sha256:abcd"
    )
    assert lab.nodes()
    assert redact(text) == (
        "[address] and [address] via ::1, mac [mac], host [address] says hi at 12:30:45, sha256:abcd"
    )


def test_the_name_the_board_gives_itself_is_hidden(lab: Lab) -> None:
    lab.run("node2", ["true"])
    assert redact("container on lab-board-7 started") == "container on [address] started"


def test_errors_name_the_node_and_not_the_machine(lab: Lab) -> None:
    FakeClient.keys.pop(ADDRESS)
    with pytest.raises(LabError, match="node1") as caught:
        lab.run("node1", ["true"])
    assert ADDRESS not in str(caught.value)
    assert "board-a" not in str(caught.value)
    assert "fe80" not in str(caught.value)


def test_only_the_address_of_the_inventory_is_tried(lab: Lab) -> None:
    FakeClient.keys.pop(ADDRESS)
    with pytest.raises(LabError):
        lab.run("node1", ["true"])
    assert [entry for kind, entry in FakeClient.log if kind == "connect"] == [ADDRESS]


def test_an_unexpected_error_is_printed_redacted(
    lab: Lab, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def broken(*_: Any, **__: Any) -> Lab:
        raise RuntimeError(f"SSH said no to {USER}@{ADDRESS} with {PASSWORD}")

    monkeypatch.setattr(remote, "Lab", broken)
    monkeypatch.setattr(remote, "_quiet_paramiko", lambda: None)
    assert remote.main(["down", "node1"]) == 2
    assert (
        capsys.readouterr().out.strip()
        == "error: RuntimeError: SSH said no to [user]@[address] with [password]"
    )


# ------------------------------------------------------------ host keys


def test_unknown_host_key_changes_are_refused(lab: Lab, tmp_path: Path) -> None:
    lab.run("node1", ["true"])  # the first key is kept, under the node's name only
    known = (tmp_path / ".superpowers" / "lab" / "known_hosts").read_text(encoding="utf-8")
    assert known.split() == ["node1", "ssh-ed25519", _key("KEY-" + ADDRESS)]
    FakeClient.keys[ADDRESS] = _key("ANOTHER-KEY")
    FakeClient.log = []
    with pytest.raises(LabError, match="node1"):
        lab.run("node1", ["true"])
    assert not [entry for kind, entry in FakeClient.log if kind == "auth"]  # no password sent


def test_a_new_key_is_shown_with_its_fingerprint(lab: Lab, told: list[str]) -> None:
    lab.run("node1", ["true"])
    lab.run("node1", ["true"])
    expected = remote.fingerprint(_key("KEY-" + ADDRESS))
    assert expected.startswith("SHA256:") and not expected.endswith("=")
    assert len(told) == 1 and expected in told[0] and "node1" in told[0]
    assert "ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub" in told[0]
    assert ADDRESS not in told[0]


# ------------------------------------------------------------ commands and time limits


def test_commands_run_in_the_lab_folder_with_a_time_limit(lab: Lab) -> None:
    lab.run("node2", ["echo", "x y"], timeout_s=90)
    command = _execs()[-1]
    assert "~/patternstudio-lab/" in command
    assert "exec timeout -k 30 90 sh -c " in command
    assert shlex.split(shlex.split(command)[-1]) == ["echo", "x y"]


def test_commands_get_a_terminal_so_that_a_hang_up_ends_them(lab: Lab) -> None:
    lab.run("node2", ["true"])
    assert FakeClient.log[-1] == ("pty", True)


def test_a_command_over_its_time_limit_says_what_to_clean(lab: Lab) -> None:
    FakeClient.code = remote.TIMED_OUT
    result = lab.run("node3", ["sleep", "999"], timeout_s=5)
    assert result.code == 124
    assert "time limit of 5 s" in result.out
    assert "remote.py down node3" in result.out


def test_a_silent_connection_is_given_up_with_the_same_advice(lab: Lab) -> None:
    FakeClient.fail = TimeoutError()
    with pytest.raises(LabError, match=r"node2: no output .* down node2"):
        lab.run("node2", ["sleep", "999"])


def test_the_test_command_has_a_limit_of_hours_and_posix_paths(
    lab: Lab, repo_with_both: Path
) -> None:
    lab.repo = repo_with_both
    lab.test("node1", "tests\\integration\\test_x.py")
    command = _execs()[-1]
    assert "exec timeout -k 30 10800 sh -c " in command
    assert "tests/integration/test_x.py" in command
    assert "PATTERNSTUDIO_LAB" in command


def test_the_environment_of_another_job_can_be_added(lab: Lab, repo_with_both: Path) -> None:
    lab.repo = repo_with_both
    lab.test("node1", "tests/integration/test_x.py", env={"PATTERNSTUDIO_HA": "1"})
    assert "-e PATTERNSTUDIO_HA=1" in shlex.split(_execs()[-1])[-1]
    with pytest.raises(LabError, match="not a name"):
        lab.test("node1", "tests/integration/test_x.py", env={"A;rm -rf ~": "1"})


def test_paths_typed_on_windows_become_relative_posix_paths(tmp_path: Path) -> None:
    assert posix_path("tests\\integration\\a.py", tmp_path) == "tests/integration/a.py"
    assert posix_path(str(tmp_path / "tests" / "b.py"), tmp_path) == "tests/b.py"
    with pytest.raises(LabError, match="not inside"):
        posix_path(str(tmp_path.parent / "elsewhere.py"), tmp_path)


# ------------------------------------------------------------ what is sent


def _git(repo: Path, *args: str) -> str:
    done = subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True)
    return done.stdout.decode()


@pytest.fixture
def repo_with_both(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    (repo / "pkg").mkdir(parents=True)
    _git(repo, "init", "-q")
    (repo / ".gitignore").write_text("devices.json\n.env\n", encoding="utf-8")
    (repo / "devices.json").write_text("{}", encoding="utf-8")
    (repo / ".env").write_text("SECRET=1", encoding="utf-8")
    (repo / "pkg" / "a.py").write_text("x = 1\n", encoding="utf-8")
    (repo / "new.py").write_text("y = 2\n", encoding="utf-8")  # neither tracked nor ignored
    (repo / "devices (1).json").write_text(json.dumps(DEVICES), encoding="utf-8")  # a copy
    _git(repo, "add", ".gitignore", "pkg/a.py")
    return repo


def test_sync_leaves_private_files_out(repo_with_both: Path) -> None:
    files = set(files_to_sync(repo_with_both))
    assert not {"devices.json", ".env"} & files
    assert files == {".gitignore", "pkg/a.py"}  # untracked files never go, a renamed copy neither


def test_a_tracked_file_with_a_private_name_stops_the_sync(repo_with_both: Path) -> None:
    _git(repo_with_both, "add", "devices (1).json")
    with pytest.raises(LabError, match=r"devices \(1\)\.json"):
        files_to_sync(repo_with_both)


def test_a_tracked_file_that_holds_a_password_stops_the_sync(
    lab: Lab, repo_with_both: Path
) -> None:
    (repo_with_both / "notes.txt").write_text(f"login {PASSWORD}\n", encoding="utf-8")
    _git(repo_with_both, "add", "notes.txt")
    with pytest.raises(LabError, match="notes.txt holds a password"):
        archive(repo_with_both)


def test_links_are_never_followed(repo_with_both: Path) -> None:
    blob = (
        subprocess.run(
            ["git", "-C", str(repo_with_both), "hash-object", "-w", "--stdin"],
            input=b"../devices.json",
            check=True,
            capture_output=True,
        )
        .stdout.decode()
        .strip()
    )
    _git(repo_with_both, "update-index", "--add", "--cacheinfo", f"120000,{blob},link.json")
    (repo_with_both / "link.json").write_text("{}", encoding="utf-8")  # as a checkout without links
    assert "link.json" not in files_to_sync(repo_with_both)


def test_sync_skips_files_deleted_but_not_yet_committed(repo_with_both: Path) -> None:
    (repo_with_both / "pkg" / "a.py").unlink()
    assert "pkg/a.py" not in files_to_sync(repo_with_both)


def test_sync_sends_an_archive_into_its_own_folder_without_a_terminal(
    lab: Lab, repo_with_both: Path
) -> None:
    lab.repo = repo_with_both
    lab.sync("node3")
    command = _execs()[-1]
    assert "tar -xzf -" in command
    assert remote.REMOTE_SRC in command
    assert FakeClient.log[-1] == ("pty", False)  # a terminal would change the bytes of the archive


def test_down_removes_only_what_carries_the_label(lab: Lab) -> None:
    lab.down("node2")
    command = " ".join(_execs())
    assert "label=patternstudio-lab=1" in command
    assert "docker rm -f $(" not in command  # never every container
    assert "prune" not in command


# ------------------------------------------------------------ labels of what the tests start


def test_without_the_lab_runner_docker_commands_stay_as_they_are() -> None:
    assert labels.with_label(["run", "--rm", "img"], enabled=False) == ["run", "--rm", "img"]


@pytest.mark.parametrize(
    ("args", "expected"),
    [
        (["run", "-d", "img"], ["run", "--label", labels.LABEL, "-d", "img"]),
        (["build", "-q", "."], ["build", "--label", labels.LABEL, "-q", "."]),
        (["network", "create", "n"], ["network", "create", "--label", labels.LABEL, "n"]),
        (["volume", "create", "v"], ["volume", "create", "--label", labels.LABEL, "v"]),
        (["rm", "-f", "x"], ["rm", "-f", "x"]),
        (["exec", "x", "run"], ["exec", "x", "run"]),
    ],
)
def test_what_makes_something_is_labelled(args: list[str], expected: list[str]) -> None:
    assert labels.with_label(args, enabled=True) == expected


def test_every_service_of_a_compose_stack_is_labelled(tmp_path: Path) -> None:
    base = tmp_path / "compose.yml"
    base.write_text("services:\n  kafka: {image: k}\n  api: {image: a}\n", encoding="utf-8")
    override = tmp_path / "override.yml"
    override.write_text("services:\n  api:\n    ports: !reset []\n", encoding="utf-8")
    args = ["compose", "-p", "x", "-f", str(base), "-f", str(override), "up", "-d"]
    labelled = labels.with_label(args, enabled=True)
    assert labelled[:7] == args[:7] and labelled[9:] == ["up", "-d"]
    assert labelled[7] == "-f"
    extra = Path(labelled[8]).read_text(encoding="utf-8")
    for service in ("api", "kafka"):
        assert f'  {service}:\n    labels:\n      patternstudio-lab: "1"\n' in extra


def test_the_lab_runner_turns_labels_on(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PATTERNSTUDIO_LAB", "1")
    assert labels.with_label(["run", "img"]) == ["run", "--label", labels.LABEL, "img"]
    monkeypatch.delenv("PATTERNSTUDIO_LAB")
    assert labels.with_label(["run", "img"]) == ["run", "img"]

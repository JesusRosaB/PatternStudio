"""``scripts/lab/programme.py``: the board programme of 3.0, with a fake lab.

Nothing here opens a connection: the lab is a fake that answers each script with what a board would.
"""

from __future__ import annotations

import io
import json
import re
import subprocess
import tarfile
from pathlib import Path

import pytest

from scripts.lab import programme, remote
from scripts.lab.programme import NODES, Programme, ProgrammeError, cut_script, main
from scripts.lab.remote import Result

PASSWORD = "inventory-Pa55word"  # as if read from the inventory
LAN = {"node1": "10.20.0.11", "node2": "10.20.0.12", "node3": "10.20.0.13"}
MODELS = {
    "node1": "Raspberry Pi 5 Model B Rev 1.0",
    "node2": "RK3588 OPi 5 Plus",
    "node3": "RK3588 OPi 5 Plus",
    "node4": "Raspberry Pi 4 Model B Rev 1.5",
    "helper1": "Mac mini",
}


class FakeLab:
    """What ``remote.Lab`` does that the programme uses. Each script gets an answer that holds an
    address of the LAN and the password of the inventory, as careless output of a board could."""

    def __init__(
        self, nodes: list[str] | None = None, models: dict[str, str] | None = None
    ) -> None:
        self._nodes = nodes or ["node1", "node2", "node3", "node4"]
        self.models = {**MODELS, **(models or {})}
        self.calls: list[tuple[str, str, bytes | None]] = []
        remote._hide(PASSWORD, "[password]")

    def nodes(self) -> list[str]:
        return list(self._nodes)

    def helpers(self) -> list[str]:
        return ["helper1"]

    def lan_address(self, node: str) -> str:
        self.calls.append((node, "lan_address", None))
        return LAN[node]

    def shell(
        self, node: str, script: str, timeout_s: float = 600.0, data: bytes | None = None
    ) -> Result:
        self.calls.append((node, script, data))
        if "device-tree/model" in script:
            out = f"model={self.models[node]}\n"
        else:
            out = f"ok from {LAN.get(node, '10.0.0.9')} with {PASSWORD}\nresult=1\n"
        return Result(0, remote.redact(out))

    def facts(self, node: str) -> dict[str, str]:
        self.calls.append((node, "facts", None))
        return {"model": self.models[node], "address": LAN.get(node, "10.0.0.9"), "pw": PASSWORD}


@pytest.fixture
def lab() -> FakeLab:
    return FakeLab()


def _run(
    argv: list[str], lab: FakeLab, out: Path, capsys: pytest.CaptureFixture[str]
) -> tuple[int, str]:
    code = main([*argv, "--out", str(out)], lab=lab)
    return code, capsys.readouterr().out


def _touched(lab: FakeLab) -> set[str]:
    return {node for node, _, _ in lab.calls}


# --- power and network cuts ----------------------------------------------------------------------


def test_a_power_cut_is_refused_without_the_owner_consent(
    lab: FakeLab, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out = _run(["loss", "node2", "--by", "power"], lab, tmp_path, capsys)
    assert code == 2
    assert "--owner-consent" in out
    assert lab.calls == []  # not even a connection


def test_a_power_cut_with_consent_is_never_made_by_the_programme(
    lab: FakeLab, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _run(["loss", "node2", "--by", "power", "--owner-consent", "run-7"], lab, tmp_path, capsys)
    scripts = " ".join(script for _, script, _ in lab.calls)
    for word in ("reboot", "poweroff", "shutdown", "sysrq", "halt", "systemctl"):
        assert word not in scripts


def test_a_network_cut_is_an_nft_rule_that_ends_by_itself_after_five_minutes() -> None:
    script = cut_script(["10.20.0.12", "10.20.0.13"], [9094, 19093, 8000])
    assert "nft" in script
    assert "flags timeout" in script
    assert (
        "timeout 5m" in script
    )  # the kernel forgets each element after 5 min, whatever happens here
    assert f"table inet {programme.CUT_TABLE}" in script
    assert "delete table inet " + programme.CUT_TABLE in script  # and the table goes too
    with pytest.raises(ProgrammeError, match="5"):
        cut_script(["10.20.0.12"], [9094], minutes=6)


def test_a_network_cut_touches_only_the_lab_ports_and_addresses() -> None:
    script = cut_script(["10.20.0.12"], [9094, 8000])
    elements = re.search(r"elements = \{([^}]*)\}", script)
    assert elements is not None
    assert sorted(e.strip() for e in elements.group(1).split(",")) == [
        "10.20.0.12 . 8000",
        "10.20.0.12 . 9094",
    ]
    # every rule that drops matches the set: no policy drop, no bare drop of everything
    drops = [line.strip() for line in script.splitlines() if "drop" in line]
    assert drops and all("@cut" in line for line in drops)
    assert "policy drop" not in script
    for wrong in ([22], [2222], [5432]):  # SSH, and ports that are not the lab's
        with pytest.raises(ProgrammeError):
            cut_script(["10.20.0.12"], wrong)
    for peer in ("8.8.8.8", "100.101.102.103", "0.0.0.0/0", "10.20.0.0/16", "node2"):
        with pytest.raises(ProgrammeError):
            cut_script([peer], [9094])


def test_the_network_loss_cuts_a_node_off_from_the_other_two_only(
    lab: FakeLab, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    plan = Programme(lab, tmp_path).cut_plan("node2")
    assert plan.node == "node2"
    assert sorted(plan.peers) == [LAN["node1"], LAN["node3"]]
    assert 22 not in plan.ports


# --- only node1-3 --------------------------------------------------------------------------------


def test_nothing_runs_on_a_machine_other_than_node1_to_node3(
    lab: FakeLab, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert NODES == ("node1", "node2", "node3")
    made = Programme(lab, tmp_path)
    for other in ("node4", "helper1", "node0"):
        with pytest.raises(ProgrammeError):
            made.shell(other, "true")
    code, _ = _run(["loss", "node4", "--by", "network"], lab, tmp_path, capsys)
    assert code == 2
    code, _ = _run(["checks", "--only", "facts"], lab, tmp_path, capsys)
    assert code == 0
    assert _touched(lab) <= set(NODES)
    assert _touched(lab) == set(NODES)


def test_a_board_that_is_not_the_expected_one_stops_everything(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    lab = FakeLab(models={"node1": "Raspberry Pi 4 Model B Rev 1.5"})  # a "lab" field gone wrong
    code, out = _run(["checks", "--only", "facts"], lab, tmp_path, capsys)
    assert code == 2
    assert "node1" in out and "Raspberry Pi 5" in out
    assert all("device-tree/model" in script for _, script, _ in lab.calls)


def test_a_lab_without_the_three_boards_is_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    lab = FakeLab(nodes=["node1", "node2"])
    code, out = _run(["checks", "--only", "facts"], lab, tmp_path, capsys)
    assert code == 2
    assert "node3" in out
    assert lab.calls == []


# --- redaction -----------------------------------------------------------------------------------


def test_every_output_passes_redact(
    lab: FakeLab, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out = _run(["checks", "--only", "facts,sd"], lab, tmp_path, capsys)
    assert code == 0
    written = "".join(p.read_text(encoding="utf-8") for p in tmp_path.rglob("*") if p.is_file())
    for text in (out, written):
        assert PASSWORD not in text
        for address in LAN.values():
            assert address not in text
    assert "[address]" in written or "[password]" in written


def test_the_programme_hides_the_secrets_of_the_cluster_too(tmp_path: Path) -> None:
    env = "PATTERNSTUDIO_NODE=1\nPATTERNSTUDIO_BROKER_PASSWORD=cluster-secret-0123\n# a comment\n"
    programme.hide_env(env)
    assert "cluster-secret-0123" not in remote.redact("the password is cluster-secret-0123")
    assert "PATTERNSTUDIO_NODE=1" in remote.redact("PATTERNSTUDIO_NODE=1")


# --- reports -------------------------------------------------------------------------------------


def test_the_report_names_the_commit_and_the_sd_storage(tmp_path: Path) -> None:
    (tmp_path / "commit.json").write_text(json.dumps({"commit": "0123abcd" * 5}), encoding="utf-8")
    sd = {
        "node1": {
            "disk": "mmcblk0",
            "disk_mmc_type": "SD",
            "fsync_p50_ms": 2.5,
            "fsync_p99_ms": 9.1,
            "written_bytes_per_hour": 123456789,
            "note": f"seen at {LAN['node1']}",
        }
    }
    (tmp_path / "sd.json").write_text(json.dumps(sd), encoding="utf-8")
    (tmp_path / "regex.json").write_text(json.dumps({"node1": {"ratio": 1.2}}), encoding="utf-8")
    text = programme.report(tmp_path)
    assert "0123abcd" * 5 in text
    assert "SD" in text and "fsync" in text and "written" in text
    assert "regex" in text
    assert LAN["node1"] not in text
    assert (tmp_path / "report.md").read_text(encoding="utf-8") == text


# --- what reaches the boards ---------------------------------------------------------------------


def _repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir()

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True
        ).stdout.strip()

    git("init", "-q")
    git("config", "user.email", "lab@example.invalid")
    git("config", "user.name", "lab")
    (repo / "a.txt").write_text("tracked\n", encoding="utf-8")
    git("add", "a.txt")
    git("commit", "-q", "-m", "one")
    (repo / "untracked.txt").write_text("not committed\n", encoding="utf-8")
    (repo / "a.txt").write_text("changed but not committed\n", encoding="utf-8")
    return repo


def test_code_reaches_the_boards_as_git_archive_of_a_commit(tmp_path: Path) -> None:
    repo = _repo(tmp_path)
    commit, data = programme.archive_of(repo, "HEAD")
    assert re.fullmatch(r"[0-9a-f]{40}", commit)
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as tar:
        names = tar.getnames()
        member = tar.extractfile("a.txt")
        assert member is not None
        assert member.read() == b"tracked\n"  # the commit, not the working tree
    assert "untracked.txt" not in names


def test_a_commit_that_holds_a_private_file_is_not_sent(tmp_path: Path) -> None:
    repo = _repo(tmp_path)
    (repo / ".env.lab").write_text("KEY=1\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "-f", ".env.lab"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "two"], check=True)
    with pytest.raises(ProgrammeError, match="private"):
        programme.archive_of(repo, "HEAD")


def test_shipping_writes_the_commit_next_to_the_code(lab: FakeLab, tmp_path: Path) -> None:
    repo = _repo(tmp_path)
    made = Programme(lab, tmp_path / "out", repo=repo)
    commit = made.ship("node2", "HEAD", "src")
    node, script, data = lab.calls[-1]
    assert node == "node2" and data
    assert commit in script and ".ps3-lab-commit" in script


# --- the other subcommands -----------------------------------------------------------------------


@pytest.mark.parametrize(
    "argv",
    [
        ["soak", "--hours", "24"],
        ["capacity"],
        ["loss", "node1", "--by", "network", "--times", "5"],
    ],
)
def test_later_subcommands_parse_and_touch_only_the_boards(
    argv: list[str], lab: FakeLab, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out = _run([*argv, "--dry-run"], lab, tmp_path, capsys)
    assert code == 0, out
    assert _touched(lab) <= set(NODES)
    assert PASSWORD not in out


def test_resources_of_the_programme_carry_its_prefix() -> None:
    for name in (
        programme.PROJECT,
        programme.TRAFFIC,
        programme.IMAGE_RUNTIME,
        programme.IMAGE_API,
    ):
        assert name.startswith(programme.PREFIX)
    assert programme.PREFIX == "ps3-lab-"
    assert all(port < 32768 for port in programme.LAB_PORTS)

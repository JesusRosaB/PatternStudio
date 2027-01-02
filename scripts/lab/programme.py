"""The board programme of 3.0 (criteria 7-9): checks, install of 2.1.0, upgrade to 3.0, and the runs after.

    python scripts/lab/programme.py checks [--only facts,sd,images,native,regex,sharedkeys,state,snapshot,latency,compare]
    python scripts/lab/programme.py install [--from STEP] [--only STEP]     # 2.1.0 by its own guide
    python scripts/lab/programme.py upgrade [--from STEP] [--only STEP]     # to this commit by the guide of 3.0
    python scripts/lab/programme.py loss NODE --by {network,power} [--times N] [--owner-consent RUN_ID]
    python scripts/lab/programme.py soak --hours 24
    python scripts/lab/programme.py capacity
    python scripts/lab/programme.py report DIR

Only ``node1`` (the Raspberry Pi 5) and ``node2`` and ``node3`` (the Orange Pi 5 Plus) are ever
touched: the programme refuses any other name, and stops before anything else when the model that a
board reports is not the one expected. The connection, the inventory and the redaction are those of
``remote.py``; every line printed or written passes through :func:`remote.redact`, which also hides
the secrets of the cluster once the programme has read them (:func:`hide_env`).

Code reaches the boards as ``git archive`` of a commit (never the working tree), into
``~/patternstudio-lab/ps3-lab/<dir>`` with the commit in ``.ps3-lab-commit``; images are built there.
Everything the programme makes on a board has the prefix ``ps3-lab-`` (containers, images, the
Compose project), or lives in that folder. Results go to ``.superpowers/lab/<date>/`` (ignored by
git), one JSON file per check, and ``report DIR`` puts them together. Every report names the commit
and the SD storage of each board.

A network cut (``loss --by network``) is an ``nft`` table whose one set holds the addresses of the
other two boards with the ports of the lab; every element has a timeout of 5 minutes, so the kernel
ends the cut by itself whatever happens to this program or to the connection, and SSH and every other
service of the board stay reachable. A power cut is never made by the programme: ``--by power``
needs ``--owner-consent RUN_ID`` (the owner's consent for that run) and only observes one made by a
person.
"""

from __future__ import annotations

import argparse
import ast
import concurrent.futures
import datetime
import io
import ipaddress
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tarfile
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

if __package__ in (None, ""):  # run as a script
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scripts.lab import remote
from scripts.lab.remote import LabError, Result, redact

ROOT = Path(__file__).resolve().parents[2]
NODES = ("node1", "node2", "node3")
# what /proc/device-tree/model must say: a Raspberry Pi 4 or a Mac is never a lab node
MODELS = {
    "node1": ("Raspberry Pi 5",),
    "node2": ("RK3588", "5 Plus"),
    "node3": ("RK3588", "5 Plus"),
}
PREFIX = "ps3-lab-"
PROJECT = PREFIX + "ha"  # the Compose project of the cluster (the guides name it patternstudio-ha)
TRAFFIC = PREFIX + "traffic"
RECEIVER = PREFIX + "receiver"  # of the webhooks, on node1
RECEIVER_PORT = 18080
RECEIVER_HEADER, RECEIVER_SECRET = "X-Lab", "header-secret-of-the-lab"
IMAGE_RUNTIME = PREFIX + "runtime"
IMAGE_API = PREFIX + "api"
LABEL = "ps3-lab=1"
BASE = "$HOME/patternstudio-lab/ps3-lab"  # on a board
ETC = BASE + "/etc"  # what the guides put in /etc/patternstudio and /srv/patternstudio
CONTROLLER_PORT = 19093  # 9093 of the guides is taken on a board by a Kafka of its owner
LAB_PORTS = (9094, CONTROLLER_PORT, 8000)
CUT_TABLE = "ps3_lab_cut"
CUT_MINUTES = 5
MIN_FREE_BYTES = 10 * 10**9
LOCAL = ROOT / ".superpowers" / "lab" / "ps3-lab"  # PKI and env files of the cluster, on this PC

_PRIVATE_NETS = [ipaddress.ip_network(n) for n in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")]
_FORBIDDEN = ("reboot", "poweroff", "shutdown", "sysrq", "halt", "systemctl")


class ProgrammeError(Exception):
    """The programme cannot go on; the message names nodes, never machines."""


# --- secrets, archives, cuts, reports ------------------------------------------------------------


def hide_env(text: str) -> None:
    """Every value of an env file of the cluster that is a secret is hidden from then on."""
    for line in text.splitlines():
        name, eq, value = line.partition("=")
        if not eq or line.lstrip().startswith("#"):
            continue
        if re.search(r"PASSWORD|TOKEN|CLUSTER_ID|SECRET", name) and len(value.strip()) >= 8:
            remote._hide(value.strip(), "[password]")


def _git(repo: Path, *args: str) -> bytes:
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True).stdout


def archive_of(repo: Path, ref: str) -> tuple[str, bytes]:
    """The commit of ``ref`` and a gzipped ``git archive`` of it. A tracked file with a private
    name, or one that holds a password of the inventory, stops it."""
    commit = _git(repo, "rev-parse", "--verify", ref + "^{commit}").decode().strip()
    names = _git(repo, "ls-tree", "-r", "--name-only", "-z", commit).decode().split("\0")
    private = sorted(n for n in names if n and remote._private(n))
    if private:
        raise ProgrammeError(f"{ref} holds files that look private: {', '.join(private)}")
    data = _git(
        repo, "-c", "core.autocrlf=false", "-c", "core.eol=lf", "archive", "--format=tar.gz", commit
    )
    with remote._hidden_lock:
        passwords = [v.encode() for v, shown in remote._hidden.items() if shown == "[password]"]
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as tar:
        for member in tar:
            handle = tar.extractfile(member) if member.isfile() else None
            if handle is not None and any(p in handle.read() for p in passwords):
                raise ProgrammeError(f"{member.name} holds a password; nothing sent")
    return commit, data


def _private_ipv4(text: str) -> str:
    try:
        address = ipaddress.IPv4Address(text)
    except ValueError as exc:
        raise ProgrammeError(f"not one IPv4 address: {text!r}") from exc
    if not any(address in net for net in _PRIVATE_NETS):
        raise ProgrammeError(f"not an address of the lab's network: {text}")
    return str(address)


def cut_script(peers: Sequence[str], ports: Sequence[int], minutes: int = CUT_MINUTES) -> str:
    """``nft`` input that cuts this board off from ``peers`` on the lab's ``ports``, both ways.

    Each element of the set ends after ``minutes`` by itself (a timeout in the kernel), so the
    cut ends even if nothing here runs any more; the table is deleted afterwards too. Nothing but
    the pairs (peer, port) of the set is dropped: SSH and the other services of the board stay."""
    if not 1 <= minutes <= CUT_MINUTES:
        raise ProgrammeError(f"a cut lasts at most {CUT_MINUTES} minutes, not {minutes}")
    if not peers or not ports:
        raise ProgrammeError("a cut needs peers and ports")
    for port in ports:
        if port not in LAB_PORTS:
            raise ProgrammeError(f"port {port} is not one of the lab's ports {LAB_PORTS}")
    addresses = [_private_ipv4(p) for p in peers]
    elements = ", ".join(f"{a} . {p}" for a in addresses for p in ports)
    # prerouting sees what comes from the network and what containers send (before Docker's NAT);
    # output what processes of the board send. tcp sport: the answers of a connection of ours
    return f"""nft -f - <<'NFT'
table inet {CUT_TABLE} {{
  set cut {{
    type ipv4_addr . inet_service
    flags timeout
    timeout {minutes}m
    elements = {{ {elements} }}
  }}
  chain pre {{
    type filter hook prerouting priority -350; policy accept;
    ip saddr . tcp dport @cut drop
    ip saddr . tcp sport @cut drop
    ip daddr . tcp dport @cut drop
    ip daddr . tcp sport @cut drop
  }}
  chain out {{
    type filter hook output priority -350; policy accept;
    ip daddr . tcp dport @cut drop
    ip daddr . tcp sport @cut drop
  }}
}}
NFT
nohup setsid sh -c 'sleep {minutes * 60 + 30}; nft delete table inet {CUT_TABLE}' >/dev/null 2>&1 &
"""


@dataclass(frozen=True)
class CutPlan:
    node: str
    peers: tuple[str, ...]
    ports: tuple[int, ...]
    minutes: int = CUT_MINUTES

    def script(self) -> str:
        return cut_script(self.peers, self.ports, self.minutes)


def _table(rows: dict[str, Any]) -> list[str]:
    if not isinstance(rows, dict) or not rows:
        return [f"    {json.dumps(rows)}"]
    if all(isinstance(v, dict) for v in rows.values()):
        keys = sorted({k for v in rows.values() for k in v})
        out = ["| | " + " | ".join(keys) + " |", "|---|" + "---|" * len(keys)]
        for name, values in rows.items():
            out.append(f"| {name} | " + " | ".join(str(values.get(k, "")) for k in keys) + " |")
        return out
    return [f"- {k}: {v}" for k, v in rows.items()]


def report(folder: Path) -> str:
    """``folder/report.md`` from the JSON files of the folder: the commit, the SD storage of each
    board, then one section for each file. Redacted, like everything the programme writes."""
    found = {
        p.stem: json.loads(p.read_text(encoding="utf-8")) for p in sorted(folder.glob("*.json"))
    }
    commit = found.pop("commit", {}).get("commit", "unknown")
    lines = [
        f"# Board programme: {folder.name}",
        "",
        f"Commit: `{commit}`",
        "",
        "## SD storage",
        "",
    ]
    sd = found.pop("sd", None)
    if sd:
        lines += _table(sd)
        lines += [
            "",
            "fsync: latency of a 4 KiB write with fsync; written: bytes written per hour.",
        ]
    else:
        lines.append(
            "Not measured in this folder: fsync latency and bytes written per hour unknown."
        )
    for name, data in found.items():
        lines += ["", f"## {name}", ""] + _table(data)
    text = redact("\n".join(lines) + "\n")
    (folder / "report.md").write_text(text, encoding="utf-8", newline="\n")
    return text


# --- scripts that run on a board -----------------------------------------------------------------

_MODEL = "echo \"model=$(tr -d '\\0' < /proc/device-tree/model 2>/dev/null)\""

BOARD = ROOT / "scripts" / "lab" / "board"  # the tools that run on a board, shipped with the code
RULES_21: list[dict[str, Any]] = json.loads((BOARD / "rules_2_1.json").read_text(encoding="utf-8"))


def _prelude(version: str) -> str:
    """The aliases of the guides, with the lab's paths and project (bash, as the guides are)."""
    compose = (
        "docker compose -p "
        + PROJECT
        + " --env-file $E/node.env -f $B/{}/docker-compose.ha.yml -f $B/lab.yml"
    )
    return f"""set -e
B="{BASE}"; E="{ETC}"
shopt -s expand_aliases
alias ha21='{compose.format("2.1")}'
alias ha='{compose.format(version)}'  # the guide of that version calls its own file ha
K=$(sed -n 's/^x-kafka-image: &kafka-image //p' "$B/{version}/docker-compose.ha.yml")
as_root() {{ docker run --rm --user 0 -v "$1:/d" --entrypoint sh "$K" -c "$2"; }}
set -a; . "$E/node.env"; set +a
cd "$B/{version}"
"""


def _bash(version: str, body: str) -> str:
    return "bash -c " + shlex.quote(_prelude(version) + body)


LAB_YML = """# The lab only: 9093 is taken on a board, so the controllers listen on 19093
services:
  kafka:
    environment:
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@${PATTERNSTUDIO_HOST_1:?}:19093,2@${PATTERNSTUDIO_HOST_2:?}:19093,3@${PATTERNSTUDIO_HOST_3:?}:19093
      KAFKA_LISTENERS: CLIENTS://:9094,CONTROLLER://:19093
    ports: !override
      - "${PATTERNSTUDIO_BIND_ADDRESS:?}:9094:9094"
      - "${PATTERNSTUDIO_BIND_ADDRESS:?}:19093:19093"
  # the receiver of the webhooks is on node1, with http:// (as in test_upgrade_from_2_1.py)
  api:
    environment:
      PATTERNSTUDIO_API_ALLOW_PRIVATE_WEBHOOKS: "1"
      PATTERNSTUDIO_API_WEBHOOK_ALLOW_HTTP: "true"
"""

_WAIT_HEALTHY = f"""
wait_healthy() {{  # every service named healthy, within $2 s
  end=$(( $(date +%s) + $2 ))
  while :; do
    bad=""
    for s in $1; do
      state=$(docker inspect -f '{{{{if .State.Health}}}}{{{{.State.Health.Status}}}}{{{{else}}}}{{{{.State.Status}}}}{{{{end}}}}' {PROJECT}-$s-1 2>/dev/null || echo missing)
      [ "$state" = healthy ] || bad="$bad $s:$state"
    done
    [ -z "$bad" ] && {{ echo "healthy: $1"; return 0; }}
    [ $(date +%s) -ge $end ] && {{ echo "not healthy:$bad"; return 1; }}
    sleep 5
  done
}}
"""


# --- the programme -------------------------------------------------------------------------------


@dataclass
class Step:
    name: str
    nodes: tuple[str, ...]
    run: Callable[[str], Result]
    parallel: bool = True


class Programme:
    def __init__(
        self,
        lab: Any,
        out: Path,
        repo: Path = ROOT,
        say: Callable[[str], None] | None = None,
        ref: str = "HEAD",
    ) -> None:
        self.lab, self.out, self.repo = lab, out, repo
        # the code of 3.0 on the boards: its images, the judge and the guide's files come from it
        self.commit = _git(repo, "rev-parse", "--verify", ref + "^{commit}").decode().strip()
        self.out.mkdir(parents=True, exist_ok=True)
        self._say = say or _print
        self._verified = False
        self._lan: dict[str, str] = {}

    # -- output, always redacted
    def say(self, text: str) -> None:
        clean = redact(text)
        self._say(clean)
        with (self.out / "log.txt").open("a", encoding="utf-8", newline="\n") as log:
            log.write(f"{datetime.datetime.now().isoformat(timespec='seconds')} {clean}\n")

    def record(self, name: str, data: Any) -> Path:
        path = self.out / f"{name}.json"
        path.write_text(redact(json.dumps(data, indent=2, sort_keys=True)) + "\n", encoding="utf-8")
        return path

    def keep(self, name: str, text: str) -> None:
        (self.out / name).write_text(redact(text), encoding="utf-8", newline="\n")

    # -- the boards
    def verify_boards(self) -> None:
        """node1-3 are in the lab and are the boards expected; otherwise nothing runs."""
        if self._verified:
            return
        missing = [n for n in NODES if n not in self.lab.nodes()]
        if missing:
            raise ProgrammeError(f"the lab has no {', '.join(missing)}; nothing was run")
        for node in NODES:
            answer = self.lab.shell(node, _MODEL, 60.0)
            model = answer.out.strip().partition("model=")[2]
            if not all(part in model for part in MODELS[node]):
                raise ProgrammeError(
                    f"{node} says it is {model!r}, not a {' '.join(MODELS[node])}: stopped"
                )
        self._verified = True

    def _check(self, node: str) -> None:
        if node not in NODES:
            raise ProgrammeError(f"{node}: the programme runs only on {', '.join(NODES)}")

    def shell(
        self, node: str, script: str, timeout_s: float = 600.0, data: bytes | None = None
    ) -> Result:
        self._check(node)
        if any(word in script for word in _FORBIDDEN):
            raise ProgrammeError(f"{node}: a script that could stop the board was refused")
        self.verify_boards()
        result = self.lab.shell(node, script, timeout_s, data)
        return Result(result.code, redact(result.out))

    def each(self, nodes: Iterable[str], fn: Callable[[str], Any]) -> dict[str, Any]:
        nodes = list(nodes)
        for node in nodes:
            self._check(node)
        with concurrent.futures.ThreadPoolExecutor(len(nodes) or 1) as pool:
            return dict(zip(nodes, pool.map(fn, nodes), strict=True))

    def lan(self, node: str) -> str:
        self._check(node)
        if node not in self._lan:
            self._lan[node] = _private_ipv4(self.lab.lan_address(node))
        return self._lan[node]

    def ship(self, node: str, ref: str, dest: str) -> str:
        """``git archive`` of ``ref`` into ``BASE/dest`` on ``node``, unless that commit is there
        already; the commit goes to ``.ps3-lab-commit``. Returns the commit."""
        commit, data = archive_of(self.repo, ref)
        target = f"{BASE}/{dest}"
        script = (
            f'if [ "$(cat {target}/.ps3-lab-commit 2>/dev/null)" = {commit} ]; then '
            f"cat > /dev/null; echo already {commit}; exit 0; fi; "
            f"rm -rf {target} && mkdir -p {target} && tar -xzf - -m -C {target} && "
            f"echo {commit} > {target}/.ps3-lab-commit && echo shipped {commit} "
            f"$(find {target} -type f | wc -l) files"
        )
        result = self.shell(node, script, 600.0, data)
        if result.code:
            raise ProgrammeError(f"{node}: shipping {ref} failed: {result.out[-500:]}")
        return commit

    def free_bytes(self, node: str) -> int:
        result = self.shell(
            node, "df -B1 --output=avail \"$(docker info -f '{{.DockerRootDir}}')\" | tail -1"
        )
        try:
            return int(result.out.strip().splitlines()[-1])
        except (ValueError, IndexError) as exc:
            raise ProgrammeError(f"{node}: free space unknown: {result.out[-200:]}") from exc

    def _values(self, out: str) -> dict[str, str]:
        pairs = (line.split("=", 1) for line in out.splitlines() if re.match(r"^[a-z_0-9]+=", line))
        return {k.strip(): v.strip() for k, v in pairs}

    # -- checks (step 2)
    def checks(self, only: Sequence[str], sd_seconds: int = 300) -> int:
        self.verify_boards()
        commit = self.commit
        self.record("commit", {"commit": commit})
        failed = 0
        for name in only:
            self.say(f"check {name}")
            try:
                ok = getattr(self, "check_" + name)(commit=commit, sd_seconds=sd_seconds)
            except (ProgrammeError, LabError) as exc:
                self.say(f"check {name}: {exc}")
                ok = False
            failed += not ok
            self.say(f"check {name}: {'done' if ok else 'MISSED or failed'}")
        return 1 if failed else 0

    def check_facts(self, **_: Any) -> bool:
        self.record("facts", self.each(NODES, self.lab.facts))
        return True

    def check_sd(self, sd_seconds: int, **_: Any) -> bool:
        script = f"mkdir -p {BASE}/bench && python3 - {BASE}/bench 200 {sd_seconds}"
        probe = (BOARD / "sd_probe.py").read_bytes()
        answers = self.each(NODES, lambda n: self.shell(n, script, sd_seconds + 300.0, probe))
        self.record("sd", {n: self._values(r.out) for n, r in answers.items()})
        return all(r.code == 0 for r in answers.values())

    def _tag(self, commit: str) -> str:
        return commit[:12]

    def check_images(self, commit: str, **_: Any) -> bool:
        """The worktree commit in ``BASE/3.0``, and the images of this commit built there."""
        tag = self._tag(commit)

        def one(node: str) -> dict[str, str]:
            free = self.free_bytes(node)
            if free < MIN_FREE_BYTES:
                raise ProgrammeError(f"{node}: {free / 1e9:.1f} GB free, less than 10: stopped")
            self.ship(node, commit, "3.0")
            script = (
                f"cd {BASE}/3.0 && "
                f"docker build -q --label {LABEL} -t {IMAGE_RUNTIME}:{tag} -f Dockerfile.runtime . && "
                f"docker build -q --label {LABEL} -t {IMAGE_API}:{tag} -f Dockerfile.api . && "
                f"echo runtime_image=$(docker image inspect -f '{{{{.Id}}}}' {IMAGE_RUNTIME}:{tag}) && "
                f"echo api_image=$(docker image inspect -f '{{{{.Id}}}}' {IMAGE_API}:{tag}) && "
                f"echo commit=$(cat .ps3-lab-commit)"
            )
            result = self.shell(node, script, 3600.0)
            values = self._values(result.out)
            if result.code or values.get("commit") != commit:
                raise ProgrammeError(f"{node}: build failed: {result.out[-800:]}")
            return values | {"free_bytes_before": str(free)}

        self.record("images", self.each(NODES, one))
        return True

    def _in_image(self, image: str, command: str, extra: str = "") -> str:
        return (
            f'mkdir -p {BASE}/bench && docker run --rm --label {LABEL} --user "$(id -u):$(id -g)" '
            f"-e HOME=/tmp -e PYTHONPATH=/src -v {BASE}/3.0:/src:ro -v {BASE}/bench:/bench -w /src "
            f"{extra} --entrypoint sh {image} -c {shlex.quote(command)}"
        )

    def check_native(self, commit: str, **_: Any) -> bool:
        tag = self._tag(commit)

        def one(node: str) -> dict[str, Any]:
            out = {}
            for image in (IMAGE_RUNTIME, IMAGE_API):
                result = self.shell(
                    node, self._in_image(f"{image}:{tag}", "python scripts/check_native.py"), 300.0
                )
                out[image] = {"code": result.code, "out": result.out.strip()[-600:]}
            return out

        answers = self.each(NODES, one)
        self.record("native", answers)
        return all(v["code"] == 0 for a in answers.values() for v in a.values())

    def check_regex(self, commit: str, **_: Any) -> bool:
        command = "python tests/benchmarks/regex_bench.py --corpus tests/unit/engine/data/regex_corpus.json"
        image = f"{IMAGE_RUNTIME}:{self._tag(commit)}"
        answers = self.each(NODES, lambda n: self.shell(n, self._in_image(image, command), 1800.0))
        self.record(
            "regex", {n: {"code": r.code, "out": r.out.strip()[-1500:]} for n, r in answers.items()}
        )
        return all(r.code == 0 for r in answers.values())

    def check_sharedkeys(self, commit: str, **_: Any) -> bool:
        image = f"{IMAGE_RUNTIME}:{self._tag(commit)}"
        tool = (BOARD / "shared_keys.py").read_bytes()
        script = self._in_image(image, "python -", "-i")
        answers = self.each(NODES, lambda n: self.shell(n, script, 1800.0, tool))
        self.record(
            "sharedkeys", {n: self._values(r.out) | {"code": r.code} for n, r in answers.items()}
        )
        return all(r.code == 0 for r in answers.values())

    def check_state(self, commit: str, **_: Any) -> bool:
        """The default bound in a container of 512 MB, a save of one partition at that bound and
        at the bound the docs advise for one partition (195 MB), and the RSS data point."""
        image = f"{IMAGE_RUNTIME}:{self._tag(commit)}"
        save = "python -"
        estimate = (
            "pip install -q --disable-pip-version-check --target /bench/pylib psutil && "
            "PYTHONPATH=/src:/bench/pylib python tests/benchmarks/memory_estimate_bench.py --keys 100000 --json"
        )

        def one(node: str) -> dict[str, Any]:
            out: dict[str, Any] = {}
            text = []
            for name, bound in (("default", "default"), ("advised_195MB", str(195 * 2**20))):
                result = self.shell(
                    node,
                    self._in_image(image, f"{save} {bound}", "-i --memory 512m --memory-swap 512m"),
                    1800.0,
                    (BOARD / "state_save.py").read_bytes(),
                )
                text.append(f"--- {name}: exit {result.code}\n{result.out}")
                out[name] = self._values(result.out) | {
                    "code": result.code,
                    "killed": result.code == 137,
                }
            result = self.shell(node, self._in_image(image, estimate), 1800.0)
            text.append(f"--- estimate: exit {result.code}\n{result.out}")
            line = next((x for x in result.out.splitlines() if x.startswith("{")), "{}")
            out["estimate_100k"] = json.loads(line) | {"code": result.code}
            self.keep(f"state-{node}.txt", "\n".join(text))
            return out

        self.record("state", self.each(NODES, one))
        return True

    def check_snapshot(self, commit: str, **_: Any) -> bool:
        image = f"{IMAGE_RUNTIME}:{self._tag(commit)}"
        command = (
            "python tests/benchmarks/dedup_snapshot_bench.py --dir /bench/snap "
            "--out /bench/dedup_snapshot.csv && cat /bench/dedup_snapshot.csv"
        )
        result = self.shell(
            "node1", "mkdir -p " + BASE + "/bench/snap && " + self._in_image(image, command), 7200.0
        )
        self.keep("snapshot.txt", result.out)
        self.record("snapshot", {"node1": {"code": result.code, "csv": result.out.strip()[-3000:]}})
        return result.code == 0

    def check_latency(self, commit: str, **_: Any) -> bool:
        """V4 on node1: ``test_extra_latency_of_a_routed_rule`` on the three brokers of the
        integration tests (the runner of ``remote.py``), with this commit."""
        self.ship_runner("node1", commit)
        test = "tests/integration/test_routed_rules.py::test_extra_latency_of_a_routed_rule"
        script = remote._test_script(test, {"PYTEST_ADDOPTS": "-s -rP -p no:randomly"})
        result = self.shell("node1", script, 3 * 3600.0)
        self.keep("latency.txt", result.out)
        line = next((x for x in result.out.splitlines() if "latency at" in x), "")
        self.record("latency", {"node1": {"code": result.code, "line": line}})
        return result.code == 0

    def ship_runner(self, node: str, commit: str) -> None:
        """The commit into the runner's folder of ``remote.py``, in place of a sync."""
        _, data = archive_of(self.repo, commit)
        script = (
            f"rm -rf {remote.REMOTE_SRC} && mkdir -p {remote.REMOTE_SRC} && "
            f"tar -xzf - -m -C {remote.REMOTE_SRC} && echo {commit} > {remote.REMOTE_SRC}/.ps3-lab-commit"
        )
        result = self.shell(node, script, 600.0, data)
        if result.code:
            raise ProgrammeError(f"{node}: shipping to the runner failed: {result.out[-300:]}")

    def check_compare(self, commit: str, **_: Any) -> bool:
        """V14 rows on node1: ``compare_2_1.py`` with the 2.1.0 oracle in a venv of its own, as a
        job that outlives the connection (``compare-result`` collects it)."""
        for ref, dest in (("v2.1.0", "2.1"), (commit, "3.0")):
            self.ship("node1", ref, dest)
        self.ship_runner("node1", commit)
        job = f"""set -e
B="{BASE}"
cd {remote.REMOTE_SRC} && docker compose -f {remote.THREE} up -d && sleep 60
for side in 21 30; do
  [ -x $B/venv$side/bin/python ] || python3 -m venv $B/venv$side
done
$B/venv21/bin/pip install -q "$B/2.1[kafka,api]" psutil
$B/venv30/bin/pip install -q "$B/3.0[kafka,api]" psutil
mkdir -p $B/bench
cd $B/3.0
$B/venv30/bin/python tests/benchmarks/compare_2_1.py --oracle-python $B/venv21/bin/python \\
  --candidate-python $B/venv30/bin/python --rounds 7 \\
  --groups engine,worker,server,latency,memory,startup,kafka --kafka 127.0.0.1:27092 \\
  --out $B/bench/compare_2_1.csv --scratch $B/bench/compare-scratch
"""
        self.detach("node1", "compare", job)
        self.record(
            "compare", {"node1": {"started": True, "collect": "checks --only compare_result"}}
        )
        return True

    def check_compare_result(self, **_: Any) -> bool:
        state = self.job("node1", "compare")
        result = self.shell("node1", f"cat {BASE}/bench/compare_2_1.csv 2>/dev/null; true")
        self.keep("compare_2_1.csv", result.out)
        self.record("compare", {"node1": state | {"csv_lines": len(result.out.splitlines())}})
        return state.get("exit") == "0"

    # -- jobs that outlive the connection
    def detach(self, node: str, name: str, script: str) -> None:
        jobs = f"{BASE}/jobs"
        # The job file is written by a call of its own, and only the start is sent
        # to the background: "a && b &" puts the whole list there, with its input
        # taken from /dev/null, so cat wrote an empty job.
        written = self.shell(
            node,
            f"mkdir -p {jobs} && cat > {jobs}/{name}.sh && test -s {jobs}/{name}.sh && echo written",
            120.0,
            script.encode(),
        )
        if written.code or "written" not in written.out:
            raise ProgrammeError(f"{node}: job {name} was not written: {written.out[-300:]}")
        start = (
            f"rm -f {jobs}/{name}.exit {jobs}/{name}.log; "
            f"setsid -f nohup sh -c 'sh {jobs}/{name}.sh > {jobs}/{name}.log 2>&1; "
            f"echo $? > {jobs}/{name}.exit' > /dev/null 2>&1 < /dev/null; echo started {name}"
        )
        result = self.shell(node, start, 120.0)
        if result.code:
            raise ProgrammeError(f"{node}: job {name} did not start: {result.out[-300:]}")

    def job(self, node: str, name: str) -> dict[str, str]:
        jobs = f"{BASE}/jobs"
        result = self.shell(
            node,
            f"echo exit=$(cat {jobs}/{name}.exit 2>/dev/null || echo running); "
            f"tail -n 30 {jobs}/{name}.log 2>/dev/null | sed 's/^/log: /'",
        )
        self.keep(f"job-{name}.txt", result.out)
        return self._values(result.out)

    # -- install (step 3, part 1): 2.1.0 by its guide
    def _bash(self, node: str, version: str, body: str, timeout_s: float = 1800.0) -> Result:
        result = self.shell(node, _bash(version, _WAIT_HEALTHY + body), timeout_s)
        self.say(f"{node}: exit {result.code}\n{result.out.strip()[-3000:]}")
        return result

    def _bash_all(
        self, nodes: Iterable[str], version: str, body: str, timeout_s: float = 1800.0
    ) -> None:
        answers = self.each(nodes, lambda n: self._bash(n, version, body, timeout_s))
        bad = [n for n, r in answers.items() if r.code]
        if bad:
            raise ProgrammeError(f"failed on {', '.join(bad)}")

    def _local_bash(self, cwd: Path, *args: str) -> str:
        bash = os.environ.get("PATTERNSTUDIO_LAB_BASH") or next(
            (p for p in ("C:/Program Files/Git/bin/bash.exe",) if Path(p).exists()),
            shutil.which("bash"),
        )
        if not bash:
            raise ProgrammeError("bash is needed on this computer for the scripts of deploy/ha")
        env = {**os.environ, "MSYS_NO_PATHCONV": "1"}
        done = subprocess.run(
            [bash, *args], cwd=cwd, env=env, capture_output=True, text=True, check=False
        )
        out = redact(done.stdout + done.stderr)
        if done.returncode:
            raise ProgrammeError(f"{' '.join(args[:3])}: {out[-500:]}")
        return out

    def _local_tree(self, ref: str, dest: Path) -> None:
        if (dest / ".ps3-lab-commit").exists():
            return
        commit, data = archive_of(self.repo, ref)
        dest.mkdir(parents=True, exist_ok=True)
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as tar:
            tar.extractall(dest, filter="data")
        (dest / ".ps3-lab-commit").write_text(commit + "\n", encoding="utf-8")

    def _send_files(self, node: str, files: dict[str, Path], then: str) -> None:
        """``files`` (name in the archive -> file here) into ``ETC/incoming`` on ``node``, then the
        shell text ``then`` in ``ETC``; ``incoming`` is removed after it."""
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
            for name, path in files.items():
                tar.add(str(path), arcname=name)
        script = (
            f"mkdir -p {ETC}/certs {ETC}/incoming && cd {ETC} && tar -xzf - -m -C incoming && "
            f"( {then} ); code=$?; rm -rf {ETC}/incoming; exit $code"
        )
        result = self.shell(node, script, 300.0, buffer.getvalue())
        if result.code:
            raise ProgrammeError(f"{node}: installing the files failed: {result.out[-500:]}")

    def _hide_local_env(self) -> None:
        for path in sorted(LOCAL.rglob("*.env")):
            hide_env(path.read_text(encoding="utf-8"))

    def install_steps(self) -> list[Step]:
        local21 = LOCAL / "2.1"

        def pki(_: str) -> Result:
            self._local_tree("v2.1.0", local21)
            if not (local21 / "env" / "node1.env").exists():
                addresses = [self.lan(n) for n in NODES]
                self._local_bash(local21, "deploy/ha/make-certs.sh", "ca", "pki")
                for n, address in zip(NODES, addresses, strict=True):
                    self._local_bash(local21, "deploy/ha/make-certs.sh", "node", "pki", n, address)
                self._local_bash(local21, "deploy/ha/new-cluster.sh", "env", ",".join(addresses))
            self._hide_local_env()
            return Result(0, "pki and env files ready")

        def files(node: str) -> Result:
            self._hide_local_env()
            self.ship(node, "v2.1.0", "2.1")
            self.shell(node, f"mkdir -p {BASE} && cat > {BASE}/lab.yml", 60.0, LAB_YML.encode())
            index = node[-1]
            kafka_image = _kafka_image(local21)
            then = (
                "install -m 644 incoming/node/node.crt incoming/node/ca.pem certs/ && "
                "install -m 600 incoming/node/node.key certs/ && "
                f"install -m 600 incoming/node{index}.env node.env && "
                f'echo "PATTERNSTUDIO_CERTS={ETC}/certs" >> node.env && '
                f'docker run --rm --user 0 -v "{ETC}/certs:/d" --entrypoint sh {kafka_image} '
                "-c 'chown 10001 /d/node.key && chmod 600 /d/node.key'"
            )
            pki_dir = local21 / "pki" / node
            self._send_files(
                node,
                {
                    "node/node.crt": pki_dir / "node.crt",
                    "node/node.key": pki_dir / "node.key",
                    "node/ca.pem": pki_dir / "ca.pem",
                    f"node{index}.env": local21 / "env" / f"node{index}.env",
                },
                then,
            )
            return Result(0, f"{node}: files installed")

        steps = [
            Step("pki", ("node1",), pki),
            Step("files", NODES, files),
            Step(
                "kafka",
                NODES,
                lambda n: self._bash(n, "2.1", "ha up -d kafka\nwait_healthy kafka 600\nha ps"),
            ),
            Step(
                "init",
                ("node1",),
                lambda n: self._bash(n, "2.1", "ha --profile init run --rm init 2>&1 | tail -n 20"),
            ),
            Step(
                "up",
                NODES,
                lambda n: self._bash(
                    n,
                    "2.1",
                    "ha up -d --build 2>&1 | tail -n 20\nwait_healthy 'kafka worker api' 1500\nha ps",
                    3600.0,
                ),
            ),
            Step("try", ("node1",), self._try_21, parallel=False),
            Step("rules", ("node1",), self._rules_21, parallel=False),
            Step("hooks", ("node1",), self._hooks_21, parallel=False),
            Step("traffic", ("node1",), self._traffic_21, parallel=False),
        ]
        return steps

    def _api_lines(self, ca: str) -> str:
        return (
            "token=$(sed -n 's/^PATTERNSTUDIO_API_TOKENS=//p' $E/node.env)\n"
            "api=https://$(sed -n 's/^PATTERNSTUDIO_HOST=//p' $E/node.env):8000/v2\n"
            f"alias curl='curl -sS --cacert {ca}'\n"
        )

    def _try_21(self, _: str) -> Result:
        """Step 4 of "First start" of 2.1: a rule and an event on node1, the alert on node2."""
        first = self._api_lines("$E/certs/ca.pem") + (
            'curl -X POST $api/rules -H "Authorization: Bearer $token" -H "Content-Type: application/json" \\\n'
            '  -d \'{"ir_version": 2, "id": "first-test", "name": "First test", "partition_by": ["sensor_id"], '
            '"pattern": {"kind": "event", "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}}}\'\n'
            "sleep 5\n"
            'curl -X POST $api/events -H "Authorization: Bearer $token" -H "Content-Type: application/json" \\\n'
            '  -d \'{"events": [{"sensor_id": "a", "temp": 95}]}\'\n'
        )
        self._raise(self._bash("node1", "2.1", first))
        time.sleep(10)
        second = self._api_lines("$E/certs/ca.pem") + (
            'curl "$api/alerts?rule_id=first-test" -H "Authorization: Bearer $token" | tee /dev/stderr '
            '| python3 -c \'import json,sys; d=json.load(sys.stdin); a=d.get("alerts", d) if isinstance(d, dict) else d; '
            'print("first_test_alerts=%d" % len(a))\'\n'
            'curl -X DELETE $api/rules/first-test -H "Authorization: Bearer $token"\n'
        )
        result = self._bash("node2", "2.1", second)
        self.record("install-try", {"node2": self._values(result.out) | {"code": result.code}})
        return result

    def _rules_21(self, _: str) -> Result:
        """Rules of three kinds through the API of 2.1; when they began goes to the judge."""
        posts = "".join(
            f'curl -X POST $api/rules -H "Authorization: Bearer $token" -H "Content-Type: application/json" '
            f"-d {shlex.quote(json.dumps(rule))}; echo\n"
            for rule in RULES_21
        )
        body = self._api_lines("$E/certs/ca.pem") + 'echo "rules_at_ms=$(date +%s%3N)"\n' + posts
        result = self._raise(self._bash("node1", "2.1", body))
        at = int(self._values(result.out)["rules_at_ms"])
        (self.out / "judge-rules-at.json").write_text(
            json.dumps({"rules_at_ms": at}), encoding="utf-8"
        )
        return result

    def _hooks_21(self, _: str) -> Result:
        """A webhook of 2.1 with a secret header, to the receiver on node1. The judge gets the
        rules (first-test of "Try it" lived before those of the lab began, and was deleted then)
        and the offsets of the alerts topic from which the webhook gets alerts."""
        at = json.loads((self.out / "judge-rules-at.json").read_text(encoding="utf-8"))[
            "rules_at_ms"
        ]
        self.start_receiver()
        hook = json.dumps(
            {
                "url": f"http://{self.lan('node1')}:{RECEIVER_PORT}/hook/lab1",
                "headers": {RECEIVER_HEADER: RECEIVER_SECRET},
            }
        )
        post = (
            f'curl -X POST $api/webhooks -H "Authorization: Bearer $token" -H "Content-Type: application/json" '
            f"-d {shlex.quote(hook)}; echo\n"
        )
        result = self._raise(self._bash("node1", "2.1", self._api_lines("$E/certs/ca.pem") + post))
        # from the end after the webhook exists: an alert before it is for no webhook
        alerts_from = self.tool({"command": "ends", "topic": "patternstudio.alerts"})
        first = {
            "ir_version": 2, "id": "first-test", "name": "First test", "partition_by": ["sensor_id"],
            "pattern": {"kind": "event", "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}},
        }  # fmt: skip
        changes = [{"rule_id": "first-test", "rule": first, "at_ms": 0}]
        changes.append({"rule_id": "first-test", "rule": None, "at_ms": at})
        changes += [{"rule_id": r["id"], "rule": r, "at_ms": at} for r in RULES_21]
        hooks = [{"name": "lab1", "rule_ids": [], "from": alerts_from}]
        (self.out / "judge-state.json").write_text(
            json.dumps({"rules": changes, "webhooks": hooks}), encoding="utf-8"
        )
        return result

    def _traffic_21(self, _: str) -> Result:
        """10 events a second into Kafka as a producer (the user ``producer``), from node1, for
        the rest of the run; after 90 s the judge."""
        self.start_traffic()
        time.sleep(90)
        return self.judge("install")

    def start_receiver(self) -> None:
        """The receiver of ``test_upgrade_from_2_1.py`` (its ``RECEIVER``), on node1, published on
        the LAN address of node1: it keeps what it gets, checks signatures once it has a secret."""
        source = (self.repo / "tests" / "integration" / "test_upgrade_from_2_1.py").read_text(
            encoding="utf-8"
        )
        code = next(
            node.value.value
            for node in ast.parse(source).body
            if isinstance(node, ast.Assign)
            and getattr(node.targets[0], "id", None) == "RECEIVER"
            and isinstance(node.value, ast.Constant)
        )
        self.shell(
            "node1", f"mkdir -p {BASE}/tools && cat > {BASE}/tools/receiver.py", 60.0, code.encode()
        )
        image = f"{IMAGE_RUNTIME}:{self._tag(self.commit)}"
        body = (
            f"docker rm -f {RECEIVER} >/dev/null 2>&1 || true\n"
            f"docker run -d --name {RECEIVER} --label {LABEL} --restart no "
            f'-p "$PATTERNSTUDIO_HOST:{RECEIVER_PORT}:8080" -v "$B/tools:/tools:ro" '
            f"--entrypoint python {image} /tools/receiver.py {RECEIVER_HEADER} {RECEIVER_SECRET}\n"
        )
        self._raise(self._bash("node1", "2.1", body))

    def tool(self, request: dict[str, Any], limit_s: float = 600.0) -> Any:
        """A command of ``tests/integration/upgrade_tools.py`` of this commit, on node1, as the
        user ``broker``; what it said."""
        image = f"{IMAGE_RUNTIME}:{self._tag(self.commit)}"
        text = json.dumps(
            {
                "bootstrap": "__BOOTSTRAP__",
                "events": "patternstudio.events",
                "alerts": "patternstudio.alerts",
                "receiver": f"http://__HOST__:{RECEIVER_PORT}/",
            }
            | request
        )
        body = (
            "boot=$PATTERNSTUDIO_HOST_1:9094,$PATTERNSTUDIO_HOST_2:9094,$PATTERNSTUDIO_HOST_3:9094\n"
            f'echo {shlex.quote(text)} | sed "s/__BOOTSTRAP__/$boot/; s/__HOST__/$PATTERNSTUDIO_HOST/" | '
            f"docker run --rm -i --label {LABEL} --network host -v $B/3.0:/tmp/tools:ro "
            f'-v "$E/certs/ca.pem:/certs/ca.pem:ro" '
            "-e PATTERNSTUDIO_KAFKA_SECURITY_PROTOCOL=SASL_SSL -e PATTERNSTUDIO_KAFKA_SASL_MECHANISM=PLAIN "
            "-e PATTERNSTUDIO_KAFKA_SSL_CA_LOCATION=/certs/ca.pem -e PATTERNSTUDIO_KAFKA_SASL_USERNAME=broker "
            '-e PATTERNSTUDIO_KAFKA_SASL_PASSWORD="$PATTERNSTUDIO_BROKER_PASSWORD" '
            f"--entrypoint python {image} /tmp/tools/tests/integration/upgrade_tools.py\n"
        )
        result = self._bash("node1", "3.0", body, limit_s)
        said = next((x for x in result.out.splitlines() if x.startswith("said: ")), None)
        if result.code or said is None:
            raise ProgrammeError(f"upgrade_tools {request.get('command')}: {result.out[-500:]}")
        return json.loads(said[len("said: ") :])

    def start_traffic(self) -> None:
        commit = self.commit
        image = f"{IMAGE_RUNTIME}:{self._tag(commit)}"
        self.shell(
            "node1",
            f"mkdir -p {BASE}/tools && cat > {BASE}/tools/traffic.py",
            60.0,
            (BOARD / "traffic.py").read_bytes(),
        )
        body = (
            f"docker rm -f {TRAFFIC} >/dev/null 2>&1 || true\n"
            f"docker run -d --name {TRAFFIC} --label {LABEL} --network host --restart no "
            "-e PATTERNSTUDIO_KAFKA_SECURITY_PROTOCOL=SASL_SSL -e PATTERNSTUDIO_KAFKA_SASL_MECHANISM=PLAIN "
            "-e PATTERNSTUDIO_KAFKA_SSL_CA_LOCATION=/certs/ca.pem -e PATTERNSTUDIO_KAFKA_SASL_USERNAME=producer "
            '-e PATTERNSTUDIO_KAFKA_SASL_PASSWORD="$PATTERNSTUDIO_PRODUCER_PASSWORD" '
            '-e BOOTSTRAP="$PATTERNSTUDIO_HOST_1:9094,$PATTERNSTUDIO_HOST_2:9094,$PATTERNSTUDIO_HOST_3:9094" '
            f'-v "$E/certs/ca.pem:/certs/ca.pem:ro" -v "$B/tools:/tools:ro" --entrypoint python {image} /tools/traffic.py\n'
            f"sleep 20; docker logs {TRAFFIC} 2>&1 | tail -n 5; docker inspect -f '{{{{.State.Status}}}}' {TRAFFIC}\n"
        )
        self._raise(self._bash("node1", "2.1", body))

    def judge(self, name: str, limit_s: int = 300) -> Result:
        """``upgrade_tools.py check`` of this commit on node1: the alerts topic against a replay of
        the events topic with the rules of the install, and the receiver against the alerts of the
        webhook (none missing, none false, none different)."""
        state = json.loads((self.out / "judge-state.json").read_text(encoding="utf-8"))
        request = {
            "command": "check",
            "rules": state["rules"],
            "webhooks": state["webhooks"],
            "limit_s": limit_s,
            "overdue_settled_ms": 120000,
        }
        try:
            verdict = self.tool(request, limit_s + 600.0)
        except ProgrammeError as exc:
            self.record(f"judge-{name}", {"node1": {"error": str(exc)}})
            return Result(1, str(exc))
        result = Result(0, "")
        summary = {
            k: verdict.get(k)
            for k in (
                "events",
                "expected",
                "expected_by_rule",
                "alerts",
                "missing_count",
                "false",
                "differs",
                "repeated",
                "webhooks",
                "took_s",
            )
        }
        self.record(f"judge-{name}", {"node1": summary})
        hooks = verdict.get("webhooks") or {}
        clean = (
            not verdict.get("missing_count")
            and not verdict.get("false")
            and not verdict.get("differs")
            and all(not h["missing"] and not h["false"] for h in hooks.values())
        )
        return Result(0 if clean and result.code == 0 else 1, json.dumps(summary))

    def _raise(self, result: Result) -> Result:
        if result.code:
            raise ProgrammeError(f"exit {result.code}: {result.out.strip()[-800:]}")
        return result

    def run_steps(self, name: str, steps: list[Step], start: str | None, only: str | None) -> int:
        self.verify_boards()
        names = [s.name for s in steps]
        for wanted in (start, only):
            if wanted is not None and wanted not in names:
                raise ProgrammeError(f"no step {wanted}; the steps: {', '.join(names)}")
        begun = start is None and only is None
        for step in steps:
            if only is not None and step.name != only:
                continue
            if start is not None and step.name == start:
                begun = True
            if not begun and only is None:
                continue
            self.say(f"{name}: step {step.name} on {', '.join(step.nodes)}")
            if step.parallel and len(step.nodes) > 1:
                answers = self.each(step.nodes, step.run)
            else:
                answers = {n: step.run(n) for n in step.nodes}
            bad = [n for n, r in answers.items() if r.code]
            if bad:
                self.say(f"{name}: step {step.name} failed on {', '.join(bad)}; stopped")
                return 1
        self.say(f"{name}: done")
        return 0

    def upgrade_steps(self) -> list[Step]:
        """ "Upgrade from 2.1" of the guide of 3.0, step by step, with the lab's paths: the env
        file and the certificates in ``ETC`` instead of ``/etc/patternstudio``, the backup in
        ``BASE/srv/backup`` instead of ``/srv/patternstudio/backup``, files of user 10001 made by
        a container instead of ``sudo``, and one worker on each machine (N = 1)."""
        local30 = LOCAL / "3.0"
        commit = self.commit
        api = self._api_lines("$E/api-ca.pem")

        def prepare(_: str) -> Result:  # on this computer: step 0 (passwords) and step 1 (files)
            self._local_tree(commit, local30)
            env = local30 / "env"
            if not (env / "extra.env").exists():
                env.mkdir(exist_ok=True)
                self._local_bash(
                    local30,
                    "-c",
                    "set -e; umask 077; "
                    "echo PATTERNSTUDIO_WORKER_EXTRA_PASSWORD=$(openssl rand -hex 24) >> env/extra.env; "
                    "echo PATTERNSTUDIO_ROUTER_PASSWORD=$(openssl rand -hex 24) >> env/extra.env",
                )
            if not (env / "rules-signing.pub").exists():
                addresses = [self.lan(n) for n in NODES]
                self._local_bash(local30, "deploy/ha/make-certs.sh", "api-ca", "api-pki")
                for n, address in zip(NODES, addresses, strict=True):
                    self._local_bash(
                        local30, "deploy/ha/make-certs.sh", "api", "api-pki", n, address
                    )
                self._local_bash(
                    local30,
                    "-c",
                    "set -e; cd env; umask 077; openssl rand -hex 24 > metrics.token; "
                    "openssl rand 32 > api-secret.key; "
                    "openssl genpkey -algorithm ed25519 -out rules-signing.key; "
                    "openssl pkey -in rules-signing.key -pubout -out rules-signing.pub",
                )
            self._hide_local_env()
            remote._hide((env / "metrics.token").read_text(encoding="utf-8").strip(), "[password]")
            return Result(0, "files of 3.0 ready")

        def passwords(node: str) -> Result:
            self.ship(node, commit, "3.0")
            self._send_files(
                node,
                {"extra.env": local30 / "env" / "extra.env"},
                "grep -q '^PATTERNSTUDIO_ROUTER_PASSWORD=' node.env || cat incoming/extra.env >> node.env",
            )
            return Result(0, f"{node}: two passwords added")

        step0 = """mkdir -p $B/srv/backup
as_root "$B/srv" 'chown 10001 /d/backup && chmod 750 /d/backup'
ha21 run --rm --no-deps -v $B/srv/backup:/backup api export-db \\
  --bootstrap=$PATTERNSTUDIO_HOST_1:9094,$PATTERNSTUDIO_HOST_2:9094,$PATTERNSTUDIO_HOST_3:9094 \\
  --config-topic=patternstudio.config /backup/rules-2.1.db
as_root "$B/srv/backup" 'touch /d/config-2.1.tsv && chown 10001 /d/config-2.1.tsv && chmod 600 /d/config-2.1.tsv'
ha --profile init run --rm -T init kafka-console-consumer.sh --topic patternstudio.config --from-beginning \\
  --isolation-level read_committed --property print.key=true --property key.separator=$'\\t' --timeout-ms 20000 \\
  | docker run --rm -i --user 10001 -v $B/srv/backup:/d --entrypoint sh "$K" -c 'cat > /d/config-2.1.tsv'
ha build api 2>&1 | tail -n 5
set +e
docker run --rm -v $B/srv/backup:/backup:ro -e PATTERNSTUDIO_API_TOKENS patternstudio-api:dev \\
  upgrade-check /backup/rules-2.1.db
echo "upgrade_check_db_exit=$?"
docker run --rm -v $B/srv/backup:/backup:ro -e PATTERNSTUDIO_API_TOKENS patternstudio-api:dev \\
  upgrade-check /backup/config-2.1.tsv
echo "upgrade_check_config_exit=$?"
"""

        def check(node: str) -> Result:
            result = self._bash(node, "3.0", step0, 3600.0)
            self.keep("upgrade-step0.txt", result.out)
            self.record("upgrade-step0", {node: self._values(result.out) | {"code": result.code}})
            return result

        def files(node: str) -> Result:
            index = node[-1]
            kafka_image = _kafka_image(local30)
            env, api_dir = local30 / "env", local30 / "api-pki" / node
            then = (
                "install -m 644 incoming/api/api.crt incoming/rules-signing.pub certs/ && "
                "install -m 600 incoming/api/api.key incoming/metrics.token incoming/api-secret.key "
                "incoming/rules-signing.key certs/ && "
                "install -m 644 incoming/api/api-ca.pem . && "
                f'docker run --rm --user 0 -v "{ETC}/certs:/d" --entrypoint sh {kafka_image} -c '
                "'cd /d && chown 10001 api.key metrics.token api-secret.key rules-signing.key "
                "&& chmod 600 api.key metrics.token api-secret.key rules-signing.key'"
            )
            names = {f"api/{p.name}": p for p in sorted(api_dir.iterdir())}
            for name in (
                "metrics.token",
                "api-secret.key",
                "rules-signing.key",
                "rules-signing.pub",
            ):
                names[name] = env / name
            self._send_files(node, names, then)
            return Result(0, f"{node}{index}: files of 3.0 installed")

        brokers = """ha up -d --no-deps --wait kafka 2>&1 | tail -n 3
for i in $(seq 60); do
  out=$(ha --profile init run --rm init kafka-topics.sh --describe --under-replicated-partitions 2>/dev/null)
  [ -z "$out" ] && break
  sleep 10
done
echo "under_replicated_lines=$(printf '%s' "$out" | grep -c . || true)"
[ -z "$out" ]
"""
        acls = """ha --profile init run --rm init kafka-acls.sh --add --force --allow-principal User:api --operation Describe --group patternstudio-worker
ha --profile init run --rm init kafka-acls.sh --add --force --allow-principal User:api --operation Read --topic patternstudio.dead-letter
ha --profile init run --rm init kafka-acls.sh --add --force --allow-principal User:api --operation Create --operation Describe --topic patternstudio.routed. --resource-pattern-type prefixed
"""
        upgrade_yml = _guide_block("upgrade: upgrade.yml", self.repo)
        workers = "ha21 stop worker\n"
        start_workers = f"""cat > $E/upgrade.yml <<'YAML'
{upgrade_yml}YAML
ha -f $E/upgrade.yml up -d --build --no-deps --scale worker=1 worker 2>&1 | tail -n 5
for i in $(seq 40); do ha logs worker 2>&1 | grep -q 'rules are not verified' && break; sleep 5; done
ha logs worker 2>&1 | grep 'rules are not verified'
"""
        step3_first = _guide_block("upgrade: step 3", self.repo)
        step3 = f"""{step3_first}wait_healthy api 600
"""
        step3_rest = """ha up -d --build --no-deps api 2>&1 | tail -n 5
wait_healthy api 900
"""
        compare_rules = api + (
            'curl "$api/rules" -H "Authorization: Bearer $token" | python3 -c '
            '\'import json,sys; d=json.load(sys.stdin); r=d.get("rules", d) if isinstance(d, dict) else d; '
            'print("rules_now=" + ",".join(sorted(x.get("rule", x)["id"] for x in r)))\'\n'
            "docker run --rm -v $B/srv/backup:/backup:ro --entrypoint python patternstudio-api:dev -c "
            "\"import sqlite3; c = sqlite3.connect('file:/backup/rules-2.1.db?mode=ro', uri=True); "
            "print('rules_2_1=' + ','.join(sorted(r[0] for r in c.execute('SELECT id FROM rules'))))\"\n"
            "ha logs api 2>&1 | grep -E 'signed|not signed|format 2' | tail -n 8\n"
        )
        step4 = api + (
            'for id in $(curl "$api/webhooks" -H "Authorization: Bearer $token" | python3 -c '
            '\'import json,sys; d=json.load(sys.stdin); w=d.get("webhooks", d) if isinstance(d, dict) else d; '
            'print(" ".join(x["id"] for x in w))\'); do\n'
            '  curl -X POST "$api/webhooks/$id/secret" -H "Authorization: Bearer $token" '
            "| python3 -c 'import json,sys; sys.stdout.write(json.load(sys.stdin)[\"secret\"])' "
            f'| curl -o /dev/null -w "secret of $id to the receiver: %{{http_code}}\\n" --data-binary @- '
            f"http://$PATTERNSTUDIO_HOST:{RECEIVER_PORT}/secret/lab1\n"
            "done\n"
            "sleep 20\n"
            'curl "$api/metrics" -H "Authorization: Bearer $token" | grep "^patternstudio_webhooks_unsigned"\n'
        )
        line5 = _guide_block("upgrade: the line of step 5", self.repo)
        step5 = f"""cat >> $E/upgrade.yml <<'YAML'
{line5}YAML
ha -f $E/upgrade.yml up -d --no-deps --scale worker=1 worker 2>&1 | tail -n 3
for i in $(seq 40); do ha logs worker 2>&1 | grep -q 'rules are verified with the public key' && break; sleep 5; done
ha logs worker 2>&1 | grep 'rules are verified with the public key'
"""
        compaction = _guide_block("upgrade: compaction", self.repo)
        step6 = f"""{compaction}{api}
count=-1
for i in $(seq 30); do
  sleep 60
  # a record after the minute: a rule made and deleted through the API
  curl -o /dev/null -X POST $api/rules -H "Authorization: Bearer $token" -H "Content-Type: application/json" \\
    -d '{{"ir_version": 3, "id": "lab-tick", "name": "tick", "partition_by": ["sensor_id"], "pattern": {{"kind": "event", "where": {{"kind": "cmp", "field": "temp", "op": ">", "value": 1000}}}}}}'
  curl -o /dev/null -X DELETE $api/rules/lab-tick -H "Authorization: Bearer $token"
  count=$(ha --profile init run --rm -T init kafka-console-consumer.sh --topic patternstudio.config --from-beginning \\
    --isolation-level read_uncommitted --timeout-ms 20000 2>/dev/null | grep -c '"url"' || true)
  echo "minute $i: $count records with a url"
  [ "$count" = 0 ] && break
done
ha --profile init run --rm init kafka-configs.sh --alter --entity-type topics --entity-name patternstudio.config \\
  --delete-config segment.ms,min.cleanable.dirty.ratio,min.compaction.lag.ms
as_root "$B/srv/backup" 'shred -u /d/config-2.1.tsv 2>/dev/null || rm -f /d/config-2.1.tsv; ls -la /d'
ha --profile init run --rm init 2>&1 | tail -n 5
echo "url_records=$count"
[ "$count" = 0 ]
"""
        everything = """rm -f $E/upgrade.yml
ha up -d --build --scale worker=1 2>&1 | tail -n 5
wait_healthy 'kafka worker router api' 1500
ha ps
"""

        def seq(body: str, timeout_s: float = 3600.0) -> Callable[[str], Result]:
            return lambda n: self._bash(n, "3.0", body, timeout_s)

        return [
            Step("prepare", ("node1",), prepare),
            Step("passwords", NODES, passwords),
            Step("0-check", ("node1",), check),
            Step("1-files", NODES, files),
            Step("1-brokers", NODES, seq(brokers), parallel=False),
            Step("1-acls", ("node1",), seq(acls)),
            Step("2-stop-workers", NODES, seq(workers)),
            Step("2-workers", NODES, seq(start_workers)),
            Step("3-stop-apis", NODES, seq("ha21 stop api\n")),
            Step("3-first-api", ("node1",), seq(step3)),
            Step("3-other-apis", ("node2", "node3"), seq(step3_rest)),
            Step("3-compare-rules", ("node1",), self._recorded("upgrade-rules", compare_rules)),
            Step("4-webhooks", ("node1",), self._recorded("upgrade-webhooks", step4)),
            Step("5-public-key", NODES, seq(step5), parallel=False),
            Step("6-compaction", ("node1",), seq(step6, 3600.0)),
            Step("6-everything", NODES, seq(everything)),
            Step("verify", ("node1",), self._verify_30, parallel=False),
        ]

    def _recorded(self, name: str, body: str) -> Callable[[str], Result]:
        def run(node: str) -> Result:
            result = self._bash(node, "3.0", body)
            self.record(name, {node: self._values(result.out) | {"code": result.code}})
            self.keep(name + ".txt", result.out)
            return result

        return run

    def _verify_30(self, _: str) -> Result:
        """After step 6: the judge with the rules of 2.1, health of every API, then a routed rule."""
        verdict = self.judge("upgrade")
        routed = {
            "ir_version": 3, "id": "lab-routed", "name": "Hot by type", "partition_by": ["type"],
            "pattern": {"kind": "event", "alias": "hot", "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}},
        }  # fmt: skip
        body = self._api_lines("$E/api-ca.pem") + (
            "for h in $PATTERNSTUDIO_HOST_1 $PATTERNSTUDIO_HOST_2 $PATTERNSTUDIO_HOST_3; do\n"
            '  curl -o /dev/null -w "health %{http_code}\\n" https://$h:8000/v2/health\n'
            "done\n"
            f'curl -X POST $api/rules -H "Authorization: Bearer $token" -H "Content-Type: application/json" '
            f"-d {shlex.quote(json.dumps(routed))} | python3 -c "
            '\'import json,sys; d=json.load(sys.stdin); print("routed=%s" % d.get("routed"))\'\n'
            "sleep 90\n"
            'curl "$api/alerts?rule_id=lab-routed" -H "Authorization: Bearer $token" | python3 -c '
            '\'import json,sys; d=json.load(sys.stdin); a=d.get("alerts", d) if isinstance(d, dict) else d; '
            'print("routed_alerts=%d" % len(a))\'\n'
        )
        result = self._bash("node1", "3.0", body)
        values = self._values(result.out)
        self.record(
            "upgrade-verify", {"node1": values | {"judge": verdict.out, "code": result.code}}
        )
        ok = verdict.code == 0 and result.code == 0 and values.get("routed") == "True"
        return Result(0 if ok else 1, result.out)

    # -- later runs (steps 4-6): the interface; the runs themselves are the next dispatch
    def cut_plan(self, node: str) -> CutPlan:
        self._check(node)
        peers = tuple(self.lan(other) for other in NODES if other != node)
        return CutPlan(node, peers, LAB_PORTS)


def _guide_block(marker: str, repo: Path) -> str:
    """The code block after ``<!-- marker -->`` in ``docs/high-availability.md`` of ``repo``: the
    commands of the guide as written there, not a copy of them."""
    text = (repo / "docs" / "high-availability.md").read_text(encoding="utf-8")
    match = re.search(rf"<!-- {re.escape(marker)} -->\n```\w*\n(.*?)```", text, re.DOTALL)
    if not match:
        raise ProgrammeError(f"the guide has no block <!-- {marker} -->")
    return match.group(1)


def _kafka_image(tree: Path) -> str:
    text = (tree / "docker-compose.ha.yml").read_text(encoding="utf-8")
    match = re.search(r"^x-kafka-image: &kafka-image (\S+)$", text, re.MULTILINE)
    if not match:
        raise ProgrammeError("no Kafka image in docker-compose.ha.yml")
    return match.group(1)


def _print(text: str) -> None:
    sys.stdout.buffer.write((redact(text).rstrip("\n") + "\n").encode())
    sys.stdout.flush()


CHECKS = (
    "facts",
    "sd",
    "images",
    "native",
    "regex",
    "sharedkeys",
    "state",
    "snapshot",
    "latency",
    "compare",
)


def main(argv: Sequence[str] | None = None, lab: Any = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0] if __doc__ else None)
    parser.add_argument("--out", type=Path, help="results (default .superpowers/lab/<date>)")
    parser.add_argument("--commit", default="HEAD", help="the commit of 3.0 for the boards")
    sub = parser.add_subparsers(dest="command", required=True)
    checks = sub.add_parser("checks", help="step 2: facts, SD, V1, V4, V8, V14 and the carries")
    checks.add_argument("--only", default=",".join(CHECKS), help="checks, with commas")
    checks.add_argument("--sd-seconds", type=int, default=300, help="sample of the bytes written")
    for name in ("install", "upgrade"):
        one = sub.add_parser(name)
        one.add_argument("--from", dest="start")
        one.add_argument("--only")
    loss = sub.add_parser("loss", help="step 4: loss of NODE, by a network cut under load")
    loss.add_argument("node")
    loss.add_argument("--by", choices=("network", "power"), required=True)
    loss.add_argument("--times", type=int, default=5)
    loss.add_argument(
        "--owner-consent", metavar="RUN_ID", help="the owner's consent for a power cut"
    )
    soak = sub.add_parser("soak", help="step 5")
    soak.add_argument("--hours", type=float, default=24.0)
    sub.add_parser("capacity", help="step 6")
    rep = sub.add_parser("report", help="report.md of a folder of results")
    rep.add_argument("folder", type=Path)
    for one in (loss, soak, sub.choices["capacity"]):
        one.add_argument("--dry-run", action="store_true", help="print the plan; change nothing")
        one.add_argument("--out", type=Path, default=argparse.SUPPRESS)
    for one in (checks, sub.choices["install"], sub.choices["upgrade"]):
        one.add_argument("--out", type=Path, default=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    out = args.out or ROOT / ".superpowers" / "lab" / datetime.date.today().isoformat()
    try:
        if args.command == "report":
            _print(report(args.folder))
            return 0
        if args.command == "loss" and args.by == "power" and not args.owner_consent:
            _print(
                "refused: a power cut can corrupt the SD card; it needs the owner's consent for this "
                "run: --owner-consent RUN_ID. Nothing was touched."
            )
            return 2
        if args.command == "loss" and args.node not in NODES:
            _print(f"refused: {args.node} is not one of {', '.join(NODES)}. Nothing was touched.")
            return 2
        if lab is None:
            remote._quiet_paramiko()
            lab = remote.Lab()
        made = Programme(lab, out, ref=args.commit)
        if args.command == "checks":
            wanted = [c.strip() for c in args.only.split(",") if c.strip()]
            unknown = [c for c in wanted if c not in CHECKS and c != "compare_result"]
            if unknown:
                parser.error(f"unknown checks: {', '.join(unknown)}")
            return made.checks(wanted, args.sd_seconds)
        if args.command == "install":
            return made.run_steps("install", made.install_steps(), args.start, args.only)
        if args.command == "upgrade":
            return made.run_steps("upgrade", made.upgrade_steps(), args.start, args.only)
        return _later(made, args)
    except (ProgrammeError, LabError) as exc:
        _print(f"error: {exc}")
        return 2
    except KeyboardInterrupt:
        _print("interrupted")
        return 130


def _later(made: Programme, args: argparse.Namespace) -> int:
    """Steps 4-6 (loss, soak, capacity): the plan now; the runs belong to the next part of Task 43."""
    made.verify_boards()
    if args.command == "loss":
        if args.by == "power":
            made.say(
                f"power loss of {args.node}, consent {args.owner_consent}: the programme never cuts "
                "power; a person does, and the run observes it (not in this part)"
            )
            return 0 if args.dry_run else 3
        plan = made.cut_plan(args.node)
        made.say(f"network loss of {args.node}, {args.times} times; each cut:\n{plan.script()}")
    elif args.command == "soak":
        made.say(f"soak of {args.hours:g} h at 200 events/s on {', '.join(NODES)} (plan only)")
    else:
        made.say(
            f"capacity per board on {', '.join(NODES)} with the method of docs/load-test.md (plan only)"
        )
    if args.dry_run:
        return 0
    made.say("not run: this part of the programme is the next dispatch of Task 43")
    return 3


if __name__ == "__main__":
    sys.exit(main())

"""Releases before this tree, from their tags, for the upgrade tests: their files, their wheel, and a virtual
environment that runs it, and the one server of this tree or of such a release as a process.

The wheel of a release is built from ``git archive TAG`` (none was published to a package index), or taken from
``PATTERNSTUDIO_UPGRADE_WHEELS`` when ``scripts/upgrade_images.sh`` put it there. Its environment has the packages of
the Python that runs the tests (``--system-site-packages``) and the release itself, installed without its
dependencies: nothing is downloaded. The release comes first there, before this tree, as long as neither the
working directory nor ``PYTHONPATH`` is the tree, which :func:`run_env` sees to.
"""

from __future__ import annotations

import os
import shutil
import signal
import subprocess
import sys
import time
import venv
from pathlib import Path
from typing import Any

import httpx

REPO = Path(__file__).resolve().parents[2]
WHEELS = os.environ.get("PATTERNSTUDIO_UPGRADE_WHEELS", "")
# a clean stop: SIGTERM, or on Windows CTRL_BREAK to a group of its own, which uvicorn takes as one
STOP: int = getattr(signal, "CTRL_BREAK_EVENT", signal.SIGTERM)
NEW_GROUP: int = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)


def source(tag: str, directory: Path, *paths: str) -> Path:
    """The files of ``tag`` (all, or ``paths``) in ``directory``, which must not exist yet."""
    archive = subprocess.run(
        ["git", "-C", str(REPO), "archive", tag, *paths], capture_output=True, check=False
    )
    if archive.returncode:
        raise RuntimeError(f"no {tag} here: {archive.stderr.decode().strip()}: git fetch --tags")
    directory.mkdir(parents=True)
    tar = directory.parent / f"{directory.name}.tar"
    tar.write_bytes(archive.stdout)
    # relative names: the tar of Git for Windows takes "C:" for a remote host
    subprocess.run(
        ["tar", "-x", "-f", tar.name, "-C", directory.name], cwd=directory.parent, check=True
    )
    tar.unlink()
    return directory


def wheel(version: str, directory: Path) -> Path:
    """The wheel of release ``version`` (``2.0.0``, ``2.1.0``)."""
    name = f"patternstudio-{version}-py3-none-any.whl"
    if WHEELS and (Path(WHEELS) / name).is_file():
        return Path(WHEELS) / name
    files = source(
        f"v{version}",
        directory / f"source-{version}",
        "pyproject.toml",
        "README.md",
        "LICENSE",
        "patternstudio",
    )
    command = [sys.executable, "-m", "pip", "wheel", "-q", "--no-deps", "-w", str(directory)]
    try:
        import hatchling  # noqa: F401 - the build backend is here: no download
    except ImportError:
        pass
    else:
        command.append("--no-build-isolation")
    subprocess.run([*command, str(files)], check=True, capture_output=True, timeout=600)
    shutil.rmtree(files)
    return directory / name


def environment(version: str, directory: Path) -> Path:
    """The Python of a new virtual environment with release ``version`` in it."""
    home = directory / f"venv-{version}"
    venv.EnvBuilder(system_site_packages=True, with_pip=False).create(home)
    python = home / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    found = wheel(version, directory)
    subprocess.run(
        [
            sys.executable,
            "-m",
            "pip",
            "--python",
            str(python),
            "install",
            "-q",
            "--no-deps",
            str(found),
        ],
        check=True,
        capture_output=True,
        timeout=600,
    )
    said = subprocess.run(
        [str(python), "-c", "import patternstudio; print(patternstudio.__version__)"],
        capture_output=True,
        text=True,
        cwd=directory,
        env=run_env(),
        check=True,
    )
    assert said.stdout.strip() == version, said.stdout + said.stderr
    return python


def run_env(**more: str) -> dict[str, str]:
    """The environment of a process of a release: no ``PYTHONPATH`` to this tree, and no setting of the API from
    the computer that runs the tests."""
    keep = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
    keep = {k: v for k, v in keep.items() if not k.startswith("PATTERNSTUDIO_API_")}
    return {**keep, "PYTHONUTF8": "1", **more}


def _ok(answer: Any) -> Any:
    assert answer.status_code == 200, answer.text
    return answer.json()


def listing(api: httpx.Client) -> dict[str, Any]:
    """Every rule with every version, and the streams, as an API of 2.x or of this tree lists them: the export of
    the old version that the upgrade must keep."""
    rules = {}
    for item in _ok(api.get("/v2/rules", params={"limit": 100}))["rules"]:
        rule_id = item["rule"]["id"]
        versions = _ok(api.get(f"/v2/rules/{rule_id}/versions", params={"limit": 100}))["versions"]
        rules[rule_id] = {
            "enabled": item["rule"]["enabled"],
            "version": item["version"],
            "created_at_ms": item["created_at_ms"],
            "updated_at_ms": item["updated_at_ms"],
            "invalid": item.get("invalid"),
            "versions": [
                (v["version"], v["created_at_ms"], v["note"], v["rule"]) for v in versions
            ],
        }
    streams = {s["name"]: s for s in _ok(api.get("/v2/streams"))["streams"]}
    return {
        "rules": rules,
        "streams": {n: (s["fields"], s.get("description", "")) for n, s in streams.items()},
    }


def _upgraded(document: dict[str, Any]) -> dict[str, Any]:
    """A rule of 2.x as this release lists it: upgraded, or as it is stored if format 3 refuses it."""
    from patternstudio.ir.upgrade import UpgradeError, upgrade

    try:
        return upgrade(document).model_dump(mode="json")
    except UpgradeError:
        return document


def same_rules(
    old: dict[str, Any], new: dict[str, Any], invalid: frozenset[str] = frozenset()
) -> None:
    """``new``, a :func:`listing` of this release, is ``old``, one of 2.x, with every version upgraded to format 3,
    but for the rules of ``invalid``, which this release refuses and lists as they are stored."""
    rules = {}
    for rule_id, item in old["rules"].items():
        versions = [(n, at, note, _upgraded(rule)) for n, at, note, rule in item["versions"]]
        rules[rule_id] = {**item, "invalid": None, "versions": versions}
    found = {rule_id for rule_id, item in new["rules"].items() if item["invalid"]}
    assert found == set(invalid), {r: new["rules"][r]["invalid"] for r in found}
    new = {
        "rules": {r: {**item, "invalid": None} for r, item in new["rules"].items()},
        "streams": new["streams"],
    }
    assert new == {"rules": rules, "streams": old["streams"]}
    # what the upgrade promises, seen in what this release lists (D2): the windows of 2.x alert at every event
    for item in new["rules"].values():
        for _, _, _, rule in item["versions"]:
            if rule.get("pattern", {}).get("kind") == "window":
                assert rule["ir_version"] == 3 and rule["pattern"]["emit"] == "every_event", rule


class Server:
    """``python -m patternstudio.api serve ...`` of ``python``, on 127.0.0.1:``port``, until :meth:`stop`."""

    def __init__(
        self,
        python: str | Path,
        port: int,
        args: list[str],
        cwd: Path,
        log: Path,
        env: dict[str, str],
    ) -> None:
        self.port = port
        self.log = log
        self.out = log.open("ab")
        self.process = subprocess.Popen(
            [
                str(python),
                "-m",
                "patternstudio.api",
                "serve",
                "--host=127.0.0.1",
                f"--port={port}",
                *args,
            ],
            cwd=cwd,
            env=env,
            stdout=self.out,
            stderr=subprocess.STDOUT,
            creationflags=NEW_GROUP,
        )

    def client(self, token: str) -> httpx.Client:
        return httpx.Client(
            base_url=f"http://127.0.0.1:{self.port}",
            headers={"Authorization": f"Bearer {token}"},
            timeout=60,
        )

    def wait_ready(self, token: str, limit_s: float = 120) -> None:
        """Until ``GET /v2/ready`` answers 200; 2.0.0 has only ``/v2/health``, with the token."""
        deadline = time.monotonic() + limit_s
        path = "/v2/ready"
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise AssertionError(
                    f"the server ended with {self.process.returncode}: {self.text()[-3000:]}"
                )
            try:
                with self.client(token) as client:
                    status = client.get(path, timeout=5).status_code
                if status == 404:
                    path = "/v2/health"
                elif status == 200:
                    return
            except httpx.HTTPError:
                pass
            time.sleep(0.5)
        raise AssertionError(f"not ready in {limit_s} s: {self.text()[-3000:]}")

    def stop(self) -> int:
        """A clean stop; its exit code."""
        if self.process.poll() is None:
            self.process.send_signal(STOP)
            try:
                self.process.wait(60)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(30)
        self.out.close()
        return self.process.returncode

    def text(self) -> str:
        if not self.out.closed:
            self.out.flush()
        return self.log.read_text("utf-8", errors="replace")

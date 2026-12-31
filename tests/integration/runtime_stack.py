"""``docker-compose.runtime.yml`` started from a fresh copy of this tree, for the integration tests.

The copy holds the files that git tracks or would track, as they are in the working tree, and nothing that git
ignores: no ``secrets``, no ``.env``. So the stack starts as it does from a new clone, and makes its certificates
and passwords in the copy. Its project, and the tag of its images, is ``NAME``; :meth:`RuntimeStack.close` removes
the containers, volumes and images of that name, and the secrets, and nothing else.
"""

from __future__ import annotations

import json
import os
import random
import shutil
import socket
import subprocess
import uuid
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[2]
COMPOSE = "docker-compose.runtime.yml"
PREFIX = os.environ.get("PATTERNSTUDIO_STACK_PREFIX", "ps-stack")


def free_ports(count: int) -> list[int]:
    """Ports below 32768: above it, Linux and Docker Desktop take ports for outgoing connections."""
    found: list[int] = []
    while len(found) < count:
        port = random.randint(20000, 32000)
        with socket.socket() as sock:
            try:
                sock.bind(("127.0.0.1", port))
            except OSError:
                continue
        if port not in found:
            found.append(port)
    return found


def new_name() -> str:
    return f"{PREFIX}-{uuid.uuid4().hex[:8]}"


def fresh_clone(directory: Path) -> Path:
    """The files of a clone, with the changes of the working tree."""
    listed = subprocess.run(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        cwd=REPO, capture_output=True, check=True, timeout=60,
    ).stdout.decode("utf-8")  # fmt: skip
    clone = directory / "PatternStudio"
    for name in filter(None, listed.split("\0")):
        source = REPO / name
        if source.is_file():  # a file deleted in the working tree is not there
            (clone / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, clone / name)
    return clone


def docker(*args: str, cwd: Path | None = None, env: dict[str, str] | None = None,
           check: bool = True, limit_s: float = 900) -> Any:  # fmt: skip
    done = subprocess.run(
        ["docker", *args], cwd=cwd, env=None if env is None else os.environ | env,
        capture_output=True, encoding="utf-8", errors="replace", timeout=limit_s, check=False,
    )  # fmt: skip
    if check and done.returncode != 0:
        raise RuntimeError(
            f"docker {' '.join(args)}: {done.returncode}\n{done.stdout}\n{done.stderr}"
        )
    return done


class RuntimeStack:
    def __init__(
        self,
        clone: Path,
        name: str,
        env: dict[str, str] | None = None,
        files: tuple[str, ...] = (COMPOSE,),
        runtime_image: str = "",
    ) -> None:
        """``runtime_image``: the image of the workers and of init, when an override file names one that the caller
        built and removes; else the stack builds its own images and removes them."""
        self.clone = clone
        self.name = name
        self.files = files  # an override file may follow the one of the stack
        self.runtime_image = runtime_image
        # the project and the tag of the images: never the patternstudio-*:dev of somebody's own stack
        self.env = {"COMPOSE_PROJECT_NAME": name, "PATTERNSTUDIO_IMAGE_TAG": name, **(env or {})}

    def compose(self, *args: str, check: bool = True) -> Any:
        options = [part for file in self.files for part in ("-f", file)]
        return docker("compose", *options, *args, cwd=self.clone, env=self.env, check=check)

    def services(self) -> list[dict[str, Any]]:
        """``docker compose ps`` as JSON: one object for each container."""
        out = str(self.compose("ps", "--all", "--format", "json").stdout)
        return [json.loads(line) for line in out.splitlines() if line.strip().startswith("{")]

    def logs(self) -> str:
        return str(self.compose("logs", "--timestamps", "--no-color", check=False).stdout)

    def close(self) -> None:
        """Containers and volumes, images, and the secrets, which belong to other users of the containers."""
        directory = os.environ.get("PATTERNSTUDIO_STACK_LOGS")
        if directory:
            Path(directory).mkdir(parents=True, exist_ok=True)
            (Path(directory) / f"{self.name}.log").write_text(self.logs(), encoding="utf-8")
        self.compose("down", "-v", "-t", "10", check=False)
        image = self.runtime_image or f"patternstudio-runtime:{self.name}"
        if (self.clone / "secrets").exists():
            docker("run", "--rm", "--network", "none", "-u", "0", "--entrypoint", "rm",
                   "-v", f"{self.clone / 'secrets'}:/s", image, "-rf", "/s/ca", "/s/kafka", "/s/worker",
                   "/s/api", "/s/producer.properties", check=False)  # fmt: skip
        if not self.runtime_image:
            docker("image", "rm", image, f"patternstudio-api:{self.name}", check=False)

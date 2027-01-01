"""The Kafka quick start of README.md runs as written, from a fresh clone (design R21 of 3.0).

Skipped unless ``PATTERNSTUDIO_STACK=1``. It needs Docker, bash and curl, and the ports of the README on 127.0.0.1
(29092, 8000, 9101 and 9102)::

    PATTERNSTUDIO_STACK=1 python -m pytest -m integration tests/integration/test_quick_start.py

The ``bash`` blocks between ``<!-- quick-start kafka -->`` and ``<!-- /quick-start kafka -->`` run one after the other
in one bash, with ``set -e``, in a copy of this tree without anything that git ignores (``runtime_stack.py``). Only
the name of the Compose project and the tag of the images are set from outside, so that the test leaves alone a stack
or images of your own. The README says to ask for the alerts again if the list is empty: so does the test, a few times.
curl of Git Bash on Windows also gets the ``--ssl-no-revoke`` that the README names for it.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from tests.skips import skip_for

pytestmark = pytest.mark.integration

if os.environ.get("PATTERNSTUDIO_STACK") != "1":
    skip_for("docker", "PATTERNSTUDIO_STACK is not 1")

from runtime_stack import REPO, RuntimeStack, fresh_clone, new_name

ASK_AGAIN = 6  # times, 5 s apart


def _bash() -> str:
    if sys.platform == "win32":  # the bash of Windows itself starts a Linux machine
        git = shutil.which("git")
        found = [p / "usr/bin/bash.exe" for p in Path(git).parents] if git else []
        return str(next(p for p in found if p.exists()))
    found = shutil.which("bash")
    assert found
    return found


def quick_start(readme: str) -> list[str]:
    """The bash blocks between the markers."""
    part = readme.split("<!-- quick-start kafka -->\n", 1)[1].split(
        "<!-- /quick-start kafka -->", 1
    )[0]
    return re.findall(r"^```bash\n(.*?)^```$", part, re.MULTILINE | re.DOTALL)


def test_the_readmes_mark_the_same_commands() -> None:
    english = quick_start((REPO / "README.md").read_text(encoding="utf-8"))
    spanish = quick_start((REPO / "README.es.md").read_text(encoding="utf-8"))
    assert len(english) == 2 and "docker compose -f docker-compose.runtime.yml up" in english[0]
    # the same commands; only the name of the rule is translated
    assert [b.replace("Sensor caliente", "Hot sensor") for b in spanish] == english


@pytest.fixture
def stack(tmp_path: Path) -> Iterator[RuntimeStack]:
    clone = fresh_clone(tmp_path)
    stack = RuntimeStack(clone, new_name())
    if sys.platform == "win32":
        curl = tmp_path / "curl"
        curl.mkdir()
        (curl / ".curlrc").write_text("ssl-no-revoke\n", encoding="utf-8")
        stack.env["CURL_HOME"] = str(curl)
    try:
        yield stack
    finally:
        stack.close()


def _run(stack: RuntimeStack, script: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [_bash(), "-e", "-c", script],
        cwd=stack.clone, env=os.environ | stack.env, capture_output=True, encoding="utf-8",
        errors="replace", timeout=1200, check=False,
    )  # fmt: skip


def test_quick_start_from_a_fresh_clone(stack: RuntimeStack) -> None:
    blocks = quick_start((stack.clone / "README.md").read_text(encoding="utf-8"))
    assert not (stack.clone / "secrets").exists() and not (stack.clone / ".env").exists()
    done = _run(stack, "\n".join(blocks))
    said = done.stdout
    assert done.returncode == 0, said + done.stderr + stack.logs()[-8000:]
    last = blocks[-1].strip().splitlines()[-1]  # the request for the alerts
    for _ in range(ASK_AGAIN):
        if '"rule_id":"hot"' in said:
            break
        time.sleep(5)
        said = _run(stack, last).stdout
    alert_seen = '"rule_id":"hot"' in said and '"partition_key":["s1"]' in said
    assert alert_seen, said + stack.logs()[-8000:]
    assert '"partition_key":["s2"]' not in said  # 60 is not above 80

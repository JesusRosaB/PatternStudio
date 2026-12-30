"""The label ``patternstudio-lab=1`` on what integration tests start, when the lab runner runs them.

``remote.py test`` sets ``PATTERNSTUDIO_LAB=1``. Then :func:`with_label` adds the label to the
docker commands that make something (``run``, ``create``, ``build``, ``network create``,
``volume create``) and, for ``docker compose`` with ``-f`` files, adds one more file that labels
every service of those files, so that ``remote.py down`` removes the containers of a test that was
stopped half way. Without the variable the commands stay exactly as they are. Networks and volumes
that Compose makes itself are not labelled: they hold no running process.
"""

from __future__ import annotations

import hashlib
import os
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import Any

LABEL = "patternstudio-lab=1"
_MAKE = {("run",), ("create",), ("build",), ("container", "run"), ("container", "create")}
_MAKE |= {("image", "build"), ("network", "create"), ("volume", "create"), ("buildx", "build")}


def active() -> bool:
    return os.environ.get("PATTERNSTUDIO_LAB") == "1"


def with_label(args: Sequence[str], enabled: bool | None = None) -> list[str]:
    """``args`` of ``docker`` (without ``docker``), labelled if the lab runner runs the tests."""
    args = list(args)
    if not (active() if enabled is None else enabled):
        return args
    for size in (2, 1):
        if tuple(args[:size]) in _MAKE:
            return [*args[:size], "--label", LABEL, *args[size:]]
    if args[:1] == ["compose"]:
        return _compose(args)
    return args


def _compose(args: list[str]) -> list[str]:
    files, last = [], -1
    for i, word in enumerate(args[:-1]):
        if word in ("-f", "--file"):
            files.append(Path(args[i + 1]))
            last = i + 1
    if not files:
        return args
    services = sorted({name for f in files for name in _services(f)})
    if not services:
        return args
    text = "services:\n" + "".join(
        f'  {name}:\n    labels:\n      patternstudio-lab: "1"\n' for name in services
    )
    digest = hashlib.sha256(text.encode()).hexdigest()[:12]
    extra = Path(tempfile.gettempdir()) / f"patternstudio-lab-labels-{digest}.yml"
    if not extra.exists():
        extra.write_text(text, encoding="utf-8", newline="\n")
    return [*args[: last + 1], "-f", str(extra), *args[last + 1 :]]


def _services(path: Path) -> list[str]:
    import yaml

    class Loader(yaml.SafeLoader):  # type: ignore[misc]
        pass

    def any_tag(loader: yaml.SafeLoader, suffix: str, node: yaml.Node) -> Any:
        if isinstance(node, yaml.MappingNode):
            return loader.construct_mapping(node)
        if isinstance(node, yaml.SequenceNode):
            return loader.construct_sequence(node)
        return loader.construct_scalar(node)

    Loader.add_multi_constructor("!", any_tag)
    try:
        document = yaml.load(path.read_text(encoding="utf-8"), Loader=Loader)
    except (OSError, yaml.YAMLError):
        return []
    services = document.get("services") if isinstance(document, dict) else None
    return [str(name) for name in services] if isinstance(services, dict) else []

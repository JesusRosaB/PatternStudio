"""Print the lowest version of every direct dependency as pip constraints.

``pyproject.toml`` promises that these versions work. CI installs them and runs the tests::

    python scripts/lower_bounds.py > lower-bounds.txt
    python -m pip install -e ".[dev,kafka]" -c lower-bounds.txt

The tools of the ``dev`` extra are left out, unless another extra needs them too.
"""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

PYPROJECT = Path(__file__).resolve().parents[1] / "pyproject.toml"
_FLOOR = re.compile(r"([A-Za-z0-9._-]+)(?:\[[^]]*\])?>=([0-9][0-9A-Za-z.]*)")


def lower_bounds() -> list[str]:
    """``name==version`` for each requirement; ``ValueError`` if one has no lower bound."""
    project = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))["project"]
    extras = project["optional-dependencies"]
    found = set()
    for requirement in [
        *project["dependencies"],
        *(r for name, group in extras.items() if name != "dev" for r in group),
    ]:
        match = _FLOOR.match(requirement)
        if match is None:
            raise ValueError(f"no lower bound: {requirement!r}")
        found.add(f"{match[1]}=={match[2]}")
    return sorted(found)


if __name__ == "__main__":
    print("\n".join(lower_bounds()))

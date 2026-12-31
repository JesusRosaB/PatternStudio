"""Write the OpenAPI document of the /v2 API to ``docs/api/openapi.json``.

Run ``python scripts/export_openapi.py`` after changing a route, then commit the result; the
test suite fails while the committed file differs. ``--output PATH`` writes elsewhere.
The document does not depend on the settings used here.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from patternstudio.api.app import create_app
from patternstudio.api.openapi import render_openapi
from patternstudio.api.settings import Settings


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=ROOT / "docs" / "api" / "openapi.json")
    args = parser.parse_args()
    app = create_app(Settings(db_path=":memory:"))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", encoding="utf-8", newline="\n") as f:
        f.write(render_openapi(app))
    print(f"wrote {args.output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""The environment for tests that start another process."""

from __future__ import annotations

import os


def clean_env(**extra: str) -> dict[str, str]:
    """This process's environment without the settings and proxies of a developer, plus ``extra``."""
    dropped = ("PATTERNSTUDIO_", "GEMINI_", "GOOGLE_")
    kept = {
        k: v
        for k, v in os.environ.items()
        if not k.upper().startswith(dropped) and not k.upper().endswith("_PROXY")
    }
    return kept | extra

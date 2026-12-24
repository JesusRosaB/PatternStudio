"""Hypothesis profiles.

By default every run tries the same inputs, so that a failure can be repeated anywhere.
``HYPOTHESIS_PROFILE=random`` tries new ones each time.
"""

from __future__ import annotations

import os

from hypothesis import settings

settings.register_profile("fixed", derandomize=True)
settings.register_profile("random", derandomize=False)
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "fixed"))

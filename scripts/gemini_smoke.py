"""Manual smoke test of the Gemini adapter. Not part of the test suite; it makes a REAL call.

    GEMINI_API_KEY=... python scripts/gemini_smoke.py [--model NAME] [--timeout SECONDS] [--raw]

The key is read from the environment only and is never printed. Prints ``ok`` or the failure type
(``ProviderUnavailable`` / ``ProviderError``), the HTTP status if there was one (429: quota, 503:
overloaded, ``-``: no answer in time or none at all) and the latency. It is the only check of the
model name and of the SDK's timeout behaviour against the live service.
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from patternstudio.nl.gemini import DEFAULT_MODEL, GeminiProvider
from patternstudio.nl.generate import generate_rule
from patternstudio.nl.provider import ProviderError, ProviderUnavailable

TEXT = "alert when the temperature of a sensor is above 80"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    ap.add_argument("--model", default=DEFAULT_MODEL)
    ap.add_argument("--timeout", type=float, default=20.0)
    ap.add_argument("--raw", action="store_true", help="call complete() instead of generate_rule()")
    args = ap.parse_args()
    provider = GeminiProvider(model=args.model)  # the key comes from GEMINI_API_KEY
    started = time.monotonic()
    try:
        if args.raw:
            out = provider.complete(
                'Reply with the JSON object {"ok": true}.', "go", timeout_s=args.timeout
            )
            detail = f"{len(out)} chars"
        else:
            result = generate_rule(provider, TEXT, max_attempts=1, timeout_s=args.timeout)
            detail = f"valid={result.rule is not None} errors={len(result.errors)}"
    except (ProviderUnavailable, ProviderError) as exc:
        ms = (time.monotonic() - started) * 1000
        status = getattr(exc, "status", None) or "-"
        print(
            f"FAIL {type(exc).__name__}: {exc} status={status} model={args.model} "
            f"latency_ms={ms:.0f}"
        )
        return 1
    ms = (time.monotonic() - started) * 1000
    print(f"ok model={args.model} {detail} latency_ms={ms:.0f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

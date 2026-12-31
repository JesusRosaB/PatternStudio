"""Gemini adapter, a small PoC that is meant to be easy to replace (implement ``NLProvider``).

``google.genai`` (extra ``ai``) is imported lazily, inside ``complete``. The key comes from the
constructor or ``GEMINI_API_KEY`` and is never logged, echoed or put in an exception. Any SDK
failure becomes ``ProviderError("provider request failed")`` with no SDK text; its ``status`` is the
HTTP status when the SDK gives one.

Time limit, read from the SDK source (google-genai 3.12.0), not from the live service:

- ``HttpOptions.timeout`` is in **milliseconds**; the SDK turns it into one httpx timeout, which
  httpx applies to each phase (connect, write, read, pool) separately, not to the whole call.
- With ``retry_options=None`` the SDK makes a single attempt. We still pass ``attempts=1``
  explicitly so a different default cannot add retries (their default is 5 attempts with backoff).
  Retrying is the caller's job (``generate_rule``).
- Because the httpx timeout is per phase, a server that trickles bytes could outlast ``timeout_s``.
  The call therefore runs in a daemon thread and we stop waiting after ``timeout_s`` plus a small
  grace; the thread is abandoned (it ends when the SDK's own timeout fires).
"""

from __future__ import annotations

import math
import os
import threading
from typing import Any

from patternstudio.nl.provider import ProviderError, ProviderUnavailable, http_status

# Tried against the live service on 2026-12-25: 1-8 s per rule. gemini-3.8-flash took 24-72 s and
# sometimes answered 503 or 504, which is too slow for the default time limit.
DEFAULT_MODEL = "gemini-3.5-flash-lite"
MAX_OUTPUT_TOKENS = 2048
_GRACE_S = 2.0


class GeminiProvider:
    def __init__(self, model: str = DEFAULT_MODEL, api_key: str | None = None) -> None:
        self._model = model
        self._api_key = api_key

    def __repr__(self) -> str:
        return f"GeminiProvider(model={self._model!r})"

    def complete(self, system: str, user: str, *, timeout_s: float) -> str:
        key = self._api_key or os.environ.get("GEMINI_API_KEY")
        if not key:
            raise ProviderUnavailable("API key not configured")
        try:
            from google import genai  # lazy: the `ai` extra is optional
            from google.genai import types
        except ImportError:
            raise ProviderUnavailable("google-genai is not installed") from None
        box: dict[str, Any] = {}

        def call() -> None:
            try:
                client = genai.Client(api_key=key)
                response = client.models.generate_content(
                    model=self._model,
                    contents=user,
                    config=types.GenerateContentConfig(
                        system_instruction=system,
                        temperature=0.1,
                        max_output_tokens=MAX_OUTPUT_TOKENS,
                        response_mime_type="application/json",
                        http_options=types.HttpOptions(
                            timeout=max(1, math.ceil(timeout_s * 1000)),  # milliseconds
                            retry_options=types.HttpRetryOptions(attempts=1),
                        ),
                    ),
                )
                box["text"] = response.text
            except Exception as exc:  # noqa: BLE001 - its text may hold the key, URLs, the prompt
                box["status"] = http_status(getattr(exc, "code", None))
                box["failed"] = True

        worker = threading.Thread(target=call, name="gemini-call", daemon=True)
        worker.start()
        worker.join(timeout_s + _GRACE_S)
        text = box.get("text")
        if worker.is_alive() or box.get("failed") or not isinstance(text, str):
            raise ProviderError("provider request failed", box.get("status"))
        return text

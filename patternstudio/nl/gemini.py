"""Gemini adapter. ``google.generativeai`` (extra ``ai``) is imported lazily, inside ``complete``.

The key comes from the constructor or ``GEMINI_API_KEY`` and is never logged, echoed or put in an
exception. Any SDK failure becomes ``ProviderError("provider request failed")`` with no SDK text.
The timeout is enforced through the SDK's ``request_options={"timeout": ...}``.
"""

from __future__ import annotations

import os
from typing import Any

from patternstudio.nl.provider import ProviderError, ProviderUnavailable


class GeminiProvider:
    def __init__(self, model: str = "gemini-2.0-flash", api_key: str | None = None) -> None:
        self._model = model
        self._api_key = api_key

    def __repr__(self) -> str:
        return f"GeminiProvider(model={self._model!r})"

    def complete(self, system: str, user: str, *, timeout_s: float) -> str:
        key = self._api_key or os.environ.get("GEMINI_API_KEY")
        if not key:
            raise ProviderUnavailable("API key not configured")
        try:
            import google.generativeai as genai  # lazy: the `ai` extra is optional
        except ImportError:
            raise ProviderUnavailable("google-generativeai is not installed") from None
        sdk: Any = genai
        try:
            sdk.configure(api_key=key)
            model = sdk.GenerativeModel(self._model, system_instruction=system)
            response = model.generate_content(
                user,
                generation_config={"temperature": 0.1, "response_mime_type": "application/json"},
                request_options={"timeout": timeout_s},
            )
            text = response.text
        except Exception:  # noqa: BLE001 - SDK errors may hold the key, URLs or the prompt
            raise ProviderError("provider request failed") from None
        if not isinstance(text, str):
            raise ProviderError("provider request failed")
        return text

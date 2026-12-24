from __future__ import annotations

import builtins
import logging
import sys
import types
from typing import Any

import pytest

from patternstudio.nl.gemini import GeminiProvider
from patternstudio.nl.provider import NLProvider, ProviderError, ProviderUnavailable

KEY = "AIza-distinctive-fake-key-123"


class FakeResponse:
    def __init__(self, text: str) -> None:
        self.text = text


def make_sdk(text: str = "{}", raises: Exception | None = None) -> types.ModuleType:
    sdk = types.ModuleType("google.generativeai")
    sdk.calls = []  # type: ignore[attr-defined]

    def configure(**kw: Any) -> None:
        sdk.calls.append(("configure", kw))  # type: ignore[attr-defined]

    class GenerativeModel:
        def __init__(self, model_name: str, **kw: Any) -> None:
            sdk.calls.append(("model", model_name, kw))  # type: ignore[attr-defined]

        def generate_content(self, contents: Any, **kw: Any) -> FakeResponse:
            sdk.calls.append(("generate", contents, kw))  # type: ignore[attr-defined]
            if raises is not None:
                raise raises
            return FakeResponse(text)

    sdk.configure = configure  # type: ignore[attr-defined]
    sdk.GenerativeModel = GenerativeModel  # type: ignore[attr-defined]
    return sdk


@pytest.fixture
def install(monkeypatch: pytest.MonkeyPatch) -> Any:
    def _install(sdk: types.ModuleType) -> None:
        pkg = types.ModuleType("google")
        pkg.generativeai = sdk  # type: ignore[attr-defined]
        monkeypatch.setitem(sys.modules, "google", pkg)
        monkeypatch.setitem(sys.modules, "google.generativeai", sdk)

    return _install


def test_import_is_lazy_and_missing_key_raises_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real = builtins.__import__

    def blocked(name: str, *a: Any, **k: Any) -> Any:
        if name.startswith("google"):
            raise ImportError("blocked")
        return real(name, *a, **k)

    monkeypatch.setattr(builtins, "__import__", blocked)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    p = GeminiProvider()  # constructing never imports the SDK
    assert isinstance(p, NLProvider) or hasattr(p, "complete")
    with pytest.raises(ProviderUnavailable, match="API key not configured"):
        p.complete("s", "u", timeout_s=1)
    # key present but SDK missing -> unavailable too, without echoing the key
    with pytest.raises(ProviderUnavailable) as ei:
        GeminiProvider(api_key=KEY).complete("s", "u", timeout_s=1)
    assert KEY not in str(ei.value)


def test_call_shape_with_fake_sdk(install: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    sdk = make_sdk('{"ok": 1}')
    install(sdk)
    monkeypatch.setenv("GEMINI_API_KEY", KEY)
    out = GeminiProvider(model="m-x").complete("SYS", "USER", timeout_s=7.5)
    assert out == '{"ok": 1}'
    calls = sdk.calls  # type: ignore[attr-defined]
    assert calls[0] == ("configure", {"api_key": KEY})
    assert calls[1][0] == "model" and calls[1][1] == "m-x"
    assert calls[1][2]["system_instruction"] == "SYS"
    assert calls[2][0] == "generate" and calls[2][1] == "USER"
    assert calls[2][2]["request_options"] == {"timeout": 7.5}


def test_explicit_key_wins_over_env(install: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    sdk = make_sdk()
    install(sdk)
    monkeypatch.setenv("GEMINI_API_KEY", "env-key")
    GeminiProvider(api_key="arg-key").complete("s", "u", timeout_s=1)
    assert sdk.calls[0] == ("configure", {"api_key": "arg-key"})  # type: ignore[attr-defined]


def test_sdk_exception_wrapped_without_sdk_text(
    install: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    install(make_sdk(raises=RuntimeError(f"401 bad key {KEY} https://x.example/secret")))
    monkeypatch.setenv("GEMINI_API_KEY", KEY)
    with caplog.at_level(logging.DEBUG), pytest.raises(ProviderError) as ei:
        GeminiProvider().complete("s", "u", timeout_s=1)
    assert str(ei.value) == "provider request failed"
    assert ei.value.__cause__ is None and ei.value.__suppress_context__
    assert KEY not in caplog.text


def test_non_string_response_is_provider_error(
    install: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    sdk = make_sdk()
    install(sdk)
    monkeypatch.setenv("GEMINI_API_KEY", KEY)

    class Odd:
        @property
        def text(self) -> str:
            raise ValueError("blocked by safety")

    sdk.GenerativeModel.generate_content = lambda self, c, **k: Odd()  # type: ignore[attr-defined]
    with pytest.raises(ProviderError, match="provider request failed"):
        GeminiProvider().complete("s", "u", timeout_s=1)


def test_key_not_in_repr() -> None:
    assert KEY not in repr(GeminiProvider(api_key=KEY))

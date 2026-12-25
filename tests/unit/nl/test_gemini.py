from __future__ import annotations

import builtins
import logging
import sys
import threading
import time
import types
from typing import Any

import pytest

from patternstudio.nl.gemini import GeminiProvider
from patternstudio.nl.provider import NLProvider, ProviderError, ProviderUnavailable

from ..timing import within

KEY = "AIza-distinctive-fake-key-123"


class FakeResponse:
    def __init__(self, text: str) -> None:
        self.text = text


class Rec:
    """Stands in for an SDK config class: keeps the keyword arguments it was built with."""

    def __init__(self, **kw: Any) -> None:
        self.kw = kw


def make_sdk(
    text: str = "{}", raises: Exception | None = None, hang: threading.Event | None = None
) -> types.ModuleType:
    sdk = types.ModuleType("google.genai")
    sdk.calls = []  # type: ignore[attr-defined]

    class Models:
        def generate_content(self, **kw: Any) -> FakeResponse:
            sdk.calls.append(("generate", kw))  # type: ignore[attr-defined]
            if hang is not None:
                hang.wait(30)
            if raises is not None:
                raise raises
            return FakeResponse(text)

    class Client:
        def __init__(self, **kw: Any) -> None:
            sdk.calls.append(("client", kw))  # type: ignore[attr-defined]
            self.models = Models()

    sdk.Client = Client  # type: ignore[attr-defined]
    t = types.ModuleType("google.genai.types")
    for name in ("GenerateContentConfig", "HttpOptions", "HttpRetryOptions"):
        setattr(t, name, type(name, (Rec,), {}))
    sdk.types = t  # type: ignore[attr-defined]
    return sdk


@pytest.fixture
def install(monkeypatch: pytest.MonkeyPatch) -> Any:
    def _install(sdk: types.ModuleType) -> None:
        pkg = types.ModuleType("google")
        pkg.genai = sdk  # type: ignore[attr-defined]
        monkeypatch.setitem(sys.modules, "google", pkg)
        monkeypatch.setitem(sys.modules, "google.genai", sdk)
        monkeypatch.setitem(sys.modules, "google.genai.types", sdk.types)  # type: ignore[attr-defined]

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
    assert str(ei.value) == "google-genai is not installed"
    assert KEY not in str(ei.value)


def test_call_shape_with_fake_sdk(install: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    sdk = make_sdk('{"ok": 1}')
    install(sdk)
    monkeypatch.setenv("GEMINI_API_KEY", KEY)
    out = GeminiProvider(model="m-x").complete("SYS", "USER", timeout_s=7.5)
    assert out == '{"ok": 1}'
    calls = sdk.calls  # type: ignore[attr-defined]
    assert calls[0] == ("client", {"api_key": KEY})
    kw = calls[1][1]
    assert kw["model"] == "m-x" and kw["contents"] == "USER"
    cfg = kw["config"].kw
    assert cfg["system_instruction"] == "SYS"
    assert cfg["response_mime_type"] == "application/json"
    assert cfg["max_output_tokens"] == 2048
    http = cfg["http_options"].kw
    assert http["timeout"] == 7500  # the SDK counts milliseconds
    assert http["retry_options"].kw == {"attempts": 1}  # the SDK's own default would be 5


def test_default_model_is_the_settings_default() -> None:
    from patternstudio.api.settings import Settings

    assert repr(GeminiProvider()) == f"GeminiProvider(model={Settings().ai_model!r})"


def test_config_is_accepted_by_the_real_sdk_types(monkeypatch: pytest.MonkeyPatch) -> None:
    """The keyword names must exist in the installed SDK (its pydantic models reject unknown ones)."""
    genai = pytest.importorskip("google.genai")
    seen: list[Any] = []

    class Models:
        def generate_content(self, **kw: Any) -> FakeResponse:
            seen.append(kw["config"])
            return FakeResponse("{}")

    class Client:
        def __init__(self, **kw: Any) -> None:
            self.models = Models()

    monkeypatch.setattr(genai, "Client", Client)
    assert GeminiProvider(api_key=KEY).complete("s", "u", timeout_s=2.0) == "{}"
    cfg = seen[0]
    assert cfg.http_options.timeout == 2000
    assert cfg.http_options.retry_options.attempts == 1
    assert cfg.max_output_tokens == 2048


def test_hung_sdk_call_is_cut_at_the_deadline(
    install: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    release = threading.Event()
    install(make_sdk(hang=release))
    monkeypatch.setenv("GEMINI_API_KEY", KEY)
    monkeypatch.setattr("patternstudio.nl.gemini._GRACE_S", 0.1)
    started = time.monotonic()
    try:
        with pytest.raises(ProviderError, match="provider request failed"):
            GeminiProvider().complete("s", "u", timeout_s=0.2)
        assert within(time.monotonic() - started, 3)
    finally:
        release.set()


def test_explicit_key_wins_over_env(install: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    sdk = make_sdk()
    install(sdk)
    monkeypatch.setenv("GEMINI_API_KEY", "env-key")
    GeminiProvider(api_key="arg-key").complete("s", "u", timeout_s=1)
    assert sdk.calls[0] == ("client", {"api_key": "arg-key"})  # type: ignore[attr-defined]


def test_sdk_exception_wrapped_without_sdk_text(
    install: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    install(make_sdk(raises=RuntimeError(f"401 bad key {KEY} https://x.example/secret")))
    monkeypatch.setenv("GEMINI_API_KEY", KEY)
    with caplog.at_level(logging.DEBUG), pytest.raises(ProviderError) as ei:
        GeminiProvider().complete("s", "u", timeout_s=1)
    assert str(ei.value) == "provider request failed"
    assert ei.value.__cause__ is None and ei.value.__context__ is None
    assert KEY not in caplog.text


@pytest.mark.parametrize(
    ("code", "status"),
    [(429, 429), (503, 503), (None, None), (KEY, None), (True, None), (0, None), (1006, None)],
)
def test_http_status_of_the_sdk_error_is_kept_as_a_number(
    install: Any, monkeypatch: pytest.MonkeyPatch, code: Any, status: int | None
) -> None:
    error = RuntimeError(f"bad key {KEY}")
    error.code = code  # type: ignore[attr-defined]
    install(make_sdk(raises=error))
    monkeypatch.setenv("GEMINI_API_KEY", KEY)
    with pytest.raises(ProviderError) as ei:
        GeminiProvider().complete("s", "u", timeout_s=1)
    assert ei.value.status == status
    assert KEY not in str(ei.value) + repr(ei.value) + repr(vars(ei.value))


def test_real_sdk_error_has_the_code_we_read() -> None:
    errors = pytest.importorskip("google.genai.errors")
    assert errors.APIError(503, {"error": {"code": 503, "message": "busy"}}).code == 503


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

    sdk.Client = lambda **kw: types.SimpleNamespace(  # type: ignore[attr-defined]
        models=types.SimpleNamespace(generate_content=lambda **k: Odd())
    )
    with pytest.raises(ProviderError, match="provider request failed"):
        GeminiProvider().complete("s", "u", timeout_s=1)


def test_key_not_in_repr() -> None:
    assert KEY not in repr(GeminiProvider(api_key=KEY))

"""Provider protocol and exceptions. Exception messages never hold prompts, outputs or keys."""

from __future__ import annotations

from typing import Protocol, runtime_checkable


@runtime_checkable
class NLProvider(Protocol):
    def complete(self, system: str, user: str, *, timeout_s: float) -> str:
        """Return the model's text for ``user`` under ``system``; may raise the errors below."""
        ...


def http_status(value: object) -> int | None:
    """``value`` if it is a plain integer that can be an HTTP status, else ``None``."""
    return value if type(value) is int and 100 <= value <= 599 else None


class ProviderUnavailable(Exception):
    """The provider cannot be used at all (no key, SDK not installed)."""


class ProviderError(Exception):
    """A provider call failed. The message is fixed text: no SDK text, prompt or key.

    ``status`` is the HTTP status of the provider's answer, if it gave one (429, 503, ...).
    Anything that is not an integer between 100 and 599 is dropped, so it cannot carry text."""

    def __init__(self, message: str = "provider request failed", status: object = None) -> None:
        super().__init__(message)
        self.status = http_status(status)


class RuleRejected(ValueError):
    """Raised by a custom validator: the candidate rule is invalid, with readable ``messages``."""

    def __init__(self, messages: list[str]) -> None:
        super().__init__("rule rejected")
        self.messages = list(messages)

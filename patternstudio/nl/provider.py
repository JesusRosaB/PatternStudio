"""Provider protocol and exceptions. Exception messages never hold prompts, outputs or keys."""

from __future__ import annotations

from typing import Protocol, runtime_checkable


@runtime_checkable
class NLProvider(Protocol):
    def complete(self, system: str, user: str, *, timeout_s: float) -> str:
        """Return the model's text for ``user`` under ``system``; may raise the errors below."""
        ...


class ProviderUnavailable(Exception):
    """The provider cannot be used at all (no key, SDK not installed)."""


class ProviderError(Exception):
    """A provider call failed. The message is fixed text: no SDK text, prompt or key."""


class RuleRejected(ValueError):
    """Raised by a custom validator: the candidate rule is invalid, with readable ``messages``."""

    def __init__(self, messages: list[str]) -> None:
        super().__init__("rule rejected")
        self.messages = list(messages)

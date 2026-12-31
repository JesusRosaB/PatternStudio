"""Checking a webhook delivery in a receiver: :func:`verify_webhook`.

The scheme is in ``docs/api.md`` ("Signed deliveries"); the code is in
:mod:`patternstudio.runtime.webhook_signing`, which needs only the standard library.
"""

from patternstudio.runtime.webhook_signing import WebhookVerificationError, verify_webhook

__all__ = ["WebhookVerificationError", "verify_webhook"]

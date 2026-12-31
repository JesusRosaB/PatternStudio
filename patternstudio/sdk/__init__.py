"""PatternStudio Python SDK for the v2 API (requires the ``sdk`` extra: ``httpx``)."""

from patternstudio.sdk.client import Client
from patternstudio.sdk.errors import (
    ApiClientError,
    ApiConnectionError,
    AuthError,
    IngestError,
    RateLimited,
)
from patternstudio.sdk.webhooks import WebhookVerificationError, verify_webhook

__all__ = [
    "ApiClientError",
    "ApiConnectionError",
    "AuthError",
    "Client",
    "IngestError",
    "RateLimited",
    "WebhookVerificationError",
    "verify_webhook",
]

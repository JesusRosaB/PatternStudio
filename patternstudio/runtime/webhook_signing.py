"""Signed and time-stamped webhook deliveries (design R16, plan P4).

Every request of a webhook that has a secret carries::

    PatternStudio-Signature: t=<unix seconds>,sha256=<hex>[,sha256=<hex>]

where each ``<hex>`` is the HMAC-SHA256 of ``"<t>." + body``, the body being the exact bytes that
are sent. The key is the UTF-8 bytes of the whole secret text, ``whsec_`` included (P4). Each
attempt is signed again with its own ``t``. While an old secret is still valid after a rotation
there are two signatures, the newest first; a receiver accepts the request if one of them is
right for one of its secrets.

Every request also carries ``PatternStudio-Match-Id`` and ``Idempotency-Key`` (both the
``match_id`` of the alert, percent-encoded if a header cannot hold it) and
``PatternStudio-Delivery-Attempt`` (1, 2, ...). These are not signed: :func:`verify_webhook` reads
the ``match_id`` from the signed body.

Only the standard library is used, so a receiver needs nothing else. Secrets are never part of an
error, a ``repr`` or a log line.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import re
import secrets as _random
import time
from collections.abc import Mapping, MutableSet, Sequence
from typing import Literal
from urllib.parse import quote

__all__ = [
    "ATTEMPT_HEADER",
    "IDEMPOTENCY_HEADER",
    "MATCH_ID_HEADER",
    "PREFIX",
    "ROTATION_OVERLAP_MS",
    "SIGNATURE_HEADER",
    "TOLERANCE_S",
    "NoSecretKnown",
    "WebhookVerificationError",
    "active_secrets",
    "delivery_headers",
    "header_key",
    "new_secret",
    "sign",
    "signature_header",
    "verify_webhook",
]

SIGNATURE_HEADER = "PatternStudio-Signature"
MATCH_ID_HEADER = "PatternStudio-Match-Id"
ATTEMPT_HEADER = "PatternStudio-Delivery-Attempt"
IDEMPOTENCY_HEADER = "Idempotency-Key"
PREFIX = "whsec_"
TOLERANCE_S = 300
"""A receiver refuses a request whose ``t`` is further from its clock than this."""
ROTATION_OVERLAP_MS = 86_400_000
"""How long the old secret still signs after a rotation."""

Reason = Literal["missing", "malformed", "expired", "mismatch", "repeat"]
_HEX = frozenset("0123456789abcdef")
_PLAIN = re.compile(r"[!-~]+")


class NoSecretKnown(OSError):
    """A webhook that signs has no secret at hand right now: nothing is sent (it is tried again
    like an unreachable receiver), never an unsigned request."""


class WebhookVerificationError(ValueError):
    """A request that the receiver must refuse. ``reason`` says why; the text never holds a
    secret."""

    def __init__(self, reason: Reason, message: str) -> None:
        super().__init__(message)
        self.reason: Reason = reason


def new_secret() -> str:
    """``whsec_`` and 32 random bytes in base64url without padding (43 characters)."""
    raw = base64.urlsafe_b64encode(_random.token_bytes(32)).rstrip(b"=")
    return PREFIX + raw.decode("ascii")


def sign(secret: str, body: bytes, t: int) -> str:
    """The hex HMAC-SHA256 of ``"<t>." + body`` with the UTF-8 bytes of ``secret`` as key."""
    message = f"{t}.".encode("ascii") + body
    return hmac.new(secret.encode("utf-8"), message, hashlib.sha256).hexdigest()


def signature_header(secrets: Sequence[str], body: bytes, t: int) -> str:
    """``t=<t>,sha256=<hex>[,sha256=<hex>]``, one signature per secret in the given order (the
    newest first)."""
    return ",".join([f"t={t}", *(f"sha256={sign(s, body, t)}" for s in secrets)])


def active_secrets(
    secret: str | None,
    previous: str | None,
    previous_valid_until_ms: int | None,
    now_ms: int,
) -> list[str]:
    """The secrets that sign at ``now_ms``, the newest first. The previous one signs up to and
    including ``previous_valid_until_ms``."""
    found = [] if secret is None else [secret]
    if (
        previous is not None
        and previous_valid_until_ms is not None
        and now_ms <= previous_valid_until_ms
    ):
        found.append(previous)
    return found


def header_key(match_id: str) -> str:
    """``match_id`` as a header can hold it: as it is, or percent-encoded (UTF-8)."""
    return match_id if _PLAIN.fullmatch(match_id) else quote(match_id, safe="", errors="replace")


def delivery_headers(
    secrets: Sequence[str], body: bytes, key: str | None, attempt: int, t: int
) -> dict[str, str]:
    """The headers of one attempt. ``key``: the ``match_id`` as a header can hold it (``None``:
    no such headers); no signature without ``secrets``."""
    headers = {ATTEMPT_HEADER: str(attempt)}
    if key is not None:
        headers[MATCH_ID_HEADER] = key
        headers[IDEMPOTENCY_HEADER] = key
    if secrets:
        headers[SIGNATURE_HEADER] = signature_header(secrets, body, t)
    return headers


def _header(headers: Mapping[str, str], name: str) -> str | None:
    wanted = name.lower()
    for found, value in headers.items():
        if found.lower() == wanted:
            return value
    return None


def _parse(value: str) -> tuple[int, list[str]]:
    stamps: list[str] = []
    signatures: list[str] = []
    for part in value.split(","):
        name, eq, text = part.strip().partition("=")
        if not eq:
            raise WebhookVerificationError("malformed", f"{SIGNATURE_HEADER} has a part without =")
        if name == "t":
            stamps.append(text)
        elif name == "sha256":
            if len(text) != 64 or not set(text) <= _HEX:
                raise WebhookVerificationError(
                    "malformed", "a sha256 signature is not 64 lower-case hex digits"
                )
            signatures.append(text)
        # other names are for later schemes: ignored
    if (
        len(stamps) != 1
        or not stamps[0].isascii()
        or not stamps[0].isdigit()
        or len(stamps[0]) > 20
    ):
        raise WebhookVerificationError("malformed", f"{SIGNATURE_HEADER} needs one t=<seconds>")
    if not signatures:
        raise WebhookVerificationError("malformed", f"{SIGNATURE_HEADER} has no sha256 signature")
    return int(stamps[0]), signatures


def _match_id(body: bytes) -> str:
    try:
        doc = json.loads(body)
    except (ValueError, RecursionError):
        doc = None
    match_id = doc.get("match_id") if isinstance(doc, dict) else None
    if not isinstance(match_id, str):
        raise WebhookVerificationError("malformed", "the body has no match_id")
    return match_id


def verify_webhook(
    secrets: str | Sequence[str],
    headers: Mapping[str, str],
    body: bytes,
    tolerance_s: int = TOLERANCE_S,
    now: float | None = None,
    seen: MutableSet[str] | None = None,
) -> str:
    """Check a delivery; the ``match_id`` of its alert.

    ``secrets``: the secret of the webhook, or several (during a rotation). ``headers`` of the
    request, names in any case; ``body``: its exact bytes, before any parsing. ``now``: Unix
    seconds, by default the clock of this machine. ``seen``: the ``match_id`` of every request
    accepted in the last ``tolerance_s`` (or longer); a repeat is refused with reason ``repeat``,
    an accepted one is added. Raises :class:`WebhookVerificationError` with reason ``missing``
    (no signature header), ``malformed``, ``mismatch`` (no signature fits), ``expired``
    (``|now - t| > tolerance_s``) or ``repeat``.
    """
    keys = [secrets] if isinstance(secrets, str) else list(secrets)
    if not keys:
        raise ValueError("no secret to verify with")
    value = _header(headers, SIGNATURE_HEADER)
    if value is None:
        raise WebhookVerificationError("missing", f"no {SIGNATURE_HEADER} header")
    t, signatures = _parse(value)
    expected = [sign(key, body, t) for key in keys]
    if not any(hmac.compare_digest(e, s) for e in expected for s in signatures):
        raise WebhookVerificationError("mismatch", "no signature fits the body and a secret")
    clock = time.time() if now is None else now
    if abs(clock - t) > tolerance_s:
        raise WebhookVerificationError(
            "expired", f"the time stamp is more than {tolerance_s} s from this clock"
        )
    match_id = _match_id(body)
    if seen is not None:
        if match_id in seen:
            raise WebhookVerificationError("repeat", "this match_id was accepted before")
        seen.add(match_id)
    return match_id

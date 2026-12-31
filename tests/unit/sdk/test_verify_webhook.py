"""``verify_webhook`` of the SDK: what a receiver accepts and refuses (R16)."""

from __future__ import annotations

from typing import Any

import pytest

from patternstudio.runtime.webhook_signing import new_secret, signature_header
from patternstudio.sdk import WebhookVerificationError, verify_webhook

SECRET = new_secret()
BODY = b'{"match_id":"m1","rule_id":"r"}'
T = 1_767_225_600


def headers(t: int = T, body: bytes = BODY, secrets: tuple[str, ...] = (SECRET,)) -> dict[str, str]:
    return {"PatternStudio-Signature": signature_header(secrets, body, t)}


def test_accepted() -> None:
    assert verify_webhook(SECRET, headers(), BODY, now=T) == "m1"
    assert verify_webhook([SECRET], headers(), BODY, now=T + 0.5) == "m1"


def test_t_minus_300_is_accepted() -> None:
    assert verify_webhook(SECRET, headers(T - 300), BODY, now=T) == "m1"
    assert verify_webhook(SECRET, headers(T + 300), BODY, now=T) == "m1"


@pytest.mark.parametrize(
    "case, reason",
    [
        ("t-301", "expired"),
        ("t+301", "expired"),
        ("body+1", "mismatch"),
        ("other secret", "mismatch"),
        ("no header", "missing"),
        ("t=x", "malformed"),
        ("no t", "malformed"),
        ("two t", "malformed"),
        ("short hex", "malformed"),
        ("no match_id", "malformed"),
        ("again", "repeat"),
    ],
)
def test_verify_refuses(case: str, reason: str) -> None:
    seen: set[str] = set()
    body = BODY
    got: dict[str, Any] = headers()
    if case == "t-301":
        got = headers(T - 301)
    elif case == "t+301":
        got = headers(T + 301)
    elif case == "body+1":
        body = BODY + b" "
    elif case == "other secret":
        got = headers(secrets=(new_secret(),))
    elif case == "no header":
        got = {"Content-Type": "application/json"}
    elif case == "t=x":
        got = {"PatternStudio-Signature": got["PatternStudio-Signature"].replace(f"t={T}", "t=x")}
    elif case == "no t":
        got = {"PatternStudio-Signature": got["PatternStudio-Signature"].split(",", 1)[1]}
    elif case == "two t":
        got = {"PatternStudio-Signature": f"t={T}," + got["PatternStudio-Signature"]}
    elif case == "short hex":
        got = {"PatternStudio-Signature": got["PatternStudio-Signature"][:-1]}
    elif case == "no match_id":
        body = b'{"rule_id":"r"}'
        got = headers(body=body)
    elif case == "again":
        assert verify_webhook(SECRET, got, body, now=T, seen=seen) == "m1"
        assert seen == {"m1"}
    with pytest.raises(WebhookVerificationError) as caught:
        verify_webhook(SECRET, got, body, now=T, seen=seen)
    assert caught.value.reason == reason
    assert isinstance(caught.value, ValueError)
    assert SECRET not in str(caught.value) and SECRET not in repr(caught.value)


def test_a_refused_request_is_not_remembered() -> None:
    seen: set[str] = set()
    with pytest.raises(WebhookVerificationError):
        verify_webhook(SECRET, headers(), BODY + b" ", now=T, seen=seen)
    assert seen == set()


def test_header_names_are_case_insensitive() -> None:
    lower = {k.lower(): v for k, v in headers().items()}
    assert verify_webhook(SECRET, lower, BODY, now=T) == "m1"


def test_either_secret_of_a_rotation_verifies() -> None:
    old, new = new_secret(), new_secret()
    both = headers(secrets=(new, old))
    assert verify_webhook(old, both, BODY, now=T) == "m1"
    assert verify_webhook(new, both, BODY, now=T) == "m1"
    assert verify_webhook([new, old], headers(secrets=(old,)), BODY, now=T) == "m1"


def test_the_match_id_is_read_from_the_signed_body() -> None:
    """A header can be changed on the way; the body cannot without breaking the signature."""
    got = headers() | {"PatternStudio-Match-Id": "other"}
    seen = {"m1"}
    with pytest.raises(WebhookVerificationError) as caught:
        verify_webhook(SECRET, got, BODY, now=T, seen=seen)
    assert caught.value.reason == "repeat"


def test_no_secret_is_a_mistake_of_the_caller() -> None:
    with pytest.raises(ValueError, match="no secret"):
        verify_webhook([], headers(), BODY, now=T)


def test_a_huge_time_stamp_is_malformed() -> None:
    for t in ("9" * 21, "1" + "0" * 4300):
        value = headers()["PatternStudio-Signature"].replace(f"t={T}", f"t={t}")
        with pytest.raises(WebhookVerificationError) as caught:
            verify_webhook(SECRET, {"PatternStudio-Signature": value}, BODY, now=T)
        assert caught.value.reason == "malformed"

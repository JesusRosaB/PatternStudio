"""Signed and time-stamped webhook deliveries (R16, P4)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from patternstudio.runtime.webhook import WebhookSender
from patternstudio.runtime.webhook_signing import (
    ATTEMPT_HEADER,
    MATCH_ID_HEADER,
    ROTATION_OVERLAP_MS,
    SIGNATURE_HEADER,
    active_secrets,
    new_secret,
    sign,
    signature_header,
    verify_webhook,
)

DOCS = Path(__file__).resolve().parents[3] / "docs" / "api.md"


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


VECTOR: dict[str, Any] = {
    "secret": "whsec_" + b64url(bytes(range(32))),
    "t": 1767225600,
    "body": b'{"match_id":"m1"}',
}


def vector_in(text: str) -> dict[str, str]:
    """The lines of the test vector in ``docs/api.md``."""
    [block] = re.findall(r"<!-- test vector -->\n```text\n(.*?)```", text, re.DOTALL)
    return {
        name.strip(): value.strip()
        for name, _, value in (line.partition(":") for line in block.splitlines())
    }


def test_vector_in_docs_matches() -> None:
    found = vector_in(DOCS.read_text(encoding="utf-8"))
    assert found["secret"] == VECTOR["secret"]
    assert found["t"] == str(VECTOR["t"])
    assert found["body"].encode() == VECTOR["body"]
    assert found["signed"] == f"{VECTOR['t']}.{VECTOR['body'].decode()}"
    assert found["PatternStudio-Signature"] == f"t={VECTOR['t']},sha256={sign(**VECTOR)}"
    # P4: the key is the UTF-8 bytes of the whole text, prefix included
    key = VECTOR["secret"].encode("utf-8")
    expected = hmac.new(key, b"1767225600." + VECTOR["body"], hashlib.sha256).hexdigest()
    assert sign(**VECTOR) == expected


def test_new_secret() -> None:
    made = {new_secret() for _ in range(50)}
    assert len(made) == 50
    for secret in made:
        assert re.fullmatch(r"whsec_[A-Za-z0-9_-]{43}", secret)
        raw = secret.removeprefix("whsec_")
        assert len(base64.urlsafe_b64decode(raw + "=")) == 32


def test_signature_header_newest_first() -> None:
    body, t = b'{"match_id":"m2"}', 7
    new, old = new_secret(), new_secret()
    assert signature_header([new, old], body, t) == (
        f"t=7,sha256={sign(new, body, t)},sha256={sign(old, body, t)}"
    )
    assert signature_header([new], body, t) == f"t=7,sha256={sign(new, body, t)}"


def test_rotation_keeps_the_old_secret_24_h() -> None:
    old, new, at = new_secret(), new_secret(), 1_000_000
    until = at + ROTATION_OVERLAP_MS
    assert ROTATION_OVERLAP_MS == 86_400_000

    def verifies(secret: str, at_ms: int) -> bool:
        secrets = active_secrets(new, old, until, at_ms)
        header = signature_header(secrets, b"{}", at_ms // 1000)
        return sign(secret, b"{}", at_ms // 1000) in header

    assert verifies(old, at + 86_400_000) and not verifies(old, at + 86_400_001)
    assert verifies(new, at) and verifies(new, at + 86_400_001)
    assert active_secrets(None, None, None, at) == []
    assert active_secrets(new, None, None, at) == [new]


class Attempts:
    """A receiver that fails until the third attempt; the wall clock moves between attempts."""

    def __init__(self) -> None:
        self.headers: list[Mapping[str, str]] = []
        self.bodies: list[bytes] = []
        self.times = iter([100.2, 101.9, 105.0])

    def wall(self) -> float:
        return next(self.times)

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes, timeout: float) -> int:
        self.headers.append(dict(headers))
        self.bodies.append(body)
        return 503 if len(self.headers) < 3 else 200


def test_every_attempt_signed_with_a_new_t() -> None:
    secret = new_secret()
    got = Attempts()
    sender = WebhookSender(
        "https://h.test/in",
        sender=got,
        sleep=lambda _s: None,
        secrets=lambda _now_ms: [secret],
        wall=got.wall,
    )
    body = b'{"match_id":"m1","rule_id":"r"}'
    sender.submit_bytes(body, match_id="m1")
    sender.close(10)
    assert sender.stats()["sent"] == 1
    stamps = [h[SIGNATURE_HEADER].split(",")[0] for h in got.headers]
    assert stamps == ["t=100", "t=101", "t=105"]
    assert [h[ATTEMPT_HEADER] for h in got.headers] == ["1", "2", "3"]
    assert {h[MATCH_ID_HEADER] for h in got.headers} == {"m1"}
    assert {h["Idempotency-Key"] for h in got.headers} == {"m1"}
    for now, headers, sent in zip((100.2, 101.9, 105.0), got.headers, got.bodies, strict=True):
        assert sent == body  # the signature is over the bytes that were sent
        assert verify_webhook(secret, headers, sent, now=now) == "m1"


def test_a_sender_without_secrets_does_not_sign() -> None:
    got = Attempts()
    got.times = iter([1.0, 2.0, 3.0])
    sender = WebhookSender("https://h.test/in", sender=got, sleep=lambda _s: None, wall=got.wall)
    sender.submit_bytes(b'{"match_id":"m1"}', match_id="m1")
    sender.close(10)
    assert [SIGNATURE_HEADER in h for h in got.headers] == [False] * 3
    assert [h[ATTEMPT_HEADER] for h in got.headers] == ["1", "2", "3"]


@pytest.mark.parametrize("name", [SIGNATURE_HEADER, MATCH_ID_HEADER, ATTEMPT_HEADER])
def test_the_signing_headers_cannot_be_registered(name: str) -> None:
    with pytest.raises(ValueError, match="set by the sender"):
        WebhookSender("https://h.test/in", headers={name.lower(): "x"}, sender=Attempts())


def test_a_signed_sender_without_a_secret_at_hand_sends_nothing() -> None:
    got = Attempts()
    got.times = iter([1.0, 2.0, 3.0, 4.0])
    sender = WebhookSender(
        "https://h.test/in",
        sender=got,
        sleep=lambda _s: None,
        secrets=lambda _now_ms: [],
        wall=got.wall,
        signed=True,
    )
    sender.submit_bytes(b'{"match_id":"m1"}', match_id="m1")
    sender.close(10)
    assert got.headers == [] and sender.stats()["dropped_failed"] == 1

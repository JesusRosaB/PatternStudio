"""Signed records of the rules topic (design R19, ruling D6).

The API holds an Ed25519 private key (``PATTERNSTUDIO_API_RULES_SIGNING_KEY_FILE``) and signs every
record that it writes into the rules topic; a worker holds only public keys (``--rules-public-key``,
at most two, for a rotation), so a worker cannot forge rules, and neither can anybody else who may
write the topic. The signature is in the header :data:`HEADER`::

    patternstudio-signature: ed25519:<key id>:<base64 of the 64-byte signature>

The key id is :func:`public_key_id`: the first 8 bytes of the SHA-256 of the raw public key, in
hex. The signed message (:func:`signed_message`) holds the topic name, the record key and the
record value, each with its length, and says which of them is absent, so a signature is only
valid for the same bytes in the same place: a record copied to another rule or to another topic,
a changed byte of the value and a tombstone made from a signed record are all refused.

Key files are PEM: the private key as PKCS#8 without a password (``openssl genpkey -algorithm
ed25519``), the public key as SubjectPublicKeyInfo (``openssl pkey -pubout``). No error, ``repr``
or log line holds a byte of a key: they name the file or the key id.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

# ``cryptography`` is imported where a key is used: a process that signs and verifies nothing
# (one server, a worker without --rules-public-key) does not load it (some MB of memory)
if TYPE_CHECKING:
    from cryptography.hazmat.primitives.asymmetric.ed25519 import (
        Ed25519PrivateKey,
        Ed25519PublicKey,
    )

__all__ = [
    "HEADER",
    "MAX_PUBLIC_KEYS",
    "KeyFileError",
    "RuleSigner",
    "SignatureInvalid",
    "load_private_key",
    "load_public_key",
    "public_key_id",
    "sign_record",
    "signature_of",
    "signed_message",
    "verify_record",
]

HEADER = "patternstudio-signature"
SCHEME = "ed25519"
MAX_PUBLIC_KEYS = 2
SIGNATURE_BYTES = 64
_DOMAIN = b"patternstudio rule record 1\x00"

Reason = Literal["missing", "unknown_key", "bad"]


class SignatureInvalid(ValueError):
    """A record whose signature is not valid. ``reason``: ``missing`` (no header), ``unknown_key``
    (signed with a key that is not given) or ``bad`` (anything else)."""

    def __init__(self, reason: Reason, detail: str) -> None:
        super().__init__(f"{reason}: {detail}")
        self.reason: Reason = reason
        self.detail = detail


class KeyFileError(ValueError):
    """A key file that cannot be used. The text names the file, never its content."""


def public_key_id(key: Ed25519PublicKey) -> str:
    """The first 8 bytes of the SHA-256 of the raw public key, in hex."""
    from cryptography.hazmat.primitives import serialization

    raw = key.public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
    return hashlib.sha256(raw).digest()[:8].hex()


def signed_message(topic: str, key_bytes: bytes | None, value: bytes | None) -> bytes:
    """What is signed: the topic, the key and the value, each absent or with its length."""
    parts = [_DOMAIN]
    for part in (topic.encode("utf-8"), key_bytes, value):
        if part is None:
            parts.append(b"\x00")
        else:
            parts += [b"\x01", len(part).to_bytes(8, "big"), bytes(part)]
    return b"".join(parts)


def sign_record(
    key: Ed25519PrivateKey, topic: str, key_bytes: bytes | None, value: bytes | None
) -> bytes:
    """The value of the header :data:`HEADER` for this record."""
    signature = key.sign(signed_message(topic, key_bytes, value))
    kid = public_key_id(key.public_key())
    return f"{SCHEME}:{kid}:{base64.b64encode(signature).decode('ascii')}".encode("ascii")


def verify_record(
    keys: Mapping[str, Ed25519PublicKey],
    topic: str,
    key_bytes: bytes | None,
    value: bytes | None,
    header: bytes | None,
) -> None:
    """Raises :class:`SignatureInvalid` unless ``header`` is a valid signature of the record by one
    of ``keys`` (key id to key)."""
    from cryptography.exceptions import InvalidSignature

    if header is None:
        raise SignatureInvalid("missing", f"the record has no header {HEADER}")
    try:
        scheme, kid, encoded = bytes(header).decode("ascii").split(":", 2)
        signature = base64.b64decode(encoded, validate=True)
    except (UnicodeDecodeError, ValueError, binascii.Error):
        raise SignatureInvalid("bad", f"header {HEADER} cannot be read") from None
    if scheme != SCHEME or len(signature) != SIGNATURE_BYTES:
        raise SignatureInvalid("bad", f"header {HEADER} is not an Ed25519 signature")
    public = keys.get(kid)
    if public is None:
        known = " and ".join(sorted(keys)) or "none"
        raise SignatureInvalid(
            "unknown_key", f"signed with the key {kid[:16]!r}, but the keys here are {known}"
        )
    try:
        public.verify(signature, signed_message(topic, key_bytes, value))
    except InvalidSignature:
        raise SignatureInvalid(
            "bad", f"the signature of the key {kid} does not fit the record"
        ) from None


def signature_of(headers: Iterable[tuple[str, Any]] | None) -> bytes | None:
    """The value of the header :data:`HEADER`; ``None`` without one. Raises
    :class:`SignatureInvalid` (``bad``) if there are several, or one without a value."""
    found = [value for name, value in headers or () if name == HEADER]
    if not found:
        return None
    if len(found) > 1:
        raise SignatureInvalid("bad", f"the record has {len(found)} headers {HEADER}")
    if not isinstance(found[0], bytes | bytearray):
        raise SignatureInvalid("bad", f"header {HEADER} has no value")
    return bytes(found[0])


def _read(path: Path) -> bytes:
    try:
        return path.read_bytes()
    except OSError as exc:
        raise KeyFileError(
            f"the key file {path} cannot be read: {exc.strerror or type(exc).__name__}"
        ) from None


def load_private_key(path: Path) -> Ed25519PrivateKey:
    """The Ed25519 private key in the PEM file ``path``. Raises :class:`KeyFileError`."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    data = _read(path)
    try:
        key = serialization.load_pem_private_key(data, password=None)
    except TypeError:
        raise KeyFileError(
            f"the key file {path} is protected by a password: give one without"
        ) from None
    except (ValueError, binascii.Error):
        raise KeyFileError(
            f"the key file {path} holds no private key in PEM (openssl genpkey -algorithm ed25519)"
        ) from None
    except Exception:  # noqa: BLE001 - an unsupported algorithm; the text could quote the file
        raise KeyFileError(f"the key file {path} holds no Ed25519 private key") from None
    if not isinstance(key, Ed25519PrivateKey):
        raise KeyFileError(f"the key file {path} holds a key of another kind than Ed25519")
    return key


def load_public_key(path: Path) -> Ed25519PublicKey:
    """The Ed25519 public key in the PEM file ``path``. Raises :class:`KeyFileError`, also for a
    private key: that belongs to the API only."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

    data = _read(path)
    if b"PRIVATE KEY" in data:
        raise KeyFileError(
            f"the key file {path} holds a private key: give the public key (openssl pkey -pubout); "
            "the private key belongs to the API only"
        )
    try:
        key = serialization.load_pem_public_key(data)
    except (ValueError, binascii.Error):
        raise KeyFileError(f"the key file {path} holds no public key in PEM") from None
    except Exception:  # noqa: BLE001 - an unsupported algorithm; the text could quote the file
        raise KeyFileError(f"the key file {path} holds no Ed25519 public key") from None
    if not isinstance(key, Ed25519PublicKey):
        raise KeyFileError(f"the key file {path} holds a key of another kind than Ed25519")
    return key


class RuleSigner:
    """What the API signs the records of the rules topic with. ``trusted``: public keys of pairs
    before this one, for a new pair; a record that one of them signed is :meth:`verified`, and the
    API may sign it again with its own key. ``sign_unsigned``: the operator asked, for one start
    in the upgrade from 2.1, to sign the unsigned rules of the config topic while nothing is signed
    yet (``PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once``, :mod:`patternstudio.api.config_repair`)."""

    def __init__(
        self,
        key: Ed25519PrivateKey,
        trusted: Iterable[Ed25519PublicKey] = (),
        *,
        sign_unsigned: bool = False,
    ) -> None:
        self._key = key
        self.sign_unsigned = sign_unsigned
        self._public = {public_key_id(key.public_key()): key.public_key()}
        [self.key_id] = self._public
        self._trusted = {public_key_id(k): k for k in trusted} | self._public

    def headers(
        self, topic: str, key_bytes: bytes | None, value: bytes | None
    ) -> list[tuple[str, bytes]]:
        """The headers of the record: its signature."""
        return [(HEADER, sign_record(self._key, topic, key_bytes, value))]

    def signed(
        self, topic: str, key_bytes: bytes | None, value: bytes | None, header: bytes | None
    ) -> bool:
        """Whether ``header`` is a signature of the record by this key."""
        try:
            verify_record(self._public, topic, key_bytes, value, header)
        except SignatureInvalid:
            return False
        return True

    def verified(
        self, topic: str, key_bytes: bytes | None, value: bytes | None, header: bytes | None
    ) -> bool:
        """Whether ``header`` is a signature of the record by this key or a trusted one."""
        try:
            verify_record(self._trusted, topic, key_bytes, value, header)
        except SignatureInvalid:
            return False
        return True

    def __repr__(self) -> str:
        return f"RuleSigner(key id {self.key_id})"

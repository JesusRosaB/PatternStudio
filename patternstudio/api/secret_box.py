"""The envelope of secrets at rest (R18): AES-256-GCM.

A sealed secret is ``{"kid", "n", "ct"}``: the id of the key (:func:`key_id`, the first 8 bytes of
its SHA-256 in hex), the 12-byte nonce and the ciphertext with its tag, both in base64. The
associated data is the key of the record that holds the secret, so a ciphertext copied into
another record cannot be read there (:class:`SecretUnreadable`).

A key is 32 bytes in a file (:func:`load_key_file`): the raw bytes, or one line of base64 of them.
:func:`create_key_file` makes one with mode 600 and never writes over a file. During a rotation a
:class:`SecretBox` also holds the previous key: it opens the records of either key and seals with
the current one.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import logging
import os
import stat
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

# ``cryptography`` is imported where a secret is sealed or opened: a server that keeps none does
# not load it (some MB of memory at start-up)

log = logging.getLogger(__name__)

KEY_BYTES = 32
NONCE_BYTES = 12
POSIX = os.name != "nt"


class KeyFileError(ValueError):
    """A key file that holds neither 32 raw bytes nor one line of base64 of them."""

    def __init__(self, path: Path, size: int) -> None:
        self.path = path
        self.size = size
        super().__init__(
            f"the key file {path} holds {size} bytes: a key file holds 32 bytes, "
            "or one line of base64 of 32 bytes"
        )


class SecretKeyMismatch(ValueError):
    """A sealed secret of a key that this instance does not hold."""

    def __init__(self, kid: str, known: tuple[str, ...]) -> None:
        self.kid = kid
        self.known = known
        super().__init__(
            f"a secret was sealed with the key {kid}, but this instance holds only the key "
            f"{' and the key '.join(known)}: start it with the key file of {kid} "
            "(or give it as the previous secret key during a rotation)"
        )


class SecretUnreadable(ValueError):
    """A sealed secret that does not open: changed, or moved from another record."""

    def __init__(self, aad: bytes) -> None:
        self.aad = aad
        super().__init__(
            f"the secret of the record {aad.decode('utf-8', 'replace')!r} cannot be decrypted: "
            "it was changed, or it was copied from another record"
        )


def key_id(key: bytes) -> str:
    """The id of a key: the first 8 bytes of its SHA-256, as 16 hex digits."""
    return hashlib.sha256(key).digest()[:8].hex()


def load_key_file(path: Path) -> bytes:
    """The key in ``path``: 32 raw bytes, or one line of base64 of 32 bytes. A file that other users
    may read gives a warning (POSIX)."""
    with path.open("rb") as file:
        data = file.read()
        mode = os.fstat(file.fileno()).st_mode
    if POSIX and mode & (stat.S_IRGRP | stat.S_IROTH):
        log.warning("the secret key file %s can be read by other users: chmod 600 it", path)
    if len(data) == KEY_BYTES:
        return data
    line = data.rstrip(b"\r\n")
    if line and b"\n" not in line and b"\r" not in line:
        try:
            key = base64.b64decode(line, validate=True)
        except binascii.Error:
            key = b""
        if len(key) == KEY_BYTES:
            return key
    raise KeyFileError(path, len(data))


def create_key_file(path: Path) -> bytes:
    """A new random key, written as 32 raw bytes to ``path`` with mode 600.

    Raises ``FileExistsError`` if ``path`` exists: a key is never replaced, since the secrets sealed
    with it could no longer be read.
    """
    key = os.urandom(KEY_BYTES)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
    descriptor = os.open(path, flags | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        with os.fdopen(descriptor, "wb") as file:
            file.write(key)
            file.flush()
            os.fsync(file.fileno())
    except BaseException:
        path.unlink(missing_ok=True)
        raise
    return key


@dataclass(frozen=True)
class SecretBox:
    """Seals with ``current``; opens what ``current`` or ``previous`` sealed."""

    current: bytes = field(repr=False)
    previous: bytes | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        for key in (self.current, self.previous):
            if key is not None and len(key) != KEY_BYTES:
                raise ValueError(f"a secret key is {KEY_BYTES} bytes, not {len(key)}")

    def key_ids(self) -> tuple[str, ...]:
        """The ids of the keys that open, the current one first."""
        return tuple(self._keys())

    def sealing_with(self, kid: str) -> SecretBox:
        """The same keys, sealing with the one whose id is ``kid``. Raises
        :class:`SecretKeyMismatch` if this box does not hold it."""
        keys = self._keys()
        if kid not in keys:
            raise SecretKeyMismatch(kid, tuple(keys))
        others = [key for found, key in keys.items() if found != kid]
        return SecretBox(keys[kid], others[0] if others else None)

    def _keys(self) -> dict[str, bytes]:
        keys = {key_id(self.current): self.current}
        if self.previous is not None:
            keys.setdefault(key_id(self.previous), self.previous)
        return keys

    def seal(self, plaintext: str, aad: bytes) -> dict[str, str]:
        """``plaintext`` sealed with the current key and a new random nonce, bound to ``aad``,
        which must not be empty: it names the record that holds the secret."""
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM

        _check_aad(aad)
        nonce = os.urandom(NONCE_BYTES)
        ciphertext = AESGCM(self.current).encrypt(nonce, plaintext.encode("utf-8"), aad)
        return {
            "kid": key_id(self.current),
            "n": base64.b64encode(nonce).decode("ascii"),
            "ct": base64.b64encode(ciphertext).decode("ascii"),
        }

    def open(self, sealed: Mapping[str, str], aad: bytes) -> str:
        """The plaintext of ``sealed``; ``aad`` must be the one it was sealed with."""
        from cryptography.exceptions import InvalidTag
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM

        _check_aad(aad)
        keys = self._keys()
        kid = sealed.get("kid")
        key = keys.get(kid) if isinstance(kid, str) else None
        if key is None:
            # the id comes from a record: quoted unless plain, as it goes into logs and answers
            plain = isinstance(kid, str) and kid.isprintable() and len(kid) <= 64
            raise SecretKeyMismatch(str(kid) if plain else repr(kid)[:66], tuple(keys))
        try:
            nonce = base64.b64decode(sealed["n"], validate=True)
            ciphertext = base64.b64decode(sealed["ct"], validate=True)
            if len(nonce) != NONCE_BYTES:
                raise SecretUnreadable(aad)
            return AESGCM(key).decrypt(nonce, ciphertext, aad).decode("utf-8")
        except (KeyError, TypeError, binascii.Error, InvalidTag, UnicodeDecodeError):
            raise SecretUnreadable(aad) from None


def _check_aad(aad: bytes) -> None:
    if not aad:
        raise ValueError("a secret is sealed for a record: the associated data must not be empty")

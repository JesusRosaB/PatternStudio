"""Signatures of the records of the rules topic (R19): the format, and the key files."""

from __future__ import annotations

import base64
import hashlib
import re
from pathlib import Path

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from patternstudio.runtime.rule_signing import (
    HEADER,
    KeyFileError,
    RuleSigner,
    SignatureInvalid,
    load_private_key,
    load_public_key,
    public_key_id,
    sign_record,
    signature_of,
    verify_record,
)

KEY = Ed25519PrivateKey.generate()
OTHER = Ed25519PrivateKey.generate()
KEYS = {public_key_id(KEY.public_key()): KEY.public_key()}


def _reason(keys: object, *record: object) -> str:
    with pytest.raises(SignatureInvalid) as caught:
        verify_record(*(keys, *record))  # type: ignore[arg-type]
    return caught.value.reason


def test_the_header_and_the_key_id() -> None:
    assert HEADER == "patternstudio-signature"
    raw = KEY.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
    kid = public_key_id(KEY.public_key())
    assert kid == hashlib.sha256(raw).digest()[:8].hex() and len(kid) == 16
    header = sign_record(KEY, "rules", b"r1", b"{}")
    scheme, found, signature = header.decode("ascii").split(":")
    assert (scheme, found, len(base64.b64decode(signature))) == ("ed25519", kid, 64)


@pytest.mark.parametrize("value", [b'{"id": "r1"}', b"", None], ids=["rule", "empty", "tombstone"])
def test_a_signed_record_is_valid(value: bytes | None) -> None:
    verify_record(KEYS, "rules", b"r1", value, sign_record(KEY, "rules", b"r1", value))


def test_what_is_refused() -> None:
    header = sign_record(KEY, "rules", b"r1", b"{}")
    assert _reason(KEYS, "rules", b"r1", b"{}", None) == "missing"
    assert _reason(KEYS, "rules", b"r1", b"{ }", header) == "bad"
    assert _reason(KEYS, "rules", b"r2", b"{}", header) == "bad"
    assert _reason(KEYS, "other", b"r1", b"{}", header) == "bad"
    assert _reason(KEYS, "rules", b"r1", None, header) == "bad"  # a tombstone made of it
    assert _reason(KEYS, "rules", b"r1", b"", header) == "bad"
    other = sign_record(OTHER, "rules", b"r1", b"{}")
    assert _reason(KEYS, "rules", b"r1", b"{}", other) == "unknown_key"
    for wrong in (b"", b"ed25519", b"ed25519:x:y", b"rsa:" + header[8:], b"\xff", header + b"A"):
        assert _reason(KEYS, "rules", b"r1", b"{}", wrong) == "bad", wrong


def test_the_parts_cannot_be_moved_between_key_and_value() -> None:
    header = sign_record(KEY, "rules", b"r1x", b"y")
    assert _reason(KEYS, "rules", b"r1", b"xy", header) == "bad"
    header = sign_record(KEY, "rules", None, b"r1")
    assert _reason(KEYS, "rules", b"r1", None, header) == "bad"


def test_the_signature_header_of_a_record() -> None:
    assert signature_of(None) is None and signature_of([("other", b"x")]) is None
    assert signature_of([("other", b"x"), (HEADER, b"s")]) == b"s"
    with pytest.raises(SignatureInvalid) as caught:
        signature_of([(HEADER, b"s"), (HEADER, b"t")])
    assert caught.value.reason == "bad"
    with pytest.raises(SignatureInvalid):
        signature_of([(HEADER, None)])


def _pair(folder: Path, key: Ed25519PrivateKey = KEY) -> tuple[Path, Path]:
    private, public = folder / "rules-signing.key", folder / "rules-signing.pub"
    private.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    public.write_bytes(
        key.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )
    )
    return private, public


def test_key_files(tmp_path: Path) -> None:
    private, public = _pair(tmp_path)
    signer = RuleSigner(load_private_key(private))
    kid = public_key_id(load_public_key(public))
    assert signer.key_id == kid and repr(signer) == f"RuleSigner(key id {kid})"
    [(name, header)] = signer.headers("rules", b"r1", b"{}")
    assert name == HEADER
    verify_record({kid: load_public_key(public)}, "rules", b"r1", b"{}", header)
    assert signer.signed("rules", b"r1", b"{}", header)
    assert not signer.signed("rules", b"r1", b"{}", sign_record(OTHER, "rules", b"r1", b"{}"))
    assert not signer.signed("rules", b"r1", b"{}", None)


def test_a_key_file_that_cannot_be_used_names_the_file_and_never_the_key(tmp_path: Path) -> None:
    private, public = _pair(tmp_path)
    secret = private.read_text(encoding="ascii")
    body = "".join(line for line in secret.splitlines() if "-----" not in line)
    cases = [
        (load_public_key, private, "holds a private key"),
        (load_private_key, public, "holds no private key"),
        (load_private_key, tmp_path / "missing.key", "cannot be read"),
        (load_public_key, tmp_path / "missing.pub", "cannot be read"),
    ]
    garbage = tmp_path / "garbage.pem"
    garbage.write_text(secret.replace("PRIVATE KEY", "PUBLIC KEY"), encoding="ascii")
    cases.append((load_public_key, garbage, "holds no public key"))
    ec = tmp_path / "ec.pem"
    from cryptography.hazmat.primitives.asymmetric import ec as curves

    ec.write_bytes(
        curves.generate_private_key(curves.SECP256R1()).private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    cases.append((load_private_key, ec, "another kind than Ed25519"))
    locked = tmp_path / "locked.pem"
    locked.write_bytes(
        KEY.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.BestAvailableEncryption(b"password"),
        )
    )
    cases.append((load_private_key, locked, "protected by a password"))
    for load, path, said in cases:
        with pytest.raises(KeyFileError) as caught:
            load(path)  # type: ignore[operator]
        text = str(caught.value)
        assert said in text and str(path) in text, text
        assert body[:20] not in text and not re.search(r"[A-Za-z0-9+/]{40,}", text), text

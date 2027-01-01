"""Check that the native wheels of google-re2 and cryptography work on this machine.

    python scripts/check_native.py

Exit code 0 when every check passes; the versions are printed. It needs no other part of
PatternStudio, so it runs in a bare environment after
``pip install --only-binary=:all: google-re2 cryptography``.
"""

from __future__ import annotations

import datetime
import platform
import sys
from importlib.metadata import version


def check_re2() -> None:
    import re2

    if not re2.compile(r"a+b").search("xaab"):
        raise AssertionError("re2 does not find a+b in xaab")
    quiet = re2.Options()
    quiet.log_errors = False  # the refusal below is expected; RE2 would log it to stderr
    try:
        re2.compile(r"(a)\1", quiet)
    except re2.error:
        pass
    else:
        raise AssertionError("re2 accepts a backreference")
    # the call of the engine (patternstudio.ir.regex.searcher): the binding under the wrapper
    binding = re2.compile(r"a+b", quiet)._regexp
    unanchored = re2._re2.RE2.Anchor.UNANCHORED
    found = binding.Match(unanchored, b"xaab", 0, 4)[0][0] != -1
    missed = binding.Match(unanchored, b"xbba", 0, 4)[0][0] == -1
    if not (found and missed):
        raise AssertionError("RE2.Match of the binding does not answer as search")


def check_cryptography() -> None:
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    from cryptography.x509.oid import NameOID

    aes = AESGCM(bytes(32))
    sealed = aes.encrypt(bytes(12), b"x", b"k")
    if aes.decrypt(bytes(12), sealed, b"k") != b"x":
        raise AssertionError("AES-GCM does not round-trip")

    key = Ed25519PrivateKey.generate()
    key.public_key().verify(key.sign(b"m"), b"m")  # raises InvalidSignature

    ec_key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "check-native")])
    now = datetime.datetime.now(datetime.UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(ec_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now)
        .not_valid_after(now + datetime.timedelta(days=1))
        .sign(ec_key, hashes.SHA256())
    )
    loaded = x509.load_pem_x509_certificate(cert.public_bytes(serialization.Encoding.PEM))
    if loaded.subject != name:
        raise AssertionError("the self-signed certificate does not load back")


def main() -> int:
    print(f"python {platform.python_version()} on {sys.platform} {platform.machine()}")
    failed = False
    for name, check in (("google-re2", check_re2), ("cryptography", check_cryptography)):
        try:
            check()
        except Exception as e:  # noqa: BLE001 - every failure is reported, then the exit code says it
            print(f"FAIL {name}: {type(e).__name__}: {e}")
            failed = True
        else:
            print(f"ok   {name} {version(name)}")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())

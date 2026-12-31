"""No plain HTTP beyond loopback: which hosts are loopback, and the self-signed certificate.

``serve`` speaks plain HTTP only on a loopback address (:func:`is_loopback`). Anywhere else it needs
``--tls-cert FILE --tls-key FILE``, ``--tls-self-signed``, or ``--insecure-http`` when a proxy in
front of it ends TLS.

``--tls-self-signed`` (:func:`ensure_self_signed`) keeps an ECDSA P-256 key and a certificate for it
in a directory: ``api-selfsigned.key`` (mode 600) and ``api-selfsigned.crt``. They are made at the
first start, reused at the next ones, and made again at a start when 30 days or fewer are left of
the 365 that a certificate is valid, when ``--tls-name`` asks for other names (the default names
never make it again: a new container has a new host name), or when the files do not hold a
certificate and its key. Clients trust the certificate itself (``verify=`` of the SDK, a
browser's exception): compare its SHA-256 fingerprint with the one that ``serve`` prints.

Only the standard library is imported at the top: the command line checks the host before it knows
whether the ``api`` extra, which brings ``cryptography``, is installed.
"""

from __future__ import annotations

import ipaddress
import logging
import os
import socket
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from cryptography import x509

log = logging.getLogger("patternstudio.api")

SELF_SIGNED_CERT = "api-selfsigned.crt"
SELF_SIGNED_KEY = "api-selfsigned.key"
VALIDITY_DAYS = 365  # P17
RENEW_DAYS = 30  # made again at a start when this many days or fewer are left
# a client whose clock is a little behind still takes a certificate that was just made
BACKDATE = timedelta(hours=1)


def is_loopback(host: str) -> bool:
    """Whether ``host`` is a loopback address, or a name of which every address is one.

    ``0.0.0.0`` and ``::`` are every address of the machine, so not loopback. A name that does
    not resolve is not loopback either.
    """
    text = host.strip()
    if text.startswith("[") and text.endswith("]"):
        text = text[1:-1]
    if not text:
        return False
    literal = _address(text)
    if literal is not None:
        return literal.is_loopback
    try:
        found = socket.getaddrinfo(text, None)
    except (OSError, UnicodeError):
        return False
    addresses = [_address(str(info[4][0])) for info in found]
    return bool(addresses) and all(a is not None and a.is_loopback for a in addresses)


def _address(text: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    try:
        return ipaddress.ip_address(text.partition("%")[0])  # without the zone of fe80::1%eth0
    except ValueError:
        return None


def certificate_name(name: str) -> str:
    """``name`` as a certificate holds it: an address as it is, a host name with its non-ASCII
    labels in their ``xn--`` form (``jesús`` is ``xn--jess-sra``). Raises ``ValueError``."""
    text = name.strip()
    address = _address(text)
    if address is not None:
        return str(address)
    try:
        encoded = text.encode("idna").decode("ascii")
    except UnicodeError:
        raise ValueError(f"{name!r} is neither a host name nor an address") from None
    if not encoded or any(c in encoded for c in " /\\:@"):
        raise ValueError(f"{name!r} is neither a host name nor an address")
    return encoded


def default_names() -> list[str]:
    """The names of a self-signed certificate without ``--tls-name``: this machine's name and
    ``localhost``. A machine name that cannot be a host name is left out."""
    names = []
    for name in (socket.gethostname(), "localhost"):
        try:
            names.append(certificate_name(name))
        except ValueError:
            log.warning("the name of this machine cannot be in a certificate: use --tls-name")
    return list(dict.fromkeys(names))


@dataclass(frozen=True)
class SelfSigned:
    """The files of the self-signed certificate; ``renewed``: made at this call; ``names``: those
    that the certificate holds."""

    cert: Path
    key: Path
    fingerprint_sha256: str  # upper-case hex with colons, as ``openssl x509 -fingerprint``
    renewed: bool
    names: tuple[str, ...] = ()


def ensure_self_signed(
    directory: Path, names: Sequence[str], now: datetime, *, keep_other_names: bool = False
) -> SelfSigned:
    """The certificate for ``names`` in ``directory``, made now if there is none that fits.

    ``keep_other_names``: a certificate for other names fits too. For the default names: a new
    container has another host name, and its clients would have to trust a new certificate.

    ``now`` must carry its time zone. A file that cannot be read or written raises ``OSError``.
    """
    if not names:
        raise ValueError("a certificate needs at least one name")
    cert_path, key_path = directory / SELF_SIGNED_CERT, directory / SELF_SIGNED_KEY
    wanted = None if keep_other_names else _names_of(names)
    found = _load(cert_path, key_path)
    if found is not None:
        cert, why = found, _why_new(found, wanted, now)
        if why is None:
            return SelfSigned(cert_path, key_path, _fingerprint(cert), False, _names_in(cert))
        log.info("a new self-signed certificate is made in %s: %s", directory, why)
    directory.mkdir(parents=True, exist_ok=True)
    cert = _make(key_path, cert_path, names, now)
    return SelfSigned(cert_path, key_path, _fingerprint(cert), True, _names_in(cert))


def _names_of(names: Sequence[str]) -> frozenset[str]:
    """The names as they are written in the certificate, for comparison."""
    return frozenset(certificate_name(name).lower() for name in names)


def _why_new(cert: x509.Certificate, wanted: frozenset[str] | None, now: datetime) -> str | None:
    """Why the certificate found is not kept, or ``None``; ``wanted``: the names it must have,
    ``None`` for any."""

    left = cert.not_valid_after_utc - now
    if left <= timedelta(days=RENEW_DAYS):
        return f"the one there ends in {max(left.days, 0)} days"
    if wanted is None:
        return None
    if frozenset(name.lower() for name in _names_in(cert)) != wanted:
        return "the one there has other names"
    return None


def _names_in(cert: x509.Certificate) -> tuple[str, ...]:
    """The host names and addresses of the certificate."""
    from cryptography import x509

    try:
        alt = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    except x509.ExtensionNotFound:
        return ()
    return tuple(str(name.value) for name in alt if isinstance(name, x509.DNSName | x509.IPAddress))


def _load(cert_path: Path, key_path: Path) -> x509.Certificate | None:
    """The certificate there if its key is next to it; ``None`` if either is missing or does not
    fit (the files are then made again)."""
    from cryptography import x509
    from cryptography.hazmat.primitives.serialization import load_pem_private_key

    if not cert_path.exists() and not key_path.exists():
        return None
    try:
        cert = x509.load_pem_x509_certificate(cert_path.read_bytes())
        key = load_pem_private_key(key_path.read_bytes(), password=None)
    except FileNotFoundError:
        log.warning("%s or %s is missing: both are made again", cert_path, key_path)
        return None
    except (ValueError, TypeError):  # not PEM, or a key with a password
        log.warning(
            "%s and %s do not hold a certificate and its key: both are made again",
            cert_path,
            key_path,
        )
        return None
    if cert.public_key() != key.public_key():
        log.warning("the key in %s is not the one of %s: both are made again", key_path, cert_path)
        return None
    return cert


def _fingerprint(cert: x509.Certificate) -> str:
    from cryptography.hazmat.primitives import hashes

    return cert.fingerprint(hashes.SHA256()).hex(":").upper()


def _make(key_path: Path, cert_path: Path, names: Sequence[str], now: datetime) -> x509.Certificate:
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

    key = ec.generate_private_key(ec.SECP256R1())
    public = key.public_key()
    written = list(dict.fromkeys(certificate_name(name) for name in names))
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, written[0][:64])])
    alt: list[x509.GeneralName] = []
    for name in written:
        address = _address(name)
        alt.append(x509.DNSName(name) if address is None else x509.IPAddress(address))
    start = now - BACKDATE
    usage = x509.KeyUsage(
        digital_signature=True,
        content_commitment=False,
        key_encipherment=False,
        data_encipherment=False,
        key_agreement=False,
        key_cert_sign=False,
        crl_sign=False,
        encipher_only=False,
        decipher_only=False,
    )
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(public)
        .serial_number(x509.random_serial_number())
        .not_valid_before(start)
        .not_valid_after(start + timedelta(days=VALIDITY_DAYS))
        .add_extension(x509.SubjectAlternativeName(alt), critical=False)
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(usage, critical=True)
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(public), critical=False)
        .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(public), critical=False)
        .sign(key, hashes.SHA256())
    )
    pem_key = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    # the key first: a start that ends between the two finds a pair that does not fit, and makes
    # both again
    _write(key_path, pem_key, private=True)
    _write(cert_path, cert.public_bytes(serialization.Encoding.PEM), private=False)
    return cert


def _write(path: Path, data: bytes, *, private: bool) -> None:
    """Writes ``path`` whole or not at all; a private file only its owner can read (mode 600)."""
    temporary = path.with_name(f".{path.name}.new")
    mode = 0o600 if private else 0o644
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_BINARY", 0)
    descriptor = os.open(temporary, flags, mode)
    try:
        with os.fdopen(descriptor, "wb") as out:
            out.write(data)
            out.flush()
            os.fsync(out.fileno())
        os.chmod(temporary, mode)  # also if the file was there with another mode
        os.replace(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise

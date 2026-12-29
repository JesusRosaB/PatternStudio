"""How many days the certificates of the Kafka connections have left.

:func:`days_left` reads a PEM file and returns the days until the earliest end (``notAfter``) of a
certificate in it: a trust file with several CAs, or a key and a certificate in one file, gives the
one that ends first. It is negative once that one has expired. The dates come from the DER bytes of
each certificate (``Validity``, ``UTCTime`` or ``GeneralizedTime``), without another package:
:mod:`ssl` gives them only for certificates that it trusts. A file of more than
:data:`MAX_FILE_BYTES` (1 MiB) is not read, and the blocks are found in one pass, so that a broken
file cannot hold up a scrape.

:class:`CertificateWatch` reads its files again each time it is asked, so a file that is replaced is
seen without a restart. :meth:`CertificateWatch.gauges` gives the metric
``certificate_days_left`` (label ``file``); a file that cannot be read is left out there, named in
the log (when the reason changes, and with the daily check at most twice a day) and in
:meth:`CertificateWatch.unreadable` (metric ``certificate_unreadable``).
:meth:`CertificateWatch.start` logs a warning for each certificate with less than
:data:`WARN_DAYS` days, or an error for an expired one, at once and then once a day of the wall
clock (it looks every hour, so a suspended machine does not put it off).

:func:`certificate_files` finds the files in the options of the clients (``ssl.ca.location``,
``ssl.certificate.location``). The broker's own certificate is not in them: the worker of the same
machine mounts it and names it with ``--certificate``.
"""

from __future__ import annotations

import calendar
import logging
import re
import ssl
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

WARN_DAYS = 30.0
MAX_FILE_BYTES = 1024 * 1024  # a trust file is some kB; more is broken, and is not read
CHECK_EVERY_S = 86_400.0
DAY_MS = 86_400_000
GUIDE = 'docs/high-availability.md, "Renewing the certificates"'
OPTIONS = ("ssl.ca.location", "ssl.certificate.location")  # of librdkafka; files of PEM blocks

CHECK_STEP_S = 3_600.0  # how often the thread looks at the wall clock
_BEGIN, _END = b"-----BEGIN CERTIFICATE-----", b"-----END CERTIFICATE-----"
_SEQUENCE, _UTC_TIME, _GENERALIZED_TIME, _VERSION = 0x30, 0x17, 0x18, 0xA0
_UTC = re.compile(rb"(\d{2})(\d{2})(\d{2})(\d{2})(\d{2})(\d{2})Z")
_GENERALIZED = re.compile(rb"(\d{4})(\d{2})(\d{2})(\d{2})(\d{2})(\d{2})(?:[.,]\d+)?Z")


class CertificateError(ValueError):
    """The file holds no certificate whose end can be read."""


def _element(data: bytes, pos: int, end: int) -> tuple[int, int, int]:
    """Tag, start and end of the content of the DER element at ``pos``."""
    if pos + 2 > end:
        raise CertificateError("the certificate is cut short")
    tag, length = data[pos], data[pos + 1]
    pos += 2
    if length & 0x80:
        size = length & 0x7F
        if not 1 <= size <= 4 or pos + size > end:
            raise CertificateError("a length in the certificate is wrong")
        length = int.from_bytes(data[pos : pos + size], "big")
        pos += size
    if pos + length > end:
        raise CertificateError("the certificate is cut short")
    return tag, pos, pos + length


def _time_ms(tag: int, text: bytes) -> int:
    if tag == _UTC_TIME and (found := _UTC.fullmatch(text)):
        year = int(found[1])
        year += 1900 if year >= 50 else 2000  # RFC 5280, 4.1.2.5.1
        rest = found.groups()[1:]
    elif tag == _GENERALIZED_TIME and (found := _GENERALIZED.fullmatch(text)):
        year, rest = int(found[1]), found.groups()[1:]
    else:
        raise CertificateError("the end date of the certificate cannot be read")
    month, day, hour, minute, second = (int(part) for part in rest)
    return calendar.timegm((year, month, day, hour, minute, second, 0, 0, 0)) * 1000


def not_after_ms(der: bytes) -> int:
    """The end of one certificate (DER), in ms since the epoch."""
    tag, start, end = _element(der, 0, len(der))
    if tag != _SEQUENCE:
        raise CertificateError("not a certificate")
    tag, pos, end = _element(der, start, end)  # tbsCertificate
    if tag != _SEQUENCE:
        raise CertificateError("not a certificate")
    tag, _, after = _element(der, pos, end)
    if tag == _VERSION:
        pos = after
    for _ in range(3):  # serialNumber, signature, issuer
        pos = _element(der, pos, end)[2]
    tag, pos, end = _element(der, pos, end)  # validity
    if tag != _SEQUENCE:
        raise CertificateError("the certificate has no validity")
    pos = _element(der, pos, end)[2]  # notBefore
    tag, start, stop = _element(der, pos, end)
    return _time_ms(tag, der[start:stop])


def _blocks(data: bytes) -> Iterator[bytes]:
    """Each ``BEGIN CERTIFICATE`` ... ``END CERTIFICATE`` block, in one pass over the text."""
    pos = 0
    while (begin := data.find(_BEGIN, pos)) >= 0:
        end = data.find(_END, begin + len(_BEGIN))
        if end < 0:
            return  # no block ends after this one: none of those after it ends either
        pos = end + len(_END)
        yield data[begin:pos]


def end_times_ms(data: bytes) -> list[int]:
    """The end of each certificate in PEM text; :class:`CertificateError` if there is none."""
    ends = []
    for block in _blocks(data):
        try:
            der = ssl.PEM_cert_to_DER_cert(block.decode("ascii"))
        except ValueError:  # binascii.Error and UnicodeDecodeError too
            raise CertificateError("a certificate is not valid base64") from None
        ends.append(not_after_ms(der))
    if not ends:
        raise CertificateError("no certificate in it")
    return ends


def days_left(path: Path, now_ms: int) -> float:
    """Days from ``now_ms`` to the earliest end of a certificate in the file (negative: expired).

    ``OSError`` if it cannot be read, :class:`CertificateError` if it holds no readable certificate.
    """
    with open(path, "rb") as file:
        data = file.read(MAX_FILE_BYTES + 1)
    if len(data) > MAX_FILE_BYTES:
        raise CertificateError(f"the file is too large (more than {MAX_FILE_BYTES} bytes)")
    return (min(end_times_ms(data)) - now_ms) / DAY_MS


def certificate_files(
    configs: Iterable[Mapping[str, Any]], extra: Iterable[str | Path] = ()
) -> list[Path]:
    """The certificate files that the client options name, then ``extra``; each once.

    ``probe`` (the CAs of the system) and directories are left out.
    """
    found: dict[str, Path] = {}
    for config in configs:
        for option in OPTIONS:
            value = config.get(option)
            if isinstance(value, str) and value.strip() and value.strip() != "probe":
                path = Path(value.strip())
                try:
                    directory = path.is_dir()
                except OSError:  # a directory that cannot be searched: the watch names the file
                    directory = False
                if not directory:
                    found.setdefault(str(path), path)
    for value in extra:
        found.setdefault(str(Path(value)), Path(value))
    return list(found.values())


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


def _date(ms: float) -> str:
    return time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(ms / 1000))


def _why(exc: Exception) -> str:
    if isinstance(exc, OSError):
        return exc.strerror or type(exc).__name__
    return str(exc)


class CertificateWatch:
    """The days left of the certificates in ``paths``; see the module doc."""

    def __init__(
        self,
        paths: Sequence[Path],
        *,
        now_ms: Callable[[], int] = _now_ms,
        warn_days: float = WARN_DAYS,
        every_s: float = CHECK_EVERY_S,
        wait: Callable[[float], bool] | None = None,
    ) -> None:
        self.paths = [Path(p) for p in paths]
        self._now_ms = now_ms
        self._warn_days = warn_days
        self._every_s = every_s
        self._stopped = threading.Event()
        self._wait = self._stopped.wait if wait is None else wait
        self._lock = threading.Lock()
        # file -> why it cannot be read, and when that was logged
        self._problems: dict[str, tuple[str, int]] = {}
        self._checked_ms: int | None = None
        self._thread: threading.Thread | None = None

    def _read(self, path: Path, now: int, remind: bool = False) -> float | None:
        """Days left; ``None`` if the file cannot be read, which is logged when the reason is new,
        or with ``remind`` if it was logged more than half a day ago."""
        name = str(path)
        try:
            days = days_left(path, now)
        except (OSError, ValueError) as exc:
            why = _why(exc)
            with self._lock:
                last = self._problems.get(name)
                if last is None or last[0] != why:
                    new = True
                else:  # the daily check names it again, but not twice in half a day
                    new = remind and now - last[1] > self._every_s * 500  # half of it, in ms
                if new:
                    self._problems[name] = (why, now)
            if new:
                logger.warning("the certificate file %s cannot be read: %s", name, why)
            return None
        with self._lock:
            self._problems.pop(name, None)
        return days

    def gauges(self, remind: bool = False) -> dict[str, float]:
        """``{file: days left}`` of the files that can be read, read now."""
        now = self._now_ms()
        out = {}
        for path in self.paths:
            days = self._read(path, now, remind)
            if days is not None:
                out[str(path)] = days
        return out

    def unreadable(self) -> list[str]:
        """The files that could not be read the last time, in the order of ``paths``."""
        with self._lock:
            return [str(p) for p in self.paths if str(p) in self._problems]

    def check(self) -> None:
        """Log what needs doing: an error for an expired certificate, a warning for one that ends
        within the limit or a file that cannot be read."""
        now = self._now_ms()
        self._checked_ms = now
        for path, days in self.gauges(remind=True).items():
            end = now + days * DAY_MS
            if days < 0:
                logger.error(
                    "the certificate in %s expired %.0f days ago, on %s: connections that use it "
                    "are refused. Renew it: %s",
                    path, -days, _date(end), GUIDE,
                )  # fmt: skip
            elif days < self._warn_days:
                logger.warning(
                    "the certificate in %s ends in %.0f days, on %s: renew it before (%s)",
                    path, days, _date(end), GUIDE,
                )  # fmt: skip

    def start(self) -> None:
        """Check now, then once a day in a thread; nothing without files."""
        if not self.paths:
            return
        self.check()
        self._thread = threading.Thread(target=self._loop, name="certificates", daemon=True)
        self._thread.start()

    def _loop(self) -> None:
        # a day of the wall clock, also across a suspend, which a single wait of a day would miss
        while not self._wait(min(self._every_s, CHECK_STEP_S)):
            if (
                self._checked_ms is not None
                and self._now_ms() - self._checked_ms < self._every_s * 1000
            ):
                continue
            try:
                self.check()
            except Exception:  # a log line must never end the watch
                logger.exception("checking the certificates failed")

    def stop(self) -> None:
        self._stopped.set()
        if self._thread is not None:
            self._thread.join(timeout=5)

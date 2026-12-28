"""The log lines of librdkafka, through :mod:`logging` and with a limit.

Without a logger librdkafka writes straight to stderr, about 15 lines per second while a broker is
down. The adapters give it :func:`client_logger` (``patternstudio.kafka.client``) instead. Of each
kind of line (``FAIL``, ``ERROR``, ...) and client one passes per ``LOG_INTERVAL_S``, and says how
many were left out since the last one.

librdkafka hands its lines over when the client is polled, so an idle client must be polled now and
then: the lines wait in memory until then.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Hashable

LOG_INTERVAL_S = 60.0
_MAX_KEYS = 1000


class LogLimit:
    """Lets one event of each key through per interval, and counts the others."""

    def __init__(
        self, interval_s: float | None = None, monotonic: Callable[[], float] = time.monotonic
    ) -> None:
        self._interval_s = LOG_INTERVAL_S if interval_s is None else interval_s
        self._monotonic = monotonic
        self._lock = threading.Lock()
        self._seen: dict[Hashable, tuple[float, int]] = {}  # key -> (last let through, left out)

    def check(self, key: Hashable) -> int | None:
        """``None``: leave this one out. Else how many were left out since the last one."""
        now = self._monotonic()
        with self._lock:
            last, left_out = self._seen.get(key, (None, 0))
            if last is not None and now - last < self._interval_s:
                self._seen[key] = (last, left_out + 1)
                return None
            if last is None and len(self._seen) >= _MAX_KEYS:
                self._seen.clear()
            self._seen[key] = (now, 0)
            return left_out


def left_out(count: int) -> str:
    """The end of a log line for :meth:`LogLimit.check`'s result."""
    return f" ({count} more like this were not logged)" if count else ""


class _LimitFilter(logging.Filter):
    def __init__(self, limit: LogLimit) -> None:
        super().__init__()
        self._limit = limit

    def filter(self, record: logging.LogRecord) -> bool:
        # confluent-kafka logs ("%s [%s] %s", kind, client name, text)
        args = record.args if isinstance(record.args, tuple) else ()
        count = self._limit.check(args[:2] if len(args) == 3 else str(record.msg))
        if count is None:
            return False
        if count:
            record.msg, record.args = record.getMessage() + left_out(count), None
        return True


class _TakeoverFilter(logging.Filter):
    """For producers that share a ``transactional.id``. That another one takes over is normal, but
    the client logs it as a fatal error. Each new producer has another name, so the limit goes by
    the kind of line alone; another fatal error is always let through."""

    _ROUTINE = ("fenced by a newer instance", "with an old epoch", "another concurrent operation")

    def __init__(self, limit: LogLimit) -> None:
        super().__init__()
        self._limit = limit

    def filter(self, record: logging.LogRecord) -> bool:
        text = record.getMessage()
        if any(part in text for part in self._ROUTINE):
            return False
        args = record.args if isinstance(record.args, tuple) else ()
        kind = args[0] if len(args) == 3 else str(record.msg)
        if kind == "FATAL":
            return True
        count = self._limit.check(kind)
        if count:
            record.msg, record.args = text + left_out(count), None
        return count is not None


_lock = threading.Lock()


def shared_writer_logger() -> logging.Logger:
    """Like :func:`client_logger`, for producers that share a ``transactional.id``."""
    logger = logging.getLogger("patternstudio.kafka.client.writer")
    with _lock:
        if not any(isinstance(f, _TakeoverFilter) for f in logger.filters):
            logger.addFilter(_TakeoverFilter(LogLimit()))
    return logger


def client_logger() -> logging.Logger:
    """The logger to pass to a confluent-kafka client."""
    logger = logging.getLogger("patternstudio.kafka.client")
    with _lock:
        if not any(isinstance(f, _LimitFilter) for f in logger.filters):
            logger.addFilter(_LimitFilter(LogLimit()))
    return logger

"""Webhook delivery: :class:`WebhookSender` (bytes) and :class:`WebhookSink` (matches).

Submitting only appends to a bounded queue, so a slow or dead endpoint never blocks the engine;
one daemon thread per webhook sends the queue in order. Delivery is **best effort**: a payload
is lost, and counted, when the queue overflows (the oldest goes first), when the endpoint
refuses it, when its retries run out and when ``close`` runs out of time. ``WebhookSink`` has no
``flush``, so a worker checkpoint does not wait for it. A receiver can get a payload twice
(e.g. when a reply times out) and should deduplicate on ``match_id``.

Each attempt has the headers of :func:`~.webhook_signing.delivery_headers`: the attempt number,
the ``match_id`` when it was given to :meth:`WebhookSender.submit_bytes`, and a signature with
its own time stamp when ``secrets`` gives any.

Counters (:meth:`WebhookSender.stats`):

* ``sent``: answered 2xx.
* ``dropped_overflow``: pushed out of a full queue.
* ``dropped_client_error``: answered 3xx (redirects are not followed) or 4xx except 408/429.
* ``dropped_failed``: still 5xx/408/429 or unreachable after ``max_retries`` retries, or not
  sent when the sender closed.
* ``dropped_blocked``: the ``resolve`` hook refused the destination.

A payload submitted with ``settled`` calls it once it is settled: sent, or dropped and counted,
also when it is pushed out of a full queue. It is not called for a payload that ``close`` drops,
nor for one whose retries ``close`` cut short: one server delivers those again after a restart
(:mod:`patternstudio.api.webhooks`).

Logs name the webhook (``name``, by default its host), never the URL path, the query, header
values or response bodies.
"""

from __future__ import annotations

import logging
import math
import threading
import time
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field

from patternstudio.engine.match import Match
from patternstudio.runtime.clock import SystemClock
from patternstudio.runtime.serialize import match_to_json
from patternstudio.runtime.webhook_http import (
    PlainHttpRefused,
    check_headers,
    parse_target,
    post_json,
)
from patternstudio.runtime.webhook_signing import NoSecretKnown, delivery_headers

__all__ = [
    "Blocked",
    "Endpoint",
    "Resolve",
    "Secrets",
    "Sender",
    "Settled",
    "WebhookSender",
    "WebhookSink",
]

log = logging.getLogger("patternstudio.runtime")

Sender = Callable[[str, Mapping[str, str], bytes, float], int]
"""``(url, headers, body, timeout) -> HTTP status``; raises ``OSError`` when unreachable."""

Resolve = Callable[[str], Sequence[str]]
"""``url -> addresses to connect to``; ``ValueError`` blocks the delivery, ``OSError`` is
retried."""

Settled = Callable[[], object]
"""Called from the sending thread once a payload is settled; it must not raise."""

Secrets = Callable[[int], Sequence[str]]
"""``now_ms -> secrets that sign now``, the newest first; empty: the delivery is not signed."""

MAX_BACKOFF_S = 30.0
MAX_QUEUE_BYTES = 16 * 1024 * 1024
_RETRY_4XX = frozenset((408, 429))


class Blocked(Exception):
    """``resolve`` refused the destination. ``plain_http``: because it is ``http://`` beyond
    loopback (D5)."""

    def __init__(self, plain_http: bool = False) -> None:
        super().__init__()
        self.plain_http = plain_http


@dataclass(frozen=True)
class Endpoint:
    """Where a webhook sends to, and how. ``sender`` replaces the HTTP transport (tests).

    ``resolve`` runs before every request, so a destination can be checked again right before it
    is used; ``use_env_proxy`` weakens that, see :func:`~.webhook_http.post_json`."""

    url: str = field(repr=False)  # often the secret, like the headers
    headers: Mapping[str, str] = field(repr=False)
    timeout_s: float = 5.0
    sender: Sender | None = None
    resolve: Resolve | None = None
    use_env_proxy: bool = False

    def post(self, payload: bytes, extra: Mapping[str, str] | None = None) -> int:
        """One request; the HTTP status. ``extra`` headers win over those of the webhook. Raises
        :class:`Blocked`, and ``OSError`` when there was no answer."""
        addresses = None
        if self.resolve is not None:
            try:
                addresses = self.resolve(self.url)
            except ValueError as exc:
                raise Blocked(isinstance(exc, PlainHttpRefused)) from None
        added = extra or {}
        names = {name.lower() for name in added}
        kept = {name: v for name, v in self.headers.items() if name.lower() not in names}
        headers = {"Content-Type": "application/json", **kept, **added}
        if self.sender is not None:
            return self.sender(self.url, headers, payload, self.timeout_s)
        return post_json(
            self.url,
            headers,
            payload,
            self.timeout_s,
            addresses,
            use_env_proxy=self.use_env_proxy,
        )


class WebhookSender:
    """POSTs JSON payloads to one URL from its own thread (see the module doc).

    ``resolve``, ``use_env_proxy`` and ``sender``: see :class:`Endpoint`. ``sleep`` replaces the
    backoff wait (tests); the default wait ends early when ``close`` gives up. ``secrets`` sign
    each attempt (see the module doc), with the time of ``wall`` (Unix seconds). ``signed``: the
    webhook has a secret, so an attempt for which ``secrets`` gives none is not sent
    (:class:`~.webhook_signing.NoSecretKnown`, tried again) instead of going out unsigned.
    """

    def __init__(
        self,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        timeout_s: float = 5.0,
        queue_size: int = 1000,
        max_queue_bytes: int = MAX_QUEUE_BYTES,
        max_retries: int = 3,
        backoff_s: float = 0.5,
        sender: Sender | None = None,
        sleep: Callable[[float], object] = time.sleep,
        resolve: Resolve | None = None,
        use_env_proxy: bool = False,
        name: str | None = None,
        secrets: Secrets | None = None,
        wall: Callable[[], float] = time.time,
        signed: bool = False,
    ) -> None:
        if not math.isfinite(timeout_s) or timeout_s <= 0:
            raise ValueError("timeout_s must be a finite number > 0")
        if not math.isfinite(backoff_s) or backoff_s < 0:
            raise ValueError("backoff_s must be a finite number >= 0")
        if queue_size < 1 or max_queue_bytes < 1:
            raise ValueError("queue_size and max_queue_bytes must be >= 1")
        if max_retries < 0:
            raise ValueError("max_retries must be >= 0")
        target = parse_target(url)
        check_headers(headers or {})
        self.name = name if name is not None else target.host
        self._endpoint = Endpoint(
            url, dict(headers or {}), timeout_s, sender, resolve, use_env_proxy
        )
        self._queue_size = queue_size
        self._max_queue_bytes = max_queue_bytes
        self._max_retries = max_retries
        self._backoff_s = backoff_s
        self._secrets = secrets
        self._signed = signed
        self._wall = wall
        self._abort = threading.Event()  # close() ran out of time: give up at once
        self._sleep = self._abort.wait if sleep is time.sleep else sleep
        self._cond = threading.Condition()  # guards everything below
        self._queue: deque[tuple[bytes, str | None, Settled | None]] = deque()
        self._queued_bytes = 0
        self._closing = False
        self._stats = dict.fromkeys(
            (
                "sent",
                "dropped_overflow",
                "dropped_client_error",
                "dropped_failed",
                "dropped_blocked",
            ),
            0,
        )
        self._thread = threading.Thread(
            target=self._run, name=f"patternstudio-webhook-{self.name}", daemon=True
        )
        self._thread.start()

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.name!r})"

    @property
    def alive(self) -> bool:
        """Whether the sending thread still runs."""
        return self._thread.is_alive()

    def stats(self) -> dict[str, int]:
        """The counters of the module doc plus ``queue_depth``."""
        with self._cond:
            return {**self._stats, "queue_depth": len(self._queue)}

    def submit_bytes(
        self, payload: bytes, match_id: str | None = None, settled: Settled | None = None
    ) -> None:
        """Queue a JSON document; never waits. Dropped (``dropped_failed``) once closed.
        ``match_id`` goes into the headers ``PatternStudio-Match-Id`` and ``Idempotency-Key``; it
        must be a header value already (:func:`~.webhook_signing.header_key`). ``settled``: see
        the module doc."""
        pushed_out: list[Settled] = []
        with self._cond:
            if self._closing:
                self._stats["dropped_failed"] += 1
                return
            self._queue.append((payload, match_id, settled))
            self._queued_bytes += len(payload)
            while len(self._queue) > self._queue_size or (
                self._queued_bytes > self._max_queue_bytes and len(self._queue) > 1
            ):
                old, _, done = self._queue.popleft()
                self._queued_bytes -= len(old)
                self._stats["dropped_overflow"] += 1
                if done is not None:
                    pushed_out.append(done)
            self._cond.notify()
        for done in pushed_out:
            done()

    @property
    def queue_depth(self) -> int:
        with self._cond:
            return len(self._queue)

    def close(self, timeout_s: float = 5.0) -> None:
        """Send what is queued for at most ``timeout_s``, then drop the rest and stop.

        A request in flight at the bound is not interrupted: its thread ends by itself, within
        the request timeout. Idempotent.
        """
        self.stop_accepting()
        self._thread.join(max(0.0, timeout_s))
        self._abort.set()
        with self._cond:
            self._stats["dropped_failed"] += len(self._queue)
            self._queue.clear()
            self._queued_bytes = 0

    def stop_accepting(self) -> None:
        """First half of :meth:`close`: refuse new payloads and let the thread finish the queue.
        Lets a caller close many senders within one shared bound."""
        with self._cond:
            self._closing = True
            self._cond.notify()

    # ----------------------------------------------------------------- worker
    def _run(self) -> None:
        while True:
            with self._cond:
                self._cond.wait_for(lambda: self._queue or self._closing)
                if not self._queue:
                    return
                payload, match_id, settled = self._queue.popleft()
                self._queued_bytes -= len(payload)
            outcome = self._deliver(payload, match_id)
            with self._cond:
                self._stats[outcome] += 1
            if settled is not None and not (outcome == "dropped_failed" and self._abort.is_set()):
                settled()

    def _headers(self, payload: bytes, match_id: str | None, attempt: int) -> dict[str, str]:
        """Of one attempt: signed again, with the time of now."""
        now = self._wall()
        secrets = () if self._secrets is None else self._secrets(int(now * 1000))
        if self._signed and not secrets:
            raise NoSecretKnown
        return delivery_headers(secrets, payload, match_id, attempt, int(now))

    def _deliver(self, payload: bytes, match_id: str | None = None) -> str:
        """Try ``payload`` until it is settled; the counter to increment."""
        retries = 0
        while True:
            try:
                status = self._endpoint.post(payload, self._headers(payload, match_id, retries + 1))
            except Blocked:
                log.warning("webhook %s: destination not allowed, payload dropped", self.name)
                return "dropped_blocked"
            except OSError as exc:
                problem = type(exc).__name__
            except Exception as exc:  # noqa: BLE001 - the thread must outlive a bad transport
                log.error("webhook %s: sender raised %s", self.name, type(exc).__name__)
                return "dropped_failed"
            else:
                if 200 <= status < 300:
                    return "sent"
                if 300 <= status < 500 and status not in _RETRY_4XX:
                    log.warning("webhook %s: HTTP %d, payload dropped", self.name, status)
                    return "dropped_client_error"
                problem = f"HTTP {status}"
            if retries >= self._max_retries or self._abort.is_set():
                break
            self._sleep(min(self._backoff_s * 2.0**retries, MAX_BACKOFF_S))
            if self._abort.is_set():
                break
            retries += 1
        log.warning("webhook %s: %s, payload dropped", self.name, problem)
        return "dropped_failed"


class WebhookSink(WebhookSender):
    """Posts each match as ``match_to_json(match, now)`` (implements the runtime ``Sink``)."""

    def emit(self, match: Match) -> None:
        self.submit_bytes(match_to_json(match, SystemClock().now_ms()))

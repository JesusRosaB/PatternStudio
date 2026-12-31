"""Webhook registry of a single server, and the thread that hands alerts to it.

The registry lives in memory, per API process: webhooks must be registered again after a
restart. (With a config topic it only checks new ones, see
:mod:`patternstudio.api.webhook_delivery`.) Secrets (the URL path and query, header values, the
signing secret) are kept for sending only; :func:`describe` is the one public view. The signing
secret is shown once, when the webhook is made or rotated (:mod:`.routes_webhooks`).

The dispatcher subscribes to the alert feed and only appends to the queue of each webhook, so a
slow endpoint delays neither ingestion nor the other webhooks. If the dispatcher itself falls
behind and is dropped by the feed, it catches up from the feed's history. Every destination is
checked again before each delivery attempt (see :mod:`patternstudio.api.ssrf`).
"""

from __future__ import annotations

import dataclasses
import json
import logging
import secrets
import socket
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Any, Protocol, TypedDict

from patternstudio.api.alerts import Subscription, TooManySubscribers
from patternstudio.api.backend import AlertFeed
from patternstudio.api.config_records import WebhookDefinition
from patternstudio.api.metrics import WEBHOOK_OUTCOMES
from patternstudio.api.ssrf import Resolver, resolve_webhook_url, validate_webhook_url
from patternstudio.runtime.webhook import Sender, WebhookSender
from patternstudio.runtime.webhook_http import parse_target
from patternstudio.runtime.webhook_signing import header_key, new_secret

if TYPE_CHECKING:
    from patternstudio.api.webhook_delivery import WebhookStats

log = logging.getLogger("patternstudio.api")

MAX_WEBHOOKS = 20
MAX_REGISTRATIONS = 4  # at the same time
THREAD_NAME = "patternstudio-webhook-dispatch"
DRAIN_S = 2.0
"""How long :meth:`WebhookRegistry.stop` lets the webhooks finish, all together."""
POLL_S = 0.25


class WebhookLimit(Exception):
    """The registry is full."""


class WebhookNotFound(Exception):
    pass


class WebhookOut(TypedDict):
    id: str
    url: str
    header_names: list[str]
    rule_ids: list[str]
    description: str
    created_at_ms: int
    stats: dict[str, int] | None
    owned: bool
    signed: bool


@dataclass(frozen=True)
class Webhook:
    definition: WebhookDefinition
    rule_ids: frozenset[str]  # of the definition; empty: every rule
    sender: WebhookSender

    @property
    def id(self) -> str:
        return self.definition.id

    def describe(self) -> WebhookOut:
        return describe(self.definition, self.sender.stats())


def describe(definition: WebhookDefinition, stats: dict[str, int] | None) -> WebhookOut:
    """What the API shows, without secrets. No ``stats``: another instance delivers it."""
    return {
        "id": definition.id,
        "url": _redact(definition.url),
        "header_names": list(definition.headers),
        "rule_ids": sorted(set(definition.rule_ids)),
        "description": definition.description,
        "created_at_ms": definition.created_at_ms,
        "stats": stats,
        "owned": stats is not None,
        "signed": definition.secret is not None,
    }


class Described(Protocol):
    def describe(self) -> WebhookOut: ...


class Webhooks(Protocol):
    """What the routes and the app need: a :class:`WebhookRegistry`, or webhooks in Kafka."""

    def define(
        self,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        rule_ids: Sequence[str] = (),
        description: str = "",
    ) -> WebhookDefinition: ...
    def created(self, definition: WebhookDefinition) -> WebhookOut:
        """What the API shows of a webhook that was just added."""
        ...

    def unsigned(self) -> int:
        """Webhooks without a secret: their deliveries are not signed."""
        ...

    def get(self, webhook_id: str) -> Described: ...
    def list(self) -> Sequence[Described]: ...
    def delivery(self) -> Mapping[str, WebhookStats] | None:
        """Of the webhooks that this instance delivers, by id; ``None`` on a single server."""
        ...

    def delivering(self) -> bool | None:
        """Whether this instance takes part in the delivery; ``None`` on a single server."""
        ...

    def start(self, feed: AlertFeed) -> None: ...
    def stop(self) -> None: ...


def _redact(url: str) -> str:
    """``scheme://host[:port]/...``: paths and queries of webhook URLs often are the secret."""
    target = parse_target(url)
    host = f"[{target.host}]" if ":" in target.host else target.host
    default = {"http": 80, "https": 443}[target.scheme]
    port = "" if target.port == default else f":{target.port}"
    return f"{target.scheme}://{host}{port}/..."


class RegistrationsBusy(Exception):
    """Too many registrations are waiting for DNS already."""


class WebhookRegistry:
    """Thread-safe. ``resolver`` and ``sender`` (the HTTP transport) are injectable for tests."""

    def __init__(
        self,
        *,
        allow_private: bool = False,
        allow_http: bool = False,
        use_env_proxy: bool = False,
        max_webhooks: int = MAX_WEBHOOKS,
        queue_size: int = 1000,
        resolver: Resolver = socket.getaddrinfo,
        sender: Sender | None = None,
        wall: Callable[[], float] = time.time,
    ) -> None:
        self._allow_private = allow_private
        self._allow_http = allow_http
        self._wall = wall
        self._use_env_proxy = use_env_proxy
        self._max_webhooks = max_webhooks
        self._queue_size = queue_size
        self._resolver = resolver
        self._sender = sender
        self._registering = threading.BoundedSemaphore(MAX_REGISTRATIONS)
        self._lock = threading.Lock()
        self._webhooks: dict[str, Webhook] = {}  # in registration order
        self._draining: dict[str, Webhook] = {}  # forgotten by stop(), still sending their queue
        self._dispatcher: tuple[threading.Thread, threading.Event] | None = None

    # --------------------------------------------------------------- registry
    def add(
        self,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        rule_ids: Sequence[str] = (),
        description: str = "",
    ) -> Webhook:
        """Register a webhook; ``ValueError`` (safe to show) for a bad URL or header."""
        return self.register(
            self.define(url, headers=headers, rule_ids=rule_ids, description=description)
        )

    def define(
        self,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        rule_ids: Sequence[str] = (),
        description: str = "",
    ) -> WebhookDefinition:
        """The first, slow half of :meth:`add`: check the URL, choose the id and the secret,
        register nothing."""
        # may wait for DNS: not under the lock, and only a few at a time, because each one holds a
        # thread of the pool that all routes share
        if not self._registering.acquire(blocking=False):
            raise RegistrationsBusy
        try:
            validate_webhook_url(
                url,
                allow_private=self._allow_private,
                allow_http=self._allow_http,
                resolver=self._resolver,
            )
        finally:
            self._registering.release()
        return WebhookDefinition(
            id=f"wh_{secrets.token_hex(6)}",
            url=url,
            headers=dict(headers or {}),
            rule_ids=tuple(rule_ids),
            description=description,
            created_at_ms=time.time_ns() // 1_000_000,
            secret=new_secret(),
        )

    def register(self, definition: WebhookDefinition) -> Webhook:
        """The second half: ``WebhookLimit``, or ``ValueError`` for a bad header."""
        with self._lock:
            if len(self._webhooks) >= self._max_webhooks:
                raise WebhookLimit
            sender = WebhookSender(
                definition.url,
                headers=definition.headers,
                queue_size=self._queue_size,
                sender=self._sender,
                resolve=partial(
                    resolve_webhook_url,
                    allow_private=self._allow_private,
                    allow_http=self._allow_http,
                    resolver=self._resolver,
                ),
                use_env_proxy=self._use_env_proxy,
                name=f"{definition.id}@{parse_target(definition.url).host}",
                secrets=partial(self._secrets, definition.id),
                wall=self._wall,
                signed=definition.secret is not None,
            )
            webhook = Webhook(definition, frozenset(definition.rule_ids), sender)
            self._webhooks[webhook.id] = webhook
        return webhook

    def created(self, definition: WebhookDefinition) -> WebhookOut:
        return describe(definition, dict.fromkeys((*WEBHOOK_OUTCOMES, "queue_depth"), 0))

    def unsigned(self) -> int:
        return sum(w.definition.secret is None for w in self.list())

    def rotate(self, webhook_id: str, secret: str, now_ms: int) -> WebhookDefinition:
        """Give the webhook a new signing secret; the next attempt uses it."""
        with self._lock:
            try:
                webhook = self._webhooks[webhook_id]
            except KeyError:
                raise WebhookNotFound from None
            definition = webhook.definition.rotated(secret, now_ms)
            self._webhooks[webhook_id] = dataclasses.replace(webhook, definition=definition)
        return definition

    def _secrets(self, webhook_id: str, now_ms: int) -> list[str]:
        with self._lock:
            webhook = self._webhooks.get(webhook_id) or self._draining.get(webhook_id)
        # none: removed, so its sender gives up (a signed webhook is never sent unsigned)
        return [] if webhook is None else webhook.definition.signing_secrets(now_ms)

    def delivery(self) -> None:
        return None

    def delivering(self) -> None:
        return None

    def get(self, webhook_id: str) -> Webhook:
        with self._lock:
            try:
                return self._webhooks[webhook_id]
            except KeyError:
                raise WebhookNotFound from None

    def list(self) -> list[Webhook]:
        with self._lock:
            return list(self._webhooks.values())

    def remove(self, webhook_id: str) -> None:
        """Forget a webhook with everything still queued for it. Its thread ends at once, or
        with the request it is waiting for."""
        with self._lock:
            webhook = self._webhooks.pop(webhook_id, None)
        if webhook is None:
            raise WebhookNotFound
        webhook.sender.close(0)

    # --------------------------------------------------------------- delivery
    def submit_alert(self, alert: dict[str, Any]) -> None:
        """Queue ``alert`` for every webhook whose ``rule_ids`` match; never waits."""
        rule_id = alert["rule_id"]
        targets = [w for w in self.list() if not w.rule_ids or rule_id in w.rule_ids]
        if targets:
            payload = json.dumps(alert, allow_nan=False, separators=(",", ":")).encode("ascii")
            match_id = alert.get("match_id")
            key = header_key(match_id) if isinstance(match_id, str) else None
            for webhook in targets:
                webhook.sender.submit_bytes(payload, key)

    def start(self, feed: AlertFeed) -> None:
        """Start dispatching the alerts published from now on; no-op when running."""
        with self._lock:
            if self._dispatcher is not None:
                return
            stopping = threading.Event()
            sub = feed.subscribe()
            seen = feed.latest_seq  # after subscribing: no alert falls in between unseen
            thread = threading.Thread(
                target=self._dispatch,
                args=(feed, sub, seen, stopping),
                name=THREAD_NAME,
                daemon=True,
            )
            self._dispatcher = (thread, stopping)
            thread.start()

    def stop(self, timeout_s: float = DRAIN_S) -> None:
        """Dispatch what the feed already published, let the webhooks send their queues for at
        most ``timeout_s`` in total, and forget them all."""
        deadline = time.monotonic() + timeout_s
        with self._lock:
            dispatcher, self._dispatcher = self._dispatcher, None
        if dispatcher is not None:
            thread, stopping = dispatcher
            stopping.set()
            thread.join(timeout_s)
        with self._lock:
            webhooks = list(self._webhooks.values())
            self._webhooks.clear()
            self._draining = {w.id: w for w in webhooks}
        for webhook in webhooks:
            webhook.sender.stop_accepting()
        for webhook in webhooks:
            webhook.sender.close(deadline - time.monotonic())
        with self._lock:
            self._draining = {}

    def _dispatch(
        self, feed: AlertFeed, sub: Subscription, seen: int, stopping: threading.Event
    ) -> None:
        def forward(alert: dict[str, Any]) -> None:
            nonlocal seen
            seq = int(alert["seq"])
            if seq <= seen:
                return  # already taken from the history
            if seq > seen + 1:
                log.warning("webhooks missed %d alerts", seq - seen - 1)
            seen = seq
            try:
                self.submit_alert(alert)
            except Exception as exc:  # noqa: BLE001 - the thread must outlive one bad alert
                log.error("alert not handed to webhooks: %s", type(exc).__name__)

        try:
            while True:
                alert = sub.get(0 if stopping.is_set() else POLL_S)
                if alert is not None:
                    forward(alert)
                elif sub.dropped:
                    try:
                        sub = feed.subscribe()
                    except TooManySubscribers:
                        stopping.wait(POLL_S)  # keep reading the history until a slot is free
                    for missed in feed.events_after(seen):
                        forward(missed)
                    if sub.dropped and stopping.is_set():
                        return
                elif stopping.is_set():
                    return
        finally:
            sub.close()

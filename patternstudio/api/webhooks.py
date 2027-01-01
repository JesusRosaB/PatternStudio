"""Webhook registry of a single server, and the thread that hands alerts to it.

Without ``--db`` the registry lives in memory, per API process: webhooks must be registered again
after a restart. With it (:meth:`WebhookRegistry.keep_in`) they are kept in the SQLite file, their
secrets encrypted (:mod:`patternstudio.api.sqlite_webhooks`), and with the alert log of the
embedded backend so is how far each one was delivered: after a restart the dispatcher first hands
each webhook the alerts of the log after its progress, then the new ones. An alert can then reach
a receiver twice, with the same ``Idempotency-Key``. (With a config topic the registry only checks
new ones, see :mod:`patternstudio.api.webhook_delivery`.) Secrets (the URL path and query, header
values, the signing secret) are kept for sending only; :func:`describe` is the one public view.
The signing secret is shown once, when the webhook is made or rotated (:mod:`.routes_webhooks`).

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
    from patternstudio.api.sqlite_webhooks import SqliteWebhookStore
    from patternstudio.api.webhook_delivery import WebhookStats

log = logging.getLogger("patternstudio.api")

MAX_WEBHOOKS = 20
MAX_REGISTRATIONS = 4  # at the same time
THREAD_NAME = "patternstudio-webhook-dispatch"
DRAIN_S = 2.0
"""How long :meth:`WebhookRegistry.stop` lets the webhooks finish, all together."""
POLL_S = 0.25
REPLAY_BATCH = 500
"""Alerts read from the alert log at a time, when a webhook catches up after a restart."""


class AlertHistory(Protocol):
    """The alert log of one server (:class:`~.sqlite_alert_log.SqliteAlertLog`)."""

    def read(self, after: int, limit: int) -> list[dict[str, Any]]: ...
    def newest(self) -> int: ...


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
        self._store: SqliteWebhookStore | None = None
        self._history: AlertHistory | None = None
        self._loaded = False

    def keep_in(self, store: SqliteWebhookStore, history: AlertHistory | None = None) -> None:
        """Keep the webhooks in ``store``, and with ``history`` (the alert log, whose ``seq`` the
        alerts carry) how far each one was delivered. The stored ones are registered by
        :meth:`start`. Call it before that."""
        self._store = store
        self._history = history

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
        """The second half: ``WebhookLimit``, or ``ValueError`` for a bad header. With a store
        the webhook is kept there; it gets the alerts from now on."""
        return self._register(definition, keep=True)

    def _register(self, definition: WebhookDefinition, *, keep: bool) -> Webhook:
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
            if keep and self._store is not None:
                begin = 0 if self._history is None else self._history.newest()
                try:
                    self._store.save(definition, begin)
                except BaseException:
                    sender.close(0)
                    raise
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
            if self._store is not None:
                self._store.save(definition)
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
            if webhook_id not in self._webhooks:
                raise WebhookNotFound
            if self._store is not None:
                self._store.delete(webhook_id)
            webhook = self._webhooks.pop(webhook_id)
        webhook.sender.close(0)

    # --------------------------------------------------------------- delivery
    def submit_alert(self, alert: dict[str, Any]) -> None:
        """Queue ``alert`` for every webhook whose ``rule_ids`` match; never waits."""
        rule_id = alert["rule_id"]
        targets = [w for w in self.list() if not w.rule_ids or rule_id in w.rule_ids]
        self._submit(targets, alert)

    def _submit(self, targets: Sequence[Webhook], alert: dict[str, Any]) -> None:
        if not targets:
            return
        payload = json.dumps(alert, allow_nan=False, separators=(",", ":")).encode("ascii")
        match_id = alert.get("match_id")
        key = header_key(match_id) if isinstance(match_id, str) else None
        seq = alert.get("seq")
        tracked = self._store is not None and self._history is not None
        for webhook in targets:
            settled = None
            if tracked and isinstance(seq, int):
                settled = partial(self._settled, webhook.id, seq)
            webhook.sender.submit_bytes(payload, key, settled)

    def _settled(self, webhook_id: str, seq: int) -> None:
        """From the thread of a sender: everything up to ``seq`` is settled for the webhook."""
        store = self._store
        if store is None:
            return
        try:
            store.set_progress(webhook_id, seq)
        except Exception as exc:  # noqa: BLE001 - it is written again with the next alert
            log.error("webhook %s: its progress was not stored: %s", webhook_id, type(exc).__name__)

    def _load(self) -> None:
        """Register the webhooks of the store, once."""
        if self._store is None or self._loaded:
            return
        self._loaded = True
        for definition in self._store.load():
            try:
                self._register(definition, keep=False)
            except (WebhookLimit, ValueError) as exc:
                log.error(
                    "stored webhook %s is not delivered: %s", definition.id, type(exc).__name__
                )

    def start(self, feed: AlertFeed) -> None:
        """Start dispatching the alerts published from now on; no-op when running. With a store,
        its webhooks are registered first, and with the alert log each one is handed what it
        did not get before."""
        self._load()
        with self._lock:
            if self._dispatcher is not None:
                return
            stopping = threading.Event()
            sub = feed.subscribe()
            seen = feed.latest_seq  # after subscribing: no alert falls in between unseen
            behind: dict[str, int] = {}
            if self._store is not None and self._history is not None:
                behind = {w: self._store.progress(w) for w in self._webhooks}
            thread = threading.Thread(
                target=self._dispatch,
                args=(feed, sub, seen, stopping, behind),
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

    def _catch_up(self, behind: dict[str, int], seen: int, stopping: threading.Event) -> None:
        """Hand each webhook the alerts of the log after its progress, up to ``seen``."""
        for webhook_id, after in behind.items():
            if not self._catch_up_one(webhook_id, after, seen, stopping):
                return

    def _catch_up_one(
        self, webhook_id: str, after: int, seen: int, stopping: threading.Event
    ) -> bool:
        """False if it was stopped. Waits while the queue of the webhook is half full, so that
        none is pushed out."""
        history = self._history
        room = max(1, self._queue_size // 2)
        while history is not None and after < seen:
            alerts = history.read(after, REPLAY_BATCH)
            if not alerts:
                return True
            for alert in alerts:
                seq = int(alert["seq"])
                if seq > seen:
                    return True
                with self._lock:
                    webhook = self._webhooks.get(webhook_id)
                if webhook is None:  # removed meanwhile
                    return True
                if not webhook.rule_ids or alert["rule_id"] in webhook.rule_ids:
                    while webhook.sender.queue_depth >= room:
                        if stopping.wait(0.05):
                            return False
                    self._submit([webhook], alert)
                after = seq
            if stopping.is_set():
                return False
        return True

    def _dispatch(
        self,
        feed: AlertFeed,
        sub: Subscription,
        seen: int,
        stopping: threading.Event,
        behind: dict[str, int] | None = None,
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
            if behind:
                try:
                    self._catch_up(behind, seen, stopping)
                except Exception as exc:  # noqa: BLE001 - the new alerts go on
                    log.error(
                        "webhooks did not catch up from the alert log: %s", type(exc).__name__
                    )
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

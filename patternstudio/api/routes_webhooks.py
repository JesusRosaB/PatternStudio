"""``/v2/webhooks``: registration of alert webhooks."""

from __future__ import annotations

import time
from typing import Annotated, TypedDict

from fastapi import APIRouter, Response
from pydantic import BaseModel, ConfigDict, Field

from patternstudio.api.backend import AlertsNotRead
from patternstudio.api.context import (
    ApiContext,
    alerts_not_read,
    config_read,
    log,
    position_headers,
)
from patternstudio.api.errors import ApiError
from patternstudio.api.schemas import RULE_ID_PATTERN
from patternstudio.api.ssrf import HttpRefused
from patternstudio.api.webhooks import (
    Described,
    RegistrationsBusy,
    WebhookLimit,
    WebhookNotFound,
    WebhookOut,
)
from patternstudio.runtime.webhook_signing import new_secret

HeaderName = Annotated[str, Field(pattern=r"^[A-Za-z0-9-]{1,64}$")]
HeaderValue = Annotated[str, Field(max_length=1024)]


class WebhookIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    url: str = Field(max_length=2048)
    headers: dict[HeaderName, HeaderValue] = Field(default_factory=dict, max_length=10)
    rule_ids: list[Annotated[str, Field(pattern=RULE_ID_PATTERN)]] = Field(
        default_factory=list, max_length=100
    )
    description: str = Field(default="", max_length=200)


class WebhooksOut(TypedDict):
    webhooks: list[WebhookOut]


class WebhookCreatedOut(WebhookOut):
    secret: str
    """Signs the deliveries; shown only in this answer."""


class SecretOut(TypedDict):
    secret: str
    previous_valid_until_ms: int


def build_webhooks_router(ctx: ApiContext) -> APIRouter:
    router = APIRouter(prefix="/v2/webhooks", tags=["webhooks"])
    reads = [config_read(ctx)]

    def _find(webhook_id: str) -> Described:
        try:
            return ctx.webhooks.get(webhook_id)
        except WebhookNotFound:
            raise ApiError(404, "webhook_not_found", "webhook not found") from None

    @router.post("", status_code=201, response_model=WebhookCreatedOut)
    def create_webhook(body: WebhookIn, response: Response) -> WebhookCreatedOut:
        """POST every new alert (of ``rule_ids``, or of all rules when empty) to ``url``.

        On a single server: best effort, in memory, registrations are lost when it restarts. With a
        config topic: kept, and every alert is sent at least once. Each request has the headers
        ``PatternStudio-Signature`` (signed with ``secret``), ``PatternStudio-Match-Id``,
        ``Idempotency-Key`` (both the ``match_id``) and ``PatternStudio-Delivery-Attempt``.
        ``secret`` is in this answer only; header values and the URL path are never returned.

        ``http://`` is refused beyond loopback (422 ``webhook_http_refused``) unless
        ``PATTERNSTUDIO_API_WEBHOOK_ALLOW_HTTP`` is set; then the alerts and the header values
        travel unencrypted, and the API logs a warning."""
        try:
            definition = ctx.webhooks.define(
                body.url,
                headers=body.headers,
                rule_ids=body.rule_ids,
                description=body.description,
            )
            done = ctx.changes.run(lambda change: change.webhooks.add(definition), rules=False)
        except HttpRefused as exc:
            raise ApiError(422, "webhook_http_refused", str(exc)) from None
        except ValueError as exc:  # messages are written for the client, without its values
            raise ApiError(422, "invalid_webhook", str(exc)) from None
        except AlertsNotRead:
            raise alerts_not_read() from None
        except WebhookLimit:
            raise ApiError(409, "webhook_limit", "too many webhooks; delete one first") from None
        except RegistrationsBusy:
            raise ApiError(
                429, "busy", "too many registrations at once", headers={"Retry-After": "1"}
            ) from None
        if body.url[:7].lower() == "http://":  # the URL is never logged: it may hold a token
            log.warning(
                "webhook %s sends to an http:// address: its alerts and header values travel "
                "unencrypted, and anybody on the way can read them. Use https",
                definition.id,
            )
        response.headers["Location"] = f"/v2/webhooks/{definition.id}"
        response.headers.update(position_headers(done))
        assert definition.secret is not None  # every new webhook has one
        return {**ctx.webhooks.created(definition), "secret": definition.secret}

    @router.get("", response_model=WebhooksOut, dependencies=reads)
    def list_webhooks() -> WebhooksOut:
        """With a config topic one instance delivers each webhook. The others answer
        ``owned: false`` and ``stats: null``."""
        return {"webhooks": [w.describe() for w in ctx.webhooks.list()]}

    @router.get("/{webhook_id}", response_model=WebhookOut, dependencies=reads)
    def get_webhook(webhook_id: str) -> WebhookOut:
        return _find(webhook_id).describe()

    @router.delete("/{webhook_id}", status_code=204)
    def delete_webhook(webhook_id: str, response: Response) -> None:
        """Alerts still queued for the webhook are not sent."""
        try:
            done = ctx.changes.run(lambda change: change.webhooks.remove(webhook_id), rules=False)
        except WebhookNotFound:
            raise ApiError(404, "webhook_not_found", "webhook not found") from None
        response.headers.update(position_headers(done))

    @router.post("/{webhook_id}/secret", response_model=SecretOut)
    def rotate_webhook_secret(webhook_id: str, response: Response) -> SecretOut:
        """A new signing secret, shown in this answer only. Scope ``admin``.

        The deliveries are signed by both secrets, the new one first, until
        ``previous_valid_until_ms`` (24 h from now), then by the new one only. Give the receiver
        the new secret within that time. A webhook that had no secret is signed from now on, and
        ``previous_valid_until_ms`` is now. A second rotation within the 24 h forgets the oldest
        secret at once."""
        secret = new_secret()
        now_ms = time.time_ns() // 1_000_000
        try:
            done = ctx.changes.run(
                lambda change: change.webhooks.rotate(webhook_id, secret, now_ms), rules=False
            )
        except WebhookNotFound:
            raise ApiError(404, "webhook_not_found", "webhook not found") from None
        log.info("webhook %s has a new secret", webhook_id)
        response.headers.update(position_headers(done))
        until = done.value.previous_valid_until_ms
        return {"secret": secret, "previous_valid_until_ms": now_ms if until is None else until}

    return router

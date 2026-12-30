"""``/v2/webhooks``: registration of alert webhooks."""

from __future__ import annotations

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
from patternstudio.api.webhooks import (
    Described,
    RegistrationsBusy,
    WebhookLimit,
    WebhookNotFound,
    WebhookOut,
)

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


def build_webhooks_router(ctx: ApiContext) -> APIRouter:
    router = APIRouter(prefix="/v2/webhooks", tags=["webhooks"])
    reads = [config_read(ctx)]

    def _find(webhook_id: str) -> Described:
        try:
            return ctx.webhooks.get(webhook_id)
        except WebhookNotFound:
            raise ApiError(404, "webhook_not_found", "webhook not found") from None

    @router.post("", status_code=201, response_model=WebhookOut)
    def create_webhook(body: WebhookIn, response: Response) -> WebhookOut:
        """POST every new alert (of ``rule_ids``, or of all rules when empty) to ``url``.

        On a single server: best effort, in memory, registrations are lost when it restarts. With a
        config topic: kept, and every alert is sent at least once, with its ``match_id`` in the
        header ``Idempotency-Key``. Header values and the URL path are never returned.

        Deliveries are not signed. Over ``http://`` the alerts and the header values travel
        unencrypted, so the API logs a warning: use ``https://``."""
        try:
            definition = ctx.webhooks.define(
                body.url,
                headers=body.headers,
                rule_ids=body.rule_ids,
                description=body.description,
            )
            done = ctx.changes.run(lambda change: change.webhooks.add(definition), rules=False)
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
                "unencrypted, and anybody on the way can read or replay them. Use https",
                definition.id,
            )
        response.headers["Location"] = f"/v2/webhooks/{definition.id}"
        response.headers.update(position_headers(done))
        return ctx.webhooks.created(definition)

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

    return router

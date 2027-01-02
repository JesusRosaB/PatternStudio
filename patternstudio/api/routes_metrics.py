"""``GET /v2/metrics``: Prometheus text exposition (bearer token required like every route)."""

from __future__ import annotations

from fastapi import APIRouter
from fastapi.responses import PlainTextResponse

from patternstudio.api.context import ApiContext, log
from patternstudio.api.metrics import CONTENT_TYPE, sum_webhook_stats
from patternstudio.api.webhooks import WebhookRegistry


def build_metrics_router(ctx: ApiContext) -> APIRouter:
    router = APIRouter(prefix="/v2", tags=["ops"])

    @router.get(
        "/metrics",
        response_class=PlainTextResponse,
        responses={200: {"content": {"text/plain": {}}, "description": "Prometheus text format."}},
    )
    def metrics() -> PlainTextResponse:
        """Request counts and latency by route template, ingest, alerts, AI, rules, webhooks."""
        try:
            rules = ctx.store.deploy_status_counts()
        except Exception as exc:  # noqa: BLE001 - a broken store must not break the scrape
            log.error("metrics: rule counts unavailable: %s", type(exc).__name__)
            rules = None
        text = ctx.metrics.render(
            backend=ctx.backend.info() | (ctx.replica.info() if ctx.replica else {}),
            rules_by_status=rules,
            webhooks=sum_webhook_stats(
                stats for w in ctx.webhooks.list() if (stats := w.describe()["stats"]) is not None
            ),
            delivery=ctx.webhooks.delivery(),
            delivering=ctx.webhooks.delivering(),
            unsigned_webhooks=ctx.webhooks.unsigned(),
            webhooks_lost=ctx.webhooks.lost()
            if isinstance(ctx.webhooks, WebhookRegistry)
            else None,
            webhook_log_read_failures=ctx.webhooks.log_read_failures
            if isinstance(ctx.webhooks, WebhookRegistry)
            else None,
            sse=ctx.alert_streams.stats(),
        )
        return PlainTextResponse(text, media_type=CONTENT_TYPE)

    return router

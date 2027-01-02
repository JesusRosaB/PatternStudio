"""Prometheus metrics, request ids and the JSON access log of the ``/v2`` API.

**Cardinality.** Every label value comes from a fixed set: the route is the *template*
(``/v2/rules/{rule_id}``) or ``unmatched``, the method one of the standard ones or ``OTHER``,
the status a class (``2xx``...). Nothing the client sends (paths, ids, stream names, tokens,
query strings) ever becomes a label or a log field. A webhook is labelled with the id that the
server gave it; there are at most 20.

**Logs.** One JSON line per request on the logger ``patternstudio.api.access``: ``request_id``,
``method``, ``route``, ``status``, ``duration_ms``. No query strings, headers or bodies.

Gauges and backend counters (ingest, alerts, SSE, webhooks, rules by deploy status) are read at
scrape time from the objects that already own them, so the request path stays untouched. So are
``certificate_days_left{file=...}`` and ``certificate_unreadable{file=...}`` of the certificate
files of the connection to Kafka (:mod:`patternstudio.runtime.certificates`).
"""

from __future__ import annotations

import json
import logging
import re
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Mapping
from typing import TYPE_CHECKING, Any

from starlette.routing import compile_path
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from patternstudio.api.errors import error_body

if TYPE_CHECKING:
    from patternstudio.api.webhook_delivery import WebhookStats
    from patternstudio.runtime.certificates import CertificateWatch

log = logging.getLogger("patternstudio.api")
access_log = logging.getLogger("patternstudio.api.access")  # JSON lines only

CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"
UNMATCHED = "unmatched"
METHODS = frozenset({"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"})
BUCKETS: tuple[float, ...] = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)
AI_FAILURE_REASONS = ("provider_unavailable", "provider_error", "invalid")
DEPLOY_STATUSES = ("pending", "deployed", "failed")
WEBHOOK_OUTCOMES = (
    "sent",
    "dropped_overflow",
    "dropped_client_error",
    "dropped_failed",
    "dropped_blocked",
)
REQUEST_ID_HEADER = b"x-request-id"
_REQUEST_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")


def status_class(status: int) -> str:
    return f"{status // 100}xx" if 100 <= status <= 599 else "other"


def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _labels(**labels: str) -> str:
    if not labels:
        return ""
    return "{" + ",".join(f'{k}="{_escape(v)}"' for k, v in labels.items()) + "}"


class Metrics:
    """Thread-safe request and AI counters (the other series are read when scraped)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._requests: dict[tuple[str, str, str], int] = {}
        # route -> per-bucket counts (non-cumulative, last slot is +Inf), sum
        self._buckets: dict[str, list[int]] = {}
        self._sums: dict[str, float] = {}
        self._ai_attempts = 0
        # what the start check of a Kafka API found, None while it is not known
        self.topics_not_durable: int | None = None
        # the certificate files of the connection to Kafka, read at each scrape
        self.certificates: CertificateWatch | None = None
        self._ai_failures = dict.fromkeys(AI_FAILURE_REASONS, 0)

    def observe_request(self, route: str, method: str, status: int, seconds: float) -> None:
        method = method if method in METHODS else "OTHER"
        key = (route, method, status_class(status))
        slot = len(BUCKETS)
        for i, bound in enumerate(BUCKETS):
            if seconds <= bound:
                slot = i
                break
        with self._lock:
            self._requests[key] = self._requests.get(key, 0) + 1
            counts = self._buckets.setdefault(route, [0] * (len(BUCKETS) + 1))
            counts[slot] += 1
            self._sums[route] = self._sums.get(route, 0.0) + seconds

    def ai_attempts(self, n: int) -> None:
        with self._lock:
            self._ai_attempts += max(0, n)

    def ai_failure(self, reason: str) -> None:
        if reason not in self._ai_failures:
            raise ValueError("unknown AI failure reason")
        with self._lock:
            self._ai_failures[reason] += 1

    def render(
        self,
        *,
        backend: dict[str, Any],
        rules_by_status: dict[str, int] | None,
        webhooks: dict[str, int],
        sse: dict[str, int],
        delivery: Mapping[str, WebhookStats] | None = None,
        delivering: bool | None = None,
        unsigned_webhooks: int = 0,
        webhooks_lost: Mapping[str, int] | None = None,
        webhook_log_read_failures: int | None = None,
    ) -> str:
        with self._lock:
            requests = dict(self._requests)
            buckets = {r: list(c) for r, c in self._buckets.items()}
            sums = dict(self._sums)
            ai_attempts, ai_failures = self._ai_attempts, dict(self._ai_failures)
        out: list[str] = []

        def family(name: str, kind: str, help_: str) -> None:
            out.append(f"# HELP {name} {help_}")
            out.append(f"# TYPE {name} {kind}")

        family("patternstudio_http_requests_total", "counter", "HTTP requests handled.")
        for (route, method, klass), n in sorted(requests.items()):
            out.append(
                f"patternstudio_http_requests_total"
                f"{_labels(route=route, method=method, status=klass)} {n}"
            )
        name = "patternstudio_http_request_duration_seconds"
        family(name, "histogram", "Request duration by route template.")
        for route in sorted(buckets):
            running = 0
            for bound, n in zip(BUCKETS, buckets[route], strict=False):
                running += n
                out.append(f"{name}_bucket{_labels(route=route, le=repr(bound))} {running}")
            running += buckets[route][-1]
            out.append(f"{name}_bucket{_labels(route=route, le='+Inf')} {running}")
            out.append(f"{name}_sum{_labels(route=route)} {sums[route]:.6f}")
            out.append(f"{name}_count{_labels(route=route)} {running}")

        family("patternstudio_ingest_events_total", "counter", "Events by ingest outcome.")
        for outcome in ("accepted", "rejected"):
            out.append(
                f"patternstudio_ingest_events_total{_labels(outcome=outcome)} "
                f"{_number(backend.get(outcome))}"
            )
        family("patternstudio_alerts_emitted_total", "counter", "Alerts emitted by the backend.")
        out.append(f"patternstudio_alerts_emitted_total {_number(backend.get('alerts'))}")
        family(
            "patternstudio_sequence_runs_capped_total",
            "counter",
            "Sequences dropped at the event limit (embedded engine; the log names the rule).",
        )
        capped = _number((backend.get("engine") or {}).get("runs_capped"))
        out.append(f"patternstudio_sequence_runs_capped_total {capped}")
        overflows = backend.get("run_overflow_by_rule")
        if isinstance(overflows, dict):
            family(
                "patternstudio_run_overflow_total",
                "counter",
                "Sequences of a rule dropped because a step went over its max_run_events.",
            )
            for rule_id, n in sorted(overflows.items()):
                out.append(f"patternstudio_run_overflow_total{_labels(rule=rule_id)} {_number(n)}")
        shed = backend.get("state_keys_shed_by_rule")
        if isinstance(shed, dict):  # one server: the memory limit of the engine state (R30)
            family(
                "patternstudio_state_keys_shed_total",
                "counter",
                "Keys of a rule whose state was dropped to stay within the memory limit.",
            )
            for rule_id, n in sorted(shed.items()):
                out.append(
                    f"patternstudio_state_keys_shed_total{_labels(rule=rule_id)} {_number(n)}"
                )
            name = "patternstudio_state_shed_records_omitted_total"
            family(name, "counter", "Shed keys counted but not written to the alert log.")
            out.append(f"{name} {_number(backend.get('state_shed_records_omitted'))}")
        family("patternstudio_ai_generate_attempts_total", "counter", "Model attempts.")
        out.append(f"patternstudio_ai_generate_attempts_total {ai_attempts}")
        family("patternstudio_ai_generate_failures_total", "counter", "Failed generations.")
        for reason in AI_FAILURE_REASONS:
            out.append(
                f"patternstudio_ai_generate_failures_total{_labels(reason=reason)} "
                f"{ai_failures[reason]}"
            )
        family("patternstudio_rules", "gauge", "Stored rules by deploy status.")
        if rules_by_status is not None:  # unknown (the store failed) is no sample, not 0
            for status in DEPLOY_STATUSES:
                out.append(
                    f"patternstudio_rules{_labels(deploy_status=status)} "
                    f"{rules_by_status.get(status, 0)}"
                )
        position = backend.get("rules_position")
        if position is not None:
            family(
                "patternstudio_rules_position",
                "gauge",
                "Offset after the last rule change that Kafka confirmed; a worker with the same "
                "patternstudio_rule_feed_position has it.",
            )
            out.append(f"patternstudio_rules_position {_number(position)}")
        foreign = backend.get("foreign_rule_records")
        if foreign is not None:
            name = "patternstudio_config_foreign_rule_records_total"
            family(name, "counter", "Rule records that did not come through the config topic.")
            out.append(f"{name} {_number(foreign)}")
        for kind, about in (
            ("unknown", "Config records of a kind that this release does not know, skipped."),
            (
                "unreadable",
                "Config records that could not be read, skipped; the log names the offset.",
            ),
        ):
            count = backend.get(f"config_records_{kind}")
            if count is not None:
                name = f"patternstudio_config_records_{kind}_total"
                family(name, "counter", about)
                out.append(f"{name} {_number(count)}")
        if self.topics_not_durable is not None:
            family(
                "patternstudio_topics_not_durable",
                "gauge",
                "Topics that can stop or lose records if a broker is lost (at least).",
            )
            out.append(f"patternstudio_topics_not_durable {self.topics_not_durable}")
        if self.certificates is not None and self.certificates.paths:
            days, unreadable = self.certificates.gauges(), self.certificates.unreadable()
            name = "patternstudio_certificate_days_left"
            family(
                name, "gauge", "Days until the first certificate in the file ends (<0: expired)."
            )
            for path, left in days.items():
                out.append(f"{name}{_labels(file=path)} {left!r}")
            name = "patternstudio_certificate_unreadable"
            family(name, "gauge", "1: the certificate file cannot be read; the log says why.")
            for path in unreadable:
                out.append(f"{name}{_labels(file=path)} 1")
        readers = backend.get("config_readers")
        if readers is not None:
            family(
                "patternstudio_config_reader_up",
                "gauge",
                "0: what this instance knows of the topic may be old; see its log.",
            )
            for topic, up in readers.items():
                out.append(f"patternstudio_config_reader_up{_labels(topic=topic)} {int(up)}")
        family(
            "patternstudio_webhook_events",
            "gauge",
            "Alert deliveries of the registered webhooks (a deleted webhook leaves the sum).",
        )
        for outcome in WEBHOOK_OUTCOMES:
            out.append(
                f"patternstudio_webhook_events{_labels(outcome=outcome)} {webhooks.get(outcome, 0)}"
            )
        family("patternstudio_webhook_queue_depth", "gauge", "Alerts waiting to be sent.")
        out.append(f"patternstudio_webhook_queue_depth {webhooks.get('queue_depth', 0)}")
        name = "patternstudio_webhooks_unsigned"
        family(name, "gauge", "Webhooks whose deliveries are not signed (from 2.1, not rotated).")
        out.append(f"{name} {unsigned_webhooks}")
        if delivering is not None:
            name = "patternstudio_webhook_delivery_up"
            family(name, "gauge", "0: this instance delivers no webhooks; the log says why.")
            out.append(f"{name} {int(delivering)}")
        if delivery is not None:
            name = "patternstudio_webhook_oldest_undelivered_seconds"
            family(name, "gauge", "Age of the oldest alert that a webhook of this instance needs.")
            for webhook, stats in sorted(delivery.items()):
                age = f"{stats.oldest_undelivered_s:.0f}"
                out.append(f"{name}{_labels(webhook=webhook)} {age}")
            name = "patternstudio_webhook_dropped_total"
            family(name, "counter", "Alerts that the receiver refused or did not take in time.")
            for webhook, stats in sorted(delivery.items()):
                out.append(f"{name}{_labels(webhook=webhook)} {stats.dropped}")
            name = "patternstudio_webhook_lost_total"
            family(name, "counter", "Alerts that Kafka deleted before they were delivered.")
            for webhook, stats in sorted(delivery.items()):
                out.append(f"{name}{_labels(webhook=webhook)} {stats.lost}")
        if delivery is None and webhooks_lost is not None:
            name = "patternstudio_webhook_lost_total"
            family(name, "counter", "Alerts that the alert log deleted before they were delivered.")
            for webhook, lost in sorted(webhooks_lost.items()):
                out.append(f"{name}{_labels(webhook=webhook)} {lost}")
        if webhook_log_read_failures is not None:
            name = "patternstudio_webhook_log_read_failures_total"
            family(name, "counter", "Times the alerts that webhooks missed could not be read.")
            out.append(f"{name} {webhook_log_read_failures}")
        if backend.get("alert_log_pending") is not None:
            name = "patternstudio_alert_log_pending"
            family(name, "gauge", "Alerts waiting to be written to the alert log (one server).")
            out.append(f"{name} {_number(backend.get('alert_log_pending'))}")
            name = "patternstudio_alert_log_write_failures_total"
            family(name, "counter", "Batches the alert log refused; they are tried again.")
            out.append(f"{name} {_number(backend.get('alert_log_write_failures'))}")
        if backend.get("alert_repeats_dropped") is not None:
            # one server: the alert log; Kafka: the reader of the alerts topic (R24)
            name = "patternstudio_alert_repeats_dropped_total"
            family(name, "counter", "Alerts dropped because their match_id came before.")
            out.append(f"{name} {_number(backend.get('alert_repeats_dropped'))}")
        if backend.get("event_dedup_keys_shed") is not None:
            # one server: the events of a batch sent again with its Idempotency-Key (R25)
            name = "patternstudio_event_repeats_dropped_total"
            family(name, "counter", "Events dropped because their id came before.")
            out.append(f"{name} {_number(backend.get('event_repeats_dropped'))}")
            name = "patternstudio_event_dedup_keys_shed_total"
            family(name, "counter", "Keys of resent events forgotten because of the bound.")
            out.append(f"{name} {_number(backend.get('event_dedup_keys_shed'))}")
        family("patternstudio_sse_subscribers", "gauge", "Open alert streams.")
        out.append(f"patternstudio_sse_subscribers {sse.get('active', 0)}")
        family("patternstudio_sse_stalled_dropped_total", "counter", "Slow stream clients cut.")
        out.append(f"patternstudio_sse_stalled_dropped_total {sse.get('stalled_dropped', 0)}")
        return "\n".join(out) + "\n"


def _number(value: object) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) else 0


def sum_webhook_stats(stats: Iterable[dict[str, int]]) -> dict[str, int]:
    total: dict[str, int] = {}
    for s in stats:
        for key in (*WEBHOOK_OUTCOMES, "queue_depth"):
            total[key] = total.get(key, 0) + int(s.get(key, 0))
    return total


def request_id_from(scope: Scope) -> str:
    """The incoming ``X-Request-ID`` when it is ``[A-Za-z0-9_-]{1,64}``, else a fresh id."""
    for name, value in scope["headers"]:
        if name == REQUEST_ID_HEADER:
            candidate: str = bytes(value).decode("latin-1")
            if _REQUEST_ID.fullmatch(candidate):
                return candidate
            break
    return uuid.uuid4().hex


class RouteTemplates:
    """Maps a raw path to its template for requests rejected before routing (401, 413).

    The templates are the keys of the app's OpenAPI ``paths`` (read once, lazily); a literal
    template wins over a parameterised one (``/rules/validate`` over ``/rules/{rule_id}``).
    """

    def __init__(self, app: Any) -> None:
        self._app = app
        self._compiled: list[tuple[re.Pattern[str], str]] | None = None

    def find(self, path: str) -> str:
        if self._compiled is None:
            templates = sorted(self._app.openapi()["paths"], key=lambda t: (t.count("{"), t))
            self._compiled = [(compile_path(t)[0], t) for t in templates]
        for pattern, template in self._compiled:
            if pattern.match(path):
                return template
        return UNMATCHED


def route_template(templates: RouteTemplates, scope: Scope) -> str:
    """The matched route's path template, else ``unmatched`` (never the raw path)."""
    path = getattr(scope.get("route"), "path", None)
    if isinstance(path, str):
        return path
    raw = scope.get("path", "")
    return templates.find(raw) if isinstance(raw, str) else UNMATCHED


class ObservabilityMiddleware:
    """Outermost pure-ASGI layer: request id, metrics and the access log for every request.

    It also answers an exception that escaped the app with the 500 error body itself, so the
    response carries ``X-Request-ID`` like every other one.
    """

    def __init__(
        self,
        app: ASGIApp,
        *,
        metrics: Metrics,
        templates: RouteTemplates,
        clock: Callable[[], float] = time.perf_counter,
    ) -> None:
        self.app = app
        self.metrics = metrics
        self.templates = templates
        self.clock = clock

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        rid = request_id_from(scope)
        started = self.clock()
        status = 0
        began = False

        async def traced_send(message: Message) -> None:
            nonlocal status, began
            if message["type"] == "http.response.start":
                status, began = int(message["status"]), True
                headers = [(k, v) for k, v in message["headers"] if k.lower() != REQUEST_ID_HEADER]
                headers.append((REQUEST_ID_HEADER, rid.encode("ascii")))
                message = {**message, "headers": headers}
            await send(message)

        try:
            await self.app(scope, receive, traced_send)
        except Exception as exc:
            route = route_template(self.templates, scope)
            log.error("unhandled %s on %s %s", type(exc).__name__, _method(scope), route)
            if began:
                self._record(scope, rid, status or 500, started)
                raise
            body = json.dumps(error_body("internal_error", "internal server error")).encode()
            await traced_send(
                {
                    "type": "http.response.start",
                    "status": 500,
                    "headers": [
                        (b"content-type", b"application/json"),
                        (b"content-length", str(len(body)).encode()),
                    ],
                }
            )
            await traced_send({"type": "http.response.body", "body": body})
            status = 500
        self._record(scope, rid, status or 500, started)

    def _record(self, scope: Scope, rid: str, status: int, started: float) -> None:
        elapsed = max(0.0, self.clock() - started)
        route = route_template(self.templates, scope)
        method = _method(scope)
        self.metrics.observe_request(route, method, status, elapsed)
        access_log.info(
            json.dumps(
                {
                    "request_id": rid,
                    "method": method,
                    "route": route,
                    "status": status,
                    "duration_ms": round(elapsed * 1000, 3),
                },
                separators=(",", ":"),
            )
        )


def _method(scope: Scope) -> str:
    method = scope.get("method", "")
    return method if method in METHODS else "OTHER"

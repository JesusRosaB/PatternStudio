"""Shared state and helpers for the rule routes."""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Annotated, Any

from fastapi import Depends, Header, Request, Response

from patternstudio.api.backend import (
    Backend,
    BackendError,
    InvalidStreamName,
    PartitionKeyMismatch,
    Routes,
    RouteTopicCollides,
    RouteTopicMissing,
    SplitStreams,
)
from patternstudio.api.errors import ApiError
from patternstudio.api.metrics import Metrics
from patternstudio.api.safety import check_regex_safety
from patternstudio.api.schemas import cap_details, trunc
from patternstudio.api.settings import Settings
from patternstudio.api.sse import AlertStreams
from patternstudio.api.store import (
    RuleExists,
    RuleNotFound,
    RuleStore,
    StoreError,
    UnreadableRule,
    VersionNotFound,
)
from patternstudio.api.streams import StreamRegistry
from patternstudio.api.webhooks import Webhooks
from patternstudio.ir.models import Rule
from patternstudio.nl.provider import NLProvider

if TYPE_CHECKING:
    from patternstudio.api.changes import Changes, Done
    from patternstudio.api.replica import Replica

log = logging.getLogger("patternstudio.api")

CONFIG_POSITION = "PatternStudio-Config-Position"
"""In the answer of a change: how far an instance must have read the config topic to know it. Sent
by a client with a read: the position to wait for."""
RULES_POSITION = "PatternStudio-Rules-Position"
"""In the answer of ``DELETE /v2/rules/{rule_id}``, which has no body for ``rules_position``."""
STALE = "PatternStudio-Stale"
"""In the answer of a read: for how many seconds nobody has confirmed that the state is complete."""
POSITION_HEADERS = (CONFIG_POSITION, RULES_POSITION, STALE)
CATCH_UP_S = 2.0
MAX_POSITION = 2**63 - 1


@dataclass
class ApiContext:
    """``store``, ``streams`` and ``webhooks`` are for reading. The state is changed only by a
    function that is given to ``changes.run``."""

    settings: Settings
    store: RuleStore
    changes: Changes
    streams: StreamRegistry
    backend: Backend
    webhooks: Webhooks
    alert_streams: AlertStreams
    nl: NLProvider | None = None
    replica: Replica | None = None  # with the state in the config topic
    # (rule id, kind) -> count and last time of the incidents of a rule (P13); None: not known
    incident_counts: Callable[[str, str], tuple[int, int | None]] | None = None
    metrics: Metrics = field(default_factory=Metrics)


@contextmanager
def store_errors() -> Iterator[None]:
    """Map store exceptions to API errors; unreadable rows are 500 ``store_corrupt``, not 404, and
    a stored rule that only the checks of this release refuse is 409: the client can replace it."""
    try:
        yield
    except RuleNotFound:
        raise ApiError(404, "rule_not_found", "rule not found") from None
    except VersionNotFound:
        raise ApiError(404, "version_not_found", "rule version not found") from None
    except RuleExists:
        raise ApiError(409, "rule_exists", "rule id or name already exists") from None
    except StoreError as exc:
        if isinstance(exc, UnreadableRule) and exc.refused:
            raise ApiError(
                409,
                "stored_rule_invalid",
                "this release refuses the stored rule: replace, restore or delete it",
                {"reason": trunc(exc.reason)},
            ) from None
        log.error("rule store error: %s: %s", type(exc).__name__, exc)
        raise ApiError(500, "store_corrupt", "stored rule data could not be read") from None


def ensure_safe_regex(rule: Rule, settings: Settings) -> None:
    problems = check_regex_safety(rule, settings.max_event_string_len)
    if problems:
        raise ApiError(
            422, "unsafe_regex", "rule contains an unsafe regex", problem_details(problems)
        )


def ensure_runnable(ctx: ApiContext, rule: Rule) -> None:
    """409 when the backend can never run ``rule`` correctly."""
    try:
        ctx.backend.check_rule(rule)
    except PartitionKeyMismatch as exc:
        raise ApiError(
            409,
            "partition_key_mismatch",
            "partition_by must include every event key field of this deployment "
            "(and be empty when it has none)",
            {
                "event_key_fields": list(exc.event_key_fields),
                "partition_by": list(exc.partition_by),
            },
        ) from None
    except SplitStreams as exc:
        raise ApiError(
            409,
            "streams_not_joinable",
            "the workers match each topic, which is one stream, separately: publish these events "
            "to one stream and tell them apart by a field",
            {"streams": list(exc.streams)},
        ) from None
    except InvalidStreamName as exc:
        raise ApiError(
            409,
            "stream_name_invalid",
            "the rule reads a stream that no event can name: a stream name has 1 to 64 letters "
            "without accents, digits, '_', '.' or '-'",
            {"streams": list(exc.streams)},
        ) from None


def ensure_route_topic(ctx: ApiContext, rule: Rule) -> None:
    """Before a change that leaves ``rule`` enabled: make the topic of its route if it needs one
    that is missing (R28, P15). 503 ``route_topic_missing`` when this API may not make it."""
    backend = ctx.backend
    if not rule.enabled or not isinstance(backend, Routes):
        return
    try:
        backend.ensure_route_topic(rule)
    except RouteTopicCollides as exc:
        log.error("routed topic %r cannot be made: topic %r collides with it", exc.topic, exc.other)
        raise ApiError(
            503,
            "route_topic_missing",
            f"topic {exc.topic} of this route cannot be made: another topic differs only in '.' "
            "and '_'",
            {"topic": exc.topic, "collides_with": exc.other},
        ) from None
    except RouteTopicMissing as exc:
        log.error("routed topic %r is missing, and the API may not create it", exc.topic)
        raise ApiError(
            503,
            "route_topic_missing",
            f"topic {exc.topic} of this route is missing, and this API may not create it",
            {"topic": exc.topic},
        ) from None
    except BackendError as exc:
        log.error("the routed topic of rule %s could not be made: %s", rule.id, exc)
        raise ApiError(
            503,
            "backend_unavailable",
            "Kafka did not take the change; nothing was changed",
            headers={"Retry-After": "5"},
        ) from None


def ensure_alerts_readable(ctx: ApiContext) -> None:
    """503 while Kafka refuses the alerts: an empty list would look like "no alerts"."""
    if ctx.backend.info().get("alerts_refused"):
        raise ApiError(
            503,
            "alerts_unavailable",
            "the server has no permission to read the alerts in Kafka; its log says which one "
            "is missing",
            headers={"Retry-After": "5"},
        )


def alerts_not_read() -> ApiError:
    """For the same reason: a list of alerts would be empty although there are some."""
    return ApiError(
        503,
        "alerts_unavailable",
        "the server has not read the alerts in Kafka yet",
        headers={"Retry-After": "5"},
    )


def problem_details(problems: list[str]) -> list[dict[str, str]]:
    out = []
    for p in problems:
        path, _, message = p.partition(": ")
        out.append({"path": path, "message": message})
    return cap_details(out)


def position_headers(done: Done[Any]) -> dict[str, str]:
    """The headers of the answer of a change; none on a single server."""
    found = {CONFIG_POSITION: done.config_position, RULES_POSITION: done.rules_position}
    return {name: str(value) for name, value in found.items() if value is not None}


def config_read(ctx: ApiContext) -> Any:
    """The dependency of a read of rules, streams or webhooks (design 6.4). With a config topic it
    waits, without a thread, up to ``CATCH_UP_S`` for the position that the client sent, then
    answers 503 ``not_caught_up``; and it marks the answer of an instance that cannot confirm its
    state with :data:`STALE`. On a single server a position is checked, and not waited for."""
    from patternstudio.api.replica import CONFIRMED_S  # it imports this module

    async def wait(
        request: Request,
        response: Response,
        position: Annotated[
            int | None,
            Header(
                alias=CONFIG_POSITION,
                ge=0,
                le=MAX_POSITION,
                description="The highest position that the client got in an answer of a change: "
                "the answer includes that change.",
            ),
        ] = None,
    ) -> None:
        replica = ctx.replica
        if replica is None:
            return
        age = replica.confirmed_age_s()
        if age > CONFIRMED_S:
            stale = str(int(min(age, MAX_POSITION)))
            response.headers[STALE] = stale
            request.state.stale = stale  # for an error answer, see stale_headers
        if position is not None and not await replica.caught_up(position, CATCH_UP_S):
            raise ApiError(
                503,
                "not_caught_up",
                "this instance has not read the newest changes yet: ask again, or ask another one",
                headers={"Retry-After": "1"},
            )

    return Depends(wait)


def stale_headers(request: Request) -> dict[str, str]:
    """:data:`STALE` for an error answer of a read that :func:`config_read` found stale: a 404 of
    such an instance may be wrong as well."""
    stale = getattr(request.state, "stale", None)
    return {} if stale is None else {STALE: stale}

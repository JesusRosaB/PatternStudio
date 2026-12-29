"""Shared state and helpers for the rule routes."""

from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from patternstudio.api.backend import (
    Backend,
    InvalidStreamName,
    PartitionKeyMismatch,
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
    from patternstudio.api.changes import Changes
    from patternstudio.api.replica import Replica

log = logging.getLogger("patternstudio.api")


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

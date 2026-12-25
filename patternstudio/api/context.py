"""Shared state and helpers for the rule routes."""

from __future__ import annotations

import logging
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field

from patternstudio.api.backend import Backend, PartitionKeyMismatch, SplitStreams
from patternstudio.api.deploy import Deployer, DeployError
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
    StoredRule,
    StoreError,
    UnreadableRule,
    VersionNotFound,
)
from patternstudio.api.streams import StreamRegistry
from patternstudio.api.webhooks import WebhookRegistry
from patternstudio.ir.models import Rule
from patternstudio.nl.provider import NLProvider

log = logging.getLogger("patternstudio.api")
MAX_DEPLOY_ERROR = 500


@dataclass
class ApiContext:
    settings: Settings
    store: RuleStore
    deployer: Deployer
    streams: StreamRegistry
    backend: Backend
    webhooks: WebhookRegistry
    alert_streams: AlertStreams
    nl: NLProvider | None = None
    metrics: Metrics = field(default_factory=Metrics)
    # one lock across store write + deployer call + mark_deploy for every rule mutation, so the
    # runtime always ends in the state of the last store write (and the rule limit holds).
    write_lock: threading.RLock = field(default_factory=threading.RLock)

    @contextmanager
    def exclusive(self, *, wait_forever: bool = False) -> Iterator[None]:
        """Hold the write lock. A change that waits for a broker that is down holds it for seconds:
        others give up after ``rule_lock_timeout_s`` (503), so that they cannot use up the threads
        that serve every other request."""
        timeout = -1.0 if wait_forever else self.settings.rule_lock_timeout_s
        if not self.write_lock.acquire(timeout=timeout):
            raise ApiError(
                503,
                "rules_busy",
                "another rule change is taking too long; nothing was changed",
                headers={"Retry-After": "5"},
            )
        try:
            yield
        finally:
            self.write_lock.release()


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


def problem_details(problems: list[str]) -> list[dict[str, str]]:
    out = []
    for p in problems:
        path, _, message = p.partition(": ")
        out.append({"path": path, "message": message})
    return cap_details(out)


def remove_deleted(ctx: ApiContext, rule_id: str) -> None:
    """Remove a rule the store no longer has from the runtime; raises what the deployer raises,
    and then the removal stays pending in the store."""
    ctx.deployer.remove(rule_id)
    try:
        ctx.store.clear_removal(rule_id)
    except Exception as exc:  # noqa: BLE001 - harmless: the removal is just repeated later
        log.error("clear_removal failed: %s", type(exc).__name__)


def deploy(ctx: ApiContext, stored: StoredRule) -> StoredRule:
    """Push ``stored`` to the runtime and record the outcome; 502 when it fails.

    ``deploy_status`` compares the runtime with the *stored* rule. ``failed`` means the runtime
    did not confirm the stored version, not that nothing runs: after a failed create usually
    nothing does, after a failed replace or restore the previous version keeps running, and after
    a failed disable the rule keeps firing. When a networked backend timed out the change may
    still have been taken. Repeating the write, or restarting the API, deploys it again.
    """
    rule_id = stored.rule.id
    try:
        if stored.rule.enabled:
            ctx.deployer.apply(stored)
        else:
            ctx.deployer.remove(rule_id)
    except DeployError as exc:
        error = str(exc)[:MAX_DEPLOY_ERROR]
    except Exception as exc:  # noqa: BLE001 - any deployer failure must not 500 a saved rule
        log.error("deployer raised %s for rule %s", type(exc).__name__, rule_id)
        error = "deployer raised an unexpected error"
    else:
        try:
            ctx.store.mark_deploy(rule_id, "deployed", None, expected_generation=stored.generation)
        except StoreError as exc:
            log.error("mark_deploy failed: %s", type(exc).__name__)
        with store_errors():
            return ctx.store.get(rule_id)
    try:
        ctx.store.mark_deploy(rule_id, "failed", error, expected_generation=stored.generation)
    except StoreError as exc:
        log.error("mark_deploy failed: %s", type(exc).__name__)
    raise ApiError(
        502,
        "deploy_failed",
        "the rule was saved but deploying it to the runtime failed",
        {"rule_id": rule_id, "saved": True, "version": stored.version},
    )

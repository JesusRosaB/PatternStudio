"""Startup re-publication: the runtime is brought back to the state of the rule store."""

from __future__ import annotations

from patternstudio.api.changes import MAX_DEPLOY_ERROR, Change
from patternstudio.api.context import ApiContext, log
from patternstudio.api.errors import ApiError
from patternstudio.api.store import StoreError, UnreadableRule

PAGE = 200


def republish_rules(ctx: ApiContext) -> None:
    """Deploy every enabled stored rule and record the outcome; never raises. With the Kafka backend
    each one is written again as ``ir_version`` 3, signed if the API has a rules signing key (R19):
    so the first start of 3.0 replaces the unsigned records of 2.1.

    First it repeats the removals of deleted rules that the runtime did not confirm.

    A disabled rule is only touched when its last deploy did not succeed (the runtime may
    still hold it): it is removed again. Runs under the rule write lock. Rules are read one by
    one, so an unreadable row is marked failed without hiding the rows after it.
    """
    ctx.changes.run(_republish_all, wait_forever=True)


def _republish_all(change: Change) -> None:
    _retry_removals(change)
    after: str | None = None
    try:
        while ids := change.rules.ids(after=after, limit=PAGE):
            for rule_id in ids:
                _republish(change, rule_id)
            after = ids[-1]
    except Exception as exc:  # noqa: BLE001 - e.g. sqlite errors: serve what was loaded
        log.error("startup: reading the rule store failed: %s", type(exc).__name__)


def _retry_removals(change: Change) -> None:
    try:
        pending = change.rules.pending_removals()
    except Exception as exc:  # noqa: BLE001
        log.error("startup: reading the pending removals failed: %s", type(exc).__name__)
        return
    for rule_id in pending:
        try:
            change.unpublish(rule_id)
        except Exception as exc:  # noqa: BLE001 - stays pending
            log.error("startup: deleted rule %s not removed: %s", rule_id, type(exc).__name__)


def _republish(change: Change, rule_id: str) -> None:
    try:
        _deploy_stored(change, rule_id)
    except Exception as exc:  # noqa: BLE001 - one rule must not keep the others from loading
        log.error("startup: rule %s failed: %s", rule_id, type(exc).__name__)


def _deploy_stored(change: Change, rule_id: str) -> None:
    try:
        stored = change.rules.get(rule_id)
        if stored.rule.enabled or stored.deploy_status != "deployed":
            change.publish(stored)  # marks the outcome with expected_generation
    except ApiError as exc:
        log.error("startup: rule %s was not deployed: %s", rule_id, exc.code)
    except StoreError as exc:
        why = exc.reason if isinstance(exc, UnreadableRule) else type(exc).__name__
        log.error("startup: rule %s could not be read: %s", rule_id, why)
        error = f"the stored rule could not be read: {why}"[:MAX_DEPLOY_ERROR]
        change.rules.mark_deploy(rule_id, "failed", error)

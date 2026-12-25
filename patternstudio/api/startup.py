"""Startup re-publication: the runtime is brought back to the state of the rule store."""

from __future__ import annotations

from patternstudio.api.context import MAX_DEPLOY_ERROR, ApiContext, deploy, log, remove_deleted
from patternstudio.api.errors import ApiError
from patternstudio.api.store import StoreError, UnreadableRule

PAGE = 200


def republish_rules(ctx: ApiContext) -> None:
    """Deploy every enabled stored rule and record the outcome; never raises.

    First it repeats the removals of deleted rules that the runtime did not confirm.

    A disabled rule is only touched when its last deploy did not succeed (the runtime may
    still hold it): it is removed again. Runs under the rule write lock. Rules are read one by
    one, so an unreadable row is marked failed without hiding the rows after it.
    """
    with ctx.exclusive(wait_forever=True):
        _retry_removals(ctx)
        after: str | None = None
        try:
            while ids := ctx.store.ids(after=after, limit=PAGE):
                for rule_id in ids:
                    _republish(ctx, rule_id)
                after = ids[-1]
        except Exception as exc:  # noqa: BLE001 - e.g. sqlite errors: serve what was loaded
            log.error("startup: reading the rule store failed: %s", type(exc).__name__)


def _retry_removals(ctx: ApiContext) -> None:
    try:
        pending = ctx.store.pending_removals()
    except Exception as exc:  # noqa: BLE001
        log.error("startup: reading the pending removals failed: %s", type(exc).__name__)
        return
    for rule_id in pending:
        try:
            remove_deleted(ctx, rule_id)
        except Exception as exc:  # noqa: BLE001 - stays pending
            log.error("startup: deleted rule %s not removed: %s", rule_id, type(exc).__name__)


def _republish(ctx: ApiContext, rule_id: str) -> None:
    try:
        _deploy_stored(ctx, rule_id)
    except Exception as exc:  # noqa: BLE001 - one rule must not keep the others from loading
        log.error("startup: rule %s failed: %s", rule_id, type(exc).__name__)


def _deploy_stored(ctx: ApiContext, rule_id: str) -> None:
    try:
        stored = ctx.store.get(rule_id)
        if stored.rule.enabled or stored.deploy_status != "deployed":
            deploy(ctx, stored)  # marks the outcome with expected_generation
    except ApiError as exc:
        log.error("startup: rule %s was not deployed: %s", rule_id, exc.code)
    except StoreError as exc:
        why = exc.reason if isinstance(exc, UnreadableRule) else type(exc).__name__
        log.error("startup: rule %s could not be read: %s", rule_id, why)
        error = f"the stored rule could not be read: {why}"[:MAX_DEPLOY_ERROR]
        ctx.store.mark_deploy(rule_id, "failed", error)

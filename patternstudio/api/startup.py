"""Startup re-publication: the runtime is brought back to the state of the rule store."""

from __future__ import annotations

from patternstudio.api.context import ApiContext, deploy, log
from patternstudio.api.errors import ApiError
from patternstudio.api.store import StoreError

PAGE = 200


def republish_rules(ctx: ApiContext) -> None:
    """Deploy every enabled stored rule and record the outcome; never raises.

    A disabled rule is only touched when its last deploy did not succeed (the runtime may
    still hold it): it is removed again. Runs under the rule write lock. Rules are read one by
    one, so an unreadable row is marked failed without hiding the rows after it.
    """
    with ctx.exclusive():
        after: str | None = None
        try:
            while ids := ctx.store.ids(after=after, limit=PAGE):
                for rule_id in ids:
                    _republish(ctx, rule_id)
                after = ids[-1]
        except Exception as exc:  # noqa: BLE001 - e.g. sqlite errors: serve what was loaded
            log.error("startup: reading the rule store failed: %s", type(exc).__name__)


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
        log.error("startup: rule %s could not be read: %s", rule_id, type(exc).__name__)
        ctx.store.mark_deploy(rule_id, "failed", "the stored rule could not be read")

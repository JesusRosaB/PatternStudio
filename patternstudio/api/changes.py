"""Changes of rules, streams and webhooks, written as functions.

A route gives a function to ``ctx.changes.run`` and gets back what the function returned. The
function, called ``work`` below, receives a :class:`Change` and decides against the state that it
finds there: limits, unique ids, expected versions.

**``work`` may run several times.** With the state in Kafka another instance can take over in the
middle of a change; the answer of ``work`` is then thrown away, also if it was an error, and it
runs again on the newer state. So it reads and changes the state only through its ``Change``, and
has no other effect. What is slow and does not depend on the state (DNS, the worst case of the
regular expressions of a new rule) is done before.

:class:`LocalChanges` is the state of one process: ``work`` runs once, and each step takes effect
at once. An error does not undo the steps before it: a rule whose deployment failed stays saved.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol

from patternstudio.api.config_records import WebhookDefinition
from patternstudio.api.context import store_errors
from patternstudio.api.deploy import Deployer, DeployError
from patternstudio.api.errors import ApiError
from patternstudio.api.store import RuleStore, StoredRule, StoreError
from patternstudio.api.streams import StreamRegistry
from patternstudio.api.webhooks import WebhookRegistry

log = logging.getLogger("patternstudio.api")
MAX_DEPLOY_ERROR = 500


class WebhookStore(Protocol):
    def add(self, definition: WebhookDefinition) -> None:
        """Raises ``WebhookLimit``, and ``ValueError`` (safe to show) for a header that cannot be
        sent."""
        ...

    def remove(self, webhook_id: str) -> None:
        """Raises ``WebhookNotFound``."""
        ...

    def rotate(self, webhook_id: str, secret: str, now_ms: int) -> WebhookDefinition:
        """Give the webhook ``secret`` (:meth:`WebhookDefinition.rotated`); the new definition.
        Raises ``WebhookNotFound``."""
        ...


class Change(Protocol):
    """The state that ``work`` sees and changes; not to be used after ``work`` has returned."""

    @property
    def rules(self) -> RuleStore: ...
    @property
    def streams(self) -> StreamRegistry: ...
    @property
    def webhooks(self) -> WebhookStore: ...

    def publish(self, stored: StoredRule) -> StoredRule:
        """Bring ``stored`` to the runtime. Returns the rule with the outcome."""
        ...

    def unpublish(self, rule_id: str) -> None:
        """Take a rule that was deleted from the store out of the runtime."""
        ...

    def routed(self, rule_id: str) -> bool:
        """Whether the rule, as this change leaves it, is copied by the routers (R28): only with the
        state in the config topic."""
        ...


@dataclass(frozen=True)
class Done[T]:
    """What ``work`` returned. The positions are those of the change in the config topic and in the
    rules topic; ``None`` where there is no such topic or nothing was written to it."""

    value: T
    config_position: int | None = None
    rules_position: int | None = None


class Changes(Protocol):
    def run[T](
        self, work: Callable[[Change], T], *, wait_forever: bool = False, rules: bool = True
    ) -> Done[T]:
        """Make one change; errors of ``work`` are raised here.

        ``wait_forever``: do not give up while other changes are running (for the start).
        ``rules=False`` promises that ``work`` does not use the rules, so that it need not wait for
        a rule change."""
        ...


class LocalChanges:
    """One lock across store write, deployer call and ``mark_deploy`` of every rule change, so the
    runtime always ends in the state of the last store write (and the rule limit holds). The
    registries of streams and webhooks have locks of their own."""

    def __init__(
        self,
        store: RuleStore,
        deployer: Deployer,
        streams: StreamRegistry,
        webhooks: WebhookRegistry,
        *,
        timeout_s: float,
    ) -> None:
        self._timeout_s = timeout_s
        self._lock = threading.RLock()
        hooks = _LocalWebhooks(webhooks)
        self._with_rules = _LocalChange(store, deployer, streams, hooks)
        self._without_rules = _LocalChange(None, deployer, streams, hooks)

    def run[T](
        self, work: Callable[[Change], T], *, wait_forever: bool = False, rules: bool = True
    ) -> Done[T]:
        """A change that waits for a broker that is down holds the lock for seconds: others give up
        after ``timeout_s`` (503), so that they cannot use up the threads that serve every other
        request."""
        if not rules:
            return Done(work(self._without_rules))
        if not self._lock.acquire(timeout=-1.0 if wait_forever else self._timeout_s):
            raise ApiError(
                503,
                "rules_busy",
                "another rule change is taking too long; nothing was changed",
                headers={"Retry-After": "5"},
            )
        try:
            return Done(work(self._with_rules))
        finally:
            self._lock.release()


class _LocalWebhooks:
    def __init__(self, registry: WebhookRegistry) -> None:
        self._registry = registry

    def add(self, definition: WebhookDefinition) -> None:
        self._registry.register(definition)

    def remove(self, webhook_id: str) -> None:
        self._registry.remove(webhook_id)

    def rotate(self, webhook_id: str, secret: str, now_ms: int) -> WebhookDefinition:
        return self._registry.rotate(webhook_id, secret, now_ms)


class _LocalChange:
    def __init__(
        self,
        store: RuleStore | None,
        deployer: Deployer,
        streams: StreamRegistry,
        webhooks: WebhookStore,
    ) -> None:
        self._store = store
        self._deployer = deployer
        self.streams = streams
        self.webhooks = webhooks

    @property
    def rules(self) -> RuleStore:
        if self._store is None:
            raise RuntimeError("a change with rules=False must not use the rules")
        return self._store

    def routed(self, rule_id: str) -> bool:
        """Never: routes are kept in the config topic."""
        return False

    def unpublish(self, rule_id: str) -> None:
        """Raises what the deployer raises, and then the removal stays pending in the store."""
        store = self.rules
        self._deployer.remove(rule_id)
        try:
            store.clear_removal(rule_id)
        except Exception as exc:  # noqa: BLE001 - harmless: the removal is just repeated later
            log.error("clear_removal failed: %s", type(exc).__name__)

    def publish(self, stored: StoredRule) -> StoredRule:
        """Push ``stored`` to the runtime and record the outcome; 502 when it fails.

        ``deploy_status`` compares the runtime with the *stored* rule. ``failed`` means the runtime
        did not confirm the stored version, not that nothing runs: after a failed create usually
        nothing does, after a failed replace or restore the previous version keeps running, and
        after a failed disable the rule keeps firing. When a networked backend timed out the change
        may still have been taken. Repeating the write, or restarting the API, deploys it again.
        """
        store = self.rules
        rule_id = stored.rule.id
        try:
            if stored.rule.enabled:
                self._deployer.apply(stored)
            else:
                self._deployer.remove(rule_id)
        except DeployError as exc:
            error = str(exc)[:MAX_DEPLOY_ERROR]
        except Exception as exc:  # noqa: BLE001 - any deployer failure must not 500 a saved rule
            log.error("deployer raised %s for rule %s", type(exc).__name__, rule_id)
            error = "deployer raised an unexpected error"
        else:
            try:
                store.mark_deploy(rule_id, "deployed", None, expected_generation=stored.generation)
            except StoreError as exc:
                log.error("mark_deploy failed: %s", type(exc).__name__)
            with store_errors():
                return store.get(rule_id)
        try:
            store.mark_deploy(rule_id, "failed", error, expected_generation=stored.generation)
        except StoreError as exc:
            log.error("mark_deploy failed: %s", type(exc).__name__)
        raise ApiError(
            502,
            "deploy_failed",
            "the rule was saved but deploying it to the runtime failed",
            {"rule_id": rule_id, "saved": True, "version": stored.version},
        )

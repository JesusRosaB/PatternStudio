"""Deploy hook between the rule store and the runtime backend."""

from __future__ import annotations

from typing import Protocol

from patternstudio.api.store import StoredRule


class DeployError(Exception):
    """The runtime could not apply or remove a rule."""


class Deployer(Protocol):
    def apply(self, stored: StoredRule) -> None: ...
    def remove(self, rule_id: str) -> None: ...


class NullDeployer:
    """Stores rules without pushing them anywhere (``create_app(deployer=NullDeployer())``)."""

    def apply(self, stored: StoredRule) -> None:
        del stored

    def remove(self, rule_id: str) -> None:
        del rule_id

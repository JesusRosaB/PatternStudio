"""API instances that keep their state in one config topic, over the fake log."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

from patternstudio.api.changes import Change
from patternstudio.api.config_reader import ConfigFollower
from patternstudio.api.config_records import FORMAT, ConfigState, Meta
from patternstudio.api.config_repair import RulesFollower, RulesTopic
from patternstudio.api.config_store import (
    KafkaChanges,
    KafkaRuleStore,
    KafkaStreamRegistry,
    KafkaWebhookStore,
)
from patternstudio.api.config_writer import ConfigWriter
from patternstudio.api.replica import Replica
from patternstudio.api.secret_box import SecretBox, key_id
from patternstudio.runtime.rule_signing import RuleSigner

from .fake_log import BOOTSTRAP, FakeLog

CONFIG, RULES = "cfg", "rules"
KEY = bytes(range(32))  # a dummy key of the tests
BOX = SecretBox(KEY)
META = Meta(FORMAT, ("k",), "ev", RULES, "default", False, None, secret_key_id=key_id(KEY))


def key_file(folder: Path, key: bytes = KEY) -> str:
    """The path of a new key file with ``key`` in ``folder``, for PATTERNSTUDIO_API_SECRET_KEY_FILE."""
    path = folder / f"secret-{key[:4].hex()}.key"
    path.write_bytes(key)
    return str(path)


def follower_options(log: FakeLog) -> dict[str, Any]:
    return {
        "look": log.probe(),
        "read_config": log.read_config,
        "describe": log.describe,
        "consumer_factory": log.consumer,
        "timeout_s": 2.0,
        "grace_s": 0.2,
        "poll_s": 0.02,
        "retry_s": 0.02,
        "fail_after_s": 0.0,
        "check_every_s": 0.02,
    }


def rules_follower(log: FakeLog, **kw: Any) -> RulesFollower:
    return RulesFollower(BOOTSTRAP, RULES, RulesTopic(), **(follower_options(log) | kw))


def replica(
    log: FakeLog,
    expected: Meta = META,
    *,
    monotonic: Callable[[], float] | None = None,
    box: SecretBox | None = BOX,
    signer: RuleSigner | None = None,
    **kw: Any,
) -> Replica:
    """One instance, not started. ``monotonic`` is the clock of its config reader; ``box`` holds
    its secret keys, ``signer`` the key of the rules."""
    options = {"max_versions": 100, "timeout_s": 5.0, "load_timeout_s": 3.0, "tend_every_s": 0.01}
    clock = {} if monotonic is None else {"monotonic": monotonic, "look": log.probe(monotonic)}
    reader = ConfigFollower(BOOTSTRAP, CONFIG, ConfigState(box), **(follower_options(log) | clock))
    writer = ConfigWriter(
        *(BOOTSTRAP, CONFIG, RULES, reader), producer_factory=log.producer, signer=signer
    )
    return Replica(reader, rules_follower(log), writer, expected, **(options | kw))


class Instance:
    def __init__(
        self,
        log: FakeLog,
        *,
        clock: Callable[[], int] | None = None,
        max_versions: int = 100,
        timeout_s: float = 60.0,
        box: SecretBox | None = BOX,
        signer: RuleSigner | None = None,
    ) -> None:
        self.state = ConfigState(box)
        self.reader = ConfigFollower(
            *(BOOTSTRAP, CONFIG, self.state),
            **follower_options(log),
        )
        self.writer = ConfigWriter(
            *(BOOTSTRAP, CONFIG, RULES, self.reader), producer_factory=log.producer, signer=signer
        )
        more = {} if clock is None else {"clock": clock}
        self.changes = KafkaChanges(
            self.writer, self.reader, max_versions=max_versions, timeout_s=timeout_s, **more
        )
        self.rules = KafkaRuleStore(self.reader)
        self.streams = KafkaStreamRegistry(self.reader)
        self.webhooks = KafkaWebhookStore(self.reader)
        self.reader.start()
        assert self.reader.wait_loaded(20)

    def do(self, work: Callable[[Change], Any]) -> Any:
        """One change; its value."""
        return self.changes.run(work).value


class Cluster:
    def __init__(self) -> None:
        self.log = FakeLog()
        self.log.create(CONFIG)
        self.log.create(RULES)
        self.instances: list[Instance] = []

    def instance(self, **kw: Any) -> Instance:
        self.instances.append(Instance(self.log, **kw))
        return self.instances[-1]

    def close(self) -> None:
        self.log.release_all()
        for instance in self.instances:
            instance.writer.close()
            instance.reader.stop()


class OneByOne:
    """A ``RuleStore`` for the tests of the stores: each changing call is a change of its own."""

    def __init__(self, instance: Instance) -> None:
        self._instance = instance

    def __getattr__(self, name: str) -> Any:
        if name not in ("create", "replace", "set_enabled", "delete", "mark_deploy"):
            return getattr(self._instance.rules, name)
        return lambda *args, **kw: self._instance.do(
            lambda change: getattr(change.rules, name)(*args, **kw)
        )

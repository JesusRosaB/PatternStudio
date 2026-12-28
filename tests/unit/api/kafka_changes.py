"""API instances that keep their state in one config topic, over the fake log."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from patternstudio.api.changes import Change
from patternstudio.api.config_reader import ConfigFollower
from patternstudio.api.config_records import ConfigState
from patternstudio.api.config_store import (
    KafkaChanges,
    KafkaRuleStore,
    KafkaStreamRegistry,
    KafkaWebhookStore,
)
from patternstudio.api.config_writer import ConfigWriter

from .fake_log import BOOTSTRAP, FakeLog

CONFIG, RULES = "cfg", "rules"


class Instance:
    def __init__(
        self,
        log: FakeLog,
        *,
        clock: Callable[[], int] | None = None,
        max_versions: int = 100,
        timeout_s: float = 60.0,
    ) -> None:
        self.state = ConfigState()
        self.reader = ConfigFollower(
            *(BOOTSTRAP, CONFIG, self.state),
            look=log.probe(),
            read_config=log.read_config,
            consumer_factory=log.consumer,
            timeout_s=2.0,
            grace_s=0.2,
            poll_s=0.02,
            retry_s=0.02,
            fail_after_s=0.0,
            check_every_s=0.02,
        )
        self.writer = ConfigWriter(
            BOOTSTRAP, CONFIG, RULES, self.reader, producer_factory=log.producer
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

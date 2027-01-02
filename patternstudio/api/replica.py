"""One instance of a replicated API: its place among the others, from start to stop.

:class:`Replica` puts together what an instance needs to keep rules, streams and webhooks in the
config topic: the readers of the config topic and of the rules topic, the writer, and the stores
that the routes use.

**Start.** An instance serves nothing before it has read all there is, has found that its settings
are those of the others (``["meta"]``), and has repaired the rules topic
(:mod:`patternstudio.api.config_repair`). If that does not work, :meth:`Replica.start` raises, after
at most a few minutes, and the log says why. :meth:`Replica.cancel` ends a start that waits.

**While it runs** a thread looks for records in the rules topic that did not come through the config
topic, and lets the idle producer report what it has to say. It also says once if another instance
has made the events topic a shared one: this instance goes on, but cannot start again without that
option. If the reader stops for good, because
the topic was made again or holds a newer format, the instance goes on answering from what it knows
and refuses every change.

**Unconfirmed.** While nobody has confirmed for ``CONFIRMED_S`` that the state holds everything
(a broker that is cut off, say), the instance is not ready, refuses every change with 503
``not_ready``, and marks its answers to reads as stale (design 6.4). The same holds while the reader
of the rules topic has a problem, or the writer found that the rules topic is another one: a rules
topic that was deleted, or deleted and created again, does not hold the rules that the config topic
names, and a change must not add to it. The log says what to do, at most once a minute.

**Import.** With ``import_from`` the start imports that database first
(:mod:`patternstudio.api.config_transfer`). An instance that finds an import of another one that has
begun and not ended is not ready (:meth:`Replica.confirmed_age_s` is infinite) and repairs nothing,
until the mark of the end is there; it compares and repairs then. The same holds for an import that
begins while the instance compares: ``settle_meta`` and the repair look at the mark inside their
transactions. ``import_allow_removals``: live rules of the rules topic that the file does not hold
are taken away, instead of refusing the import.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import threading
import time
from collections.abc import Callable, Collection, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

from patternstudio.api.backend import AlertFeed
from patternstudio.api.changes import Change, Changes, Done
from patternstudio.api.config_reader import ConfigFollower
from patternstudio.api.config_records import FORMAT, ConfigState, Meta, WebhookDefinition
from patternstudio.api.config_repair import (
    ForeignRules,
    ImportPending,
    LookAgain,
    RulesFollower,
    RulesTopic,
    SettingRefused,
    StartRefused,
    check_settings,
    repair,
    settle_meta,
)
from patternstudio.api.config_store import (
    KafkaChanges,
    KafkaRuleStore,
    KafkaStreamRegistry,
    KafkaWebhookStore,
)
from patternstudio.api.config_transfer import import_db
from patternstudio.api.config_writer import (
    ConfigWriter,
    OutcomeUnknown,
    RecordTooLarge,
    RulesBusy,
    WriterUnavailable,
)
from patternstudio.api.errors import ApiError
from patternstudio.api.secret_box import SecretBox, key_id
from patternstudio.api.webhooks import DRAIN_S, WebhookOut, WebhookRegistry, describe
from patternstudio.runtime import tier_guard
from patternstudio.runtime.contracts import SourceError
from patternstudio.runtime.kafka import UNCONFIRMED_S, _confluent
from patternstudio.runtime.kafka_config import connection_options, principal
from patternstudio.runtime.kafka_logs import client_logger

if TYPE_CHECKING:
    from patternstudio.api.webhook_delivery import WebhookDelivery, WebhookStats
    from patternstudio.runtime.rule_signing import RuleSigner

log = logging.getLogger("patternstudio.api")

__all__ = ["ConfirmedChanges", "Replica", "StartStopped", "StoredWebhooks", "connect"]

LOAD_TIMEOUT_S = 60.0
TEND_EVERY_S = 1.0
CHECK_EVERY = 5  # rounds of the thread between two looks for foreign records
STOP_TIMEOUT_S = 5.0
SAY_EVERY_S = 60.0  # the longest silence about the same cause of not being ready
LOOKS = 5  # at both topics, while other instances change rules
CONFIRMED_S = UNCONFIRMED_S
"""An instance whose state was not confirmed for longer is not ready, and makes no changes."""
CATCH_UP_POLL_S = 0.01

Allowed = Callable[[str], Collection[str] | None]
"""Topic to the operations that this user may do with it; ``None`` if that is not known."""
OlderMembers = Callable[[], list[str]]
"""``group: client id`` of the members of another major version in the webhooks group and the
workers' group (:func:`patternstudio.runtime.tier_guard.older_members`)."""

_SAFE_TO_SHOW = (
    StartRefused, SourceError, RulesBusy, OutcomeUnknown, WriterUnavailable, RecordTooLarge,
)  # fmt: skip


class StartStopped(Exception):
    """:meth:`Replica.cancel` came before the start was complete."""


class Replica:
    """See the module doc. ``expected`` are the settings of this instance. For one start."""

    def __init__(
        self,
        reader: ConfigFollower,
        rules_reader: RulesFollower,
        writer: ConfigWriter,
        expected: Meta,
        *,
        max_versions: int,
        timeout_s: float,
        allowed: Allowed | None = None,
        principal: str = "the user of the API",
        load_timeout_s: float = LOAD_TIMEOUT_S,
        tend_every_s: float = TEND_EVERY_S,
        import_from: Path | None = None,
        import_allow_removals: bool = False,
        older_members: OlderMembers | None = None,
    ) -> None:
        self.state: ConfigState = reader.state
        self.kafka_changes = KafkaChanges(
            writer, reader, max_versions=max_versions, timeout_s=timeout_s
        )
        self.changes = ConfirmedChanges(self.kafka_changes, self.confirmed_age_s)
        self.rules = KafkaRuleStore(reader)
        self.streams = KafkaStreamRegistry(reader)
        self.webhooks = KafkaWebhookStore(reader)
        self._reader = reader
        self._rules_reader = rules_reader
        self._writer = writer
        self.expected = expected
        self._foreign = ForeignRules(reader, rules_reader)
        self._allowed = allowed
        self._principal = principal
        self._load_timeout_s = load_timeout_s
        self._tend_every_s = tend_every_s
        self._import_from = import_from
        self._import_allow_removals = import_allow_removals
        self._older_members = older_members
        self._settle_later = False  # an import of another instance had not ended at the start
        self._gave_up = False  # on that, after the import
        self._stopping = threading.Event()
        self._cancelled = threading.Event()
        self.refused_setting = False  # the start ended for a setting: exit code 2
        self._thread: threading.Thread | None = None
        self._positions = _Positions(lambda: self.state.position)
        self._said_unusable: tuple[bool, bool] = (False, False)
        self._said_at: dict[str, float] = {}
        writer.check_rules_topic_with(rules_reader.same_topic)

    def start(self) -> None:
        done = threading.Event()
        threading.Thread(
            target=self._end_if_cancelled, args=(done,), name="config-start", daemon=True
        ).start()
        try:
            self._start()
        except Exception as exc:
            if self.cancelled:  # whatever it was: what the start needs was taken away
                log.info("stopped before the start was complete")
                raise StartStopped from None
            if isinstance(exc, _SAFE_TO_SHOW):
                log.error("this instance cannot start: %s", exc)
            self.refused_setting = isinstance(exc, SettingRefused)
            raise
        finally:
            done.set()

    @property
    def cancelled(self) -> bool:
        return self._cancelled.is_set()

    def cancel(self) -> None:
        """End a start that is not complete; nothing else, so a signal handler may call it."""
        self._cancelled.set()

    def _end_if_cancelled(self, done: threading.Event) -> None:
        while not done.is_set():
            if self._cancelled.wait(0.1):
                if not done.is_set():
                    self._reader.cancel()
                    self._rules_reader.cancel()
                    self._writer.close()
                return

    def _start(self) -> None:
        self._load(self._reader)
        # before others are disturbed by a transaction, or it writes into a topic of others
        check_settings(self._reader.topic, self.state, self.expected)
        self._check_tiers()
        self._load(self._rules_reader)
        if self._import_from is not None:
            self._import(self._import_from)
        later = self.importing
        if not later:
            try:
                self._settle()
            except ImportPending:
                later = True  # an import has begun meanwhile
        if later:
            log.warning(
                "the import into config topic %r (%s) is not complete. This instance is not "
                "ready, and compares nothing, until it is. If no instance with --import-db runs, "
                "start one",
                *(self._reader.topic, self._import_mark()),
            )
            self._settle_later = True
        self._thread = threading.Thread(target=self._tend, name="config-tend", daemon=True)
        self._thread.start()

    def _check_tiers(self) -> None:
        """A topic of format 1 moves to format 2 only when no instance of 2.1 reads it any more,
        and no worker of 2.1 reads the rules that this instance republishes (R36, D9)."""
        meta = self.state.meta
        if meta is None or meta.format >= FORMAT or self._older_members is None:
            return
        older = self._older_members()
        if older:
            raise StartRefused(
                f"config topic {self._reader.topic!r} has format {meta.format}, and instances of "
                f"an older version still run: {', '.join(older)}. This instance would move the "
                "topic to a format that they do not read. Stop every instance and worker of 2.1 "
                "first: the workers, then the API instances (docs/high-availability.md, "
                "\"Upgrade from 2.1\"). Releases before 3.0 show the client id 'rdkafka'"
            )

    def _import(self, path: Path) -> None:
        limit = self._load_timeout_s
        if not self._rules_reader.wait_confirmed(limit):
            raise StartRefused(self._not_read(self._rules_reader))
        newest = self._rules_reader.state.newest()
        import_db(
            path,
            self.kafka_changes,
            expected=self.expected,
            live_rules=[rule_id for rule_id, (_, value) in newest.items() if value],
            allow_removals=self._import_allow_removals,
            timeout_s=limit,
        )

    @property
    def importing(self) -> bool:
        """Whether an import has begun and not ended."""
        meta = self.state.meta
        return meta is not None and meta.importing is not None

    def _import_mark(self) -> str:
        meta = self.state.meta
        return "?" if meta is None or meta.importing is None else meta.importing

    def _settle(self) -> None:
        """Compare ``["meta"]`` and the rules topic with this instance, and repair."""
        limit = self._load_timeout_s
        for look in range(1, LOOKS + 1):
            # in this order: see "What is compared" in config_repair
            changed, known = self.state.rules_changed, self.state.rule_stamps()
            if not self._rules_reader.wait_confirmed(limit):
                raise StartRefused(self._not_read(self._rules_reader))
            end, newest = self._rules_reader.state.position, self._rules_reader.state.newest()
            signatures = self._rules_reader.state.signatures()
            any_signed = self._rules_reader.state.any_signed()
            try:
                settle_meta(
                    self._writer, self.expected, newest, rules_changed=changed, timeout_s=limit
                )
            except LookAgain:
                if look == LOOKS:
                    raise
                continue
            # else a rule that was made and deleted meanwhile looks like a foreign one
            if self.state.rules_changed == changed:
                break
        report = repair(
            *(self._writer, self._reader, newest),
            known=known,
            end=end,
            timeout_s=limit,
            signatures=signatures,
            any_signed=any_signed,
        )
        # a rule that was not signed, as no trusted key had: counted with the foreign ones
        self._foreign.add(len(set(report.foreign) | set(report.untrusted)))

    def _settle_after_import(self) -> None:
        if not self._settle_later or self._gave_up or self.importing:
            return
        try:
            self._settle()
        except ImportPending:
            return  # another import has begun: after its end
        except Exception as exc:
            if not isinstance(exc, _SAFE_TO_SHOW):
                raise
            log.error("after the import, this instance cannot serve: %s. Restart it", exc)
            self._gave_up = True  # and it stays not ready
            return
        self._settle_later = False
        log.info("the import into config topic %r is complete", self._reader.topic)

    def _load(self, follower: ConfigFollower | RulesFollower) -> None:
        follower.start()
        self._check_permission(follower.topic)
        if not follower.wait_loaded(self._load_timeout_s):
            raise StartRefused(self._not_read(follower))

    def _not_read(self, follower: ConfigFollower | RulesFollower) -> str:
        return follower.problem() or (
            f"{follower.kind} topic {follower.topic!r}: more than half of the brokers must say how "
            f"far it reaches, and it must be read up to there; not done in "
            f"{self._load_timeout_s:.0f} s"
        )

    def _check_permission(self, topic: str) -> None:
        """Without this, only the first change would find that this user may not write the rules
        topic, or not read a topic that is still empty: there is nothing to refuse until then."""
        found = None if self._allowed is None else self._allowed(topic)
        if found is None or "ALL" in found:
            return
        for operation in ("Read", "Write"):
            if operation.upper() not in found:
                raise StartRefused(
                    f"no permission: {self._principal} needs {operation} on topic {topic!r}"
                )

    def _check_shared(self) -> bool:
        """Whether it was said that this instance needs the option of the others."""
        meta = self.state.meta
        if meta is None or not meta.shared or self.expected.shared:
            return False
        log.warning(
            "another instance has made events topic %r a shared one. This instance goes on with "
            "stream %r only. Restart it with --shared-events-topic: without it, it does not start "
            "any more",
            *(meta.events_topic, meta.default_stream),
        )
        return True

    def _tend(self) -> None:
        rounds = 0
        said = False
        while not self._stopping.wait(self._tend_every_s):
            rounds += 1
            try:
                self._writer.serve()
                self._settle_after_import()
                said = said or self._check_shared()
                self._say_unusable()
                if rounds % CHECK_EVERY == 0:
                    self._foreign.check()
            except Exception as exc:  # noqa: BLE001 - the thread must outlive any client error
                log.warning("looking after the config topic failed: %s", type(exc).__name__)

    def stop(self) -> None:
        self._stopping.set()
        if self._thread is not None:
            self._thread.join(STOP_TIMEOUT_S)
        self._writer.close()
        self._rules_reader.stop()
        self._reader.stop()

    def _unusable(self) -> str | None:
        """Why the rules topic takes no change: see "Unconfirmed" in the module doc."""
        return self._writer.refusing or self._rules_reader.problem()

    def _say_unusable(self) -> None:
        """Logs when the rules topic stops or starts taking changes; each cause at most once per
        ``SAY_EVERY_S``, as a slow broker can make it come and go."""
        refusing, problem = self._writer.refusing, self._rules_reader.problem()
        now = (refusing is not None, problem is not None)
        if now == self._said_unusable:
            return
        self._said_unusable = now
        cause = "writer" if refusing is not None else "reader" if problem is not None else "well"
        at = time.monotonic()
        if at < self._said_at.get(cause, float("-inf")) + SAY_EVERY_S:
            return
        self._said_at[cause] = at
        if cause == "well":
            log.info("rules topic %r can be used again", self._rules_reader.topic)
            return
        log.error(
            "%s. This instance is not ready and makes no change. If the rules topic is missing, "
            "create it again. A rules topic that was deleted and created again needs a restart of "
            "all API instances, which write the missing rules into it",
            refusing or problem,
        )

    def confirmed_age_s(self) -> float:
        """For how long nobody has confirmed that :attr:`state` holds everything; infinite while an
        import has not ended, and while the rules topic cannot take changes."""
        if self._settle_later or self.importing or self._unusable() is not None:
            return float("inf")
        return self._reader.confirmed_age_s()

    def confirmed(self) -> bool:
        """Whether :attr:`state` held everything within the last ``CONFIRMED_S``."""
        return self.confirmed_age_s() <= CONFIRMED_S

    @property
    def position(self) -> int:
        """How far the config topic has been read: the position that answers of changes name."""
        return self.state.position

    async def caught_up(self, position: int, timeout_s: float) -> bool:
        """Whether the config topic has been read up to ``position`` within ``timeout_s``."""
        return await self._positions.reached(position, timeout_s)

    def info(self) -> dict[str, Any]:
        """For the metrics, in addition to those of the backend."""
        return {
            "rules_position": self._rules_reader.state.position,
            "foreign_rule_records": self._foreign.count,
            "config_records_unknown": self.state.unknown_records,
            "config_records_unreadable": self.state.bad_records,
            "config_readers": {
                f.kind: f.problem() is None for f in (self._reader, self._rules_reader)
            },
        }


class _Positions:
    """Requests that wait for a position, on the event loop and without a thread: one task looks
    at the position every ``CATCH_UP_POLL_S`` for all of them, so that many can wait at once."""

    def __init__(self, current: Callable[[], int]) -> None:
        self._current = current
        self._waiting: list[tuple[int, asyncio.Future[None]]] = []
        self._task: asyncio.Task[None] | None = None

    async def reached(self, position: int, timeout_s: float) -> bool:
        if self._current() >= position:
            return True
        loop = asyncio.get_running_loop()
        entry = (position, loop.create_future())
        self._waiting.append(entry)
        if self._task is None or self._task.done() or self._task.get_loop() is not loop:
            self._task = loop.create_task(self._watch())
        deadline = time.monotonic() + timeout_s
        try:
            while True:
                try:
                    left = max(0.0, deadline - time.monotonic())
                    await asyncio.wait_for(asyncio.shield(entry[1]), left)
                    return True
                except TimeoutError:
                    # the loop runs a timer up to its clock resolution early (16 ms on Windows)
                    if time.monotonic() >= deadline:
                        return False
        finally:
            self._waiting.remove(entry)

    async def _watch(self) -> None:
        failing = False  # said once, not every tick
        while self._waiting:
            await asyncio.sleep(CATCH_UP_POLL_S)
            try:
                now = self._current()
            except Exception as exc:  # noqa: BLE001 - the task serves every waiting request
                if not failing:
                    log.error(
                        "the position of the config topic was not read: %s", type(exc).__name__
                    )
                failing = True
                continue
            failing = False
            for position, reached in self._waiting:
                if now >= position and not reached.done():
                    reached.set_result(None)


class ConfirmedChanges:
    """:class:`~patternstudio.api.changes.Changes` that refuse every change while nobody has
    confirmed for ``CONFIRMED_S`` that the state holds everything: it may be one that a cut-off
    broker shows, so a change would be decided on old rules (design 6.4)."""

    def __init__(self, changes: Changes, confirmed_age_s: Callable[[], float]) -> None:
        self._changes = changes
        self._confirmed_age_s = confirmed_age_s

    def run[T](
        self, work: Callable[[Change], T], *, wait_forever: bool = False, rules: bool = True
    ) -> Done[T]:
        if self._confirmed_age_s() > CONFIRMED_S:
            raise ApiError(
                503,
                "not_ready",
                "this instance cannot confirm that it knows the newest changes; nothing was "
                "changed",
                headers={"Retry-After": "5"},
            )
        return self._changes.run(work, wait_forever=wait_forever, rules=rules)


class StoredWebhooks:
    """The webhooks of the config topic, for the routes. Without ``delivery`` they are only kept."""

    def __init__(
        self,
        store: KafkaWebhookStore,
        registry: WebhookRegistry,
        delivery: WebhookDelivery | None = None,
    ) -> None:
        self._store = store
        self._registry = registry  # only checks new ones
        self._delivery = delivery

    def define(self, *args: Any, **kwargs: Any) -> WebhookDefinition:
        """Raises ``AlertsNotRead`` if it is not known where the alerts of the webhook begin."""
        found = self._registry.define(*args, **kwargs)
        if self._delivery is None:
            return found
        # stored with it, so that it misses nothing until an instance begins to deliver
        return dataclasses.replace(found, start=self._delivery.alerts.latest())

    def _of(self, definition: WebhookDefinition) -> StoredWebhook:
        stats = (self.delivery() or {}).get(definition.id)
        return StoredWebhook(definition, None if stats is None else stats.counters())

    def created(self, definition: WebhookDefinition) -> WebhookOut:
        return self._of(definition).describe()

    def unsigned(self) -> int:
        """Of all instances: the config topic holds them."""
        return sum(found.secret is None for found in self._store.list())

    def delivery(self) -> Mapping[str, WebhookStats] | None:
        return None if self._delivery is None else self._delivery.stats()

    def delivering(self) -> bool | None:
        return None if self._delivery is None else self._delivery.active()

    def get(self, webhook_id: str) -> StoredWebhook:
        return self._of(self._store.get(webhook_id))

    def list(self) -> list[StoredWebhook]:
        return [self._of(found) for found in self._store.list()]

    def start(self, feed: AlertFeed) -> None:
        if self._delivery is not None:
            self._delivery.start()
            return
        count = len(self._store.list())
        if count:
            log.warning("%d webhooks are stored, but by this instance none is delivered", count)

    def stop(self) -> None:
        if self._delivery is not None:
            self._delivery.stop(DRAIN_S)


class StoredWebhook:
    def __init__(self, definition: WebhookDefinition, stats: dict[str, int] | None) -> None:
        self._definition = definition
        self._stats = stats

    def describe(self) -> WebhookOut:
        return describe(self._definition, self._stats)


def connect(
    bootstrap: str,
    *,
    config_topic: str,
    rules_topic: str,
    events_topic: str,
    default_stream: str,
    shared: bool,
    event_key_fields: tuple[str, ...],
    max_versions: int,
    timeout_s: float,
    client_config: Mapping[str, Any] | None = None,
    import_from: Path | None = None,
    import_allow_removals: bool = False,
    box: SecretBox,
    signer: RuleSigner | None = None,
    tiers: Sequence[tuple[str, str]] = (),
) -> Replica:
    """An instance that is ready to start. ``client_config`` holds connection options; ``box``
    seals and opens the secrets of the webhooks, and its current key is that of the topic;
    ``signer`` signs the records of the rules topic (R19). ``tiers``: the groups (and the prefix of
    their client ids) that must have no member of another major version before a topic of format 1
    moves (R36)."""
    config = dict(client_config or {})
    reader = ConfigFollower(bootstrap, config_topic, ConfigState(box), config=config)
    return Replica(
        reader,
        RulesFollower(bootstrap, rules_topic, RulesTopic(), config=config),
        ConfigWriter(
            *(bootstrap, config_topic, rules_topic, reader), client_config=config, signer=signer
        ),
        Meta(
            FORMAT,
            tuple(event_key_fields),
            events_topic,
            rules_topic,
            default_stream,
            shared,
            None,
            secret_key_id=key_id(box.current),
        ),
        max_versions=max_versions,
        timeout_s=timeout_s,
        allowed=_ask_allowed(bootstrap, config),
        principal=principal(config),
        import_from=import_from,
        import_allow_removals=import_allow_removals,
        older_members=_older_members(bootstrap, config, tiers) if tiers else None,
    )


def _older_members(
    bootstrap: str, config: Mapping[str, Any], tiers: Sequence[tuple[str, str]]
) -> OlderMembers:
    describe = tier_guard.describe_group(bootstrap, config)
    return lambda: tier_guard.older_members(describe, tiers)


def _ask_allowed(bootstrap: str, config: Mapping[str, Any], timeout_s: float = 10.0) -> Allowed:
    def ask(topic: str) -> Collection[str] | None:
        _confluent()
        from confluent_kafka import TopicCollection
        from confluent_kafka import admin as module

        ck: Any = module
        try:
            admin = ck.AdminClient(
                tier_guard.named(
                    {
                        **connection_options(config),
                        "bootstrap.servers": bootstrap,
                        "logger": client_logger(),
                        "allow.auto.create.topics": False,
                    }
                )
            )
            [answer] = admin.describe_topics(
                TopicCollection([topic]),
                include_authorized_operations=True,
                request_timeout=timeout_s,
            ).values()
            found = answer.result(timeout_s + 1).authorized_operations
        except Exception as exc:  # noqa: BLE001 - the first change will tell then
            log.warning(
                "it is not known whether the API may use topic %r: %s", topic, type(exc).__name__
            )
            return None
        return None if not found else {operation.name for operation in found}

    return ask

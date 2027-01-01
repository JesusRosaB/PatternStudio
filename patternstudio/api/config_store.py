"""Rules, streams and webhook definitions that are kept in the config topic (design 6.2, 6.3).

:class:`KafkaRuleStore`, :class:`KafkaStreamRegistry` and :class:`KafkaWebhookStore` read the state
that the reader of this instance holds. They change it only inside :meth:`KafkaChanges.run`, which
gives ``work`` stores of its own: what ``work`` changes is laid over the state, where ``work`` sees
it at once, and everything is written in one transaction afterwards.

**Rules.** The record for the workers is written in the same transaction, a tombstone for a rule
that is switched off or deleted. So a stored rule is always deployed, no removal is ever pending,
and :meth:`~patternstudio.api.changes.Change.publish` has nothing to do. Writing a rule again that
is stored already writes nothing.

**Routes.** The records ``["route", topic]`` of the rules that a change touches are written with
them, in the same transaction (:func:`patternstudio.api.config_records.route_need`, against
``["meta"]``): an enabled rule that needs a route is one of its rules, a rule that is disabled,
deleted or no longer needs it leaves it, and a route without rules gets a tombstone. The sources of
a route are those of all its rules.

**Records that cannot be read** belong to objects that exist. They count for the limits, their ids
are taken (the name of such a rule is not known), and nothing here writes over them. An old version
of a deleted rule that cannot be read keeps the id taken as well.
"""

from __future__ import annotations

import builtins
import dataclasses
import json
import logging
import time
from collections.abc import Callable, Mapping
from typing import Any

from patternstudio.api.changes import Change, Done
from patternstudio.api.config_reader import ConfigFollower, ConfigUnavailableError
from patternstudio.api.config_records import (
    ConfigState,
    Key,
    Route,
    RuleHead,
    VersionRecord,
    WebhookDefinition,
    readable_rule,
    readable_version,
    route_need,
    routed_topic,
    stored_rule,
    stored_version,
)
from patternstudio.api.config_writer import (
    ConfigWriter,
    Draft,
    OutcomeUnknown,
    RecordTooLarge,
    RulesBusy,
    WriterUnavailable,
)
from patternstudio.api.errors import ApiError
from patternstudio.api.store import (
    DEFAULT_MAX_VERSIONS,
    InvalidRule,
    InvalidVersion,
    RuleExists,
    RuleNotFound,
    RuleVersion,
    StoredRule,
    UnreadableRule,
    VersionNotFound,
    _check_max_versions,
    _check_status,
    _clamp,
    _dump,
    _now_ms,
)
from patternstudio.api.streams import MAX_STREAMS, StreamLimitError, StreamSchema
from patternstudio.api.webhooks import MAX_WEBHOOKS, WebhookLimit, WebhookNotFound
from patternstudio.ir.models import Rule
from patternstudio.runtime.webhook_http import check_headers

log = logging.getLogger("patternstudio.api")

__all__ = ["KafkaChanges", "KafkaRuleStore", "KafkaStreamRegistry", "KafkaWebhookStore"]

READ_VERSIONS_S = 4.0
"""For all old versions that one call reads from the topic; less than a change may take."""
UNREADABLE = "the stored record cannot be read"

_Need = tuple[str, tuple[str, ...], tuple[str, ...]]
"""Routed topic, source topics and key fields of the route of a rule."""


class _View:
    """The state, and what one run of ``work`` has changed. Without an operation: only the state."""

    def __init__(self, state: ConfigState, operation: str | None = None) -> None:
        self.state = state
        self._operation = operation
        self.rules: dict[str, tuple[RuleHead | None, bytes | None]] = {}  # with the workers' record
        self.versions: dict[tuple[str, int], VersionRecord | None] = {}
        self.webhooks: dict[str, WebhookDefinition | None] = {}
        self.streams: dict[str, StreamSchema | None] = {}

    def operation(self) -> str:
        """The id of the change. Every changing method begins with this."""
        if self._operation is None:
            raise RuntimeError("the state in Kafka is changed only inside a change")
        return self._operation

    def close(self) -> None:
        self._operation = None

    def broken(self, kind: str) -> set[str]:
        """The names of the unreadable objects of a kind; for versions, those of their rules."""
        return {str(key[1]) for key in self.state.broken if key[0] == kind}

    def rule_names(self) -> dict[str, str | None]:
        """Id to name, by id; ``None`` for a rule that cannot be read."""
        names: dict[str, str | None] = dict.fromkeys(self.broken("rule"))
        names |= self.state.rule_names()
        for rule_id, (head, _) in self.rules.items():
            if head is None:
                names.pop(rule_id, None)
            else:
                names[rule_id] = head.name
        return dict(sorted(names.items()))

    def head(self, rule_id: str) -> RuleHead:
        head = self.rules[rule_id][0] if rule_id in self.rules else self.state.rule(rule_id)
        if head is None:
            if rule_id in self.broken("rule"):
                raise UnreadableRule(rule_id, UNREADABLE, refused=False)
            raise RuleNotFound(rule_id)
        return head

    def version_numbers(self, rule_id: str) -> list[int]:
        """Those that can be read, ascending."""
        numbers = set(self.state.version_offsets(rule_id))
        for (changed, number), record in self.versions.items():
            if changed == rule_id:
                (numbers.discard if record is None else numbers.add)(number)
        return sorted(numbers)

    def all_webhooks(self) -> dict[str, WebhookDefinition]:
        """By age."""
        found = _merged({w.id: w for w in self.state.webhooks()}, self.webhooks)
        return dict(sorted(found.items(), key=lambda item: (item[1].created_at_ms, item[0])))

    def all_streams(self) -> dict[str, StreamSchema]:
        """By name."""
        return dict(sorted(_merged(self.state.streams(), self.streams).items()))

    def _need(self, head: RuleHead | None) -> _Need | None:
        """The route of ``head``: ``None`` when it needs none, is disabled, or cannot be read."""
        meta = self.state.meta
        if head is None or not head.enabled or meta is None:
            return None
        try:
            rule = readable_rule(head).rule
        except UnreadableRule:
            return None
        need = route_need(
            rule,
            events_topic=meta.events_topic,
            default_stream=meta.default_stream,
            shared=meta.shared,
            key_fields=meta.event_key_fields,
        )
        return None if need is None else (routed_topic(need[1]), *need)

    def routed(self, rule_id: str) -> bool:
        """Whether the rule, as this change leaves it, is one of the rules of a route."""
        head = self.rules[rule_id][0] if rule_id in self.rules else self.state.rule(rule_id)
        return self._need(head) is not None

    def routes(self) -> dict[str, Route | None]:
        """The route records that the changed rules make different; ``None``: a tombstone."""
        before = self.state.routes
        changed = {rule_id: self._need(head) for rule_id, (head, _) in self.rules.items()}
        joining = {rule_id: need for rule_id, need in changed.items() if need is not None}
        broken = {str(key[1]) for key in self.state.broken if key[0] == "route"}
        topics = {t for t, r in before.items() if not changed.keys().isdisjoint(r.rules)}
        topics |= {need[0] for need in joining.values()}
        out: dict[str, Route | None] = {}
        for topic in sorted(topics):
            old = before.get(topic)
            if topic in broken:  # its rules are not known, but the state has them all
                others = [r for r in self.state.rule_stamps() if r not in changed]
                kept = {r for r in others if self._topic_of(self.state.rule(r)) == topic}
            else:
                kept = {r for r in (old.rules if old else ()) if r not in changed}
            joined = {r: need for r, need in joining.items() if need[0] == topic}
            if not kept and not joined:
                if old is not None or topic in broken:
                    out[topic] = None
                continue
            needs, sources, reread = dict(joined), set[str](), kept
            if old is not None and changed.keys().isdisjoint(old.rules):
                sources, reread = set(old.sources), set()  # only new rules: nothing to read again
            for rule_id in reread:
                need = self._need(self.state.rule(rule_id))
                if need is not None and need[0] == topic:
                    needs[rule_id] = need
                elif old is not None:  # it cannot be read now: what the route had
                    sources.update(old.sources)
            sources.update(source for need in needs.values() for source in need[1])
            key_fields = old.key_fields if old is not None else next(iter(needs.values()))[2]
            rules = tuple(sorted(kept | joined.keys()))
            route = Route(tuple(sorted(sources)), key_fields, topic, rules)
            if route != old:
                out[topic] = route
        return out

    def _topic_of(self, head: RuleHead | None) -> str | None:
        need = self._need(head)
        return None if need is None else need[0]

    def draft(self) -> Draft | None:
        if not (self.rules or self.versions or self.webhooks or self.streams):
            return None
        routes = self.routes()

        def config(offsets: Mapping[str, int]) -> list[tuple[Key, Any]]:
            records: list[tuple[Key, Any]] = [
                (("version", *key), record) for key, record in self.versions.items()
            ]
            for rule_id, (head, _) in self.rules.items():
                if head is not None:
                    head = dataclasses.replace(head, rules_offset=offsets[rule_id])
                records.append((("rule", rule_id), head))
            records += [(("webhook", name), found) for name, found in self.webhooks.items()]
            records += [(("stream", name), schema) for name, schema in self.streams.items()]
            records += [(("route", topic), route) for topic, route in routes.items()]
            return records

        return Draft([(rule_id, sent) for rule_id, (_, sent) in self.rules.items()], config)


def _merged[V](stored: dict[str, V], changed: Mapping[str, V | None]) -> dict[str, V]:
    found = {name: value for name, value in stored.items() if name not in changed}
    return found | {name: value for name, value in changed.items() if value is not None}


def _unreadable() -> ApiError:
    return ApiError(500, "store_corrupt", UNREADABLE)


class KafkaRuleStore:
    """A :class:`~patternstudio.api.store.RuleStore`. Reading old versions asks the brokers and
    raises :class:`ApiError` 503 if they do not answer. ``view``, ``max_versions`` and ``clock``
    are for :class:`KafkaChanges`."""

    def __init__(
        self,
        reader: ConfigFollower,
        *,
        view: _View | None = None,
        max_versions: int = DEFAULT_MAX_VERSIONS,
        clock: Callable[[], int] = _now_ms,
    ) -> None:
        self._reader = reader
        self._view = _View(reader.state) if view is None else view
        self._max_versions = max_versions
        self._clock = clock

    # -- changes ------------------------------------------------------------------------------

    def create(self, rule: Rule, note: str = "") -> StoredRule:
        operation = self._view.operation()
        names = self._view.rule_names()
        if rule.id in names or rule.name in names.values():
            raise RuleExists("rule id or name already exists")
        if rule.id in self._view.broken("version"):
            log.warning(
                "rule %s was not created: the config topic holds a version of an earlier rule "
                "with this id that cannot be read, and that must not be written over",
                rule.id,
            )
            raise ApiError(
                409,
                "rule_exists",
                "a deleted rule had this id, and the server cannot read one of its old versions: "
                "choose another id",
            )
        now = self._clock()
        document = rule.model_dump(mode="json")
        head = RuleHead(
            *(rule.id, rule.name, rule.enabled, 1, now, now, 1, None),
            document=document,
            operation=operation,
        )
        self._add_version(head, note)
        return self._put(head)

    def replace(self, rule: Rule, note: str = "") -> StoredRule:
        operation = self._view.operation()
        head = self._view.head(rule.id)
        names = self._view.rule_names()
        if any(name == rule.name and other != rule.id for other, name in names.items()):
            raise RuleExists("rule name already exists")
        # as text, like the other stores: for Python the values true, 1 and 1.0 are equal
        if json.dumps(head.document, ensure_ascii=False, separators=(",", ":")) == _dump(rule):
            return readable_rule(head)
        head = dataclasses.replace(
            head,
            name=rule.name,
            enabled=rule.enabled,
            version=head.version + 1,
            updated_at_ms=self._later(head),
            generation=head.generation + 1,
            document=rule.model_dump(mode="json"),
            operation=operation,
        )
        if ("version", rule.id, head.version) in self._view.state.broken:
            raise UnreadableRule(rule.id, UNREADABLE, refused=False)
        self._add_version(head, note)
        for number in self._view.version_numbers(rule.id):
            if number <= head.version - self._max_versions:
                self._view.versions[rule.id, number] = None
        return self._put(head)

    def set_enabled(self, rule_id: str, enabled: bool) -> StoredRule:
        operation = self._view.operation()
        head = self._view.head(rule_id)
        return self._put(
            dataclasses.replace(
                head,
                enabled=enabled,
                updated_at_ms=self._later(head),
                generation=head.generation + 1,
                document=head.document | {"enabled": enabled},
                operation=operation,
            )
        )

    def delete(self, rule_id: str) -> None:
        self._view.operation()
        self._view.head(rule_id)
        for number in self._view.version_numbers(rule_id):
            self._view.versions[rule_id, number] = None
        self._view.rules[rule_id] = (None, None)

    def _add_version(self, head: RuleHead, note: str) -> None:
        self._view.versions[head.rule_id, head.version] = VersionRecord(
            *(head.rule_id, head.version, head.updated_at_ms, note, head.document, head.operation)
        )

    def _put(self, head: RuleHead) -> StoredRule:
        stored = readable_rule(head)  # first: nothing is written if it cannot be read
        sent = stored.rule.model_dump_json().encode() if head.enabled else None
        self._view.rules[head.rule_id] = (head, sent)
        return stored

    def _later(self, head: RuleHead) -> int:
        """Now, but never the time of an earlier change: clients recognise a change by its time, and
        the clocks of the instances differ."""
        return max(self._clock(), head.updated_at_ms + 1)

    def clear_removal(self, rule_id: str) -> None:
        self._view.operation()

    def routed(self, rule_id: str) -> bool:
        """Whether the rule is one of the rules of a route, as the change leaves it."""
        return self._view.routed(rule_id)

    def mark_deploy(
        self,
        rule_id: str,
        status: str,
        error: str | None = None,
        *,
        expected_generation: int | None = None,
    ) -> bool:
        """Records nothing: every stored rule is deployed. Whether that is what was said."""
        self._view.operation()
        checked = _check_status(status)
        generation = self._view.head(rule_id).generation
        return checked == "deployed" and expected_generation in (None, generation)

    # -- answers ------------------------------------------------------------------------------

    def get(self, rule_id: str) -> StoredRule:
        return readable_rule(self._view.head(rule_id))

    def stamp(self, rule_id: str) -> tuple[int, int]:
        head = self._view.head(rule_id)
        return head.version, head.updated_at_ms

    def is_enabled(self, rule_id: str) -> bool:
        return self._view.head(rule_id).enabled

    def count(self) -> int:
        return len(self._view.rule_names())

    def deploy_status_counts(self) -> dict[str, int]:
        return {"pending": 0, "deployed": self.count(), "failed": 0}

    def pending_removals(self) -> builtins.list[str]:
        return []

    def ids(self, *, after: str | None = None, limit: int = 100) -> builtins.list[str]:
        found = [r for r in self._view.rule_names() if after is None or r > after]
        return found[: _clamp(limit)]

    def list(
        self,
        *,
        enabled: bool | None = None,
        tag: str | None = None,
        limit: int = 100,
        after: str | None = None,
    ) -> builtins.list[StoredRule | InvalidRule]:
        """A rule whose record cannot be read has no times, and is left out if there is a filter."""
        found: list[StoredRule | InvalidRule] = []
        for rule_id in self._view.rule_names():
            if after is not None and rule_id <= after:
                continue
            try:
                head = self._view.head(rule_id)
            except RuleNotFound:  # deleted a moment ago
                continue
            except UnreadableRule as exc:
                if enabled is None and tag is None:
                    version = max(self._view.version_numbers(rule_id), default=0)
                    found.append(
                        InvalidRule(
                            *(rule_id, {"id": rule_id}, exc.reason, version, 0, 0),
                            deploy_status="deployed",
                            deploy_error=None,
                        )
                    )
            else:
                tags = head.document.get("tags")
                if enabled in (None, head.enabled) and (
                    tag is None or (isinstance(tags, builtins.list) and tag in tags)
                ):
                    found.append(stored_rule(head))
            if len(found) >= _clamp(limit):
                break
        return found

    def versions(
        self, rule_id: str, *, limit: int | None = None, before: int | None = None
    ) -> builtins.list[RuleVersion | InvalidVersion]:
        """Without those whose records cannot be read."""
        self._check_exists(rule_id)
        numbers = [n for n in self._view.version_numbers(rule_id) if before is None or n < before]
        if limit is not None:
            numbers = numbers[-_clamp(limit) :]
        until = time.monotonic() + READ_VERSIONS_S
        found: list[RuleVersion | InvalidVersion] = []
        for number in numbers:
            try:
                found.append(stored_version(self._read(rule_id, number, until)))
            except VersionNotFound:  # it became too old a moment ago
                continue
        return found

    def get_version(self, rule_id: str, version: int) -> RuleVersion:
        self._check_exists(rule_id)
        if version not in self._view.version_numbers(rule_id):
            if ("version", rule_id, version) in self._view.state.broken:
                raise UnreadableRule(rule_id, UNREADABLE, refused=False)
            raise VersionNotFound(f"{rule_id} v{version}")
        until = time.monotonic() + READ_VERSIONS_S
        return readable_version(self._read(rule_id, version, until))

    def _check_exists(self, rule_id: str) -> None:
        if rule_id not in self._view.rule_names():
            raise RuleNotFound(rule_id)

    def _read(self, rule_id: str, version: int, until: float) -> VersionRecord:
        changed = self._view.versions.get((rule_id, version))
        if changed is not None:
            return changed
        try:
            left = max(0.0, until - time.monotonic())
            return VersionRecord(**self._reader.read_version(rule_id, version, left))
        except ConfigUnavailableError as exc:
            log.warning("%s", exc)
            raise ApiError(
                503,
                "backend_unavailable",
                "Kafka did not give the old versions of the rule in time",
                headers={"Retry-After": "5"},
            ) from None


class KafkaStreamRegistry:
    """A :class:`~patternstudio.api.streams.StreamRegistry`."""

    def __init__(self, reader: ConfigFollower, *, view: _View | None = None) -> None:
        self._view = _View(reader.state) if view is None else view

    def put(self, name: str, schema: StreamSchema) -> bool:
        self._view.operation()
        broken, streams = self._view.broken("stream"), self._view.all_streams()
        if name in broken:
            raise _unreadable()
        created = name not in streams
        if created and len(streams) + len(broken) >= MAX_STREAMS:
            raise StreamLimitError
        self._view.streams[name] = StreamSchema(dict(schema.fields), schema.description)
        return created

    def delete(self, name: str) -> bool:
        self._view.operation()
        if name in self._view.broken("stream"):
            raise _unreadable()
        if name not in self._view.all_streams():
            return False
        self._view.streams[name] = None
        return True

    def get(self, name: str) -> StreamSchema | None:
        return self._view.all_streams().get(name)

    def list(self) -> builtins.list[tuple[str, StreamSchema]]:
        return list(self._view.all_streams().items())

    def names(self) -> frozenset[str]:
        return frozenset(self._view.all_streams())


class KafkaWebhookStore:
    """A :class:`~patternstudio.api.changes.WebhookStore` that can also be read. It delivers
    nothing."""

    def __init__(self, reader: ConfigFollower, *, view: _View | None = None) -> None:
        self._view = _View(reader.state) if view is None else view

    def add(self, definition: WebhookDefinition) -> None:
        self._view.operation()
        broken = self._view.broken("webhook")
        if len(self._view.all_webhooks()) + len(broken) >= MAX_WEBHOOKS:
            raise WebhookLimit
        if definition.id in broken:
            raise _unreadable()
        check_headers(definition.headers)
        self._view.webhooks[definition.id] = definition

    def remove(self, webhook_id: str) -> None:
        self._view.operation()
        if webhook_id in self._view.broken("webhook"):
            raise _unreadable()
        self.get(webhook_id)
        self._view.webhooks[webhook_id] = None

    def rotate(self, webhook_id: str, secret: str, now_ms: int) -> WebhookDefinition:
        self._view.operation()
        if webhook_id in self._view.broken("webhook"):
            raise _unreadable()
        definition = self.get(webhook_id).rotated(secret, now_ms)
        self._view.webhooks[webhook_id] = definition
        return definition

    def get(self, webhook_id: str) -> WebhookDefinition:
        try:
            return self._view.all_webhooks()[webhook_id]
        except KeyError:
            raise WebhookNotFound from None

    def list(self) -> builtins.list[WebhookDefinition]:
        """Oldest first."""
        return list(self._view.all_webhooks().values())


class _KafkaChange:
    def __init__(
        self, rules: KafkaRuleStore, streams: KafkaStreamRegistry, webhooks: KafkaWebhookStore
    ) -> None:
        self.rules = rules
        self.streams = streams
        self.webhooks = webhooks

    def publish(self, stored: StoredRule) -> StoredRule:
        """Nothing to do: the record for the workers is a part of the change."""
        return stored

    def unpublish(self, rule_id: str) -> None:
        """Nothing to do, see :meth:`publish`."""

    def routed(self, rule_id: str) -> bool:
        return self.rules.routed(rule_id)


class KafkaChanges:
    """See the module doc, and :class:`~patternstudio.api.changes.Changes`. ``reader`` is the one
    that ``writer`` uses. ``work`` runs again when another instance was faster; its errors are
    raised unchanged, those of the writer as :class:`ApiError`."""

    def __init__(
        self,
        writer: ConfigWriter,
        reader: ConfigFollower,
        *,
        max_versions: int,
        timeout_s: float,
        clock: Callable[[], int] = _now_ms,
    ) -> None:
        self._writer = writer
        self._reader = reader
        self._max_versions = _check_max_versions(max_versions)
        self._timeout_s = timeout_s
        self._clock = clock

    @property
    def writer(self) -> ConfigWriter:
        return self._writer

    @property
    def reader(self) -> ConfigFollower:
        return self._reader

    def run[T](
        self, work: Callable[[Change], T], *, wait_forever: bool = False, rules: bool = True
    ) -> Done[T]:
        """``rules`` only decides what a record that is too large is called: here every change
        waits for the others."""

        def attempt(state: ConfigState, operation: str) -> tuple[T, Draft | None]:
            view = _View(state, operation)
            change = _KafkaChange(
                KafkaRuleStore(
                    self._reader, view=view, max_versions=self._max_versions, clock=self._clock
                ),
                KafkaStreamRegistry(self._reader, view=view),
                KafkaWebhookStore(self._reader, view=view),
            )
            try:
                value = work(change)
            finally:
                view.close()
            return value, view.draft()

        while True:
            try:
                written = self._writer.run(attempt, self._timeout_s)
            except RulesBusy as exc:
                if wait_forever:
                    continue
                log.warning("a change was given up: %s", exc)
                raise ApiError(
                    503,
                    "rules_busy",
                    "another rule change is taking too long; nothing was changed",
                    headers={"Retry-After": "5"},
                ) from None
            except OutcomeUnknown as exc:
                log.warning("the outcome of a change is not known: %s", exc)
                raise ApiError(
                    503,
                    "outcome_unknown",
                    "Kafka did not confirm the change in time: it may have been made or not",
                ) from None
            except WriterUnavailable as exc:
                log.error("a change could not be made: %s", exc)
                raise ApiError(
                    503,
                    "backend_unavailable",
                    "Kafka did not take the change; nothing was changed",
                    headers={"Retry-After": "5"},
                ) from None
            except RecordTooLarge as exc:
                log.warning("a change was refused: %s", exc)
                if rules:
                    raise ApiError(
                        413, "rule_too_large", "the rule is too large for the broker"
                    ) from None
                raise ApiError(
                    413, "payload_too_large", "the definition is too large for the broker"
                ) from None
            return Done(written.value, written.config_position, written.rules_position)

"""The records of the config topic (design 6.2) and the state that they give, held in memory.

Keys are compact JSON lists, values JSON objects, a tombstone has no value. Each key stands for
itself, so a compacted log gives the same state as the whole one. Of the old versions of a rule
only the offsets are kept.

An operation id is carried by every version record and rule record. A change that writes neither
(a stream, a webhook, a deletion) is found by the id in its barrier record.

Error messages and log lines never show a value: webhooks hold secrets.

**Format 2** (R18) differs from format 1 in two things. ``["meta"]`` names the secret key of the
topic (``secret_key_id``). The secrets of a webhook (its URL, headers and signing secrets) are in
one ``sealed`` field, encrypted with that key (:mod:`patternstudio.api.secret_box`); the associated
data is the key of the record, so a sealed value copied into another webhook cannot be read there.
A state without a :class:`SecretBox`, or with other keys, cannot read such a record: it is broken.
A webhook record of format 1 (plain values) is still read, so the first instance of format 2 can
read the topic that it moves (:func:`patternstudio.api.config_repair.settle_meta`).

**Routes** (R28, P15). A rule that reads streams of several topics, or whose ``partition_by`` does
not hold every event key field (:func:`route_need`), is copied by the routers into an internal topic
keyed by its ``partition_by`` (:func:`routed_topic`). ``["route", topic]`` names that topic's source
topics, key fields and the enabled rules that use it; it is written in the same transaction as the
rules (:mod:`patternstudio.api.config_store`), and a tombstone once no rule uses it. A stream is in
the events topic when that is shared or the stream is its default, else in the topic of the same
name. Format 2 has route records from its start: a release that knows only format 1 refuses the
topic (``["meta"]``), so no reader that writes the topic skips them.
"""

from __future__ import annotations

import copy
import dataclasses
import hashlib
import json
import logging
import re
import threading
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from patternstudio.api.cursor import Cursor
from patternstudio.api.lint import rule_streams
from patternstudio.api.secret_box import SecretBox
from patternstudio.api.store import (
    InvalidRule,
    InvalidVersion,
    RuleVersion,
    StoredRule,
    UnreadableRule,
    _document,
    _parse_rule,
)
from patternstudio.api.streams import StreamSchema
from patternstudio.ir.models import Rule
from patternstudio.runtime.contracts import Headers
from patternstudio.runtime.rule_signing import HEADER as SIGNATURE_HEADER
from patternstudio.runtime.topics import split_streams
from patternstudio.runtime.webhook_signing import ROTATION_OVERLAP_MS, active_secrets

log = logging.getLogger(__name__)

# An older release skips the kinds and ignores the fields that it does not know. So a new kind or
# field that must survive a change made by an older release, or that it must obey, raises this.
FORMAT = 2
MAX_OPERATIONS = 1000

Key = tuple[str | int, ...]

_KEY_PARTS: dict[str, tuple[type, ...]] = {
    "meta": (),
    "rule": (str,),
    "version": (str, int),
    "webhook": (str,),
    "stream": (str,),
    "route": (str,),
    "barrier": (),
}

ROUTED_PREFIX = "patternstudio.routed."
_ROUTED_FIELD = re.compile(r"[A-Za-z0-9_-]+")
_HASHED = re.compile(r"h[0-9a-f]{12}")
MAX_ROUTED_NAME = 80
"""A longer name of readable fields is hashed too: Kafka takes 249 characters, and the topic is
named in an error message of at most 160."""


def routed_topic(key_fields: Sequence[str]) -> str:
    """The internal topic of the routes keyed by ``key_fields`` (P15).

    ``patternstudio.routed.<f1>.<f2>`` when every field matches ``[A-Za-z0-9_-]+`` and the name
    has at most ``MAX_ROUTED_NAME`` characters. Otherwise, and for no fields or one field that looks
    like a hashed name (``h`` and 12 hex digits), ``patternstudio.routed.h`` and the first 12 hex
    digits of the SHA-256 of the UTF-8 of the JSON list of the fields, written compactly
    (``json.dumps(fields, ensure_ascii=False, separators=(",", ":"))``: ``["usuario ñ"]``)."""
    fields = list(key_fields)
    name = ROUTED_PREFIX + ".".join(fields)
    readable = bool(fields) and all(_ROUTED_FIELD.fullmatch(f) for f in fields)
    if readable and len(name) <= MAX_ROUTED_NAME and not _HASHED.fullmatch(".".join(fields)):
        return name
    text = json.dumps(fields, ensure_ascii=False, separators=(",", ":"))
    return f"{ROUTED_PREFIX}h{hashlib.sha256(text.encode('utf-8')).hexdigest()[:12]}"


def route_need(
    rule: Rule,
    *,
    events_topic: str,
    default_stream: str,
    shared: bool,
    key_fields: Sequence[str],
) -> tuple[tuple[str, ...], tuple[str, ...]] | None:
    """The source topics and key fields of the route that ``rule`` needs, or ``None``.

    A rule needs one when a part of it joins streams of several topics, or when its ``partition_by``
    does not fit the event key fields (it lacks one of them, or there are none and it is not
    empty): the rules that 2.1 refused. Its key fields are its ``partition_by``. A stream is in
    ``events_topic`` when that is shared or the stream is ``default_stream``, else in the topic of
    its name."""
    partition_by = tuple(rule.partition_by)
    fits = set(key_fields) <= set(partition_by) and not (partition_by and not key_fields)
    if fits and not split_streams(rule, shared=shared):
        return None
    sources = {
        events_topic if shared or stream == default_stream else stream
        for stream in rule_streams(rule)
    }
    return tuple(sorted(sources)), partition_by


class ConfigRecordError(Exception):
    """A record of the config topic that cannot be read."""


class NewerFormatError(ConfigRecordError):
    """The topic was written by a release with a newer format."""


@dataclass(frozen=True)
class Meta:  # ["meta"]
    format: int
    event_key_fields: tuple[str, ...]
    events_topic: str
    rules_topic: str
    default_stream: str
    shared: bool
    imported: str | None
    """When the import of a database ended, and the file; ``None``: no import was completed."""
    importing: str | None = None
    """An import that began and has not ended: when, and the file. Left out of the record when
    ``None``, so a topic without an import has the record of before."""
    secret_key_id: str = ""
    """Of format 2: the id of the key that seals the secrets (:func:`.secret_box.key_id`). Format 1
    has none, and its record leaves it out."""


@dataclass(frozen=True)
class RuleHead:  # ["rule", id]
    """The current rule."""

    rule_id: str
    name: str
    enabled: bool
    version: int
    created_at_ms: int
    updated_at_ms: int
    generation: int
    rules_offset: int | None
    document: dict[str, Any]
    operation: str


@dataclass(frozen=True)
class RuleStamp:
    """What tells one state of a rule from another. Every change of a rule has its own operation."""

    operation: str
    enabled: bool
    rules_offset: int | None


@dataclass(frozen=True)
class VersionRecord:  # ["version", id, n]
    rule_id: str
    version: int
    created_at_ms: int
    note: str
    document: dict[str, Any]
    operation: str


@dataclass(frozen=True)
class WebhookDefinition:  # ["webhook", id]
    id: str
    url: str = field(repr=False)  # often the secret, like the headers
    headers: dict[str, str] = field(repr=False)
    rule_ids: tuple[str, ...]
    description: str
    created_at_ms: int
    start: Cursor | None = None
    """The end of the alerts topic when it was made: it gets what follows. ``None``: not known."""
    secret: str | None = field(default=None, repr=False)
    """Signs the deliveries (R16). ``None``: a webhook of 2.1, unsigned until it gets one."""
    previous_secret: str | None = field(default=None, repr=False)
    previous_valid_until_ms: int | None = None
    """Until then (included) ``previous_secret`` signs too, after ``secret``."""

    def signing_secrets(self, now_ms: int) -> list[str]:
        """The secrets that sign a delivery at ``now_ms``, the newest first."""
        return active_secrets(
            self.secret, self.previous_secret, self.previous_valid_until_ms, now_ms
        )

    def rotated(self, secret: str, now_ms: int) -> WebhookDefinition:
        """With a new ``secret``; the one it had signs for ``ROTATION_OVERLAP_MS`` more. One
        that was still kept from an earlier rotation is forgotten."""
        if self.secret is None:
            return dataclasses.replace(self, secret=secret)
        return dataclasses.replace(
            self,
            secret=secret,
            previous_secret=self.secret,
            previous_valid_until_ms=now_ms + ROTATION_OVERLAP_MS,
        )


@dataclass(frozen=True)
class Route:  # ["route", topic]
    """Events of ``sources`` are copied into ``topic``, keyed by ``key_fields``, for ``rules``."""

    sources: tuple[str, ...]
    key_fields: tuple[str, ...]
    topic: str
    rules: tuple[str, ...]


@dataclass(frozen=True)
class Barrier:  # ["barrier"]
    """First record of a change. ``operation`` may be empty, and so may the whole value."""

    operation: str


def encode_key(key: Key) -> bytes:
    return json.dumps(list(key), ensure_ascii=False, separators=(",", ":")).encode()


SEALED = ("url", "headers", "secret", "previous_secret")
"""The fields of a webhook that format 2 keeps in its ``sealed`` field."""


def encode_value(value: object, box: SecretBox | None = None) -> bytes | None:
    """The value of a record; ``None`` (a tombstone) stays ``None``. With ``box`` the secrets of a
    webhook are sealed (format 2); without it they are written as format 1 wrote them."""
    if value is None:
        return None
    if isinstance(value, StreamSchema):
        data = {"fields": value.fields, "description": value.description}
    elif isinstance(value, Route):
        data = {"sources": value.sources, "key_fields": value.key_fields, "rules": value.rules}
    elif isinstance(value, (Meta, RuleHead, VersionRecord, WebhookDefinition, Barrier)):
        data = {f.name: getattr(value, f.name) for f in dataclasses.fields(value)}
        # what the key already says
        if isinstance(value, Meta):
            if value.importing is None:
                del data["importing"]
            if value.format < 2:
                del data["secret_key_id"]
            elif not value.secret_key_id:
                raise ValueError("a meta record of format 2 names the id of its secret key")
        elif isinstance(value, RuleHead):
            del data["rule_id"]
        elif isinstance(value, VersionRecord):
            del data["rule_id"], data["version"]
        elif isinstance(value, WebhookDefinition):
            del data["id"]
            if value.start is None:
                del data["start"]
            else:
                data["start"] = dataclasses.asdict(value.start)
            for name in ("secret", "previous_secret", "previous_valid_until_ms"):
                if data[name] is None:  # as 2.1 wrote it
                    del data[name]
            if box is not None:
                hidden = {name: data.pop(name) for name in SEALED if name in data}
                text = json.dumps(hidden, ensure_ascii=False, separators=(",", ":"))
                data["sealed"] = box.seal(text, encode_key(("webhook", value.id)))
    else:
        raise TypeError(f"not a config record: {type(value).__name__}")
    return json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode()


def _json(data: bytes, what: str) -> Any:
    try:
        return json.loads(data.decode("utf-8"))
    except (ValueError, RecursionError):
        # not chained: the text of the error shows parts of the record
        raise ConfigRecordError(f"{what} is not JSON") from None


def _decode_key(data: bytes) -> Key:
    parts = _json(data, "the key")
    if not isinstance(parts, list) or not parts or not isinstance(parts[0], str):
        raise ConfigRecordError("the key is not a list that starts with a kind")
    if any(type(p) not in (str, int) for p in parts):
        raise ConfigRecordError("the key holds something else than texts and whole numbers")
    expected = _KEY_PARTS.get(parts[0])
    if expected is not None and tuple(type(p) for p in parts[1:]) != expected:
        raise ConfigRecordError(f"wrong key of kind {parts[0]!r}")
    key = tuple(parts)
    try:
        canonical = encode_key(key) == data
    except UnicodeError:
        canonical = False
    if not canonical:  # another key for the topic, so compaction keeps both
        raise ConfigRecordError("the key is not written as this release writes it")
    return key


class _Fields:
    """Typed access to the fields of a value. Fields that are not asked for are ignored."""

    def __init__(self, data: object, kind: str) -> None:
        if not isinstance(data, dict):
            raise ConfigRecordError(f"a {kind} record is not an object")
        self._data = data
        self._kind = kind

    def __contains__(self, name: str) -> bool:
        return name in self._data

    def get(self, name: str, *types: type) -> Any:
        value = self._data.get(name, ...)
        if type(value) not in types:  # exact: true is no number
            raise ConfigRecordError(f"field {name!r} of a {self._kind} record is missing or wrong")
        return value

    def texts(self, name: str) -> tuple[str, ...]:
        items = self.get(name, list)
        if any(type(i) is not str for i in items):
            raise ConfigRecordError(f"field {name!r} of a {self._kind} record is wrong")
        return tuple(items)

    def mapping(self, name: str) -> dict[str, str]:
        items: dict[str, Any] = self.get(name, dict)
        if any(type(i) is not str for i in items.values()):
            raise ConfigRecordError(f"field {name!r} of a {self._kind} record is wrong")
        return items

    def optional(self, name: str, kind: type) -> Any:
        """``None`` when absent."""
        return self.get(name, kind) if name in self._data else None

    def start(self) -> Cursor | None:
        """Of a webhook; records without it are good."""
        if "start" not in self._data:
            return None
        found = _Fields(self.get("start", dict), "webhook")
        offsets = found.get("offsets", list)
        if any(type(o) is not int or o < 0 for o in offsets):
            raise ConfigRecordError("field 'start' of a webhook record is wrong")
        return Cursor(found.get("topic_id", str), tuple(offsets))


def _decode_value(key: Key, value: bytes, box: SecretBox | None = None) -> Any:
    kind = str(key[0])
    if kind == "barrier" and not value:
        return Barrier("")
    data = _Fields(_json(value, f"the value of a {kind} record"), kind)
    none = type(None)
    if kind == "meta":
        found = data.get("format", int)
        if found > FORMAT:  # before the other fields: they may mean something else by then
            raise NewerFormatError(
                f"the config topic has format {found}, this release knows up to {FORMAT}"
            )
        return Meta(
            found,
            data.texts("event_key_fields"),
            data.get("events_topic", str),
            data.get("rules_topic", str),
            data.get("default_stream", str),
            data.get("shared", bool),
            data.get("imported", str, none),
            data.get("importing", str, none) if "importing" in data else None,
            _key_id(data) if found >= 2 else "",
        )
    if kind == "rule":
        if data.get("document", dict).get("id") != key[1]:
            raise ConfigRecordError("the document of a rule record is that of another rule")
        return RuleHead(
            str(key[1]),
            data.get("name", str),
            data.get("enabled", bool),
            data.get("version", int),
            data.get("created_at_ms", int),
            data.get("updated_at_ms", int),
            data.get("generation", int),
            data.get("rules_offset", int, none),
            data.get("document", dict),
            data.get("operation", str),
        )
    if kind == "version":
        return VersionRecord(
            str(key[1]),
            int(key[2]),
            data.get("created_at_ms", int),
            data.get("note", str),
            data.get("document", dict),
            data.get("operation", str),
        )
    if kind == "webhook":
        hidden = _unsealed(key, data, box) if "sealed" in data else data
        return WebhookDefinition(
            str(key[1]),
            hidden.get("url", str),
            hidden.mapping("headers"),
            data.texts("rule_ids"),
            data.get("description", str),
            data.get("created_at_ms", int),
            data.start(),
            hidden.optional("secret", str),
            hidden.optional("previous_secret", str),
            data.optional("previous_valid_until_ms", int),
        )
    if kind == "stream":
        return StreamSchema(data.mapping("fields"), data.get("description", str))
    if kind == "route":
        route = Route(
            data.texts("sources"), data.texts("key_fields"), str(key[1]), data.texts("rules")
        )
        if routed_topic(route.key_fields) != route.topic or not route.sources or not route.rules:
            raise ConfigRecordError("a route record does not fit its topic, or is empty")
        return route
    return Barrier(data.get("operation", str))


def _key_id(data: _Fields) -> str:
    found: str = data.get("secret_key_id", str)
    if not found:
        raise ConfigRecordError("field 'secret_key_id' of a meta record is empty")
    return found


def _sealed(value: bytes) -> bool:
    """Whether a webhook record that was read holds its secrets sealed (format 2)."""
    found = json.loads(value.decode("utf-8"))
    return isinstance(found, dict) and "sealed" in found


def _unsealed(key: Key, data: _Fields, box: SecretBox | None) -> _Fields:
    """The fields in ``sealed``. The errors name the record and the keys, never a value."""
    sealed = data.mapping("sealed")
    if any(name in data for name in SEALED):
        raise ConfigRecordError("a webhook record holds sealed and plain secrets")
    if box is None:
        raise ConfigRecordError(
            "a webhook record holds sealed secrets, and this instance has no secret key"
        )
    try:
        text = box.open(sealed, encode_key(key))
    except ValueError as exc:  # SecretKeyMismatch, SecretUnreadable: ids and the key only
        raise ConfigRecordError(str(exc)) from None
    return _Fields(_json(text.encode("utf-8"), "the sealed part of a webhook record"), "webhook")


def decode(key: bytes, value: bytes | None, box: SecretBox | None = None) -> tuple[Key, Any]:
    """Key and value of a record. A tombstone gives ``None``; of a kind that this release does
    not know the value stays as it is. ``box`` opens the secrets of a webhook of format 2."""
    found = _decode_key(key)
    if value is None or found[0] not in _KEY_PARTS:
        return found, value
    return found, _decode_value(found, value, box)


def readable_rule(head: RuleHead) -> StoredRule:
    """``head`` as the rule stores give it; raises :class:`UnreadableRule`. A change in this mode
    is published in the same transaction, so it is always deployed."""
    return StoredRule(
        _parse_rule(json.dumps(head.document, ensure_ascii=False), head.rule_id),
        head.version,
        head.created_at_ms,
        head.updated_at_ms,
        "deployed",
        None,
        head.generation,
    )


def stored_rule(head: RuleHead) -> StoredRule | InvalidRule:
    """The same for a list, which holds an :class:`InvalidRule` instead of the error."""
    try:
        return readable_rule(head)
    except UnreadableRule as exc:
        text = json.dumps(head.document, ensure_ascii=False)
        return InvalidRule(
            head.rule_id,
            _document(text, head.rule_id, exc),
            exc.reason,
            head.version,
            head.created_at_ms,
            head.updated_at_ms,
            "deployed",
            None,
            exc.code,
        )


def readable_version(record: VersionRecord) -> RuleVersion:
    """Raises :class:`UnreadableRule`."""
    rule = _parse_rule(json.dumps(record.document, ensure_ascii=False), record.rule_id)
    return RuleVersion(record.version, rule, record.created_at_ms, record.note)


def stored_version(record: VersionRecord) -> RuleVersion | InvalidVersion:
    try:
        return readable_version(record)
    except UnreadableRule as exc:
        text = json.dumps(record.document, ensure_ascii=False)
        document = _document(text, record.rule_id, exc)
        return InvalidVersion(
            record.version, document, exc.reason, record.created_at_ms, record.note, exc.code
        )


class ConfigState:
    """What the records applied so far say. Thread-safe.

    :meth:`apply` raises for a newer format and for an unreadable ``["meta"]`` record, which must
    not pass for an empty topic; nothing changes then. Every other unreadable record is logged and
    counted, and its key holds nothing, as for a reader that finds only that record after
    compaction. The keys of unreadable rules, versions, webhooks and streams are in
    :attr:`broken`.
    """

    def __init__(self, box: SecretBox | None = None) -> None:
        self.box = box
        """Opens the secrets of webhooks of format 2; the writer seals them with it."""
        self._lock = threading.Lock()
        self._position = 0
        self._meta: Meta | None = None
        self._rules: dict[str, RuleHead] = {}
        self._versions: dict[str, dict[int, int]] = {}
        self._webhooks: dict[str, WebhookDefinition] = {}
        self._plain: set[str] = set()  # webhooks whose records hold their secrets in plain text
        self._streams: dict[str, StreamSchema] = {}
        self._routes: dict[str, Route] = {}
        # routed topic to the key, the value and the signature of its newest record
        self._route_records: dict[str, tuple[bytes, bytes | None, bytes | None]] = {}
        self._any_route_signed = False  # any route record read so far, not only a newest one
        self._broken: set[Key] = set()
        self._operations: dict[str, None] = {}  # an ordered set, oldest first
        self._unknown = 0
        self._bad = 0
        self._rules_changed = 0

    @property
    def position(self) -> int:
        """The offset of the next record to read."""
        return self._position

    @property
    def meta(self) -> Meta | None:
        return self._meta

    @property
    def empty(self) -> bool:
        """Whether there is nothing but perhaps ``["meta"]`` and a barrier. A record that cannot
        be read counts, whatever its key: the topic may be that of another program."""
        with self._lock:
            held = (
                *(self._rules, self._versions, self._webhooks, self._streams, self._routes),
                self._broken,
            )
            return not any(held) and not self._unknown and not self._bad

    @property
    def holds_rules(self) -> bool:
        """Whether there is a rule or a version of one, readable or not."""
        with self._lock:
            broken = any(key[0] in ("rule", "version") for key in self._broken)
            return bool(self._rules or self._versions) or broken

    @property
    def rules_changed(self) -> int:
        """Another number after every change of a rule."""
        return self._rules_changed

    @property
    def operations(self) -> Collection[str]:
        with self._lock:
            return frozenset(self._operations)

    @property
    def broken(self) -> frozenset[Key]:
        """Objects that exist but cannot be read: do not touch them. A rule, version, webhook or
        stream with such a key is missing from the other answers, but it is not free: do not
        create over it, delete it or take it away from the workers. The next good record or
        tombstone of the key clears it."""
        with self._lock:
            return frozenset(self._broken)

    @property
    def unknown_records(self) -> int:
        return self._unknown

    @property
    def bad_records(self) -> int:
        return self._bad

    def advance(self, position: int) -> None:
        """The topic was read up to ``position``: markers of transactions and aborted records
        take up offsets but never reach :meth:`apply`."""
        with self._lock:
            self._position = max(self._position, position)

    def apply(self, offset: int, key: bytes, value: bytes | None, headers: Headers = ()) -> None:
        """Of ``headers`` only the signature of a route record is kept (:meth:`route_records`):
        the other records of this topic are not signed."""
        found: Key | None = None
        decoded: Any = None
        error: ConfigRecordError | None = None
        try:
            found = _decode_key(key)
            if value is not None and found[0] in _KEY_PARTS:
                decoded = _decode_value(found, value, self.box)
        except ConfigRecordError as exc:
            if isinstance(exc, NewerFormatError) or found == ("meta",):
                raise
            error = exc
        with self._lock:
            self._position = max(self._position, offset + 1)
            if error is not None:
                self._bad += 1
                log.warning("config record at offset %d skipped: %s", offset, error)
            if found is None:
                return
            if found[0] not in _KEY_PARTS:
                self._unknown += 1
                log.warning("config record of an unknown kind at offset %d skipped", offset)
                return
            if error is not None and found[0] != "barrier":
                self._broken.add(found)
            else:
                self._broken.discard(found)
            if found[0] == "webhook":
                plain = decoded is not None and value is not None and not _sealed(value)
                (self._plain.add if plain else self._plain.discard)(str(found[1]))
            if found[0] == "route":
                signatures = [v for name, v in headers if name == SIGNATURE_HEADER]
                self._any_route_signed = self._any_route_signed or bool(signatures)
                if decoded is None:
                    self._route_records.pop(str(found[1]), None)
                else:
                    one = signatures[0] if len(signatures) == 1 else None
                    self._route_records[str(found[1])] = (key, value, one)
            self._put(offset, found, decoded)

    def _put(self, offset: int, key: Key, value: Any) -> None:
        kind, name = key[0], str(key[1]) if len(key) > 1 else ""
        if isinstance(value, (RuleHead, VersionRecord, Barrier)) and value.operation:
            self._operations.pop(value.operation, None)
            self._operations[value.operation] = None
            if len(self._operations) > MAX_OPERATIONS:
                del self._operations[next(iter(self._operations))]
        if kind == "meta":
            self._meta = value
        elif kind == "version":
            if value is None:
                offsets = self._versions.get(name, {})
                offsets.pop(int(key[2]), None)
                if not offsets:
                    self._versions.pop(name, None)
            else:
                self._versions.setdefault(name, {})[int(key[2])] = offset
        elif kind == "rule":
            _set(self._rules, name, value)
            self._rules_changed += 1
        elif kind == "webhook":
            _set(self._webhooks, name, value)
        elif kind == "stream":
            _set(self._streams, name, value)
        elif kind == "route":
            _set(self._routes, name, value)

    @property
    def routes(self) -> dict[str, Route]:
        """By routed topic (:func:`routed_topic`); one that cannot be read is in :attr:`broken`."""
        with self._lock:
            return dict(sorted(self._routes.items()))

    def route_records(self) -> dict[str, tuple[bytes, bytes | None, bytes | None]]:
        """By routed topic, the record of each route of :attr:`routes` as it was read: its key,
        its value and its signature (``None``: none, or several), for the repair (R19)."""
        with self._lock:
            return {t: self._route_records[t] for t in self._routes if t in self._route_records}

    def any_route_signed(self) -> bool:
        """Whether any route record read so far carries a signature."""
        with self._lock:
            return self._any_route_signed

    def rule(self, rule_id: str) -> RuleHead | None:
        """A copy; ``None`` also for a rule in :attr:`broken`."""
        with self._lock:
            head = self._rules.get(rule_id)
        return None if head is None else _copy_head(head)

    def rule_names(self) -> dict[str, str]:
        """Id to name, without copies of the rules."""
        with self._lock:
            return {rule_id: head.name for rule_id, head in self._rules.items()}

    def rule_stamps(self) -> dict[str, RuleStamp]:
        """By id, without copies of the rules."""
        with self._lock:
            return {
                rule_id: RuleStamp(head.operation, head.enabled, head.rules_offset)
                for rule_id, head in self._rules.items()
            }

    def newest_rules_offset(self) -> int:
        """The highest offset in the rules topic that a current rule names; -1 without one."""
        with self._lock:
            offsets = [h.rules_offset for h in self._rules.values() if h.rules_offset is not None]
        return max(offsets, default=-1)

    def version_offsets(self, rule_id: str) -> dict[int, int]:
        """Version number to the offset of its record."""
        with self._lock:
            return dict(self._versions.get(rule_id, {}))

    def rules(self) -> list[RuleHead]:
        """Copies, by id."""
        with self._lock:
            heads = [self._rules[rule_id] for rule_id in sorted(self._rules)]
        return [_copy_head(head) for head in heads]  # the state never changes a document

    def plain_webhooks(self) -> frozenset[str]:
        """Ids of readable webhooks whose records hold their secrets in plain text, as format 1
        wrote them."""
        with self._lock:
            return frozenset(self._plain)

    def has_webhook(self, webhook_id: str) -> bool:
        """Also one whose record cannot be read."""
        with self._lock:
            return webhook_id in self._webhooks or ("webhook", webhook_id) in self._broken

    def webhook(self, webhook_id: str) -> WebhookDefinition | None:
        """``None`` when it is not known, or its record cannot be read."""
        with self._lock:
            found = self._webhooks.get(webhook_id)
        return None if found is None else dataclasses.replace(found, headers=dict(found.headers))

    def webhooks(self) -> list[WebhookDefinition]:
        """Oldest first."""
        with self._lock:
            return [
                dataclasses.replace(w, headers=dict(w.headers))
                for w in sorted(self._webhooks.values(), key=lambda w: (w.created_at_ms, w.id))
            ]

    def streams(self) -> dict[str, StreamSchema]:
        """By name."""
        with self._lock:
            return {
                name: StreamSchema(dict(s.fields), s.description)
                for name, s in sorted(self._streams.items())
            }


def _copy_head(head: RuleHead) -> RuleHead:
    return dataclasses.replace(head, document=copy.deepcopy(head.document))


def _set(items: dict[str, Any], name: str, value: Any) -> None:
    if value is None:
        items.pop(name, None)
    else:
        items[name] = value


def meta_route_need(rule: Rule, meta: Meta) -> tuple[str, tuple[str, ...], tuple[str, ...]] | None:
    """The routed topic, sources and key fields of the route of ``rule`` under ``meta``, or
    ``None`` (:func:`route_need`)."""
    need = route_need(
        rule,
        events_topic=meta.events_topic,
        default_stream=meta.default_stream,
        shared=meta.shared,
        key_fields=meta.event_key_fields,
    )
    return None if need is None else (routed_topic(need[1]), *need)


def rebuilt_routes(
    heads: Iterable[RuleHead],
    meta: Meta | None,
    before: Mapping[str, Route],
    broken: Collection[str] = (),
) -> dict[str, Route | None]:
    """The route records that make the routes those of all ``heads`` under ``meta``: every route
    that differs from ``before``, and a tombstone (``None``) for a route of ``before`` or a topic
    of ``broken`` that no rule needs. For a change of ``["meta"]`` and for an import, which
    concern every rule; a change of some rules needs only theirs
    (:meth:`patternstudio.api.config_store._View.routes`). A rule that cannot be read keeps the
    routes that it is in, with their sources."""
    found: dict[str, tuple[set[str], tuple[str, ...], set[str]]] = {}

    def add(topic: str, sources: Iterable[str], key_fields: tuple[str, ...], rule_id: str) -> None:
        entry = found.setdefault(topic, (set(), key_fields, set()))
        entry[0].update(sources)
        entry[2].add(rule_id)

    for head in heads:
        if not head.enabled:
            continue
        try:
            rule = readable_rule(head).rule
        except UnreadableRule:
            for topic, route in before.items():
                if head.rule_id in route.rules:
                    add(topic, route.sources, route.key_fields, head.rule_id)
            continue
        need = None if meta is None else meta_route_need(rule, meta)
        if need is not None:
            add(need[0], need[1], need[2], head.rule_id)
    after = {
        topic: Route(tuple(sorted(sources)), key_fields, topic, tuple(sorted(rules)))
        for topic, (sources, key_fields, rules) in found.items()
    }
    out: dict[str, Route | None] = {t: r for t, r in after.items() if before.get(t) != r}
    out |= {t: None for t in sorted((before.keys() | set(broken)) - after.keys())}
    return dict(sorted(out.items()))

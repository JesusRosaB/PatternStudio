"""Compares the rules topic, which the workers read, with the config topic (design 6.3).

Both are written in one transaction, so they differ only after a record that did not come through
the config topic (an API of 2.0 that still runs, a write by hand), or if the rules topic was made
again. A rule is right in the rules topic if its newest record there is the one that the config
topic names. Such a foreign record is

* **at the start** counted, logged and replaced (:func:`repair`), in the same way as a record that
  is missing;
* **later** counted and logged only (:class:`ForeignRules`). Two programs that both correct the
  other one would never come to an end.

A rule that is switched off and has no record is right too: Kafka removes old tombstones. Of a rule
that this release refuses, the record holds the document as it is stored: each worker decides
whether it can run it. A rule whose own record in the config topic cannot be read is left alone.

**Signed records (R19).** With a writer that signs, a record is right only if it is signed with the
key of this instance. The config topic is not signed, so what it holds is not proof enough to sign
a rule (security review of 3.0, I1): a rule that would run is signed again, in the format of this
release (``ir_version`` 3), only in place of a record that the config topic names, equal to it,
and signed with a trusted key: this instance's or the one before it
(``PATTERNSTUDIO_API_RULES_PREVIOUS_PUBLIC_KEY_FILE``, for a new pair). Any other is left as it is,
and named in an error. One exception, asked for by hand once, in step 3 of the upgrade from 2.1:
with ``PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once`` (:attr:`RuleSigner.sign_unsigned`) every rule
is signed while no record that this instance has read of the rules topic, and no route record,
carries a signature at all (2.1 signed nothing). If one does, the start ends with code 2
(:class:`SettingRefused`): the setting must not stay. There is no such exception without the
setting: unsigned records that the config topic alone vouches for could be anybody's. Route
records are signed again in the same way (:func:`_resign_routes`). They are counted apart from
foreign records.

**What is compared must be of the same time.** The rules topic is read after the state was noted
(``known``); a rule that was changed since then is skipped, as that change wrote both topics.
"""

from __future__ import annotations

import dataclasses
import json
import logging
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from functools import partial
from typing import Any

from patternstudio.api.config_reader import ConfigFollower, TopicFollower
from patternstudio.api.config_records import (
    FORMAT,
    ConfigState,
    Key,
    Meta,
    RuleHead,
    RuleStamp,
    readable_rule,
    rebuilt_routes,
)
from patternstudio.api.config_writer import (
    ConfigWriter,
    Draft,
    OutcomeUnknown,
    RulesBusy,
    WriterUnavailable,
)
from patternstudio.api.secret_box import SecretBox, key_id
from patternstudio.api.store import UnreadableRule
from patternstudio.ir.upgrade import upgrade
from patternstudio.runtime.contracts import Headers, shown
from patternstudio.runtime.kafka_logs import LogLimit, left_out
from patternstudio.runtime.rule_signing import HEADER, RuleSigner

log = logging.getLogger("patternstudio.api")

__all__ = [
    "ForeignRules",
    "ImportPending",
    "LookAgain",
    "RepairReport",
    "RulesFollower",
    "RulesTopic",
    "StartRefused",
    "repair",
    "rotate_secret_key",
    "settle_meta",
]

BATCH_RULES = 200
BATCH_BYTES = 4_000_000
"""Of one transaction, which has 10 s."""
ATTEMPT_S = 10.0
NAMED = 10  # ids in one line of the log

NewestRules = Mapping[str, tuple[int, bytes | None]]
"""Rule id to the offset and the value of its newest record; ``None`` is a tombstone."""
Signatures = Mapping[str, tuple[int, bytes | None]]
"""Rule id to the offset and the signature header of its newest record; ``None``: it has none."""


class StartRefused(Exception):
    """This instance must not run with this config topic. The text is for the log."""


class SettingRefused(StartRefused):
    """A setting that must be removed; the start ends with code 2."""


class LookAgain(StartRefused):
    """Rules were changed while the topics were compared, so newer records may say otherwise. After
    some more looks it is a reason not to start."""


class ImportPending(StartRefused):
    """An import into the config topic has begun and not ended: the rules that it has not written
    yet are live in the rules topic, so nothing may be compared or repaired before its end."""


def check_no_import(topic: str, state: ConfigState) -> None:
    """Raises :class:`ImportPending`; inside the transaction, against the state at its barrier."""
    meta = state.meta
    if meta is not None and meta.importing is not None:
        raise ImportPending(
            f"an import into config topic {topic!r} has begun and not ended ({meta.importing})"
        )


class RulesTopic:
    """The newest record of each rule. Thread-safe. For a :class:`TopicFollower`."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._position = 0
        self._newest: dict[str, tuple[int, bytes | None]] = {}
        self._signatures: dict[str, tuple[int, bytes | None]] = {}
        self._any_signed = False

    @property
    def position(self) -> int:
        return self._position

    def advance(self, position: int) -> None:
        with self._lock:
            self._position = max(self._position, position)

    def apply(self, offset: int, key: bytes, value: bytes | None, headers: Headers = ()) -> None:
        with self._lock:
            self._position = max(self._position, offset + 1)
            try:
                rule_id = key.decode("utf-8")
            except UnicodeDecodeError:
                rule_id = ""
            if rule_id:
                self._newest[rule_id] = (offset, value or None)
                found = [v for name, v in headers if name == HEADER]
                self._any_signed = self._any_signed or bool(found)
                # several are as good as none: the workers refuse such a record
                self._signatures[rule_id] = (offset, found[0] if len(found) == 1 else None)
            else:  # the workers skip it as well
                log.warning("record at offset %d of the rules topic names no rule", offset)

    def newest(self) -> dict[str, tuple[int, bytes | None]]:
        with self._lock:
            return dict(self._newest)

    def signatures(self) -> dict[str, tuple[int, bytes | None]]:
        """Of the newest record of each rule. Read after :meth:`newest`, they may be of newer
        records: :func:`repair` takes a signature only of the record that it compares."""
        with self._lock:
            return dict(self._signatures)

    def any_signed(self) -> bool:
        """Whether any record read so far, not only a newest one, carries a signature."""
        with self._lock:
            return self._any_signed

    def offsets(self) -> dict[str, int]:
        """Of the newest records; those of tombstones negative, as ``-1 - offset``."""
        with self._lock:
            return {r: at if value else -1 - at for r, (at, value) in self._newest.items()}


class RulesFollower(TopicFollower[RulesTopic]):
    """Follows the rules topic."""

    kind = "rules"


# -- the settings of the deployment ---------------------------------------------------------------


def settle_meta(
    writer: ConfigWriter,
    expected: Meta,
    newest_rules: NewestRules,
    *,
    rules_changed: int | None = None,
    timeout_s: float = 60.0,
) -> None:
    """Write ``["meta"]`` into an empty config topic, or check that it fits this instance.

    A config topic without any rule beside a rules topic with rules is refused, with ``["meta"]`` or
    not: :func:`repair` would take all of them away from the workers. So whatever brings rules in
    from elsewhere (an import) must write them into the config topic before an instance starts.
    ``rules_changed`` is :attr:`ConfigState.rules_changed` before ``newest_rules`` was read. If it
    is another one now, a live rule may be one that was made and deleted since, or not:
    :class:`LookAgain`, with newer records.

    One setting can change, once and in one direction: the events topic becomes a shared one
    (:func:`check_meta`). The rest of ``["meta"]`` stays as it is, but for the format: a topic of
    format 1 moves to format 2 in one transaction (:func:`moved`). Its secret key is the current
    key of the writer's state, which must be the one that ``expected`` names. Webhooks of a topic of
    format 2 whose secrets are in plain text are encrypted, in the same transaction.

    If several instances start together, one writes it and the others compare. This is a transaction
    even if there is nothing to write, so it also shows whether this user may make changes. Raises
    :class:`StartRefused`."""

    sharing = False  # kept if the answer to the commit is lost and ``work`` runs again

    def work(state: ConfigState, operation: str) -> tuple[None, Draft | None]:
        nonlocal sharing
        check_key(writer.config_topic, expected, state.box)  # what this instance would write
        check_settings(writer.config_topic, state, expected)
        check_no_import(writer.config_topic, state)
        live = sorted(rule_id for rule_id, (_, value) in newest_rules.items() if value)
        if live and not state.holds_rules:
            same = rules_changed is None or rules_changed == state.rules_changed
            raise (StartRefused if same else LookAgain)(
                f"config topic {writer.config_topic!r} holds no rule, but rules topic "
                f"{writer.rules_topic!r} holds {len(live)} ({_some(live)}). This instance would "
                "take them away from the workers. Was the config topic deleted, or do the rules "
                "belong to an API with a database? To start without them, use a new config topic "
                "and a new rules topic, or write a tombstone for each of them into the rules topic"
            )
        found = state.meta
        if found is None:
            first = [(("meta",), expected), *route_records(state, expected)]
            return None, Draft([], lambda _: first)
        meta = found
        if found.shared != expected.shared:
            meta, sharing = dataclasses.replace(meta, shared=True), True
        routes = [] if meta == found else route_records(state, meta)  # in its transaction
        if found.format < FORMAT:
            move = moved(state, meta, expected.secret_key_id).config({}) + routes
            return None, Draft([], lambda _: move)
        records: list[tuple[Key, Any]] = [] if meta == found else [(("meta",), meta), *routes]
        # written in plain text after the move, by an instance of 2.1 that had not seen it
        plain = sorted(state.plain_webhooks())
        records += [(("webhook", w.id), w) for w in state.webhooks() if w.id in plain]
        resealed[:] = plain
        return None, Draft([], lambda _: records) if records else None

    resealed: list[str] = []
    _persist(writer, work, time.monotonic() + timeout_s)
    if resealed:
        log.warning(
            "config topic %r held webhooks with their secrets in plain text, written after it "
            "moved to format 2; they are encrypted now (%d): %s",
            *(writer.config_topic, len(resealed), _some(resealed)),
        )
    if sharing:
        log.warning(
            "events topic %r is now a shared one, and config topic %r says so. This cannot be "
            "undone: an instance without --shared-events-topic does not start any more. Every "
            "worker must run with --shared-events for the topic",
            *(expected.events_topic, writer.config_topic),
        )


def route_records(state: ConfigState, meta: Meta) -> list[tuple[Key, Any]]:
    """The route records that make the routes of ``state`` those of all its rules under ``meta``
    (:func:`~patternstudio.api.config_records.rebuilt_routes`): for a change of ``["meta"]``, in
    the same transaction."""
    broken = [str(key[1]) for key in state.broken if key[0] == "route"]
    found = rebuilt_routes(state.rules(), meta, state.routes, broken)
    return [(("route", topic), route) for topic, route in found.items()]


def moved(state: ConfigState, meta: Meta, secret_key_id: str) -> Draft:
    """``["meta"]`` of format 2 with ``secret_key_id``, and every webhook that can be read, sealed
    with the key of ``state`` by the writer: one transaction. It moves a topic of format 1 to
    format 2 (R18) and gives it another key (:func:`rotate_secret_key`). ``["meta"]`` comes first,
    so that a reader of format 1 stops before the first sealed record."""
    meta = dataclasses.replace(meta, format=FORMAT, secret_key_id=secret_key_id)
    records: list[tuple[Key, Any]] = [(("meta",), meta)]
    records += [(("webhook", hook.id), hook) for hook in state.webhooks()]
    return Draft([], lambda _: records)


@dataclass(frozen=True)
class Rotated:
    """What :func:`rotate_secret_key` did. ``unreadable``: ids of webhooks whose records could not
    be read, and so were not sealed again."""

    secret_key_id: str
    webhooks: int
    unreadable: list[str]


def rotate_secret_key(writer: ConfigWriter, *, timeout_s: float = 60.0) -> Rotated:
    """Seal every webhook again with the current key of the writer's state, and name that key in
    ``["meta"]``: one transaction (R18). The state must hold the key of the topic too, as its
    previous key. Raises :class:`StartRefused` if it does not, or there is no ``["meta"]``, or an
    import has not ended; nothing is written then."""
    topic = writer.config_topic
    done: list[Rotated] = []

    def work(state: ConfigState, operation: str) -> tuple[None, Draft | None]:
        found, box = state.meta, state.box
        if found is None:
            raise StartRefused(
                f'config topic {topic!r} holds no ["meta"]: there is no key to change'
            )
        if box is None:
            raise StartRefused("a rotation needs the new key and the key of the topic")
        check_key(topic, found, box)
        check_no_import(topic, state)
        new = key_id(box.current)
        unreadable = sorted(str(key[1]) for key in state.broken if key[0] == "webhook")
        done[:] = [Rotated(new, len(state.webhooks()), unreadable)]
        return None, moved(state, found, new)

    writer.run(work, timeout_s)
    return done[-1]


def check_settings(topic: str, state: ConfigState, expected: Meta) -> None:
    """Raises :class:`StartRefused` if the topic belongs to other instances or to something else,
    or its secrets are sealed with a key that ``state`` does not hold."""
    if state.meta is not None:
        check_meta(topic, state.meta, expected)
        check_key(topic, state.meta, state.box)
    elif not state.empty:
        raise StartRefused(
            f"config topic {topic!r} holds records, but none with the key "
            '["meta"], which names the settings of its instances. Is it the right --config-topic?'
        )


def check_meta(topic: str, found: Meta, expected: Meta) -> None:
    """Raises :class:`StartRefused` if instances with these settings must not work together: they
    would send the events of one key to different partitions, or the rules to different workers.

    No reason to refuse: the topic had one stream and is a shared one for this instance, and nothing
    else differs. Instances that still run without the option take events of the default stream only
    and write them without a name, with the same keys. That means the same stream, **unless the
    workers have --stream-field**: then a field of the event names another one. So that option must
    wait until every instance has this one, and the workers have read what was written before. The
    other way round is refused, as there may be rules that join streams by then."""
    names = {
        "event_key_fields": "event key fields (PATTERNSTUDIO_API_EVENT_KEY_FIELDS)",
        "events_topic": "events topic (--events-topic or --shared-events-topic)",
        "rules_topic": "rules topic (--rules-topic)",
        "default_stream": "default stream (TOPIC=STREAM of the events topic)",
        "shared": "several streams in the events topic (--shared-events-topic)",
    }
    differ = [name for name in names if getattr(found, name) != getattr(expected, name)]
    wrong = [
        f"{names[name]} is {_shown(getattr(found, name))} there and "
        f"{_shown(getattr(expected, name))} here"
        for name in differ
    ]
    if differ and not (differ == ["shared"] and expected.shared):
        raise StartRefused(
            f"config topic {topic!r} belongs to instances with other settings: {'; '.join(wrong)}"
        )


def check_key(topic: str, found: Meta, box: SecretBox | None) -> None:
    """Raises :class:`StartRefused` if the topic is of format 2 and ``box`` does not hold its key.
    The text names both key ids, never a key."""
    if found.format < 2:
        return
    held = () if box is None else box.key_ids()
    if found.secret_key_id in held:
        return
    here = " and ".join(held) or "none"
    raise StartRefused(
        f"config topic {topic!r} holds secrets sealed with the key {found.secret_key_id}, and this "
        f"instance holds the key {here} (PATTERNSTUDIO_API_SECRET_KEY_FILE, and "
        "--previous-secret-key-file during a rotation): start it with the key file of the others"
    )


def _shown(value: object) -> str:
    return repr(",".join(value) if isinstance(value, tuple) else value)


def _some(ids: Sequence[str]) -> str:
    more = len(ids) - NAMED
    return ", ".join(map(shown, ids[:NAMED])) + (f" and {more} more" if more > 0 else "")


# -- the repair -----------------------------------------------------------------------------------


@dataclass(frozen=True)
class RepairReport:
    """Rule ids. ``published``: a record was written, for a rule that is off or gone a tombstone.
    ``foreign``: the record that was there did not come through the config topic. ``unsigned``: it
    did, but it was not signed with the key of this instance (R19). ``untrusted``: rules that would
    run and whose record no trusted key signed: they were not signed (security review of 3.0, I1).
    ``routes``: routed topics whose route records were signed again."""

    published: list[str]
    foreign: list[str]
    unsigned: list[str] = dataclasses.field(default_factory=list)
    untrusted: list[str] = dataclasses.field(default_factory=list)
    routes: list[str] = dataclasses.field(default_factory=list)


@dataclass(frozen=True)
class _Fix:
    rule_id: str
    head: RuleHead | None  # None: there is no such rule
    value: bytes | None  # for the rules topic


def repair(
    writer: ConfigWriter,
    reader: ConfigFollower,
    newest_rules: NewestRules,
    *,
    known: Mapping[str, RuleStamp] | None = None,
    end: int | None = None,
    timeout_s: float = 60.0,
    signatures: Signatures | None = None,
    any_signed: bool = True,
) -> RepairReport:
    """Write every rule again whose newest record is wrong. ``newest_rules`` was read after
    ``known`` was noted (by default: the state now); ``end`` is the end of the rules topic at that
    time, which tells a topic that was made again. With ``signatures`` of the same records and a
    writer that signs, a record that is not signed with its key is wrong too. ``any_signed``:
    whether any record read of the rules topic carries a signature. Nothing is written if nothing
    is wrong.

    Raises what :meth:`ConfigWriter.run` raises if that does not work for ``timeout_s``."""
    state = reader.state
    known = state.rule_stamps() if known is None else known
    signer = writer.signer
    signed: Callable[[str, int, bytes | None], bool] | None = None
    trusted: Callable[[str, int, bytes | None], bool] | None = None
    first = False
    if signer is not None and signatures is not None:
        signed = partial(_signed, signer, writer.rules_topic, signatures)
        # 2.1 signed nothing: the start that the operator asks for (once) signs what the config
        # topic holds, if nothing carries a signature yet. Else only records that a trusted key
        # signed are signed again
        first = signer.sign_unsigned and _nothing_signed(state, signatures, any_signed)
        if signer.sign_unsigned and not first:
            raise SettingRefused(
                f"PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once: rules topic {writer.rules_topic!r} "
                f"or config topic {writer.config_topic!r} already holds a signed record, so this "
                "is not the upgrade from 2.1, and nothing is signed that way: remove the setting"
            )
        if not first:
            trusted = partial(_trusted, signer, writer.rules_topic, signatures)
    fixes, foreign, unsigned, untrusted = _compare(state, newest_rules, known, end, signed, trusted)
    if first:
        log.warning(
            "no record of rules topic %r is signed: as PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once "
            "asks, this instance signs every rule of config topic %r. Remove the setting now",
            *(writer.rules_topic, writer.config_topic),
        )
    if untrusted:
        log.error(
            "config topic %r holds rules whose records in rules topic %r are not signed with a "
            "key that this instance trusts; they are NOT signed, and workers with the public key "
            "do not run them (%d): %s. Something without the key wrote them, or the key was "
            "changed, or these are the rules of 2.1: "
            "give the public key before it in PATTERNSTUDIO_API_RULES_PREVIOUS_PUBLIC_KEY_FILE, "
            "or change or delete the rules through an API with the key; after 2.1, see step 3 "
            "of the upgrade (PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once)",
            *(writer.config_topic, writer.rules_topic, len(untrusted), _some(untrusted)),
        )
    if unsigned:
        log.warning(
            "rules topic %r holds records that are not signed with the key %s of this instance; "
            "they are written again, signed (%d): %s",
            *(writer.rules_topic, signer.key_id if signer else "-", len(unsigned), _some(unsigned)),
        )
    if foreign:
        log.warning(
            "rules topic %r holds records that did not come through the config topic; they are "
            "replaced (%d): %s",
            *(writer.rules_topic, len(foreign), _some(foreign)),
        )
    broken = sorted(str(key[1]) for key in state.broken if key[0] == "rule")
    if broken:
        log.warning(
            "config topic %r holds records of rules that cannot be read; what rules topic %r has "
            "for them is not compared and stays as it is (%d): %s",
            *(writer.config_topic, writer.rules_topic, len(broken), _some(broken)),
        )
    until = time.monotonic() + timeout_s
    published: list[str] = []
    for batch in _batches(fixes):
        published += _persist(
            writer, _rewrite(batch, writer.config_topic), until, rules_topic_may_be_new=True
        )
    if published:
        log.warning(
            "rules topic %r did not hold every rule as the config topic has it; written again "
            "(%d): %s",
            *(writer.rules_topic, len(published), _some(published)),
        )
    routes = _resign_routes(writer, state, until, first) if signer is not None else []
    if first:  # the line that step 3 of the upgrade waits for
        log.warning(
            "the rules (%d) and routes (%d) of config topic %r are signed: start this instance "
            "again without PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED",
            *(len(published), len(routes), writer.config_topic),
        )
    return RepairReport(published, foreign, unsigned, untrusted, routes)


def _nothing_signed(state: ConfigState, signatures: Signatures, any_signed: bool) -> bool:
    if any_signed or any(header is not None for _, header in signatures.values()):
        return False
    return not state.any_route_signed()


def _resign_routes(
    writer: ConfigWriter, state: ConfigState, until: float, first: bool
) -> list[str]:
    """Sign again every route record that is not signed with the key of the writer, but with a
    trusted one (with every one at the start that signs unsigned rules once, as the rules): the
    routers and the workers check routes with the same public keys as rules. One transaction. The
    routed topics."""
    signer = writer.signer
    assert signer is not None
    topic = writer.config_topic
    again: dict[str, Any] = {}
    refused: list[str] = []
    for routed, (key, value, header) in state.route_records().items():
        if signer.signed(topic, key, value, header):
            continue
        if first or signer.verified(topic, key, value, header):
            again[routed] = state.routes.get(routed)
        else:
            refused.append(routed)
    if refused:
        log.error(
            "config topic %r holds routes that are not signed with a key that this instance "
            "trusts; they are NOT signed, and routers and workers with the public key do not use "
            "them (%d): %s",
            *(topic, len(refused), _some(refused)),
        )
    if not again:
        return []

    def work(now: ConfigState, operation: str) -> tuple[list[str], Draft | None]:
        check_no_import(topic, now)
        routes = now.routes  # a route that changed since was signed by its change
        records: list[tuple[Key, Any]] = [
            (("route", t), r) for t, r in again.items() if r is not None and routes.get(t) == r
        ]
        draft = Draft([], lambda _: records) if records else None
        return [str(key[1]) for key, _ in records], draft

    written = _persist(writer, work, until)
    if written:
        log.warning(
            "config topic %r held routes that were not signed with the key %s of this instance; "
            "they are written again, signed (%d): %s",
            *(topic, signer.key_id, len(written), _some(written)),
        )
    return written


def _trusted(
    signer: RuleSigner,
    topic: str,
    signatures: Signatures,
    rule_id: str,
    offset: int,
    value: bytes | None,
) -> bool:
    """Whether the record of ``rule_id`` at ``offset`` is signed with a key that ``signer``
    trusts: its own, or one before it."""
    at, header = signatures.get(rule_id, (None, None))
    return at == offset and signer.verified(topic, rule_id.encode(), value, header)


def _signed(
    signer: RuleSigner,
    topic: str,
    signatures: Signatures,
    rule_id: str,
    offset: int,
    value: bytes | None,
) -> bool:
    """Whether the record of ``rule_id`` at ``offset`` is signed with the key of ``signer``."""
    at, header = signatures.get(rule_id, (None, None))
    return at == offset and signer.signed(topic, rule_id.encode(), value, header)


def _compare(
    state: ConfigState,
    newest_rules: NewestRules,
    known: Mapping[str, RuleStamp],
    end: int | None,
    signed: Callable[[str, int, bytes | None], bool] | None = None,
    trusted: Callable[[str, int, bytes | None], bool] | None = None,
) -> tuple[list[_Fix], list[str], list[str], list[str]]:
    """With ``trusted``, a rule that would run is written only in place of a record that
    ``trusted`` accepts: one that the config topic names, equal to it. A tombstone can only stop a
    rule, and is written as before."""
    now = state.rule_stamps()
    broken = {str(key[1]) for key in state.broken if key[0] == "rule"}
    fixes: list[_Fix] = []
    foreign: list[str] = []
    unsigned: list[str] = []
    untrusted: list[str] = []
    for rule_id in sorted((now.keys() | newest_rules.keys()) - broken):
        stamp = now.get(rule_id)
        if stamp != known.get(rule_id):
            continue
        at, found = newest_rules.get(rule_id, (None, None))
        if stamp is None:
            if found is not None:
                fixes.append(_Fix(rule_id, None, None))
                foreign.append(rule_id)
            continue
        head = state.rule(rule_id)
        if head is None or head.operation != stamp.operation:
            continue
        value, refused = _record_of(head)
        named = at == head.rules_offset
        verified = False
        if at is None:
            right = value is None or (refused and named)  # named: it was never published
        else:
            right = named and (refused or _equal(found, value))
            if not right:
                foreign.append(rule_id)
            elif signed is not None and not signed(rule_id, at, found):
                right = False
                verified = trusted is not None and trusted(rule_id, at, found)
                if trusted is None or verified:
                    unsigned.append(rule_id)
        old_topic = end is not None and head.rules_offset is not None and head.rules_offset >= end
        if not right or old_topic:
            if value is not None and trusted is not None and not verified:
                untrusted.append(rule_id)
                continue
            fixes.append(_Fix(rule_id, head, value))
    return fixes, foreign, unsigned, untrusted


def _record_of(head: RuleHead) -> tuple[bytes | None, bool]:
    """What the rules topic should hold, and whether this release refuses the rule."""
    if not head.enabled:
        return None, False
    try:
        return readable_rule(head).rule.model_dump_json().encode(), False
    except UnreadableRule:
        return json.dumps(head.document, ensure_ascii=False).encode(), True


def _equal(found: bytes | None, expected: bytes | None) -> bool:
    if found is None or expected is None or found == expected:
        return found == expected
    try:  # another release may write fields that this one does not know, or leave some out,
        # or the format 2 of 2.x: equal once upgraded
        return upgrade(json.loads(found)).model_dump_json().encode() == expected
    except (ValueError, RecursionError):
        return False


def _batches(fixes: Sequence[_Fix]) -> list[list[_Fix]]:
    batches: list[list[_Fix]] = []
    size = 0
    for fix in fixes:
        length = 2 * len(fix.value or b"")  # it is in both topics
        if not batches or len(batches[-1]) >= BATCH_RULES or size + length > BATCH_BYTES:
            batches.append([])
            size = 0
        batches[-1].append(fix)
        size += length
    return batches


def _rewrite(
    batch: Sequence[_Fix], topic: str
) -> Callable[[ConfigState, str], tuple[list[str], Draft | None]]:
    def work(state: ConfigState, operation: str) -> tuple[list[str], Draft | None]:
        check_no_import(topic, state)
        now = state.rule_stamps()
        left = {
            fix.rule_id: fix
            for fix in batch
            if (None if fix.head is None else fix.head.operation)
            == (now[fix.rule_id].operation if fix.rule_id in now else None)
        }

        def config(offsets: Mapping[str, int]) -> list[tuple[Key, Any]]:
            return [
                (
                    ("rule", rule_id),
                    dataclasses.replace(
                        fix.head, rules_offset=offsets[rule_id], operation=operation
                    ),
                )
                for rule_id, fix in left.items()
                if fix.head is not None
            ]

        rules = [(rule_id, fix.value) for rule_id, fix in left.items()]
        return list(left), Draft(rules, config) if left else None

    return work


def _persist[T](
    writer: ConfigWriter,
    work: Callable[[ConfigState, str], tuple[T, Draft | None]],
    until: float,
    *,
    rules_topic_may_be_new: bool = False,
) -> T:
    """At the start nobody waits for an answer, so a change is tried for longer. ``work`` must be
    one that does no harm if it is done twice."""
    logs = LogLimit()
    while True:
        try:
            limit = max(1.0, min(ATTEMPT_S, until - time.monotonic()))
            return writer.run(work, limit, rules_topic_may_be_new=rules_topic_may_be_new).value
        except (RulesBusy, OutcomeUnknown, WriterUnavailable) as exc:
            if time.monotonic() >= until or writer.closed:
                raise
            more = logs.check(type(exc).__name__)
            if more is not None:
                log.warning("start: %s; trying again%s", exc, left_out(more))
            time.sleep(0.5)


# -- while the instance runs ----------------------------------------------------------------------


class ForeignRules:
    """Counts the records that did not come through the config topic.

    The two topics are read by two clients, so one may be ahead of the other for a moment. A
    difference counts only if it is still the same after both have confirmed that they had read
    everything there was when it was first seen."""

    def __init__(
        self,
        reader: ConfigFollower,
        rules: RulesFollower,
        *,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self.count = 0
        self._reader = reader
        self._rules = rules
        self._monotonic = monotonic
        self._seen: dict[str, tuple[int, RuleStamp | None, float]] = {}
        self._counted: dict[str, int] = {}  # rule id to the record, until it is replaced

    def add(self, count: int) -> None:
        """Those that the repair found."""
        self.count += count

    def check(self) -> None:
        """For one thread."""
        stamps, offsets = self._reader.state.rule_stamps(), self._rules.state.offsets()
        broken = {str(key[1]) for key in self._reader.state.broken if key[0] == "rule"}
        now = self._monotonic()
        seen: dict[str, tuple[int, RuleStamp | None, float]] = {}
        foreign: list[str] = []
        for rule_id, at in offsets.items():
            stamp = stamps.get(rule_id)
            offset = at if at >= 0 else -1 - at
            if rule_id in broken or (at < 0 if stamp is None else offset == stamp.rules_offset):
                continue
            before = self._seen.get(rule_id)
            if before is None or before[:2] != (offset, stamp):
                seen[rule_id] = (offset, stamp, now)
                continue
            seen[rule_id] = before
            age = now - before[2]
            if (
                self._counted.get(rule_id) != offset
                and self._reader.confirmed_age_s() < age
                and self._rules.confirmed_age_s() < age
            ):
                self._counted[rule_id] = offset
                foreign.append(rule_id)
        self._seen = seen
        self._counted = {r: at for r, at in self._counted.items() if r in seen}
        if foreign:
            self.count += len(foreign)
            log.error(
                "rules topic %r got records that did not come through the config topic (%d): %s. "
                "Is an older API still running? The workers use them. The next start of an "
                "instance replaces them, and so does a change of the rule",
                *(self._rules.topic, len(foreign), _some(foreign)),
            )

"""The runtime behind the API: ``Backend`` protocol and its ``Deployer`` adapter.

Implementations: :class:`patternstudio.api.embedded.EmbeddedBackend` (in-process engine) and
the Kafka backend (separate workers).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any, NamedTuple, Protocol, TypedDict, runtime_checkable

from patternstudio.api.alerts import Subscription
from patternstudio.api.deploy import DeployError
from patternstudio.api.store import StoredRule
from patternstudio.ir.models import Rule


class BackendError(Exception):
    """The backend could not do what was asked. Messages must hold no paths or secrets."""

    failed: tuple[int, ...] | None = None
    """Raised by ``ingest``: the events to send again (see ``IngestResult``). ``None``: all."""


class PartitionKeyMismatch(BackendError):
    """The events are not keyed in a way that keeps each partition of the rule together."""

    def __init__(self, event_key_fields: tuple[str, ...], partition_by: tuple[str, ...]) -> None:
        super().__init__("the rule's partition_by does not fit the event key fields")
        self.event_key_fields = event_key_fields
        self.partition_by = partition_by


class SplitStreams(BackendError):
    """A part of the rule needs the events of several streams, which this backend never joins."""

    def __init__(self, streams: Sequence[str]) -> None:
        super().__init__("the rule needs the events of several streams together")
        self.streams = tuple(streams)


class InvalidStreamName(BackendError):
    """No event can name these streams of the rule, so their events never come."""

    def __init__(self, streams: Sequence[str]) -> None:
        super().__init__("the rule reads a stream that no event can name")
        self.streams = tuple(streams)


class RouteTopicMissing(BackendError):
    """The routed topic of a rule does not exist, and this API may not create it."""

    def __init__(self, topic: str) -> None:
        super().__init__(f"routed topic {topic!r} is missing and may not be created")
        self.topic = topic


class RouteTopicCollides(RouteTopicMissing):
    """The routed topic cannot be made: ``other`` differs from it only in ``.`` and ``_``, which
    Kafka takes as one character. Another try does not help."""

    def __init__(self, topic: str, other: str) -> None:
        super().__init__(topic)
        self.other = other


class RouteTopicLimit(BackendError):
    """The routed topic of a rule does not exist, and ``limit`` routed topics do: no other one is
    made (``PATTERNSTUDIO_API_MAX_ROUTED_TOPICS``)."""

    def __init__(self, topic: str, limit: int) -> None:
        super().__init__(f"routed topic {topic!r} is not made: {limit} routed topics exist")
        self.topic = topic
        self.limit = limit


class Rejection(TypedDict):
    index: int
    reason: str


@dataclass(frozen=True)
class IngestResult:
    accepted: int
    rejected: list[Rejection] = field(default_factory=list)
    failed: list[int] = field(default_factory=list)
    """Those of ``rejected`` that were valid but not stored or processed, or perhaps not: to be sent
    again. The others would be rejected again."""


class AlertFeed(Protocol):
    """Recent alerts and live subscriptions (see :class:`patternstudio.api.alerts.AlertBuffer`)."""

    @property
    def latest_seq(self) -> int: ...

    def query(
        self, *, rule_id: str | None = None, since_ms: int | None = None, limit: int = 100
    ) -> list[dict[str, Any]]: ...

    def events_after(self, seq: int) -> list[dict[str, Any]]: ...

    def subscribe(self) -> Subscription: ...


class AlertsNotRead(Exception):
    """The alerts topic was not read yet, so nothing can be said about the alerts."""


class TooManyReplays(Exception):
    """As many streams as allowed read old alerts from the topic."""


class StreamStep(NamedTuple):
    """One thing that a stream tells its client; without ``alert`` and ``gap`` only its position."""

    cursor: str
    """Where the client is after this step."""
    alert: dict[str, Any] | None = None
    gap: bool = False
    """Alerts before ``cursor`` may be lost."""


class AlertStreamSource(Protocol):
    """The alerts for one client, from its cursor on. ``get`` for one thread at a time."""

    @property
    def dropped(self) -> bool:
        """The client was too slow. It can come back with its last cursor."""
        ...

    @property
    def closed(self) -> bool: ...

    def get(self, timeout_s: float) -> StreamStep | None:
        """``None`` after ``timeout_s``, or once closed or dropped."""
        ...

    def cursor(self) -> str | None:
        """The position after the last step; it also moves over what is no alert. ``None``: not
        known yet."""
        ...

    def close(self) -> None:
        """Never waits; idempotent."""
        ...


@runtime_checkable
class CursorFeed(AlertFeed, Protocol):
    """A feed whose positions mean the same on every instance. Its ``query`` gives each alert a
    ``cursor`` and no ``seq``."""

    def latest_cursor(self) -> str:
        """Raises :class:`AlertsNotRead`."""
        ...

    def subscribe_from(self, cursor: str | None) -> AlertStreamSource:
        """The alerts after ``cursor``, or from now on. A text that is no cursor is a gap. Raises
        :class:`AlertsNotRead`, :class:`TooManyReplays` or ``TooManySubscribers``."""
        ...


class Backend(Protocol):
    """Where rules run. Every method may be called from any thread.

    **Bounded time:** ``apply_rule`` and ``remove_rule`` run under the app-wide rule write
    lock, so they must return or raise :class:`BackendError` within a bounded time; a backend
    that talks to a network needs a timeout. One that hangs blocks every rule change.

    **Lifecycle:** the app re-publishes the stored rules *before* it calls ``start``, so
    ``apply_rule`` must work on a backend that was not started yet.

    **Reads never wait for matching:** ``info`` and ``alerts`` are called on every request, so
    they must not block on a lock that is held while events are processed.
    """

    def start(self) -> None: ...

    def stop(self) -> None: ...

    def check_rule(self, rule: Rule) -> None:
        """Raise :class:`PartitionKeyMismatch`, :class:`SplitStreams` or :class:`InvalidStreamName`
        when this backend can never run ``rule`` correctly. No I/O: called before the rule is
        stored."""
        ...

    def rule_warnings(self, rule: Rule) -> list[str]:
        """What the author of ``rule`` should know about this backend (at most 160 characters
        each); no I/O."""
        ...

    def apply_rule(self, rule: Rule) -> None:
        """Insert or replace ``rule``; raises :class:`BackendError`."""
        ...

    def remove_rule(self, rule_id: str) -> None:
        """Remove a rule (no-op when unknown); raises :class:`BackendError`."""
        ...

    def ingest(
        self,
        stream: str,
        events: Sequence[dict[str, Any]],
        event_ids: Sequence[tuple[str, int]] | None = None,
    ) -> IngestResult:
        """Offer events already validated by :mod:`patternstudio.api.ingest`.

        ``event_ids``: with an ``Idempotency-Key``, the id ``(key, position)`` of each event
        (:mod:`patternstudio.runtime.event_dedup`); an event whose id was stored within the
        window must count once. Only passed when there is a key.

        The indexes of ``rejected`` and ``failed`` refer to ``events``. Raises
        :class:`BackendError` when no event was confirmed."""
        ...

    def note_rejected(self, count: int) -> None:
        """The API rejected ``count`` events before ``ingest``: add them to ``rejected``."""
        ...

    def alerts(self) -> AlertFeed: ...

    def info(self) -> dict[str, Any]:
        """JSON-ready state: ``mode``, ``rules_loaded`` and the counters ``accepted``,
        ``rejected``, ``alerts`` and ``ingest_errors``. A backend that drops late events also
        reports ``late_dropped``, and one whose events of all streams go to one topic
        ``shared_events``."""
        ...


@runtime_checkable
class Routes(Protocol):
    """A backend that can run rules over several topics or keyed by any field through a route
    (R28): the Kafka backend with the state in the config topic."""

    def ensure_route_topic(self, rule: Rule) -> str | None:
        """Make the routed topic of ``rule`` if it needs one that does not exist; its name, or
        ``None`` when the rule needs no route. I/O, bounded: called before the change. Raises
        :class:`RouteTopicMissing` when the topic is missing and may not be made, and
        :class:`BackendError` when the brokers do not answer."""
        ...


class BackendDeployer:
    """Implements ``Deployer`` over a :class:`Backend`."""

    def __init__(self, backend: Backend) -> None:
        self._backend = backend

    def apply(self, stored: StoredRule) -> None:
        if not stored.rule.enabled:
            self.remove(stored.rule.id)
            return
        try:
            self._backend.apply_rule(stored.rule)
        except BackendError as exc:
            # class name only: the text of a backend error is not trusted to be clean
            raise DeployError(
                f"the backend could not apply the rule ({type(exc).__name__})"
            ) from None

    def remove(self, rule_id: str) -> None:
        try:
            self._backend.remove_rule(rule_id)
        except BackendError as exc:
            raise DeployError(
                f"the backend could not remove the rule ({type(exc).__name__})"
            ) from None

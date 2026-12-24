"""Watermark policies of the worker.

After every step (for an event-time policy, also after every record, see Time domain) the worker
asks the partition's policy for a new watermark (:meth:`WatermarkPolicy.advance`) and calls
``engine.on_watermark`` with it when it is strictly greater than that partition's last watermark:
deadlines (absence, ``within`` expiry) fire and state TTL eviction runs on that call. A policy is
pure with respect to time: it reads the clock only through the explicit ``now_ms`` argument, so it
is testable without a clock.

**Per-partition state.** A policy keeps its state keyed by ``partition``. The worker treats
the configured policy as a *prototype*: every owned ``(topic, partition)`` gets its own
``copy.deepcopy`` on assignment, dropped on revoke and on a partition reset, so a rebalance
never carries stale state and two topics with the same partition number never share state.
After a restore the worker's own guard (never below the snapshot's ``watermark``) makes the
watermark resume from the snapshot even though the fresh policy copy starts empty.

**Time domain.** A policy with the class attribute ``event_time = True`` derives its watermark
from event timestamps, so the worker runs every rule on them, processing-time rules included (one
engine has one watermark), and asks for the watermark after every record. An event is then late, and
a deadline due, depending on the records before it in the partition and nothing else: not on how
many records a poll returned, nor on where a crash made the worker start again. With any other
policy, or none, processing-time rules use the arrival time of the record and the watermark moves
once per step. While events wait in the log, the ``now_ms`` of such a policy is the time of the
newest record processed instead of the clock (module doc of the worker, Backlog).

**Monotonic.** Both policies below never return a value lower than or equal to one they
returned before for the same partition (``None`` instead); the worker checks again against
the partition's last watermark (which also covers a restored one).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import ClassVar, Protocol, runtime_checkable

_MIN_INT64 = -(2**63)
_MAX_INT64 = 2**63 - 1


@runtime_checkable
class WatermarkPolicy(Protocol):
    """Decides the watermark of a partition after each worker step."""

    def advance(self, partition: int, event_ts: int | None, now_ms: int) -> int | None:
        """New watermark for ``partition`` or ``None`` (no change).

        ``event_ts`` is the greatest event timestamp the partition processed during the step, or
        the timestamp of the record just processed (``None`` when there was no event), ``now_ms``
        the worker clock. The result must be an ``int`` in the int64 range; the worker
        ignores anything else."""
        ...


def _check_int(name: str, value: object, minimum: int) -> None:
    if type(value) is not int or value < minimum:
        raise ValueError(f"{name} must be an int >= {minimum}, got {value!r}")


@dataclass
class ProcessingTimeWatermark:
    """Watermark = the worker clock, at most once every ``tick_ms`` per partition.

    The first call for a partition returns ``now_ms``; later calls return ``now_ms`` once
    ``tick_ms`` elapsed since the last tick. If the clock jumped backwards (``now_ms`` below
    the last tick) the interval restarts at ``now_ms`` and nothing is returned until the
    clock passes the last returned watermark again (never backwards). ``event_ts`` is
    ignored: processing-time deadlines fire with the clock, also when no record arrives.

    **Caveats.** (1) Unsafe for ``time_semantics="event"`` rules: the engine has one watermark,
    so with the clock as watermark such rules drop as late every event older than ``now -
    allowed_lateness_ms`` and their deadlines fire by wall clock (the worker logs a warning and
    counts ``metrics["semantics_mismatch"]`` once per such rule). (2) Not replay-deterministic:
    an event that arrives after the deadline tick cancels nothing, but a replay processes it
    before that tick, so after a crash
    the replayed match **set** may differ; only the ``match_id`` of a given match is stable.
    Use :class:`EventTimeWatermark` for event-time rules and whenever replays must reproduce
    the same matches.
    """

    tick_ms: int = 1000
    _last_tick: dict[int, int] = field(default_factory=dict, init=False, repr=False, compare=False)
    _last_wm: dict[int, int] = field(default_factory=dict, init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        _check_int("tick_ms", self.tick_ms, 1)

    def advance(self, partition: int, event_ts: int | None, now_ms: int) -> int | None:
        last = self._last_tick.get(partition)
        if last is not None:
            if now_ms < last:  # clock jumped backwards: restart the interval
                self._last_tick[partition] = now_ms
                return None
            if now_ms - last < self.tick_ms:
                return None
        self._last_tick[partition] = now_ms
        previous = self._last_wm.get(partition)
        if previous is not None and now_ms <= previous:
            return None
        self._last_wm[partition] = now_ms
        return now_ms


@dataclass
class EventTimeWatermark:
    """Watermark = greatest event ts seen in the partition - ``max_out_of_orderness_ms`` - 1.

    The ``- 1`` follows the engine contract: a watermark ``W`` promises no further event with
    ``ts <= W``, while an event with ts equal to the greatest seen (minus the bound) may still
    come. Without it a deadline equal to such a timestamp would fire before a tying event
    (e.g. a cancelling ``B`` at exactly ``start + within``) is seen, and the outcome would
    depend on batching. It only moves when events arrive, unless ``idle_timeout_ms`` is set:
    a partition that processed no event for ``idle_timeout_ms`` of processing time (counted
    from its last event, or from its first ``advance`` call if it never had one) is **idle**
    and its watermark moves to ``now_ms - idle_timeout_ms - max_out_of_orderness_ms - 1`` when
    that is higher, so absences and expiries of a quiet partition still fire. That idle rule
    assumes event timestamps are epoch milliseconds comparable with the worker clock (as
    decoded records are). A backwards clock jump restarts the idle interval. Results are
    clamped to the int64 range.
    """

    event_time: ClassVar[bool] = True

    max_out_of_orderness_ms: int = 0
    idle_timeout_ms: int | None = None
    _max_ts: dict[int, int] = field(default_factory=dict, init=False, repr=False, compare=False)
    _last_active: dict[int, int] = field(
        default_factory=dict, init=False, repr=False, compare=False
    )
    _last_wm: dict[int, int] = field(default_factory=dict, init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        _check_int("max_out_of_orderness_ms", self.max_out_of_orderness_ms, 0)
        if self.idle_timeout_ms is not None:
            _check_int("idle_timeout_ms", self.idle_timeout_ms, 1)

    def advance(self, partition: int, event_ts: int | None, now_ms: int) -> int | None:
        bound = self.max_out_of_orderness_ms
        last_active = self._last_active.setdefault(partition, now_ms)
        candidate: int | None = None
        if event_ts is not None:
            self._last_active[partition] = now_ms
            max_ts = self._max_ts.get(partition)
            if max_ts is None or event_ts > max_ts:
                self._max_ts[partition] = event_ts
        else:
            if now_ms < last_active:  # clock jumped backwards: restart the idle interval
                self._last_active[partition] = last_active = now_ms
            timeout = self.idle_timeout_ms
            if timeout is not None and now_ms - last_active >= timeout:
                candidate = now_ms - timeout - bound - 1
        max_ts = self._max_ts.get(partition)
        if max_ts is not None:
            by_events = max_ts - bound - 1
            candidate = by_events if candidate is None else max(candidate, by_events)
        if candidate is None:
            return None
        candidate = min(max(candidate, _MIN_INT64), _MAX_INT64)
        previous = self._last_wm.get(partition)
        if previous is not None and candidate <= previous:
            return None
        self._last_wm[partition] = candidate
        return candidate

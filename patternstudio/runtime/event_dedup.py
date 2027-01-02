"""Resent events, as one server and the workers drop them (R25 of 3.0).

A client that did not learn whether a batch was stored sends it again, the same events in the same
order with the same ``Idempotency-Key``. The API gives each event the id ``<key>/<position>``
(its index in the request): one server passes it to :class:`EventDedup` in front of its engine,
and the Kafka backend writes it in the header :data:`EVENT_ID_HEADER` of each record, for the
workers. A direct producer may set that header to any text that is unique per event; a text whose
part after the last ``/`` is no position is one id as a whole (see :func:`parse_event_id`).

The rule: an event is a **repeat** if an event with the same id was seen while its key was last
seen at most ``window_ms`` before (``at_ms`` of one server is its clock, that of a worker the
append time of the record). Each copy counts as seen at its own time, so a key stays known while
it is sent again within the window.

The state is kept per key, as the set of positions seen (runs of positions as ranges, so a batch of
1000 events is one entry), with two limits:

* **Time.** A key not seen for more than ``window_ms`` is forgotten: a resend after that counts
  again.
* **Size.** At most ``max_keys`` keys (``MAX_KEYS``) are kept; past that the key seen longest ago
  is forgotten first, and the rule is best effort. ``shed`` counts them, the first one is logged,
  and :attr:`EventDedup.warning` is the health warning ``event_dedup_shedding`` from then on. A
  worker keeps one state per partition and one bound over all of them, in which a key counts once
  however many partitions hold it (a batch whose events have different partition keys is in
  several): :class:`SharedKeys`.

A worker takes the id from the header with :func:`read_event_id`, which refuses a key longer than
an ``Idempotency-Key`` may be (``MAX_KEY_CHARS``) or an empty one: such an event has no id, and is
never dropped. An id that a router set (``route:<topic>:<partition>:<offset>``,
:data:`ROUTE_ID_PREFIX`) is no id either: the copies of a router are exact already (Kafka
transactions), and each such id would take a key.

:meth:`EventDedup.snapshot` and :meth:`EventDedup.restore` carry the state over a restart (one
server: in its engine snapshot) or a takeover (a worker: in the partition snapshot).
"""

from __future__ import annotations

import logging
from bisect import bisect_right
from collections import OrderedDict
from collections.abc import Iterator, Mapping
from typing import Any

log = logging.getLogger("patternstudio.event_dedup")

EVENT_ID_HEADER = "patternstudio-event-id"
"""Kafka header of an event: ``<key>/<position>``, or any text unique per event."""
DEFAULT_WINDOW_MS = 600_000
"""10 minutes."""
MAX_KEYS = 200_000
"""Most keys that one state keeps."""
SHEDDING_WARNING = "event_dedup_shedding"
"""The health warning once a key was shed because of ``max_keys``."""
MAX_KEY_CHARS = 128
"""Longest key of an id that a worker takes, as the longest ``Idempotency-Key``."""

ROUTE_ID_PREFIX = b"route:"
"""The start of an id that a router gives a copy of an event without one (R28)."""

EventId = tuple[str, int | None]
"""The key, and the position of the event in its batch (``None``: the whole id is the key)."""


def event_id(key: str, position: int) -> bytes:
    """The value of :data:`EVENT_ID_HEADER` for the event at ``position`` of a batch."""
    return f"{key}/{position}".encode()


def parse_event_id(value: bytes) -> EventId:
    """``b"k/12"`` is ``("k", 12)``. A value whose part after the last ``/`` is not a position
    written as the API writes it (decimal ASCII digits without a leading zero) is a key of its own
    with the position ``None``: ``b"a/b"`` is ``("a/b", None)``. Bytes that are no UTF-8 are kept
    as they are (surrogate escapes), so two different values never give the same id."""
    text = value.decode("utf-8", "surrogateescape")
    key, slash, tail = text.rpartition("/")
    if slash and tail.isascii() and tail.isdigit() and (tail == "0" or tail[0] != "0"):
        return key, int(tail)
    return text, None


def read_event_id(value: bytes | None) -> EventId | None:
    """The id in the value of :data:`EVENT_ID_HEADER` (:func:`parse_event_id`), or ``None`` when
    it has none that counts: no value, an empty key, or a key of more than ``MAX_KEY_CHARS``
    characters. A direct producer may write any header, and each key takes memory."""
    if value is None or len(value) > 4 * MAX_KEY_CHARS + 21:  # UTF-8, a slash and an int64
        return None
    if bytes(value).startswith(ROUTE_ID_PREFIX):  # of a router: not a resent event
        return None
    key, position = parse_event_id(value)
    if not key or len(key) > MAX_KEY_CHARS:
        return None
    return key, position


class SnapshotError(ValueError):
    """What :meth:`EventDedup.restore` was given is no snapshot of :meth:`EventDedup.snapshot`."""


class _Seen:
    """The positions seen of one key, as sorted disjoint ranges ``[start, end)``."""

    __slots__ = ("bare", "ends", "last_ms", "starts")

    def __init__(self, last_ms: int) -> None:
        self.last_ms = last_ms
        self.starts: list[int] = []
        self.ends: list[int] = []
        self.bare = False  # the id without a position

    def has(self, position: int | None) -> bool:
        if position is None:
            return self.bare
        i = bisect_right(self.starts, position) - 1
        return i >= 0 and position < self.ends[i]

    def add(self, position: int | None) -> bool:
        """Note ``position``; whether it was there already."""
        if position is None:
            found, self.bare = self.bare, True
            return found
        starts, ends = self.starts, self.ends
        i = bisect_right(starts, position) - 1
        if i >= 0 and position < ends[i]:
            return True
        left = i >= 0 and ends[i] == position
        right = i + 1 < len(starts) and starts[i + 1] == position + 1
        if left and right:
            ends[i] = ends[i + 1]
            del starts[i + 1], ends[i + 1]
        elif left:
            ends[i] = position + 1
        elif right:
            starts[i + 1] = position
        else:
            starts.insert(i + 1, position)
            ends.insert(i + 1, position + 1)
        return False


class EventDedup:
    """The rule of the module doc for one worker or one server. Not thread-safe."""

    def __init__(self, window_ms: int = DEFAULT_WINDOW_MS, max_keys: int = MAX_KEYS) -> None:
        if type(window_ms) is not int or window_ms <= 0:
            raise ValueError(f"window_ms must be a positive int, got {window_ms!r}")
        if type(max_keys) is not int or max_keys < 1:
            raise ValueError(f"max_keys must be a positive int, got {max_keys!r}")
        self.window_ms = window_ms
        self.max_keys = max_keys
        self.shed = 0
        """Keys forgotten because of ``max_keys``."""
        self.repeats = 0
        """Events found to be repeats."""
        self._keys: OrderedDict[str, _Seen] = OrderedDict()  # the key seen longest ago first
        self._snapshot: dict[str, Any] | None = None  # that of the state as it is, once made
        self._shared: SharedKeys | None = None  # the bound, when it is shared (``SharedKeys``)

    def __len__(self) -> int:
        """How many keys are kept."""
        return len(self._keys)

    def __contains__(self, key: object) -> bool:
        return key in self._keys

    def keys(self) -> Iterator[str]:
        """The keys kept, the one seen longest ago first."""
        return iter(self._keys)

    @property
    def warning(self) -> str | None:
        """:data:`SHEDDING_WARNING` once a key was shed, else ``None``."""
        return SHEDDING_WARNING if self.shed else None

    def is_repeat(self, event_id: EventId, at_ms: int) -> bool:
        """What :meth:`seen` would answer, without remembering anything. A caller that must not
        remember an event it did not store asks this first and calls :meth:`seen` once it did
        (under one lock with the storing, so that two copies are not both stored)."""
        key, position = event_id
        if self._shared is not None:
            self._shared._settle()
        entry = self._keys.get(key)
        return entry is not None and at_ms - entry.last_ms <= self.window_ms and entry.has(position)

    def seen(self, event_id: EventId, at_ms: int) -> bool:
        """Whether the event is a repeat of one seen before. It is remembered either way."""
        key, position = event_id
        self._snapshot = None
        if self._shared is not None:
            self._shared._settle()  # before this state changes: the order counts it as it was
        self._expire(at_ms)
        entry = self._keys.get(key)
        new = entry is None
        if entry is None or at_ms - entry.last_ms > self.window_ms:
            entry = self._keys[key] = _Seen(at_ms)
        else:
            entry.last_ms = max(entry.last_ms, at_ms)
        self._keys.move_to_end(key)
        if self._shared is not None:
            self._shared._saw(key, new)
        repeat = entry.add(position)
        if repeat:
            self.repeats += 1
        else:
            self._bound()
        return repeat

    def _expire(self, at_ms: int) -> None:
        horizon = at_ms - self.window_ms
        while self._keys:
            first = next(iter(self._keys.values()))
            if first.last_ms >= horizon:
                return
            key, _ = self._keys.popitem(last=False)
            if self._shared is not None:
                self._shared._forgot(key)

    def _forget(self, key: str) -> None:
        """Drop ``key`` because of the shared bound, which has counted it."""
        if self._keys.pop(key, None) is not None:
            self._snapshot = None

    def _bound(self) -> None:
        if self._shared is not None:
            self._shared.bound()
            return
        while len(self._keys) > self.max_keys:
            self._keys.popitem(last=False)
            self.shed += 1
            if self.shed == 1:
                log.warning(
                    "more than %d keys of resent events to remember: the oldest are forgotten, "
                    "and a resend of one of them is counted again (%s)",
                    self.max_keys,
                    SHEDDING_WARNING,
                )

    # ------------------------------------------------------------------ snapshot
    def snapshot(self) -> dict[str, Any]:
        """JSON-ready state: ``{"keys": [[key, last_ms, [[start, end], ...], bare], ...]}``, the
        key seen longest ago first. A state that did not change since the last call gives the
        same object again, which the caller must not change."""
        if self._snapshot is None:
            self._snapshot = {
                "keys": [
                    [
                        key,
                        s.last_ms,
                        [[a, b] for a, b in zip(s.starts, s.ends, strict=True)],
                        s.bare,
                    ]
                    for key, s in self._keys.items()
                ]
            }
        return self._snapshot

    @classmethod
    def restore(cls, data: Mapping[str, Any], window_ms: int, max_keys: int) -> EventDedup:
        """The state of :meth:`snapshot`, with the window and the bound of now: when there are
        more keys than ``max_keys``, the newest are kept and the others count in ``shed``. Raises
        :class:`SnapshotError` (a ``ValueError``) for what is no snapshot."""
        out = cls(window_ms, max_keys)
        keys = data.get("keys") if isinstance(data, Mapping) else None
        if not isinstance(keys, list):
            raise SnapshotError("not a snapshot of resent events")
        for item in keys:
            if not isinstance(item, list) or len(item) != 4:
                raise SnapshotError("not a key of resent events")
            key, last_ms, ranges, bare = item
            if not isinstance(key, str) or not _is_int(last_ms) or type(bare) is not bool:
                raise SnapshotError("not a key of resent events")
            entry = _Seen(last_ms)
            entry.bare = bare
            end = -1
            for pair in ranges if isinstance(ranges, list) else [None]:
                if not isinstance(pair, list) or len(pair) != 2 or not all(map(_is_int, pair)):
                    raise SnapshotError("not a range of positions")
                if not end < pair[0] < pair[1]:  # sorted, disjoint and not touching
                    raise SnapshotError("not a range of positions")
                entry.starts.append(pair[0])
                entry.ends.append(pair[1])
                end = pair[1]
            out._keys[key] = entry
            out._keys.move_to_end(key)
        while len(out._keys) > max_keys:
            out._keys.popitem(last=False)
            out.shed += 1
        return out


class SharedKeys:
    """One bound of ``max_keys`` keys over several states, as a worker has for its partitions. A
    key counts once however many of the states hold it; past the bound the key whose last copy was
    read longest ago, in any state, is forgotten in all of them. ``shed`` counts them, the first
    one is logged, and :attr:`warning` is ``event_dedup_shedding`` from then on. A state takes part
    from :meth:`join` until :meth:`leave`. The keys of the states that joined are ordered when the
    bound is next used (a read of a state, :meth:`bound`, :meth:`leave`, ``len``), once for all
    the partitions of a rebalance, not once for each. Not thread-safe."""

    def __init__(self, max_keys: int = MAX_KEYS) -> None:
        if type(max_keys) is not int or max_keys < 1:
            raise ValueError(f"max_keys must be a positive int, got {max_keys!r}")
        self.max_keys = max_keys
        self.shed = 0
        """Keys forgotten because of ``max_keys``, also those that a state restored past its own
        bound had forgotten (:meth:`join`)."""
        # key -> how many states hold it, the key whose last copy was read longest ago first
        self._order: OrderedDict[str, int] = OrderedDict()
        self._states: list[EventDedup] = []
        self._joined = False  # states joined since the keys were last ordered
        self._logged = False

    def __len__(self) -> int:
        """How many different keys the states hold."""
        self._settle()
        return len(self._order)

    @property
    def warning(self) -> str | None:
        """:data:`SHEDDING_WARNING` once a key was shed, else ``None``."""
        return SHEDDING_WARNING if self.shed else None

    def join(self, state: EventDedup) -> None:
        """Count the keys of ``state`` in the bound from now on, and keep to it. The keys of all
        states are put in the order of the time at which each was last seen in any of them."""
        if state._shared is self:
            return
        if state._shared is not None:
            raise ValueError("the state is bound by other shared keys")
        state._shared = self
        self._states.append(state)
        if state.shed:
            self._count_shed(state.shed)
            state.shed = 0
        self._joined = True

    def _settle(self) -> None:
        """Order the keys if states joined since they were last ordered, and keep to the bound."""
        if self._joined:
            self._joined = False
            self._order_all()
            self._trim()

    def _order_all(self) -> None:
        """The keys of all states, in the order of the time at which each was last seen in any of
        them (on equal times, the order of before, then that of the states and their keys)."""
        newest: dict[str, int] = {}
        held: dict[str, int] = {}
        for member in self._states:
            for key, entry in member._keys.items():
                held[key] = held.get(key, 0) + 1
                if newest.get(key, entry.last_ms) <= entry.last_ms:
                    newest[key] = entry.last_ms
        old = list(self._order)  # on equal times the order of before
        rank = {key: n for n, key in enumerate(old)}
        ordered = sorted(newest, key=lambda key: (newest[key], rank.get(key, len(old))))
        self._order = OrderedDict((key, held[key]) for key in ordered)

    def leave(self, state: EventDedup) -> None:
        """Stop counting the keys of ``state`` (a partition that the worker no longer has)."""
        if state._shared is not self:
            return
        self._settle()
        state._shared = None
        self._states = [member for member in self._states if member is not state]
        for key in state._keys:
            self._forgot(key)

    def _saw(self, key: str, new: bool) -> None:
        """A state read a copy of ``key``; ``new``: it did not hold the key before."""
        self._order[key] = self._order.get(key, 0) + 1 if new else self._order.get(key, 1)
        self._order.move_to_end(key)

    def _forgot(self, key: str) -> None:
        """A state no longer holds ``key`` (out of the window)."""
        held = self._order.get(key)
        if held is None:
            return
        if held <= 1:
            del self._order[key]
        else:
            self._order[key] = held - 1

    def bound(self) -> None:
        """Forget keys in every state until at most ``max_keys`` are left."""
        self._settle()
        self._trim()

    def _trim(self) -> None:
        while len(self._order) > self.max_keys:
            key, _ = self._order.popitem(last=False)
            for state in self._states:
                state._forget(key)
            self._count_shed(1)

    def _count_shed(self, n: int) -> None:
        self.shed += n
        if not self._logged:
            self._logged = True
            log.warning(
                "more than %d keys of resent events to remember: the oldest are forgotten, "
                "and a resend of one of them is counted again (%s)",
                self.max_keys,
                SHEDDING_WARNING,
            )


def _is_int(value: object) -> bool:
    return type(value) is int

"""Whether a worker does its work: the answer of ``/healthz``, and the errors in the log.

A worker survives nearly every fault of Kafka by trying again, so a process that lives says little.
A worker that for a minute cannot read, write or save, or does not know whether it has every rule
change, is *not healthy*. It goes on trying, and is healthy again when it succeeds. Neither is one
that has too much to do: for a minute it has used nearly all the memory it may use, or for ten
minutes a partition has been more than a minute of work behind and has not caught up at all.

:class:`Monitor` runs in a thread of its own, because the worker may hang. Every ``every_s`` it asks
the brokers (:mod:`patternstudio.runtime.kafka_probe`), gives the answer to the rule feed, compares
it with what the event consumer sees, and writes an error when the worker stops being healthy. If
another broker has had records of a partition for ``RECONNECT_S`` that the event consumer does not
know of, while the partition reads nothing, the worker reads through a new consumer that starts at
that broker (``Monitor._reconnect``).

The ends are the last stable offsets (those of a ``read_committed`` reader), not the high
watermarks, for the rule feed and for a consumer of the events that reads ``read_committed`` (the
default): a transaction that is held open, on the events, routed or rules topics, is no missing
progress (R31). A consumer that does not get committed records past the end it knows is.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import deque
from collections.abc import Callable, Collection, Mapping
from typing import Protocol

from patternstudio.runtime.assignment import PARTIAL_ASSIGNMENT, IdleMember
from patternstudio.runtime.contracts import TopicPartition
from patternstudio.runtime.kafka_probe import View
from patternstudio.runtime.process_memory import MemoryUse, read_memory

logger = logging.getLogger(__name__)

UNHEALTHY_S = 60.0
MAX_NAMED = 3
BEHIND_S = 600.0
"""How long a partition may be behind without getting any closer to the end of its log."""
BEHIND_RECORDS = 1000
"""Fewer records than this are never called behind."""
MEMORY_SHARE = 0.9
RECONNECT_S = 20.0
"""How long another broker may have records of a partition past the end that its consumer knows,
while the partition reads nothing, before the consumer is replaced. librdkafka finds a new leader by
itself after an error or at the next metadata refresh (``topic.metadata.refresh.interval.ms``,
10 s), and a fetch that hangs ends after ``socket.timeout.ms`` (10 s): a consumer that can find the
new leader has found it by then."""
RECONNECT_EVERY_S = 30.0
"""The least time between two reconnects. It doubles while they do not help, up to
``RECONNECT_MAX_S``, and starts again once a reconnect helped for ``RECONNECT_MAX_S``."""
RECONNECT_MAX_S = 300.0
STATE_SHEDDING_WARNING = "state_shedding"
"""The warning of ``/healthz`` while the engine state is over its memory limit (R30): a key was shed
in the last ``SHEDDING_WINDOW_S`` (60 s) of :mod:`patternstudio.engine.engine`. It clears by
itself a minute after the last shed; the worker stays healthy, it sheds instead of running out of
memory."""


class _Pace:
    """Whether a partition keeps up: behind is more than what it processes in a minute."""

    def __init__(self, now: float, position: int) -> None:
        self.since = now  # when it was not behind, or last got closer than ever since then
        self.least: int | None = None  # how close that was; None: it was not behind
        self.lag = 0
        self._past: deque[tuple[float, int]] = deque([(now, position)])

    def set_back(self, position: int) -> bool:
        """By a reset or a new assignment: how close it was says nothing any more."""
        return position < self._past[-1][1]

    def look(self, now: float, position: int, end: int) -> None:
        past = self._past
        past.append((now, position))
        while len(past) > 2 and now - past[1][0] >= UNHEALTHY_S:
            past.popleft()
        self.lag = max(0, end - position)
        done = (position - past[0][1]) * UNHEALTHY_S / max(1.0, now - past[0][0])
        if self.lag < max(BEHIND_RECORDS, done):
            self.since, self.least = now, None
        elif self.least is None:
            self.least = self.lag
        elif self.lag < self.least:
            self.since, self.least = now, self.lag


class Reading(Protocol):
    """What the monitor asks the worker, from another thread."""

    def positions(self) -> Mapping[TopicPartition, tuple[int, int | None]]:
        """Of each partition that is being read: the next offset to process, and the end of the log
        that the consumer knows from its last fetch."""
        ...

    def troubles(self) -> Mapping[TopicPartition, tuple[int, str]]:
        """Partitions that make no progress: for how many ms, and why."""
        ...


class Feed(Protocol):
    def wanted(self) -> Collection[TopicPartition]: ...

    def offer(self, view: View) -> None: ...

    def trouble(self) -> str | None: ...


class Monitor:
    """``stuck()`` says why the main thread hangs, if it does. ``look=None``: no questions to the
    brokers (tests). ``idle`` notices a worker that joined its group and got no partition, while
    some have no owner; the worker then makes a new consumer."""

    def __init__(
        self,
        feed: Feed | None,
        look: Callable[[Collection[TopicPartition]], View] | None,
        stuck: Callable[[], str | None],
        *,
        every_s: float = 5.0,
        unhealthy_s: float = UNHEALTHY_S,
        monotonic: Callable[[], float] = time.monotonic,
        memory: Callable[[], MemoryUse | None] = read_memory,
        idle: IdleMember | None = None,
        committed: Callable[[Collection[TopicPartition]], View] | None = None,
        events_committed: bool = True,
    ) -> None:
        """``look`` gives the high watermarks, ``committed`` the ends for a ``read_committed``
        reader (the last stable offsets). The high watermark is past them while a transaction is
        open, and such a reader gets nothing of it. So the rule feed, which reads
        ``read_committed``, and the consumer of the events, unless ``events_committed`` is false
        (``isolation.level=read_uncommitted``), are judged by ``committed`` (R31): a transaction
        held open is no missing progress. Without ``committed`` all is judged by ``look``."""
        self._feed = feed
        self._idle = idle
        self._look = look
        self._committed = committed
        self._events_committed = events_committed
        self._stuck = stuck
        self._every_s = every_s
        self._unhealthy_s = unhealthy_s
        self._monotonic = monotonic
        self._memory = memory
        self._full: tuple[float, str] | None = None  # since when, and how much
        self._pace: dict[TopicPartition, _Pace] = {}
        self.worker: Reading | None = None
        """Set it once the worker exists."""
        # partition -> since when it is not read, its position then, and why
        self._unread: dict[TopicPartition, tuple[float, tuple[int, int | None], str]] = {}
        self._last_round = monotonic()
        self._next_reconnect = float("-inf")
        self._reconnect_wait = RECONNECT_EVERY_S
        self._reconnected_at: float | None = None
        self.reconnects = 0
        self._was: str | None = None
        self._stopping = threading.Event()
        self._hurry = threading.Event()
        self._thread = threading.Thread(target=self._run, name="patternstudio-health", daemon=True)

    def start(self) -> None:
        self._last_round = self._monotonic()
        self._thread.start()

    def stop(self) -> None:
        self._stopping.set()
        self._hurry.set()
        if self._thread.is_alive():
            self._thread.join(1)  # it may be waiting for a broker; it ends with the process

    def hurry(self) -> None:
        """Ask the brokers now. Any thread may call it."""
        self._hurry.set()

    def _run(self) -> None:
        while not self._stopping.is_set():
            self._hurry.clear()
            try:
                self.round()
            except Exception:
                logger.exception("the health check failed")
            self._hurry.wait(self._every_s)

    def round(self) -> None:
        """Look once, and log if the health changed."""
        full = _nearly_full(self._memory())
        since = self._full[0] if self._full else self._monotonic()
        self._full = None if full is None else (since, full)
        if self._look is not None:
            positions = self._positions()
            ruled = set(self._feed.wanted() if self._feed else ())
            stable = self._committed is not None
            events_stable = stable and self._events_committed
            # one look for the stable ends, one for the high watermarks, each only if needed
            of_stable = (ruled if stable else set()) | (set(positions) if events_stable else set())
            of_high = (set() if stable else ruled) | (set() if events_stable else set(positions))
            stable_view = self._committed(of_stable) if of_stable and self._committed else None
            high_view = self._look(of_high) if of_high else None
            if self._stopping.is_set():
                return
            feed_view = stable_view if stable else high_view
            if self._feed is not None and feed_view is not None:
                self._feed.offer(feed_view)
            events_view = stable_view if events_stable else high_view
            if of_stable or of_high:
                empty = View(self._monotonic(), False)
                self._compare(positions, events_view or empty, stable=events_stable)
            if events_view is not None:
                self._reconnect(events_view)
        self._check_idle()
        self._last_round = self._monotonic()
        why = self.why()
        if why is not None and why.split(":")[0] != (self._was or "").split(":")[0]:
            logger.error("not healthy: %s", why)
        elif why is None and self._was is not None:
            logger.warning("healthy again (it was: %s)", self._was)
        self._was = why

    def _check_idle(self) -> None:
        worker = self.worker
        if self._idle is None or worker is None:
            return
        # what the consumer owns: partitions that wait for the rules have no position yet
        owned = getattr(worker, "owned_partitions", None)
        if self._idle.check(owned() if callable(owned) else len(worker.positions())):
            again = getattr(worker, "resubscribe", None)
            if not callable(again):
                return
            if self._idle.reason == PARTIAL_ASSIGNMENT:  # it gives up what it owns first
                again(owned_too=True)
            else:
                again()

    def _positions(self) -> Mapping[TopicPartition, tuple[int, int | None]]:
        return {} if self.worker is None else self.worker.positions()

    def _compare(
        self,
        before: Mapping[TopicPartition, tuple[int, int | None]],
        view: View,
        *,
        stable: bool = False,
    ) -> None:
        """Which partitions have more than the consumer knows of. ``before`` was read before the
        look, so the consumer has had the time of one look to get there. ``stable``: ``view`` has
        the last stable offsets. The end that the consumer knows is the high watermark of its last
        fetch, past them while a transaction is open: the lag counts to the stable end then."""
        now = self._monotonic()
        after = self._positions()
        pace = {}
        for tp, (position, fetched) in after.items():
            known = view.ends.get(tp)
            end = known if stable and known is not None else max(known or 0, fetched or 0)
            was = self._pace.get(tp)
            if was is None or was.set_back(position):
                was = _Pace(now, position)
            was.look(now, position, end)
            pace[tp] = was
        self._pace = pace
        unread = {}
        for tp, seen in after.items():
            if tp not in before:
                continue
            known, fetched = view.ends.get(tp), seen[1]
            if known is None:
                why = "its leader does not answer"
            elif fetched is not None and known > fetched:
                why = f"the topic reaches {known}, but the consumer has seen only {fetched}"
            else:
                continue
            old = self._unread.get(tp)
            unread[tp] = old if old and old[1] == seen else (now, seen, why)
        self._unread = unread

    def _reconnect(self, view: View) -> None:
        """Replace the consumer of the events if, for ``RECONNECT_S``, another broker has had
        records of a partition past the end that the consumer knows, and the partition read nothing:
        its leader may be cut off from the other brokers, and goes on answering that there is
        nothing new. Not for a partition that is quiet (the consumer knows its end), slow (it
        reads), paused, or whose leader does not answer (nobody knows better), nor while the
        worker hangs."""
        worker = self.worker
        again = getattr(worker, "reconnect", None)
        if worker is None or not callable(again) or self._stuck() is not None:
            return
        now = self._monotonic()
        paused = getattr(worker, "paused_partitions", None)
        waiting = paused() if callable(paused) else set()
        late = {
            tp: f"the topic reaches {view.ends[tp]} at {view.where[tp]}, but the consumer has "
            f"seen only {fetched} (for {now - since:.0f} s)"
            for tp, (since, (_, fetched), _) in self._unread.items()
            if now - since >= RECONNECT_S
            and tp not in waiting
            and tp in view.where
            and fetched is not None
            and view.ends.get(tp, -1) > fetched
        }
        if not late:
            if self._reconnected_at is not None and now - self._reconnected_at >= RECONNECT_MAX_S:
                self._reconnect_wait = RECONNECT_EVERY_S  # the last one helped
            return
        if now < self._next_reconnect:
            return
        address = view.where[min(late)]
        if again(address) is False:  # it reads none of them: a reconnect would not help
            return
        logger.error(
            "events: no progress: %s. The broker that the consumer reads from may be cut off "
            "from the others; connecting again through %s",
            _named(late),
            address,
        )
        self.reconnects += 1
        self._reconnected_at = now
        self._next_reconnect = now + self._reconnect_wait
        self._reconnect_wait = min(2 * self._reconnect_wait, RECONNECT_MAX_S)

    def why(self) -> str | None:
        """Why the worker is not healthy; ``None`` if it is. For any thread."""
        stuck = self._stuck()
        if stuck is not None:
            return stuck
        now = self._monotonic()
        if self._look is not None and now - self._last_round > self._unhealthy_s:
            return f"check of the brokers: none ended for {now - self._last_round:.0f} s"
        idle = None if self._idle is None else self._idle.why
        if idle is not None:
            return f"events: {idle}"
        rules = None if self._feed is None else self._feed.trouble()
        if rules is not None:
            return f"rules: {rules}"
        bad = {
            tp: f"{why} (for {now - since:.0f} s)"
            for tp, (since, _, why) in self._unread.items()
            if now - since >= self._unhealthy_s
        }
        if self.worker is not None:
            for tp, (ms, why) in self.worker.troubles().items():
                if ms >= self._unhealthy_s * 1000:
                    bad[tp] = f"{why} (for {ms / 1000:.0f} s)"
        if bad:
            return f"events: no progress: {_named(bad)}"
        if self._full is not None and now - self._full[0] >= self._unhealthy_s:
            return self._full[1]
        behind = {
            tp: f"{pace.lag} events behind (not closer for {now - pace.since:.0f} s)"
            for tp, pace in self._pace.items()
            if now - pace.since >= BEHIND_S
        }
        if behind:
            return f"load: the worker does not keep up: {_named(behind)}"
        return None


def _named(partitions: Mapping[TopicPartition, str]) -> str:
    named = [f"{t}[{p}] {partitions[t, p]}" for t, p in sorted(partitions)[:MAX_NAMED]]
    more = len(partitions) - MAX_NAMED
    return "; ".join(named) + (f"; and {more} more" if more > 0 else "")


def _nearly_full(memory: MemoryUse | None) -> str | None:
    if memory is None or memory.limit is None or memory.used < MEMORY_SHARE * memory.limit:
        return None
    used, limit = memory.used >> 20, memory.limit >> 20
    return f"memory: {used} of {limit} MiB used: more state than this worker has room for"


def stalled(what: str, waiting: int, idle_s: float, done: str = "no progress") -> str | None:
    """The reason of ``/healthz`` of a process that has had ``waiting`` records to handle and has
    done nothing for ``idle_s`` (the router: no transaction committed); ``None`` before
    ``UNHEALTHY_S`` or with nothing to do."""
    if waiting <= 0 or idle_s < UNHEALTHY_S:
        return None
    return f"{what}: {done} for {idle_s:.0f} s, {waiting} records waiting"

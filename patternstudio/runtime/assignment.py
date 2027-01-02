"""A member of a consumer group that joined and got no partition, while some have no owner.

Right after a topic is created a consumer can join its group before the broker that leads the group
knows the partitions. It then gets nothing, and nothing makes the group share them out again: the
member reads nothing for ever, and says nothing. :class:`IdleMember` notices it: after ``EMPTY_S``
without a partition it asks the group, and if some partitions of the topics have no owner, it logs a
warning and asks for a new consumer. A member that owns nothing because the others own every
partition is fine, and stays so.

**Partial assignment** (R32, option ``partial``, for the consumer of the events of a worker, which
may read several topics). The group can be shared out while the brokers know only some of the
topics: the members own partitions of topic A, and those of topic B have no owner, for ever. So a
member that owns partitions asks the group every ``empty_s`` too. Once some partitions have had no
owner for ``empty_s`` (the same grace, 60 s by default; the client finds new partitions and topics
by itself within ``topic.metadata.refresh.interval.ms``, 10 s for the workers), ``why`` starts with
``partial_assignment`` and :meth:`IdleMember.check` returns true: the caller gives up its
partitions as in a rebalance and joins again with a new consumer. Every member of the group
notices it; the first rebalance that shares out everything ends it for all of them.
"""

from __future__ import annotations

import logging
import queue
import threading
import time
from collections.abc import Callable, Collection, Mapping
from typing import Any

logger = logging.getLogger(__name__)

EMPTY_S = 60.0
"""So long a member may own no partition before the group is asked about it."""
ASK_AGAIN_S = 10.0
"""After an answer that tells nothing, such as one during a rebalance, and after a new consumer."""
DEADLINE_S = 10.0
"""The longest that :meth:`IdleMember.check` waits for the group. A later answer is taken at the
next check."""
HANG_S = 120.0
"""A question that still runs after so long hangs: a warning says that the check is off."""

EMPTY_ASSIGNMENT = "empty_assignment"
PARTIAL_ASSIGNMENT = "partial_assignment"
"""The values of :attr:`IdleMember.reason`."""

GroupAsk = Callable[[], "tuple[int, int] | None"]
"""The partitions of the topics, and how many of them a member of the group owns; ``None`` while
the group is rebalancing or the brokers do not say. A group without members owns none: so is one
whose only member waits for the partitions before it joins."""


_Answers = queue.SimpleQueue["tuple[int, int] | None"]


class EmptyFor:
    """Whether something has been empty for ``limit_s``, counted from the first empty look."""

    def __init__(self, limit_s: float, monotonic: Callable[[], float] = time.monotonic) -> None:
        self.limit_s = limit_s
        self._monotonic = monotonic
        self._since: float | None = None

    def still(self, empty: bool) -> bool:
        """Note a look; whether it has been empty for ``limit_s`` now."""
        if not empty:
            self._since = None
            return False
        now = self._monotonic()
        if self._since is None:
            self._since = now
        return now - self._since >= self.limit_s

    def restart(self) -> None:
        """Count again from the next look."""
        self._since = None


class IdleMember:
    """See the module doc. :meth:`check` is called now and then with the number of partitions that
    the member owns; when it returns true, the caller makes a new consumer. ``why`` says what is
    wrong until the member owns a partition, or the group says that none is without an owner.

    After a new consumer the group is asked again every ``ASK_AGAIN_S``, so that a wrong answer
    costs little; the new consumer itself is replaced only after ``empty_s``. ``deadline_s``: the
    question runs in a thread of its own, and the check waits at most so long for it (a call of the
    client can ignore its timeout). An answer that comes later is taken at the next check; while
    the question still runs, no other one is begun. One that runs longer than ``hang_s`` is told
    once with a warning, as nothing is checked until it ends. ``None``: on the calling thread, for
    tests."""

    def __init__(
        self,
        what: str,
        topics: Collection[str],
        group: str,
        ask: GroupAsk,
        *,
        empty_s: float = EMPTY_S,
        deadline_s: float | None = DEADLINE_S,
        hang_s: float = HANG_S,
        monotonic: Callable[[], float] = time.monotonic,
        partial: bool = False,
    ) -> None:
        """``partial``: notice a partial assignment too (module doc)."""
        self.what = what
        self.partial = partial
        self._partial_since: float | None = None  # first answer with partitions without owner
        self._next_partial = float("-inf")
        self.deadline_s = deadline_s
        self.hang_s = hang_s
        # the question that runs: its thread, its answer, when it began, whether it was told
        self._pending: tuple[threading.Thread, _Answers, float, list[bool]] | None
        self._pending = None
        self.topics = tuple(topics)
        self.group = group
        self._ask = ask
        self._empty = EmptyFor(empty_s, monotonic)
        self._monotonic = monotonic
        self._next_ask = float("-inf")
        self.why: str | None = None
        self.reason: str | None = None
        """``EMPTY_ASSIGNMENT`` or ``PARTIAL_ASSIGNMENT`` while ``why`` says something."""

    def joined(self) -> None:
        """A new consumer joins: it gets the whole time."""
        self._empty.restart()

    def check(self, owned: int) -> bool:
        if owned:
            self._empty.still(False)
            self._next_ask = float("-inf")
            if self.reason != PARTIAL_ASSIGNMENT:
                self.why = self.reason = None
            return self.partial and self._check_partial(owned)
        due = self._empty.still(True)
        now = self._monotonic()
        if (not due and self.why is None) or now < self._next_ask:
            return False
        again = min(ASK_AGAIN_S, self._empty.limit_s)
        answer = self._answer()
        if answer is None:
            self._next_ask = now + again
            return False
        total, held = answer
        if held >= total:
            self.why = self.reason = None
            self._partial_since = None
            self._next_ask = now + self._empty.limit_s
            return False
        if not due:  # the new consumer has not had its time yet
            self._next_ask = now + again
            return False
        names = ", ".join(map(repr, self.topics))
        self.reason = EMPTY_ASSIGNMENT
        self.why = (
            f"this member of group {self.group!r} has had no partition of topic {names} for "
            f"{self._empty.limit_s:.0f} s, but {total - held} of {total} have no owner: it joins "
            "again with a new consumer"
        )
        logger.warning("%s: %s", self.what, self.why)
        self._empty.restart()
        self._empty.still(True)  # the new consumer begins now
        self._next_ask = now + again
        return True

    def _check_partial(self, owned: int) -> bool:
        """A member that owns ``owned`` partitions, while others may have no owner (module doc)."""
        now = self._monotonic()
        if now < self._next_partial:
            return False
        limit = self._empty.limit_s
        again = min(ASK_AGAIN_S, limit)
        answer = self._answer()
        if answer is None:
            self._next_partial = now + again
            return False
        total, held = answer
        if held >= total:
            self._partial_since = None
            self.why = self.reason = None
            self._next_partial = now + limit
            return False
        if self._partial_since is None:
            self._partial_since = now
        self._next_partial = now + again
        if now - self._partial_since < limit:
            return False
        names = ", ".join(map(repr, self.topics))
        self.reason = PARTIAL_ASSIGNMENT
        self.why = (
            f"{PARTIAL_ASSIGNMENT}: this member of group {self.group!r} owns {owned} partitions, "
            f"but {total - held} of {total} partitions of topic {names} have had no owner for "
            f"{limit:.0f} s: it gives up its partitions and joins again with a new consumer"
        )
        logger.warning("%s: %s", self.what, self.why)
        self._partial_since = now  # the new consumer gets the whole time
        return True

    def _answer(self) -> tuple[int, int] | None:
        if self.deadline_s is None:
            return self._call()
        if self._pending is not None:
            running, waiting, began, told = self._pending
            alive = running.is_alive()  # before the queue: else an answer could be missed
            if not waiting.empty():
                self._pending = None
                late: tuple[int, int] | None = waiting.get()
                return late
            if not alive:
                self._pending = None
            else:  # not one more client while this one hangs
                if not told[0] and time.monotonic() - began > self.hang_s:
                    told[0] = True
                    logger.warning(
                        "%s: the question to group %r about topic %s has had no answer for %.0f "
                        "s: an empty assignment is not noticed until it ends",
                        *(self.what, self.group, ", ".join(map(repr, self.topics)), self.hang_s),
                    )
                return None
        got: _Answers = queue.SimpleQueue()
        thread = threading.Thread(
            target=lambda: got.put(self._call()), name="group-question", daemon=True
        )
        self._pending = (thread, got, time.monotonic(), [False])
        thread.start()
        try:
            answer = got.get(timeout=self.deadline_s)
        except queue.Empty:
            logger.debug("the group %r gave no answer in %s s yet", self.group, self.deadline_s)
            return None
        self._pending = None
        return answer

    def _call(self) -> tuple[int, int] | None:
        try:
            return self._ask()
        except Exception as exc:  # noqa: BLE001 - any client error is no answer
            logger.debug("the group %r could not be asked: %s", self.group, type(exc).__name__)
            return None


def ask_group(
    bootstrap: str,
    config: Mapping[str, Any],
    group: str,
    topics: Collection[str],
    timeout_s: float,
    *,
    admin: Callable[[], Any] | None = None,
) -> GroupAsk:
    """Asks the brokers (:data:`GroupAsk`); ``config`` may hold the options of another client.
    Needs Describe on the group, which Read gives. ``admin`` replaces the client in tests.

    One client asks every question, as :class:`IdleMember` asks one at a time; after an error the
    next question makes a new one."""
    wanted = tuple(topics)
    kept: list[Any] = []

    def new_admin() -> Any:
        from patternstudio.runtime.kafka import admin_client

        return admin_client(bootstrap, config)

    make = admin or new_admin

    def ask() -> tuple[int, int] | None:
        if not kept:
            kept.append(make())
        try:
            return _asked(kept[0])
        except BaseException:
            kept.clear()
            raise

    def _asked(client: Any) -> tuple[int, int] | None:
        from confluent_kafka import ConsumerGroupState

        total = 0
        for topic in wanted:
            found = client.list_topics(topic, timeout=timeout_s).topics.get(topic)
            if found is None or found.error is not None:
                return None
            total += len(found.partitions)
        [future] = client.describe_consumer_groups([group], request_timeout=timeout_s).values()
        described = future.result(timeout_s + 1)
        # while it rebalances nobody owns anything; an empty group has nobody who could
        unsettled = (
            ConsumerGroupState.PREPARING_REBALANCING,
            ConsumerGroupState.COMPLETING_REBALANCING,
            ConsumerGroupState.UNKNOWN,
        )
        if described.state in unsettled:
            return None
        held = {
            (part.topic, part.partition)
            for member in described.members
            for part in member.assignment.topic_partitions
            if part.topic in wanted
        }
        return total, len(held)

    return ask

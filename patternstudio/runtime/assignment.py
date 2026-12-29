"""A member of a consumer group that joined and got no partition, while some have no owner.

Right after a topic is created a consumer can join its group before the broker that leads the group
knows the partitions. It then gets nothing, and nothing makes the group share them out again: the
member reads nothing for ever, and says nothing. :class:`IdleMember` notices it: after ``EMPTY_S``
without a partition it asks the group, and if some partitions of the topics have no owner, it logs a
warning and asks for a new consumer. A member that owns nothing because the others own every
partition is fine, and stays so.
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
"""The longest that a question to the group may take."""

GroupAsk = Callable[[], "tuple[int, int] | None"]
"""The partitions of the topics, and how many of them a member of the group owns; ``None`` while
the group is rebalancing or the brokers do not say. A group without members owns none: so is one
whose only member waits for the partitions before it joins."""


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
    question runs in a thread of its own and is no answer after so long (a call of the client can
    ignore its timeout); while it still runs, no other one is begun. ``None``: on the calling
    thread, for tests."""

    def __init__(
        self,
        what: str,
        topics: Collection[str],
        group: str,
        ask: GroupAsk,
        *,
        empty_s: float = EMPTY_S,
        deadline_s: float | None = DEADLINE_S,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self.what = what
        self.deadline_s = deadline_s
        self._running: threading.Thread | None = None
        self.topics = tuple(topics)
        self.group = group
        self._ask = ask
        self._empty = EmptyFor(empty_s, monotonic)
        self._monotonic = monotonic
        self._next_ask = float("-inf")
        self.why: str | None = None

    def joined(self) -> None:
        """A new consumer joins: it gets the whole time."""
        self._empty.restart()

    def check(self, owned: int) -> bool:
        if owned:
            self._empty.still(False)
            self.why = None
            self._next_ask = float("-inf")
            return False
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
            self.why = None
            self._next_ask = now + self._empty.limit_s
            return False
        if not due:  # the new consumer has not had its time yet
            self._next_ask = now + again
            return False
        names = ", ".join(map(repr, self.topics))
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

    def _answer(self) -> tuple[int, int] | None:
        if self.deadline_s is None:
            return self._call()
        if self._running is not None and self._running.is_alive():
            return None  # the last question hangs: not one more client
        got: queue.SimpleQueue[tuple[int, int] | None] = queue.SimpleQueue()
        self._running = threading.Thread(
            target=lambda: got.put(self._call()), name="group-question", daemon=True
        )
        self._running.start()
        try:
            return got.get(timeout=self.deadline_s)
        except queue.Empty:
            logger.debug("the group %r gave no answer in %s s", self.group, self.deadline_s)
            return None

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
    Needs Describe on the group, which Read gives. ``admin`` replaces the client in tests."""
    wanted = tuple(topics)

    def new_admin() -> Any:
        from patternstudio.runtime.kafka import admin_client

        return admin_client(bootstrap, config)

    make = admin or new_admin

    def ask() -> tuple[int, int] | None:
        from confluent_kafka import ConsumerGroupState

        client = make()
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

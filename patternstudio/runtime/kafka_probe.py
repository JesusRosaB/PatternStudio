"""Asks the brokers, one by one and over new connections, how far topics reach.

A Kafka client asks for metadata only at brokers that it is connected to, and a consumer of one
partition is connected to the leader of that partition only. If this leader is cut off from the
other brokers, it does not know that it was replaced: it goes on answering, says that it is the
leader and that there is nothing new, and a shorter ``topic.metadata.refresh.interval.ms`` only
makes the client ask the same broker more often. Seen with Kafka 3.8 and confluent-kafka 2.15.1: the
rule changes of seven minutes were missing in every worker, without any error.

So :meth:`KafkaProbe.look` opens a new client for each broker, and compares the answers.
"""

from __future__ import annotations

import logging
import random
import threading
import time
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
from typing import Any

from patternstudio.runtime import tier_guard
from patternstudio.runtime.contracts import TopicPartition
from patternstudio.runtime.kafka_config import connection_options
from patternstudio.runtime.kafka_logs import client_logger

logger = logging.getLogger(__name__)

MAX_BROKERS = 5
"""Brokers asked per look; of a larger cluster, others each time."""


@dataclass(frozen=True)
class Answer:
    """What one broker says. ``ends`` lacks the partitions whose leader did not answer."""

    brokers: frozenset[str]
    ends: Mapping[TopicPartition, int]
    topic_id: str | None = None


@dataclass(frozen=True)
class View:
    """The answers of one look."""

    started: float
    """On the monotonic clock: what was written before is in ``ends``."""
    conclusive: bool
    """More than half of the brokers answered, so not only ones that were cut off. This says
    nothing about an end: see ``proven``."""
    ends: Mapping[TopicPartition, int] = field(default_factory=dict)
    where: Mapping[TopicPartition, str] = field(default_factory=dict)
    """A broker that knows the end in ``ends``."""
    topic_id: str | None = None
    """Kafka gives a topic that is created again another one. ``None``: not known."""
    problems: Mapping[str, str] = field(default_factory=dict)
    proven: frozenset[TopicPartition] = frozenset()
    """The partitions for which more than half of the brokers named an end. The end of any other
    may come only from a former leader that is cut off, while those that know better could not
    tell: it can show that there is more to read, but never that there is not."""


Ask = Callable[[str, Collection[TopicPartition]], Answer]


def _address(broker: Any) -> str:
    host = str(broker.host)
    return f"[{host}]:{broker.port}" if ":" in host else f"{host}:{broker.port}"


def ask_broker(
    config: Mapping[str, Any], topic: str, timeout_s: float, *, committed: bool = False
) -> Ask:
    """Asks one broker for the ends of partitions; ``topic`` is the one whose id is wanted.

    ``committed``: the ends for a reader with ``isolation.level=read_committed``, the last stable
    offsets. They leave out open transactions, whose records no such reader gets."""
    import confluent_kafka
    from confluent_kafka import admin as module

    kafka: Any = confluent_kafka
    ck: Any = module
    options = {**connection_options(config), "socket.timeout.ms": int(timeout_s * 1000)}

    def ask(address: str, parts: Collection[TopicPartition]) -> Answer:
        conf = {
            **options,
            "bootstrap.servers": address,
            "logger": client_logger(),
            # an admin client is a producer inside, and to ask about a missing topic creates it
            "allow.auto.create.topics": False,
        }
        admin = ck.AdminClient(tier_guard.named(conf))
        meta = admin.list_topics(topic, timeout=timeout_s)
        topic_id = None
        try:
            [described] = admin.describe_topics(
                kafka.TopicCollection([topic]), request_timeout=timeout_s
            ).values()
            topic_id = str(described.result(timeout_s + 1).topic_id)
        except Exception:  # an old broker
            logger.debug("no topic id from %s", address, exc_info=True)
        ends: dict[TopicPartition, int] = {}
        wanted = {kafka.TopicPartition(t, p): ck.OffsetSpec.latest() for t, p in parts}
        if wanted:
            isolation = (
                {"isolation_level": kafka.IsolationLevel.READ_COMMITTED} if committed else {}
            )
            asked = admin.list_offsets(wanted, request_timeout=timeout_s, **isolation)
            for tp, answer in asked.items():
                try:
                    end = answer.result(timeout_s + 1).offset
                except Exception:
                    logger.debug(
                        "no end of %s[%d] from %s", tp.topic, tp.partition, address, exc_info=True
                    )
                    continue
                if end >= 0:
                    ends[tp.topic, tp.partition] = end
        return Answer(frozenset(map(_address, meta.brokers.values())), ends, topic_id)

    return ask


class KafkaProbe:
    """See the module doc. ``ask`` replaces the client in tests."""

    def __init__(
        self,
        bootstrap: str,
        ask: Ask,
        *,
        wait_s: float = 12.0,
        monotonic: Callable[[], float] = time.monotonic,
        sample: Callable[[Collection[str], int], list[str]] | None = None,
    ) -> None:
        self._first = [a.strip() for a in bootstrap.split(",") if a.strip()]
        self._known: list[str] = []
        self._ask = ask
        self._wait_s = wait_s
        self._monotonic = monotonic
        self._sample = sample or (lambda all_, n: random.sample(sorted(all_), min(n, len(all_))))

    def look(self, parts: Collection[TopicPartition]) -> View:
        """Ask up to ``MAX_BROKERS`` brokers. Never raises; takes ``2 * wait_s`` at most."""
        started = self._monotonic()
        answers: dict[str, Answer] = {}
        problems: dict[str, str] = {}
        asked: set[str] = set()
        todo = self._sample(self._known or self._first, MAX_BROKERS)
        for _ in range(2):  # then the brokers that the first ones named
            asked.update(todo)
            self._ask_all(todo, parts, answers, problems)
            named = {b for a in answers.values() for b in a.brokers} - asked
            todo = self._sample(named, MAX_BROKERS - len(asked)) if len(asked) < MAX_BROKERS else []
            if not todo:
                break
        # next time all that anybody named, or the first ones again if nobody answered
        self._known = sorted({b for a in answers.values() for b in a.brokers})
        ends: dict[TopicPartition, int] = {}
        where: dict[TopicPartition, str] = {}
        for address, answer in answers.items():
            for tp, end in answer.ends.items():
                if end > ends.get(tp, -1):
                    ends[tp], where[tp] = end, address
        naming = [tp for answer in answers.values() for tp in answer.ends]
        ids = [a.topic_id for a in answers.values() if a.topic_id is not None]
        return View(
            started,
            2 * len(answers) > len(asked),
            ends,
            where,
            max(set(ids), key=ids.count) if ids else None,
            problems,
            frozenset(tp for tp in ends if 2 * naming.count(tp) > len(asked)),
        )

    def _ask_all(
        self,
        addresses: Collection[str],
        parts: Collection[TopicPartition],
        answers: dict[str, Answer],
        problems: dict[str, str],
    ) -> None:
        got: dict[str, Answer | str] = {}

        def run(address: str) -> None:
            try:
                got[address] = self._ask(address, parts)
            except Exception as exc:  # noqa: BLE001 - any client error is no answer
                got[address] = str(exc)  # the exception itself would keep the client alive

        threads = [
            threading.Thread(target=run, args=(a,), name="kafka-probe", daemon=True)
            for a in addresses
        ]
        for thread in threads:
            thread.start()
        until = time.monotonic() + self._wait_s
        for thread in threads:
            thread.join(max(0.0, until - time.monotonic()))
        for address in addresses:
            answer = got.get(address, "no answer in time")
            if isinstance(answer, Answer):
                answers[address] = answer
            else:
                problems[address] = answer

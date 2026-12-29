"""What a worker, and in part the API, checks at its start about the topics it depends on.

**The events topics** (:func:`check_events_topic`). Without ``--event-time`` the append times of the
log decide when things happened, if the topic has them (``message.timestamp.type=LogAppendTime``,
:mod:`patternstudio.runtime.worker`, Broker time). A topic with ``CreateTime`` works as in 2.0, and
the log says how to change it. If it has append times, the worker writes one time marker
(:mod:`patternstudio.runtime.markers`): a missing permission would otherwise show only when the
first absence is pending.

**Every topic** (:func:`check_durability`, the API too). On three or more brokers a topic should
have three replicas or more, and ``min.insync.replicas`` of 2 or more but below the number of
replicas, so that it neither stops nor loses what it confirmed when a broker is lost. Another
setting is only a warning and the metric
``topics_not_durable``: an administrator may want it.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

from patternstudio.runtime.contracts import SourceError
from patternstudio.runtime.kafka import (
    AUTHORIZATION_CODES,
    CONFIG_TRIES,
    KAFKA_ERROR_CODES,
    ConfigReader,
    _exc_code,
    admin_client,
    may_change,
    read_topic_config,
)
from patternstudio.runtime.markers import MarkerWriter

logger = logging.getLogger(__name__)

SETTING = "message.timestamp.type"
APPEND_TIME = "LogAppendTime"

MARKER_WAIT_S = 12.0
"""A little longer than ``KafkaMarkerWriter`` itself tries to deliver a marker."""


@dataclass(frozen=True)
class TimeSetting:
    """Whose time the records of a topic carry: the one at which the broker appended them, or the
    one that their producer wrote (``create``)."""

    kind: Literal["append", "create", "unknown"]


class TopicCheckError(SourceError):
    """A permission is missing that the worker cannot do without."""

    def __init__(self, topic: str, operation: str, principal: str) -> None:
        user = f" (user {principal!r})" if principal else ""
        super().__init__(f"topic {topic!r}: no permission for {operation}{user}; absences need it")
        self.topic = topic
        self.operation = operation
        self.principal = principal


def check_events_topic(
    topic: str,
    read_config: ConfigReader,
    writer: MarkerWriter | None,
    principal: str,
    *,
    stop: Callable[[], bool] = lambda: False,
    beat: Callable[[], None] = lambda: None,
    sleep: Callable[[float], None] = time.sleep,
    monotonic: Callable[[], float] = time.monotonic,
) -> TimeSetting:
    """The time setting of ``topic``, with a warning if it is not ``LogAppendTime``.

    With append times, ``writer`` writes one marker to partition 0. :class:`TopicCheckError` if the
    broker refuses it to ``principal`` (the name that the worker logs in with, or ``""``), and
    :class:`SourceError` if the topic is compacted, because a compacted topic takes no marker. No
    answer is only a warning: the cluster may be starting. ``stop`` ends the check early.
    ``writer=None``, for event-time mode: nothing is written or logged, since neither the setting
    nor the permission matters there."""
    config, failure = read_topic_config(topic, read_config, sleep, stop=stop, beat=beat)
    value = (config or {}).get(SETTING)
    kinds: dict[str | None, TimeSetting] = {
        APPEND_TIME: TimeSetting("append"),
        "CreateTime": TimeSetting("create"),
    }
    setting = kinds.get(value, TimeSetting("unknown"))
    if writer is None or stop():
        return setting
    compacted = "compact" in (config or {}).get("cleanup.policy", "")
    if setting.kind == "append":
        if compacted:
            command = _command(topic, "cleanup.policy=delete")
            raise SourceError(
                f"events topic {topic!r} is compacted, so it refuses the time markers that "
                f"absences need. Set cleanup.policy=delete ({command})"
            )
        _check_marker(topic, writer, principal, stop, beat, sleep, monotonic)
    elif setting.kind == "create":
        logger.warning(
            "events topic %r has %s=CreateTime: windows and absences follow the clock of the "
            "worker, so a stall or a backlog can change the alerts. Once every worker is 2.1, "
            "change it: %s. The workers then need the permission Write on the topic, which was not "
            "checked%s",
            topic,
            SETTING,
            _command(topic, f"{SETTING}={APPEND_TIME}"),
            ", and cleanup.policy=delete: it is compacted now" if compacted else "",
        )
    else:
        logger.warning(
            "events topic %r: its settings could not be read (%s). It should have %s=%s, and the "
            "worker the permission Write on it; neither was checked",
            topic,
            failure or f"the answer has no {SETTING}",
            SETTING,
            APPEND_TIME,
        )
    return setting


def _command(topic: str, setting: str) -> str:
    return (
        "kafka-configs.sh --bootstrap-server HOST:PORT --alter --entity-type topics "
        f"--entity-name {topic} --add-config {setting}"
    )


def _check_marker(
    topic: str,
    writer: MarkerWriter,
    principal: str,
    stop: Callable[[], bool],
    beat: Callable[[], None],
    sleep: Callable[[float], None],
    monotonic: Callable[[], float],
) -> None:
    answers: list[str | None] = []

    def done(error: str | None, offset: int | None = None) -> None:
        answers.append(error)

    until = monotonic() + MARKER_WAIT_S
    try:
        writer.write(topic, 0, done)
        while not answers and not stop() and monotonic() < until:
            beat()
            writer.serve()
            if not answers:
                sleep(0.05)
    except Exception as exc:  # noqa: BLE001 - as in ``Markers``: the worker tries again
        answers.append(f"{type(exc).__name__}: {exc}")
    if not answers and stop():
        return
    error = answers[0] if answers else f"no answer in {MARKER_WAIT_S:.0f} s"
    if error is None:
        return
    if KAFKA_ERROR_CODES.get(error.partition(" ")[0]) in AUTHORIZATION_CODES:
        raise TopicCheckError(topic, "Write", principal)
    logger.warning(
        "events topic %r: a time marker was not stored, so the permission Write was not checked: "
        "%s",
        topic,
        error,
    )


# ------------------------------------------------------------ topics and a lost broker
REPLICAS = 3
MIN_IN_SYNC = 2
IN_SYNC_SETTING = "min.insync.replicas"


@dataclass(frozen=True)
class Replication:
    """``replicas``: of the partition that has the fewest. ``min_in_sync``: the value in force,
    whether it is a setting of the topic or of the broker."""

    replicas: int
    min_in_sync: int


@dataclass(frozen=True)
class ClusterAnswer:
    """The number of brokers, and of each topic its replication or why it is not known."""

    brokers: int
    topics: Mapping[str, Replication | Exception]


Describe = Callable[[Sequence[str]], ClusterAnswer]
"""Asks the cluster about topics; raises if it does not answer."""


@dataclass(frozen=True)
class WeakTopic:
    """A topic that has fewer replicas than three, confirms a record that only one has, or takes
    none unless all have it."""

    topic: str
    replicas: int
    min_in_sync: int


def durability(topics: Sequence[str], describe: Describe) -> list[WeakTopic]:
    """The ``topics`` that do not survive a lost broker although the cluster has three or more.
    Those whose settings are not known are left out."""
    names = list(dict.fromkeys(topics))
    answer = describe(names)
    if answer.brokers < REPLICAS:
        return []
    return [
        WeakTopic(name, found.replicas, found.min_in_sync)
        for name in names
        if isinstance(found := answer.topics.get(name), Replication)
        and (
            found.replicas < REPLICAS
            or found.min_in_sync < MIN_IN_SYNC
            or found.min_in_sync >= found.replicas
        )
    ]


def check_durability(
    topics: Sequence[str],
    describe: Describe,
    *,
    stop: Callable[[], bool] = lambda: False,
    beat: Callable[[], None] = lambda: None,
    sleep: Callable[[float], object] = time.sleep,
) -> int | None:
    """How many of ``topics`` :func:`durability` lists, with one warning that names them. If some
    could not be read in ``CONFIG_TRIES`` tries, another warning names those, and the result is the
    least number, or ``None`` if it would be 0. Never raises. ``stop`` ends the tries; ``beat`` is
    called before each."""
    found: dict[str, Replication | Exception] = {}
    brokers = 0  # not known
    pending = list(dict.fromkeys(topics))
    for attempt in range(CONFIG_TRIES):
        if attempt:
            sleep(1.0)
        if stop():
            return None
        beat()
        try:
            answer = describe(pending)
        except Exception as exc:  # noqa: BLE001 - any client error
            found.update(dict.fromkeys(pending, exc))
        else:
            found.update(answer.topics)
            brokers = max(brokers, answer.brokers)
            if brokers < REPLICAS:
                return 0
        pending = [t for t in pending if isinstance(e := found[t], Exception) and may_change(e)]
        if not pending:
            break
    if stop():
        return None
    unknown = {topic: why for topic, why in found.items() if isinstance(why, Exception)}
    if unknown:
        _warn_unknown(unknown)
    weak = durability(topics, lambda _: ClusterAnswer(brokers, found))
    if weak:
        logger.warning(
            "the cluster has %d brokers, but if one is lost these topics can stop or lose what "
            "they confirmed: %s. They should have %d replicas and %s=%d",
            brokers,
            ", ".join(
                f"{w.topic!r} (replicas {w.replicas}, {IN_SYNC_SETTING} {w.min_in_sync})"
                for w in weak
            ),
            REPLICAS,
            IN_SYNC_SETTING,
            MIN_IN_SYNC,
        )
    return None if unknown and not weak else len(weak)


def _warn_unknown(topics: Mapping[str, Exception]) -> None:
    refused = [t for t, why in topics.items() if _exc_code(why) in AUTHORIZATION_CODES]
    logger.warning(
        "it is not known whether these topics survive the loss of a broker, because their replicas "
        "and %s could not be read: %s%s",
        IN_SYNC_SETTING,
        ", ".join(f"{topic!r} ({str(why) or type(why).__name__})" for topic, why in topics.items()),
        ". This user needs the permissions Describe and DescribeConfigs on "
        + ", ".join(map(repr, refused))
        if refused
        else "",
    )


def ask_cluster(bootstrap: str, config: Mapping[str, Any], timeout_s: float) -> Describe:
    """Asks the brokers; ``config`` may hold the options of another client."""

    def describe(topics: Sequence[str]) -> ClusterAnswer:
        admin = admin_client(bootstrap, config)
        import confluent_kafka
        from confluent_kafka import admin as module

        kafka: Any = confluent_kafka
        ck: Any = module
        names = list(dict.fromkeys(topics))
        until = time.monotonic() + timeout_s + 1

        def result(future: Any) -> Any:
            return future.result(max(0.0, until - time.monotonic()))

        # all at once: together they take no longer than one
        cluster = admin.describe_cluster(request_timeout=timeout_s)
        described = admin.describe_topics(kafka.TopicCollection(names), request_timeout=timeout_s)
        settings = admin.describe_configs(
            [ck.ConfigResource(ck.ResourceType.TOPIC, name) for name in names],
            request_timeout=timeout_s,
        )
        settings = {resource.name: future for resource, future in settings.items()}
        # the cluster lists only the brokers that are up; the others are still among the replicas
        brokers = {node.id for node in result(cluster).nodes}
        found: dict[str, Replication | Exception] = {}
        for name in names:
            try:
                partitions = [
                    {node.id for node in p.replicas} for p in result(described[name]).partitions
                ]
                brokers.update(*partitions)
                entry = result(settings[name])[IN_SYNC_SETTING]
                found[name] = Replication(min(map(len, partitions)), int(entry.value))
            except Exception as exc:  # noqa: BLE001 - e.g. no permission, or no such topic
                found[name] = exc
        return ClusterAnswer(len(brokers), found)

    return describe

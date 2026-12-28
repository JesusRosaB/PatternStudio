"""What a worker checks about the topics it depends on before it reads its first event.

**The events topics** (:func:`check_events_topic`). Without ``--event-time`` the append times of the
log decide when things happened, if the topic has them (``message.timestamp.type=LogAppendTime``,
:mod:`patternstudio.runtime.worker`, Broker time). A topic with ``CreateTime`` works as in 2.0, and
the log says how to change it. If it has append times, the worker writes one time marker
(:mod:`patternstudio.runtime.markers`): a missing permission would otherwise show only when the
first absence is pending.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

from patternstudio.runtime.contracts import SourceError
from patternstudio.runtime.kafka import (
    AUTHORIZATION_CODES,
    KAFKA_ERROR_CODES,
    ConfigReader,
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

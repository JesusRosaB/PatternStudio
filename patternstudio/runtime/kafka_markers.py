"""Writes time markers (:mod:`patternstudio.runtime.markers`) to Kafka.

``acks=all`` is what makes a marker safe: a leader that is cut off from the others cannot have it
confirmed, and so cannot make an absence alert whose payment the new leader holds. Idempotence is
not needed, since a repeated marker is harmless.

Nothing waits. A client that reports a fatal error, or gives no answer for twice the time after
which it should have given up, is replaced by a new one.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Mapping
from typing import Any

from patternstudio.runtime.contracts import TIME_HEADER
from patternstudio.runtime.kafka import ClientFactory, _clients, _error_text, _is_fatal
from patternstudio.runtime.kafka_calls import BoundedCalls, ClientHungError
from patternstudio.runtime.kafka_config import connection_options, refused_config
from patternstudio.runtime.markers import MarkerDone

logger = logging.getLogger(__name__)

MESSAGE_TIMEOUT_MS = 10_000
CLOSE_S = 2.0


class _Pending:
    """A marker without an answer yet."""

    __slots__ = ("done", "since")

    def __init__(self, done: MarkerDone, since: float) -> None:
        self.done = done
        self.since = since


class KafkaMarkerWriter:
    """Implements :class:`~patternstudio.runtime.markers.MarkerWriter`. Of ``client_config``, which
    may be that of another client, only the options about the connection are used. The client is
    made for the first marker."""

    def __init__(
        self,
        bootstrap: str,
        client_config: Mapping[str, str] | None = None,
        *,
        producer_factory: ClientFactory | None = None,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._factory, _ = _clients(producer_factory, None, "Producer")
        self._config: dict[str, Any] = {
            **connection_options(client_config or {}),
            "bootstrap.servers": bootstrap,
            "acks": "all",
            "message.timeout.ms": MESSAGE_TIMEOUT_MS,
        }
        self._monotonic = monotonic
        self._producer: Any = None
        self._current: object = None  # stands for the producer in its own callback
        self._broken: str | None = None  # why the producer must be replaced
        self._pending: set[_Pending] = set()

    def write(self, topic: str, partition: int, done: MarkerDone) -> None:
        pending = _Pending(done, self._monotonic())
        self._pending.add(pending)
        try:
            if self._producer is None:
                self._producer = self._connect()
            self._producer.produce(
                topic,
                value=None,
                partition=partition,
                headers=[(TIME_HEADER, b"1")],
                on_delivery=lambda err, msg: (
                    self._answer(pending, None, msg.offset())
                    if err is None
                    else self._answer(pending, _error_text(err))
                ),
            )
        except Exception as exc:  # noqa: BLE001 - the caller tries again
            # the text of a refused option may quote its value, which can be a secret
            refused = self._producer is None
            why = refused_config(exc, self._config) or type(exc).__name__ if refused else str(exc)
            self._answer(pending, why)

    def _connect(self) -> Any:
        # not the producer itself: it would then hold itself, and end when the garbage collector
        # finds it, on whatever thread that is
        current = self._current = object()

        def on_error(err: Any) -> None:
            if _is_fatal(err) and self._current is current:
                self._broken = _error_text(err)

        return self._factory({**self._config, "error_cb": on_error})

    def _answer(self, pending: _Pending, error: str | None, offset: int | None = None) -> None:
        if pending in self._pending:  # else the producer was replaced meanwhile
            self._pending.remove(pending)
            pending.done(error, offset)

    def serve(self) -> None:
        if self._producer is None:
            return
        self._producer.poll(0)
        oldest = min((p.since for p in self._pending), default=None)
        limit_s = 2 * MESSAGE_TIMEOUT_MS / 1000
        if oldest is not None and self._monotonic() - oldest >= limit_s:
            self._broken = f"the Kafka client gave no answer for {limit_s:.0f} s"
        if self._broken is not None:
            self._replace(self._broken)

    def _replace(self, why: str) -> None:
        logger.warning("the producer of the time markers is replaced: %s", why)
        holder = [self._producer]  # the only reference, for the thread to drop
        self._producer = self._current = self._broken = None
        for pending in list(self._pending):
            self._answer(pending, why)
        # its destructor waits for what is queued, and may never return
        threading.Thread(target=_discard, args=(holder,), name="kafka-discard", daemon=True).start()

    def close(self) -> None:
        """Wait a moment for what is queued. Not to be used again."""
        producer, self._producer = self._producer, None
        if producer is None:
            return
        try:
            BoundedCalls(CLOSE_S / 4).run(producer.flush, CLOSE_S * 3 / 4)
        except ClientHungError as exc:
            logger.warning("the producer of the time markers was left behind: %s", exc)


def _discard(holder: list[Any]) -> None:
    try:
        holder.pop().purge()
    except Exception:
        logger.debug("a producer could not be purged", exc_info=True)

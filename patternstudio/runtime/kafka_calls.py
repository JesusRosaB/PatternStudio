"""Calls of a Kafka client that never return.

After a broker went away a call can ignore its timeout for ever (``kafka_state``, "Calls that never
return"). :class:`BoundedCalls` runs each call in a thread of its own and gives up some time after
the client should have.
"""

from __future__ import annotations

import queue
import threading
from collections.abc import Callable
from typing import TypeVar

_T = TypeVar("_T")


class ClientHungError(RuntimeError):
    """The client did not come back; it must not be called again."""


class BoundedCalls:
    """``grace_s``: how much longer than its timeout a call may take. For any thread."""

    def __init__(self, grace_s: float) -> None:
        self.grace_s = grace_s
        self._lock = threading.Lock()
        self._hung = 0

    @property
    def hung(self) -> int:
        """Calls that were given up. Their threads and clients are left behind."""
        return self._hung

    def run(self, call: Callable[[float], _T], timeout_s: float) -> _T:
        """``call(timeout_s)``, also if the client does not keep to the timeout."""
        answer: queue.SimpleQueue[tuple[_T | None, BaseException | None]] = queue.SimpleQueue()

        def run() -> None:
            try:
                answer.put((call(timeout_s), None))
            except BaseException as exc:  # noqa: BLE001 - raised below
                answer.put((None, exc))

        threading.Thread(target=run, name="kafka-call", daemon=True).start()
        try:
            result, error = answer.get(timeout=timeout_s + self.grace_s)
        except queue.Empty:
            with self._lock:
                self._hung += 1
            raise ClientHungError(
                f"the Kafka client did not return in {timeout_s + self.grace_s:.0f} s; "
                "it is replaced by a new one"
            ) from None
        if error is not None:
            raise error
        return result  # type: ignore[return-value]

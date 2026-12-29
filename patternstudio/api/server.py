"""The uvicorn server for this API: the supported way to serve it.

:class:`ApiServer` exits even while alert stream clients are connected, reading or not. Any other
ASGI server (plain ``uvicorn`` included) needs its own graceful-shutdown timeout, e.g.
``timeout_graceful_shutdown`` in uvicorn: such servers wait for open requests *before* they run
the lifespan shutdown, which is what ends the streams, so one stream client can keep them from
exiting and the backend and webhooks from stopping.

It also closes connections that are silent, slow to send a request, or do not read the answers.
uvicorn counts every open connection against ``limit_concurrency`` and has no timer for a request
that never arrives or a response that nobody takes, so without this a few hundred such
connections, which need no token, block the server for good. A client that keeps opening
connections can still do that: put a reverse proxy in front.
"""

from __future__ import annotations

import asyncio
import logging
import socket
from types import FrameType
from typing import TYPE_CHECKING, Any

import uvicorn
from uvicorn.protocols.http.h11_impl import H11Protocol

from patternstudio.api.sse import AlertStreams

if TYPE_CHECKING:
    from patternstudio.api.replica import Replica

log = logging.getLogger("patternstudio.api")

GRACEFUL_SHUTDOWN_S = 2
REQUEST_HEAD_TIMEOUT_S = 10.0
REQUEST_BODY_TIMEOUT_S = 30.0
RESPONSE_READ_TIMEOUT_S = 30.0


def _not_a_cancelled_request(record: logging.LogRecord) -> bool:
    """Filter for the ``uvicorn.error`` logger.

    When the graceful timeout runs out, uvicorn cancels the requests that are left (a stream
    client that does not read, say) and then logs each ``CancelledError`` as "Exception in ASGI
    application" with a traceback full of file paths. That is the timeout doing its job, and
    uvicorn already logs how many requests it cancelled, so only those records are dropped.
    """
    error = record.exc_info[1] if record.exc_info else None
    return not (
        isinstance(error, asyncio.CancelledError)
        and str(record.msg).startswith("Exception in ASGI application")
    )


def _with_timeouts(
    base: type[H11Protocol], head_timeout_s: float, body_timeout_s: float, read_timeout_s: float
) -> type[H11Protocol]:
    """``base`` with limits on the time a client takes to send a request and to read the answer.

    The time is for the whole head and the whole body: a client that sends a byte now and then
    does not extend it. After a response the keep-alive time is added to that of the next head.
    There is no limit while the app works on a request, nor on the length of a response. But when
    the send buffer is full (the client may have sent many requests at once and read nothing) the
    client has ``read_timeout_s`` to make room in it. It has as long to take what is left when the
    server closes the connection: closing waits for the buffer to empty, however long that takes.
    """

    class TimedProtocol(base):  # type: ignore[valid-type, misc]
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self._waits_for: tuple[str, object] | None = None
            self._timer: asyncio.TimerHandle | None = None
            self._read_timer: asyncio.TimerHandle | None = None

        def connection_made(self, transport: Any) -> None:
            super().connection_made(transport)
            self._watch()

        def data_received(self, data: bytes) -> None:
            super().data_received(data)
            self._watch()

        def on_response_complete(self) -> None:
            super().on_response_complete()
            self._watch()

        def pause_writing(self) -> None:
            super().pause_writing()
            self._start_read_timer()

        def resume_writing(self) -> None:
            self._cancel_read_timer()
            super().resume_writing()
            self._watch_close()  # below the mark is not empty yet

        def timeout_keep_alive_handler(self) -> None:
            super().timeout_keep_alive_handler()
            self._watch_close()

        def shutdown(self) -> None:
            super().shutdown()
            self._watch_close()

        def connection_lost(self, exc: Exception | None) -> None:
            self._cancel()
            self._cancel_read_timer()
            super().connection_lost(exc)

        def _start_read_timer(self) -> None:
            if self._read_timer is None:
                self._read_timer = self.loop.call_later(read_timeout_s, self.transport.abort)

        def _watch_close(self) -> None:
            """``connection_lost`` ends the timer; it comes at once if nothing is left to send."""
            if self.transport.is_closing():
                self._start_read_timer()

        def _cancel_read_timer(self) -> None:
            if self._read_timer is not None:
                self._read_timer.cancel()
                self._read_timer = None

        def _cancel(self) -> None:
            if self._timer is not None:
                self._timer.cancel()
                self._timer = None

        def _watch(self) -> None:
            """Start the timer of what the server waits for now, unless it is running already."""
            self._watch_close()
            cycle = self.cycle
            if cycle is None or cycle.response_complete:
                waits_for: tuple[str, object] = ("head", cycle)
                timeout = head_timeout_s + (0 if cycle is None else self.timeout_keep_alive)
            elif cycle.more_body:
                waits_for, timeout = ("body", cycle), body_timeout_s
            else:
                waits_for, timeout = ("response", cycle), None
            if waits_for == self._waits_for:
                return
            self._cancel()
            self._waits_for = waits_for
            if timeout is not None and not self.transport.is_closing():
                self._timer = self.loop.call_later(timeout, self.transport.abort)

    return TimedProtocol


class ApiServer(uvicorn.Server):
    """Ends the open alert streams, then waits for requests for a bounded time.

    The bound is the config's ``timeout_graceful_shutdown``, or ``GRACEFUL_SHUTDOWN_S`` when it
    has none. The config should hold the app object made by ``create_app``: behind an import
    string or a wrapper the streams are not found (logged) and only end at the bound.

    A connection is closed when it does not deliver the head of a request within
    ``head_timeout_s``, or its body within ``body_timeout_s``, and when it leaves a full send
    buffer, or the rest of a connection that is being closed, unread for ``read_timeout_s``.
    This needs uvicorn's h11 protocol (``http="h11"``); with another one a warning is logged.

    A stop signal also ends the start of a :class:`~patternstudio.api.replica.Replica`, which can
    wait for minutes: uvicorn itself looks at a signal only after the start.
    """

    def __init__(
        self,
        config: uvicorn.Config,
        *,
        head_timeout_s: float = REQUEST_HEAD_TIMEOUT_S,
        body_timeout_s: float = REQUEST_BODY_TIMEOUT_S,
        read_timeout_s: float = RESPONSE_READ_TIMEOUT_S,
    ) -> None:
        super().__init__(config)
        self._timeouts = (head_timeout_s, body_timeout_s, read_timeout_s)
        if config.timeout_graceful_shutdown is None:
            config.timeout_graceful_shutdown = GRACEFUL_SHUTDOWN_S
        state = getattr(config.app, "state", None)
        self._replica: Replica | None = getattr(state, "replica", None)
        self._readiness = getattr(state, "readiness", None)
        streams = getattr(state, "alert_streams", None)
        self._streams = streams if isinstance(streams, AlertStreams) else None
        if self._streams is None:
            log.warning(
                "the served app does not expose its alert streams (pass the app object itself): "
                "open streams will delay shutdown until the graceful timeout"
            )

    def handle_exit(self, sig: int, frame: FrameType | None) -> None:
        super().handle_exit(sig, frame)
        if self._readiness is not None:  # the load balancers take this instance out at once
            self._readiness.stopping = True
        if self._replica is not None:
            self._replica.cancel()

    async def startup(self, sockets: list[socket.socket] | None = None) -> None:
        protocol = self.config.http_protocol_class
        if issubclass(protocol, H11Protocol):
            self.config.http_protocol_class = _with_timeouts(protocol, *self._timeouts)
        else:
            log.warning(
                "slow and silent connections are not closed with %s: use http='h11'",
                protocol.__name__,
            )
        await super().startup(sockets)

    async def shutdown(self, sockets: list[socket.socket] | None = None) -> None:
        # stays installed (adding it twice is a no-op): the cancelled requests may log only
        # after this method returned
        logging.getLogger("uvicorn.error").addFilter(_not_a_cancelled_request)
        if self._streams is not None:
            self._streams.close_all()
        await super().shutdown(sockets)

"""The uvicorn server for this API: the supported way to serve it.

:class:`ApiServer` exits even while alert stream clients are connected, reading or not. Any other
ASGI server (plain ``uvicorn`` included) needs its own graceful-shutdown timeout, e.g.
``timeout_graceful_shutdown`` in uvicorn: such servers wait for open requests *before* they run
the lifespan shutdown, which is what ends the streams, so one stream client can keep them from
exiting and the backend and webhooks from stopping.
"""

from __future__ import annotations

import asyncio
import logging
import socket

import uvicorn

from patternstudio.api.sse import AlertStreams

log = logging.getLogger("patternstudio.api")

GRACEFUL_SHUTDOWN_S = 2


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


class ApiServer(uvicorn.Server):
    """Ends the open alert streams, then waits for requests for a bounded time.

    The bound is the config's ``timeout_graceful_shutdown``, or ``GRACEFUL_SHUTDOWN_S`` when it
    has none. The config should hold the app object made by ``create_app``: behind an import
    string or a wrapper the streams are not found (logged) and only end at the bound.
    """

    def __init__(self, config: uvicorn.Config) -> None:
        super().__init__(config)
        if config.timeout_graceful_shutdown is None:
            config.timeout_graceful_shutdown = GRACEFUL_SHUTDOWN_S
        streams = getattr(getattr(config.app, "state", None), "alert_streams", None)
        self._streams = streams if isinstance(streams, AlertStreams) else None
        if self._streams is None:
            log.warning(
                "the served app does not expose its alert streams (pass the app object itself): "
                "open streams will delay shutdown until the graceful timeout"
            )

    async def shutdown(self, sockets: list[socket.socket] | None = None) -> None:
        # stays installed (adding it twice is a no-op): the cancelled requests may log only
        # after this method returned
        logging.getLogger("uvicorn.error").addFilter(_not_a_cancelled_request)
        if self._streams is not None:
            self._streams.close_all()
        await super().shutdown(sockets)

"""The uvicorn server for this API."""

from __future__ import annotations

import socket

import uvicorn


class ApiServer(uvicorn.Server):
    """Ends the open alert streams before it waits for requests to finish.

    A plain ``uvicorn.Server`` waits for open requests *before* it runs the lifespan shutdown
    that would end them, so without ``timeout_graceful_shutdown`` one connected stream client
    keeps it from exiting. The config must hold the app object, not an import string.
    """

    async def shutdown(self, sockets: list[socket.socket] | None = None) -> None:
        state = getattr(self.config.app, "state", None)
        streams = getattr(state, "alert_streams", None)
        if streams is not None:
            streams.close_all()
        await super().shutdown(sockets)

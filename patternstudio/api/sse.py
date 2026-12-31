"""Server-sent events for ``GET /v2/alerts/stream``.

:class:`AlertStream` turns one subscription into SSE frames; it blocks, so the response runs it
in a thread of its own limiter: open streams never take threads from the other routes.
A client that stops reading is cut when one send takes longer than the send timeout.
:class:`AlertStreams` knows every open stream and ends them at shutdown.

Frames::

    : open\n\n                                   first, at once: the response has started
    id: <seq>\\nevent: alert\\ndata: <alert JSON, one line>\\n\\n
    event: gap\\ndata: {"oldest_seq": n}\\n\\n     alerts before n were forgotten
    event: dropped\\ndata: {}\\n\\n                client too slow: reconnect; the stream ends
    : keepalive\\n\\n                              nothing sent for the heartbeat interval

With a feed that has cursors (:class:`patternstudio.api.backend.CursorFeed`), :class:`CursorStream`
makes the frames. The ids are cursors, a gap says where the stream goes on, and a frame with nothing
but an id takes the place of the keepalive and also comes at the start, so that a client which got
no alert has a position too::

    id: <cursor>\\nevent: alert\\ndata: <alert JSON, one line>\\n\\n
    event: gap\\ndata: {"cursor": "<cursor>"}\\n\\n
    id: <cursor>\\n\\n
"""

from __future__ import annotations

import json
import logging
import math
import threading
import time
from collections import deque
from collections.abc import AsyncIterator
from contextlib import suppress
from typing import Any, Protocol

import anyio
import anyio.to_thread
from starlette.responses import StreamingResponse
from starlette.types import Message, Receive, Scope, Send

from patternstudio.api.alerts import MAX_SUBSCRIBERS, Subscription, TooManySubscribers
from patternstudio.api.backend import AlertFeed, AlertStreamSource, CursorFeed

log = logging.getLogger("patternstudio.api")

# Firefox and WebKit resolve ``fetch`` only when the first bytes of the body arrive
OPEN = b": open\n\n"
KEEPALIVE = b": keepalive\n\n"
DROPPED = b"event: dropped\ndata: {}\n\n"
CHUNK_BYTES = 64 * 1024
MAX_WAIT_S = 60.0


class StreamsClosed(Exception):
    """The app is shutting down: no new streams."""


class _Stalled(Exception):
    """The client did not take a message within the send timeout."""


def _alert_frame(position: int | str, alert: dict[str, Any]) -> bytes:
    # json.dumps escapes every line break and every non-ASCII character
    return f"id: {position}\nevent: alert\ndata: {json.dumps(alert)}\n\n".encode("ascii")


class _Frames(Protocol):
    """What a response needs: :class:`AlertStream` or :class:`CursorStream`."""

    @property
    def sub(self) -> Subscription | AlertStreamSource: ...

    def next_chunk(self) -> bytes | None: ...


class AlertStream:
    """The frames of one client. ``sub`` must have been opened before the stream is built, so
    that nothing is lost between the replay and the live alerts."""

    def __init__(
        self,
        feed: AlertFeed,
        sub: Subscription,
        *,
        rule_id: str | None,
        last_event_id: int | None,
        heartbeat_s: float,
    ) -> None:
        self.sub = sub
        self._rule_id = rule_id
        self._heartbeat_s = heartbeat_s
        self._ended = False
        self._sent_at = time.monotonic()
        self._gap: int | None = None  # oldest_seq to announce first
        self._replay: deque[dict[str, Any]] = deque()
        self._seen = 0  # live alerts up to this seq were part of the replay
        if last_event_id is not None:
            self._load_replay(feed, last_event_id)

    def _load_replay(self, feed: AlertFeed, last_id: int) -> None:
        latest = feed.latest_seq  # read first: later alerts are in the subscription anyway
        # an id from the future was issued before a restart, which starts seq again at 1
        restarted = last_id > latest
        replay = feed.events_after(0 if restarted else last_id)
        oldest = int(replay[0]["seq"]) if replay else latest + 1
        if restarted or oldest > last_id + 1:
            self._gap = oldest
        self._replay.extend(replay)
        self._seen = int(replay[-1]["seq"]) if replay else 0

    def next_chunk(self) -> bytes | None:
        """The next frames (one or more, whole); ``None`` at the end of the stream.

        Waits for up to the heartbeat interval; closing the subscription ends the wait."""
        chunk = None if self._ended else self._replay_chunk() or self._live_chunk()
        self._sent_at = time.monotonic()
        return chunk

    def _wanted(self, alert: dict[str, Any]) -> bool:
        return self._rule_id is None or alert["rule_id"] == self._rule_id

    def _replay_chunk(self) -> bytes:
        out = bytearray()
        if self._gap is not None:
            out += f'event: gap\ndata: {{"oldest_seq": {self._gap}}}\n\n'.encode("ascii")
            self._gap = None
        while self._replay and len(out) < CHUNK_BYTES and not self.sub.closed:
            alert = self._replay.popleft()
            if self._wanted(alert):
                out += _alert_frame(alert["seq"], alert)
        return bytes(out)

    def _live_chunk(self) -> bytes | None:
        out = bytearray()
        deadline = self._sent_at + self._heartbeat_s
        while len(out) < CHUNK_BYTES:
            left = deadline - time.monotonic()
            alert = self.sub.get(0 if out else min(left, MAX_WAIT_S))
            if alert is not None and alert["seq"] > self._seen and self._wanted(alert):
                out += _alert_frame(alert["seq"], alert)
            elif alert is None and out:
                break  # the queue is empty: send what there is
            elif alert is None and (self.sub.dropped or self.sub.closed):
                self._ended = True
                return DROPPED if self.sub.dropped else None
            elif left <= 0:
                return bytes(out) or KEEPALIVE
        return bytes(out)


class CursorStream:
    """The frames of one client of a :class:`CursorFeed`."""

    def __init__(
        self, source: AlertStreamSource, *, rule_id: str | None, heartbeat_s: float
    ) -> None:
        self.sub = source
        self._rule_id = rule_id
        self._heartbeat_s = heartbeat_s
        self._ended = False
        self._sent_at = time.monotonic()

    def next_chunk(self) -> bytes | None:
        """Like :meth:`AlertStream.next_chunk`."""
        chunk = None if self._ended else self._chunk()
        self._sent_at = time.monotonic()
        return chunk

    def _chunk(self) -> bytes | None:
        out = bytearray()
        deadline = self._sent_at + self._heartbeat_s
        while len(out) < CHUNK_BYTES:
            left = deadline - time.monotonic()
            step = self.sub.get(0 if out else min(left, MAX_WAIT_S))
            if step is not None and step.alert is None:
                if step.gap:
                    out += f'event: gap\ndata: {{"cursor": "{step.cursor}"}}\n\n'.encode("ascii")
                out += f"id: {step.cursor}\n\n".encode("ascii")
            elif step is not None and self._rule_id in (None, (step.alert or {}).get("rule_id")):
                out += _alert_frame(step.cursor, step.alert or {})
            elif step is None and out:
                break  # nothing waits: send what there is
            elif step is None and (self.sub.dropped or self.sub.closed):
                self._ended = True
                return DROPPED if self.sub.dropped else None
            elif left <= 0:
                return bytes(out) or self._heartbeat()
        return bytes(out)

    def _heartbeat(self) -> bytes:
        cursor = self.sub.cursor()
        return KEEPALIVE if cursor is None else f"id: {cursor}\n\n".encode("ascii")


class AlertStreams:
    """The open streams of one app."""

    def __init__(
        self,
        heartbeat_s: float,
        send_timeout_s: float = 10.0,
        max_streams: int = MAX_SUBSCRIBERS,
    ) -> None:
        self._heartbeat_s = heartbeat_s
        self.send_timeout_s = send_timeout_s
        self._max_streams = max_streams
        self._lock = threading.Lock()
        self._open: set[Subscription | AlertStreamSource] = set()
        self._closing = False
        self._stalled_dropped = 0
        # each stream uses one thread at most and streams are bounded: nothing more to limit
        self.limiter = anyio.CapacityLimiter(math.inf)

    @property
    def active(self) -> int:
        with self._lock:
            return len(self._open)

    def stats(self) -> dict[str, int]:
        """``active`` streams, and ``stalled_dropped``: clients cut because they stopped
        reading."""
        with self._lock:
            return {"active": len(self._open), "stalled_dropped": self._stalled_dropped}

    def note_stalled(self) -> None:
        with self._lock:
            self._stalled_dropped += 1

    def open(
        self, feed: AlertFeed, *, rule_id: str | None, last_event_id: int | str | None
    ) -> AlertStreamResponse:
        """Subscribe and build the response, which closes the subscription when it ends.

        ``last_event_id`` is a cursor for a :class:`CursorFeed`, else a number. Raises
        :class:`TooManySubscribers` or :class:`StreamsClosed`, and what ``subscribe_from`` does."""
        sub: Subscription | AlertStreamSource
        stream: _Frames
        with self._lock:
            if self._closing:
                raise StreamsClosed
            # a dropped subscriber leaves the feed, but its connection may linger: count it here
            if len(self._open) >= self._max_streams:
                raise TooManySubscribers(f"at most {self._max_streams} streams")
            if isinstance(feed, CursorFeed):
                source = feed.subscribe_from(None if last_event_id is None else str(last_event_id))
                sub = source
                stream = CursorStream(source, rule_id=rule_id, heartbeat_s=self._heartbeat_s)
            else:
                sub = feed.subscribe()
            self._open.add(sub)
        try:
            if isinstance(sub, Subscription):
                stream = AlertStream(
                    feed,
                    sub,
                    rule_id=rule_id,
                    last_event_id=None if last_event_id is None else int(last_event_id),
                    heartbeat_s=self._heartbeat_s,
                )
            return AlertStreamResponse(self, stream)
        except BaseException:
            self.release(sub)
            raise

    def release(self, sub: Subscription | AlertStreamSource) -> None:
        sub.close()
        with self._lock:
            self._open.discard(sub)

    def close_all(self) -> None:
        """End every stream and refuse new ones until :meth:`reopen`."""
        with self._lock:
            self._closing = True
            subs = list(self._open)
        for sub in subs:
            sub.close()

    def reopen(self) -> None:
        with self._lock:
            self._closing = False


class AlertStreamResponse(StreamingResponse):
    """Ends as soon as the client leaves (also while no alert arrives) or stops reading, and
    always releases the subscription."""

    media_type = "text/event-stream"

    def __init__(self, streams: AlertStreams, stream: _Frames) -> None:
        super().__init__(
            self._chunks(streams, stream),
            headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
        )
        self._streams = streams
        self._sub = stream.sub

    @staticmethod
    async def _chunks(streams: AlertStreams, stream: _Frames) -> AsyncIterator[bytes]:
        yield OPEN
        while True:
            # on cancellation the thread is left behind; releasing the subscription ends it
            chunk = await anyio.to_thread.run_sync(
                stream.next_chunk, abandon_on_cancel=True, limiter=streams.limiter
            )
            if chunk is None:
                return
            yield chunk

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        timeout_s = self._streams.send_timeout_s

        async def bounded_send(message: Message) -> None:
            with anyio.move_on_after(timeout_s) as limit:
                await send(message)
            if limit.cancelled_caught:
                raise _Stalled

        try:
            async with anyio.create_task_group() as tasks:

                async def watch() -> None:
                    with suppress(Exception):  # an unreadable request ends the stream too
                        await self.listen_for_disconnect(receive)
                    tasks.cancel_scope.cancel()

                tasks.start_soon(watch)
                try:
                    await self.stream_response(bounded_send)
                except OSError:
                    pass  # the client is gone
                except _Stalled:
                    self._streams.note_stalled()
                    log.warning("alert stream ended: the client stopped reading")
                tasks.cancel_scope.cancel()
        finally:
            self._streams.release(self._sub)

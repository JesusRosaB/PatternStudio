"""``/v2/streams``: declared event fields per stream (used for validation warnings)."""

from __future__ import annotations

from typing import TypedDict

from fastapi import APIRouter, Response

from patternstudio.api.context import ApiContext, config_read, position_headers
from patternstudio.api.errors import ApiError
from patternstudio.api.schemas import StreamBody, StreamName, StreamOut
from patternstudio.api.streams import MAX_STREAMS, StreamLimitError, StreamSchema


class StreamListOut(TypedDict):
    streams: list[StreamOut]


def _out(name: str, s: StreamSchema) -> StreamOut:
    return {"name": name, "fields": dict(s.fields), "description": s.description}


def build_streams_router(ctx: ApiContext) -> APIRouter:
    router = APIRouter(prefix="/v2", tags=["streams"])
    reads = [config_read(ctx)]

    @router.get("/streams", response_model=StreamListOut, dependencies=reads)
    def list_streams() -> StreamListOut:
        return {"streams": [_out(n, s) for n, s in ctx.streams.list()]}

    @router.put(
        "/streams/{name}",
        response_model=StreamOut,
        responses={201: {"model": StreamOut, "description": "The stream was created."}},
    )
    def put_stream(name: StreamName, body: StreamBody, response: Response) -> StreamOut:
        schema = StreamSchema(dict(body.fields), body.description)
        try:
            done = ctx.changes.run(lambda change: change.streams.put(name, schema), rules=False)
        except StreamLimitError:
            raise ApiError(
                409, "stream_limit", f"at most {MAX_STREAMS} streams can be registered"
            ) from None
        response.status_code = 201 if done.value else 200
        response.headers.update(position_headers(done))
        return _out(name, schema)

    @router.get("/streams/{name}", response_model=StreamOut, dependencies=reads)
    def get_stream(name: StreamName) -> StreamOut:
        s = ctx.streams.get(name)
        if s is None:
            raise ApiError(404, "stream_not_found", "stream not found")
        return _out(name, s)

    @router.delete("/streams/{name}", status_code=204, response_class=Response)
    def delete_stream(name: StreamName) -> Response:
        done = ctx.changes.run(lambda change: change.streams.delete(name), rules=False)
        if not done.value:
            raise ApiError(404, "stream_not_found", "stream not found")
        return Response(status_code=204, headers=position_headers(done))

    return router

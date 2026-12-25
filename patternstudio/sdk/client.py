"""Synchronous client for the PatternStudio v2 API.

Safety rules of this module:

* The token goes only in the ``Authorization`` header of requests to ``base_url``. It is never
  part of ``repr``/``str``, of an exception or of a log record, and redirects are never followed
  (so the header cannot be sent to another origin).
* Only idempotent calls (GET/HEAD/PUT/DELETE) are retried, on connection errors and 502/503,
  with bounded exponential backoff. POSTs (events, ai-generate, create, dry-run, ...) are sent
  exactly once. A 429 raises :class:`RateLimited` and is never retried.
"""

from __future__ import annotations

import json
import random
import time
from collections.abc import Callable, Generator, Iterable, Iterator, Mapping
from types import TracebackType
from typing import Any, Literal, Self
from urllib.parse import quote, urlsplit

import httpx

from patternstudio.sdk.errors import (
    MAX_MESSAGE_CHARS,
    ApiClientError,
    ApiConnectionError,
    AuthError,
    IngestError,
    RateLimited,
)

JsonDict = dict[str, Any]
JsonList = list[JsonDict]
Lang = Literal["en", "es"]

IDEMPOTENT = frozenset({"GET", "HEAD", "PUT", "DELETE"})
RETRY_STATUSES = frozenset({502, 503})
# used when /v2/health of an older server has no ``limits``: below every default of the server
FALLBACK_MAX_BATCH = 100
FALLBACK_MAX_BODY_BYTES = 256_000
BODY_OVERHEAD_BYTES = 1_024  # the envelope around the events of a batch, plus a margin
MAX_PAGES = 100_000
VERSION_PAGE = 20


def _clip(text: str, limit: int = MAX_MESSAGE_CHARS) -> str:
    text = "".join(ch if ch.isprintable() else " " for ch in text).strip()
    return text if len(text) <= limit else text[: limit - 3] + "..."


def _rule_payload(rule: Any) -> JsonDict:
    """A rule as a JSON dict: a mapping, or any object with ``model_dump`` (e.g. ``Rule``)."""
    dump = getattr(rule, "model_dump", None)
    if callable(dump):
        out = dump(mode="json")
        if isinstance(out, dict):
            return out
    if isinstance(rule, Mapping):
        return dict(rule)
    raise TypeError("a rule must be a dict or a pydantic Rule")


def _id(value: str) -> str:
    """``value`` as one path segment; dot segments would be resolved to another route."""
    if value in ("", ".", ".."):
        raise ValueError(f"{value!r} is not a valid id")
    return quote(value, safe="")


def _no_answer(exc: httpx.DecodingError | httpx.InvalidURL) -> ApiClientError:
    """The error for a request that no retry can save (never with the text of ``exc``)."""
    if isinstance(exc, httpx.InvalidURL):
        return ApiClientError(0, "invalid_url", "the request URL is not valid")
    return ApiClientError(0, "invalid_response", "the response body could not be decoded")


class Client:
    """``Client(base_url, token)``; use as a context manager (or call :meth:`close`).

    ``http``: an ``httpx.Client`` to use instead of an own one; it is never closed here and
    keeps its own timeouts (``timeout_s`` configures the own client only), except in
    :meth:`stream_alerts`, which always sets its own: ``read_timeout_s``, else ``timeout_s``.
    ``max_attempts``: tries of an idempotent call (1 = no retries). ``sleep``: replaces
    ``time.sleep`` (tests).
    """

    def __init__(
        self,
        base_url: str,
        token: str,
        *,
        timeout_s: float = 10.0,
        http: httpx.Client | None = None,
        max_attempts: int = 3,
        backoff_s: float = 0.25,
        max_backoff_s: float = 10.0,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        parts = urlsplit(base_url)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise ValueError("base_url must be an http(s) URL")
        if parts.username is not None or parts.password is not None:
            raise ValueError("base_url must not contain credentials; pass the token instead")
        printable = isinstance(token, str) and token.isascii() and token.isprintable()
        if not printable or not token:  # httpx would raise an error that contains the header
            raise ValueError("token must be a non-empty string of printable ASCII characters")
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        self._base = base_url.rstrip("/")
        self._auth = {"Authorization": f"Bearer {token}"}
        self._token = token
        self._timeout_s = timeout_s
        self._max_attempts = max_attempts
        self._backoff_s = backoff_s
        self._max_backoff_s = max_backoff_s
        self._sleep = sleep
        self._owns_http = http is None
        self._http = http if http is not None else httpx.Client(timeout=timeout_s)
        self._limits: tuple[int, int] | None = None
        self.rules = Rules(self)
        self.streams = Streams(self)
        self.webhooks = Webhooks(self)

    # ------------------------------------------------------------------ lifecycle
    def __repr__(self) -> str:
        return f"Client(base_url={self._base!r})"

    __str__ = __repr__

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Close the own ``httpx.Client`` (an injected one stays open)."""
        if self._owns_http:
            self._http.close()

    # ------------------------------------------------------------------ transport
    def _build(
        self,
        method: str,
        path: str,
        params: Mapping[str, Any] | None,
        body: Any,
        headers: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            "method": method,
            "url": self._base + path,
            "headers": {**self._auth, "Accept": "application/json", **(headers or {})},
            "params": {k: v for k, v in (params or {}).items() if v is not None},
            "follow_redirects": False,
        }
        if body is not None:
            kwargs["content"] = _encode(body)
            kwargs["headers"]["Content-Type"] = "application/json"
        return kwargs

    def _delay(self, attempt: int, retry_after_s: float | None) -> float:
        delay: float = min(self._max_backoff_s, self._backoff_s * 2.0**attempt)
        delay = delay * (0.5 + random.random() / 2)  # jitter
        if retry_after_s is not None:
            delay = max(delay, min(retry_after_s, self._max_backoff_s))
        return delay

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        body: Any = None,
    ) -> Any:
        method = method.upper()
        attempts = self._max_attempts if method in IDEMPOTENT else 1
        kwargs = self._build(method, path, params, body)
        for attempt in range(attempts):
            last = attempt == attempts - 1
            try:
                response = self._http.request(**kwargs)
            except httpx.TransportError as exc:
                if last:
                    raise ApiConnectionError(
                        f"could not reach the API ({type(exc).__name__})"
                    ) from None
                self._sleep(self._delay(attempt, None))
                continue
            except (httpx.DecodingError, httpx.InvalidURL) as exc:
                raise _no_answer(exc) from None
            if response.status_code in RETRY_STATUSES and not last:
                self._sleep(self._delay(attempt, _retry_after(response)))
                continue
            return self._decode(response)
        raise AssertionError("unreachable")  # pragma: no cover

    def _decode(self, response: httpx.Response) -> Any:
        if response.status_code >= 300:
            raise self._error(response)
        if response.status_code == 204 or not response.content:
            return None
        try:
            return response.json()
        except ValueError:
            raise ApiClientError(
                response.status_code, "invalid_response", "the response is not JSON"
            ) from None

    def _redact(self, value: Any) -> Any:
        """``value`` (JSON) with the token replaced in every string, keys included."""
        if isinstance(value, str):
            return value.replace(self._token, "***")
        if isinstance(value, list):
            return [self._redact(v) for v in value]
        if isinstance(value, dict):
            return {self._redact(k): self._redact(v) for k, v in value.items()}
        return value

    def _error(self, response: httpx.Response) -> ApiClientError:
        status = response.status_code
        code, message, details = f"http_{status}", "", None
        try:
            body = response.json()
        except ValueError:
            body = None
            try:
                message = response.text
            except Exception:  # noqa: BLE001 - undecodable error page
                message = ""
        if isinstance(body, dict) and isinstance(body.get("error"), dict):
            err = body["error"]
            code = str(err.get("code") or code)
            message = str(err.get("message") or "")
            details = err.get("details")
        message = _clip(self._redact(message)) or f"HTTP {status}"
        code = _clip(self._redact(code), 100)
        try:
            details = self._redact(details)
        except RecursionError:  # nested absurdly deep: drop it rather than pass it unredacted
            details = None
        if status in (401, 403):
            return AuthError(status, code, message, details)
        if status == 429:
            return RateLimited(code, message, details, _retry_after(response))
        return ApiClientError(status, code, message, details)

    # ------------------------------------------------------------------ API
    def health(self) -> JsonDict:
        """``GET /v2/health`` (open endpoint): status, version and the server limits."""
        out: JsonDict = self._request("GET", "/v2/health")
        return out

    def templates(self) -> JsonDict:
        out: JsonDict = self._request("GET", "/v2/templates")
        return out

    def explain(self, rule_or_id: Any, lang: Lang = "en") -> JsonDict:
        """Plain-language explanation of a stored rule (by id) or of a rule payload."""
        if isinstance(rule_or_id, str):
            path = f"/v2/rules/{_id(rule_or_id)}/explain"
            out: JsonDict = self._request("GET", path, params={"lang": lang})
        else:
            out = self._request(
                "POST", "/v2/explain", body={"rule": _rule_payload(rule_or_id), "lang": lang}
            )
        return out

    def dry_run(
        self,
        rule_or_id: Any,
        events: Iterable[JsonDict],
        final_watermark_ms: int | None = None,
        *,
        stream: str = "default",
        streams: Iterable[str] | None = None,
    ) -> JsonDict:
        """Try a rule with events of ``stream``, or of ``streams``: the name for each event."""
        body: JsonDict = {"events": list(events)}
        if streams is None:
            body["stream"] = stream
        else:
            body["streams"] = list(streams)
        if isinstance(rule_or_id, str):
            body["rule_id"] = rule_or_id
        else:
            body["rule"] = _rule_payload(rule_or_id)
        if final_watermark_ms is not None:
            body["final_watermark_ms"] = final_watermark_ms
        out: JsonDict = self._request("POST", "/v2/dry-run", body=body)
        return out

    def ai_generate(self, text: str, lang: Lang = "en", *, rule: Any = None) -> JsonDict:
        """A rule from ``text``, or ``rule`` changed as ``text`` says. Nothing is stored.

        Never retried: every call costs a model request.
        """
        body: JsonDict = {"text": text, "lang": lang}
        if rule is not None:
            body["rule"] = _rule_payload(rule)
        out: JsonDict = self._request("POST", "/v2/ai-generate", body=body)
        return out

    def alerts(
        self, rule_id: str | None = None, since_ms: int | None = None, limit: int = 100
    ) -> JsonDict:
        """``{"alerts": [...], "latest_seq": n}``: the newest matching alerts in memory."""
        out: JsonDict = self._request(
            "GET",
            "/v2/alerts",
            params={"rule_id": rule_id, "since_ms": since_ms, "limit": limit},
        )
        return out

    # ------------------------------------------------------------------ ingestion
    def _server_limits(self) -> tuple[int, int]:
        if self._limits is None:
            raw = self.health().get("limits")
            batch, body = FALLBACK_MAX_BATCH, FALLBACK_MAX_BODY_BYTES
            if isinstance(raw, dict):
                b, y = raw.get("max_ingest_batch"), raw.get("max_body_bytes")
                if isinstance(b, int) and not isinstance(b, bool) and b >= 1:
                    batch = b
                if isinstance(y, int) and not isinstance(y, bool) and y > BODY_OVERHEAD_BYTES:
                    body = y
            self._limits = (batch, body)
        return self._limits

    def ingest(self, events: Iterable[JsonDict], stream: str = "default") -> JsonDict:
        """Send events in as many batches as the server limits need (read once from
        ``/v2/health``). Returns ``{"accepted": n, "rejected": [{"index", "reason"}]}`` with
        indexes relative to ``events``.

        POSTs are never retried. If a batch fails, :class:`IngestError` tells how many events
        were accepted before and where the failing batch starts; nothing is dropped silently.
        """
        max_batch, max_body = self._server_limits()
        budget = max_body - BODY_OVERHEAD_BYTES - len(stream)
        accepted = 0
        rejected: list[JsonDict] = []
        chunk: list[JsonDict] = []
        size = 0
        start = 0  # index of the first event of ``chunk``

        def flush() -> None:
            nonlocal accepted, chunk, size, start
            try:
                out = self._request("POST", "/v2/events", body={"stream": stream, "events": chunk})
            except ApiClientError as exc:
                raise IngestError(
                    exc, accepted=accepted, rejected=rejected, failed_from=start
                ) from exc
            accepted += int(out.get("accepted", 0))
            rejected.extend(
                {**r, "index": start + int(r["index"])} for r in out.get("rejected", [])
            )
            start += len(chunk)
            chunk, size = [], 0

        for event in events:
            try:
                cost = len(_encode(event)) + 1
            except (ValueError, TypeError):
                bad = ApiClientError(0, "invalid_event", "an event is not JSON serialisable")
                raise IngestError(
                    bad, accepted=accepted, rejected=rejected, failed_from=start
                ) from None
            if chunk and (len(chunk) >= max_batch or size + cost > budget):
                flush()
            chunk.append(event)
            size += cost
        if chunk:
            flush()
        return {"accepted": accepted, "rejected": rejected}

    # ------------------------------------------------------------------ SSE
    def stream_alerts(
        self,
        last_event_id: int | str | None = None,
        *,
        rule_id: str | None = None,
        reconnect: bool = True,
        max_reconnects: int = 5,
        read_timeout_s: float = 60.0,
    ) -> Generator[JsonDict, None, None]:
        """Live alerts as dicts (``GET /v2/alerts/stream``). Close it (``.close()`` or leaving a
        ``contextlib.closing`` block) to end the connection.

        A ``{"event": "gap", "oldest_seq": n}`` dict is yielded when the server no longer has the
        alerts between ``last_event_id`` and ``n``.

        With ``reconnect`` (default) a dropped or ended stream is reopened with ``Last-Event-ID``
        set to the last id received, up to ``max_reconnects`` times in a row without receiving
        anything (exponential backoff); then :class:`ApiConnectionError` is raised. Without it,
        the generator just ends. ``read_timeout_s`` must exceed the server heartbeat (15 s).
        HTTP errors on connect (401, 429, 503, ...) are raised, 503 only after the retries.
        """
        last = None if last_event_id is None else str(int(last_event_id))
        failures = 0
        timeout = httpx.Timeout(self._timeout_s, read=read_timeout_s)
        while True:
            headers = {"Accept": "text/event-stream", "Cache-Control": "no-cache"}
            if last is not None:
                headers["Last-Event-ID"] = last
            kwargs = self._build("GET", "/v2/alerts/stream", {"rule_id": rule_id}, None, headers)
            progressed = False
            retry_after: float | None = None
            try:
                with self._http.stream(timeout=timeout, **kwargs) as response:
                    if response.status_code >= 300:
                        response.read()
                        if response.status_code not in RETRY_STATUSES:
                            raise self._error(response)
                        retry_after = _retry_after(response)
                    else:
                        for frame in _frames(response.iter_lines()):
                            if frame.id is not None:
                                last = frame.id
                            event = _event_of(frame)
                            if event is not None:
                                progressed = True
                                yield event
                            elif frame.name == "dropped":
                                break
            except httpx.TransportError:
                pass
            except (httpx.DecodingError, httpx.InvalidURL) as exc:
                raise _no_answer(exc) from None
            if not reconnect:
                return
            failures = 0 if progressed else failures + 1
            if failures > max_reconnects:
                raise ApiConnectionError("the alert stream could not be kept open")
            self._sleep(self._delay(max(failures - 1, 0), retry_after))


def _retry_after(response: httpx.Response) -> float | None:
    raw = response.headers.get("retry-after", "").strip()
    if raw.isascii() and raw.isdigit() and len(raw) <= 9:
        return float(raw)
    return None


def _encode(value: Any) -> bytes:
    return json.dumps(value, separators=(",", ":"), allow_nan=False).encode("ascii")


class _Frame:
    __slots__ = ("data", "id", "name")

    def __init__(self) -> None:
        self.name = "message"
        self.data: list[str] = []
        self.id: str | None = None


def _frames(lines: Iterator[str]) -> Iterator[_Frame]:
    """SSE parsing: comments are skipped, several ``data:`` lines are joined with newlines, a
    blank line ends a frame. An unterminated last frame (cut connection) is discarded."""
    frame = _Frame()
    pending = False
    for line in lines:
        if line == "":
            if pending:
                yield frame
            frame, pending = _Frame(), False
            continue
        if line.startswith(":"):
            continue
        field, _, value = line.partition(":")
        value = value.removeprefix(" ")
        if field == "data":
            frame.data.append(value)
            pending = True
        elif field == "event":
            frame.name = value
            pending = True
        elif field == "id" and "\0" not in value:
            frame.id = value
            pending = True


def _event_of(frame: _Frame) -> JsonDict | None:
    """The dict of an ``alert`` or ``gap`` frame; ``None`` for others or malformed data."""
    if frame.name not in ("alert", "gap"):
        return None
    try:
        data = json.loads("\n".join(frame.data))
    except ValueError:
        return None
    if not isinstance(data, dict):
        return None
    return data if frame.name == "alert" else {"event": "gap", **data}


class Rules:
    def __init__(self, client: Client) -> None:
        self._c = client

    def create(self, rule: Any) -> JsonDict:
        out: JsonDict = self._c._request("POST", "/v2/rules", body=_rule_payload(rule))
        return out

    def get(self, rule_id: str) -> JsonDict:
        out: JsonDict = self._c._request("GET", f"/v2/rules/{_id(rule_id)}")
        return out

    def list(
        self,
        *,
        enabled: bool | None = None,
        tag: str | None = None,
        page_size: int = 100,
    ) -> Iterator[JsonDict]:
        """Every matching rule, fetching pages lazily. ``invalid`` of a rule is a text when the
        server refuses it now (an older release stored it). Stops with an error if the server
        repeats a cursor (it would loop forever)."""
        after: str | None = None
        seen: set[str] = set()
        for _ in range(MAX_PAGES):
            page = self._c._request(
                "GET",
                "/v2/rules",
                params={
                    "enabled": None if enabled is None else str(enabled).lower(),
                    "tag": tag,
                    "limit": page_size,
                    "after": after,
                },
            )
            yield from page["rules"]
            after = page.get("next_after")
            if after is None:
                return
            if after in seen:
                raise ApiClientError(200, "pagination_loop", "the server repeated a page cursor")
            seen.add(after)
        raise ApiClientError(200, "pagination_loop", "too many pages")

    def replace(
        self,
        rule: Any,
        rule_id: str | None = None,
        *,
        expected_version: int | None = None,
        expected_updated_at_ms: int | None = None,
    ) -> JsonDict:
        """Replace a stored rule: ``rule_id``, or the ``id`` of the rule when not given.

        With ``expected_version`` or ``expected_updated_at_ms``, as read from the stored rule, a
        rule that has changed since stays as it is, and the error is ``version_conflict``."""
        payload = _rule_payload(rule)
        rid = rule_id if rule_id is not None else payload.get("id")
        if not isinstance(rid, str) or not rid:
            raise ValueError("replace needs a rule_id, or a rule with an id")
        out: JsonDict = self._c._request(
            "PUT",
            f"/v2/rules/{_id(rid)}",
            params={
                "expected_version": expected_version,
                "expected_updated_at_ms": expected_updated_at_ms,
            },
            body=payload,
        )
        return out

    def delete(self, rule_id: str) -> None:
        self._c._request("DELETE", f"/v2/rules/{_id(rule_id)}")

    def enable(self, rule_id: str) -> JsonDict:
        out: JsonDict = self._c._request("POST", f"/v2/rules/{_id(rule_id)}/enable")
        return out

    def disable(self, rule_id: str) -> JsonDict:
        out: JsonDict = self._c._request("POST", f"/v2/rules/{_id(rule_id)}/disable")
        return out

    def versions(self, rule_id: str, limit: int | None = None) -> JsonList:
        """The versions the server keeps, newest first: all of them, or the newest ``limit``."""
        if limit is not None and limit < 1:
            raise ValueError("limit must be >= 1")
        path = f"/v2/rules/{_id(rule_id)}/versions"
        out: JsonList = []
        before: int | None = None
        while True:
            size = VERSION_PAGE if limit is None else min(VERSION_PAGE, limit - len(out))
            page = self._c._request("GET", path, params={"limit": size, "before": before})
            out += page["versions"]
            following = page.get("next_before")
            if following is None or (limit is not None and len(out) >= limit):
                return out
            if before is not None and following >= before:
                raise ApiClientError(200, "pagination_loop", "the server repeated a page cursor")
            before = following

    def version(self, rule_id: str, version: int) -> JsonDict:
        out: JsonDict = self._c._request("GET", f"/v2/rules/{_id(rule_id)}/versions/{int(version)}")
        return out

    def restore(self, rule_id: str, version: int) -> JsonDict:
        out: JsonDict = self._c._request(
            "POST", f"/v2/rules/{_id(rule_id)}/versions/{int(version)}/restore"
        )
        return out

    def validate(self, rule: Any) -> JsonDict:
        """Never fails on an invalid rule: see ``valid``/``errors`` of the result."""
        out: JsonDict = self._c._request("POST", "/v2/rules/validate", body=_rule_payload(rule))
        return out


class Streams:
    def __init__(self, client: Client) -> None:
        self._c = client

    def list(self) -> JsonList:
        out: JsonList = self._c._request("GET", "/v2/streams")["streams"]
        return out

    def get(self, name: str) -> JsonDict:
        out: JsonDict = self._c._request("GET", f"/v2/streams/{_id(name)}")
        return out

    def put(self, name: str, fields: Mapping[str, str], description: str = "") -> JsonDict:
        out: JsonDict = self._c._request(
            "PUT",
            f"/v2/streams/{_id(name)}",
            body={"fields": dict(fields), "description": description},
        )
        return out

    def delete(self, name: str) -> None:
        self._c._request("DELETE", f"/v2/streams/{_id(name)}")


class Webhooks:
    def __init__(self, client: Client) -> None:
        self._c = client

    def create(
        self,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        rule_ids: Iterable[str] = (),
        description: str = "",
    ) -> JsonDict:
        out: JsonDict = self._c._request(
            "POST",
            "/v2/webhooks",
            body={
                "url": url,
                "headers": dict(headers or {}),
                "rule_ids": list(rule_ids),
                "description": description,
            },
        )
        return out

    def list(self) -> JsonList:
        out: JsonList = self._c._request("GET", "/v2/webhooks")["webhooks"]
        return out

    def get(self, webhook_id: str) -> JsonDict:
        out: JsonDict = self._c._request("GET", f"/v2/webhooks/{_id(webhook_id)}")
        return out

    def delete(self, webhook_id: str) -> None:
        self._c._request("DELETE", f"/v2/webhooks/{_id(webhook_id)}")

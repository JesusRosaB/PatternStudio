"""Synchronous client for the PatternStudio v2 API.

Safety rules of this module:

* The token goes only in the ``Authorization`` header of requests to the addresses given to the
  client. It is never part of ``repr``/``str``, of an exception or of a log record, and redirects
  are never followed (so the header cannot be sent to another origin). An address with
  credentials in it is refused.
* With several addresses the client stays on one while it works. A refused connection (nothing
  was sent) moves any call to the next address. After a timeout, another broken connection, 502
  or 503 only GET/HEAD/PUT/DELETE go on at the next address, with bounded exponential backoff
  between rounds. POSTs (ai-generate, create, dry-run, ...) are sent once. Events are sent again
  with ``retry_events=True`` (the default): the whole batch, in the same order, with the same
  ``Idempotency-Key``, so that the server counts the events it stored already once. A 429 raises
  :class:`RateLimited` and is never retried.
* A client may be shared between threads: the address in use and the config position are
  guarded by a lock.
"""

from __future__ import annotations

import json
import math
import random
import ssl
import threading
import time
import uuid
import warnings
from collections.abc import Callable, Generator, Iterable, Iterator, Mapping, Sequence
from types import TracebackType
from typing import Any, Literal, Self
from urllib.parse import quote, urlsplit

import httpx

from patternstudio.runtime.dedup import DEFAULT_WINDOW_MS, AlertDedup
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
# the connection was not made, so nothing of the request was sent
NOT_SENT = (httpx.ConnectError, httpx.ConnectTimeout)
CONFIG_POSITION = "PatternStudio-Config-Position"
IDEMPOTENCY_KEY = "Idempotency-Key"
STALE = "PatternStudio-Stale"
MAX_POSITION = 2**63 - 1  # what the server accepts in the header
STALE_ASKED = 2  # at most so many other addresses are asked for a fresh answer
NO_REASON = "not stored; the server answered 503 and gave no reason for this event"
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


def _canonical(document: Any) -> str:
    """A rule as the server compares it: upgraded to format 3, with its defaults, as text (``true``
    is not ``1``)."""
    try:
        from patternstudio.ir import upgrade

        return upgrade(document).model_dump_json()
    except Exception:  # noqa: BLE001 - not a rule this release reads: compare it as it is
        return json.dumps(document, sort_keys=True, separators=(",", ":"))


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


def _address(url: Any) -> str:
    """One address, checked; never part of an error (it could hold a password)."""
    if not isinstance(url, str):
        raise TypeError("base_url must be an http(s) URL or a list of them")
    try:
        parts = urlsplit(url)
        ok = parts.scheme in ("http", "https") and bool(parts.hostname)
        credentials = parts.username is not None or parts.password is not None
    except ValueError:
        ok = credentials = False
    if not ok:
        raise ValueError("base_url must be an http(s) URL")
    if credentials:
        raise ValueError("base_url must not contain credentials; pass the token instead")
    return url.rstrip("/")


def _addresses(base_url: str | Sequence[str]) -> tuple[str, ...]:
    given = [base_url] if isinstance(base_url, str) else base_url
    if not isinstance(given, Sequence):
        raise TypeError("base_url must be an http(s) URL or a list of them")
    out = tuple(_address(url) for url in given)
    if not out:
        raise ValueError("base_url must name at least one address")
    if len({urlsplit(url).scheme for url in out}) > 1:
        raise ValueError("the addresses must be all http or all https")
    return out


def _verify(verify: bool | str | ssl.SSLContext | None) -> bool | ssl.SSLContext:
    if verify is None:
        return True
    if isinstance(verify, str):
        return ssl.create_default_context(cafile=verify)
    return verify


def _number(response: httpx.Response, name: str) -> int | None:
    raw = response.headers.get(name, "").strip()
    if raw.isascii() and raw.isdigit() and len(raw) <= 19:
        return int(raw)
    return None


def _code(response: httpx.Response) -> str | None:
    """``error.code`` of an error answer, if it has one."""
    try:
        body = response.json()
    except ValueError:
        return None
    error = body.get("error") if isinstance(body, dict) else None
    code = error.get("code") if isinstance(error, dict) else None
    return code if isinstance(code, str) else None


def _index(value: Any, count: int) -> int:
    """An index that the server gave for a request of ``count`` events."""
    if isinstance(value, int) and not isinstance(value, bool) and 0 <= value < count:
        return value
    raise ApiClientError(202, "invalid_response", "the answer names an event that was not sent")


def _last_id(value: int | str | None) -> str | None:
    """``last_event_id`` as the text of the header: a number, or a cursor sent as it is."""
    if value is None:
        return None
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    if isinstance(value, str) and value and value.isascii() and value.isprintable():
        return value
    raise ValueError("last_event_id must be a number or an id of the alert stream")


def _failed_of(error: ApiClientError, count: int) -> list[int] | None:
    """``details.failed`` of a 503 for a request of ``count`` events; ``None``: not known."""
    details = error.details
    if error.status != 503 or not isinstance(details, dict):
        return None
    failed = details.get("failed")
    if not isinstance(failed, list):
        return None
    if not all(isinstance(i, int) and not isinstance(i, bool) and 0 <= i < count for i in failed):
        return None
    return sorted(set(failed))


class Client:
    """``Client(base_url, token)``; use as a context manager (or call :meth:`close`).

    ``base_url``: one address, or a list of addresses of instances of one deployment (all
    ``http`` or all ``https``). The client stays on one address while it works, see the module
    doc for when it goes on to the next one.

    ``http``: an ``httpx.Client`` to use instead of an own one; it is never closed here and
    keeps its own timeouts and TLS settings (``timeout_s`` and ``verify`` configure the own client
    only), except in :meth:`stream_alerts`, which always sets its own timeouts: ``read_timeout_s``,
    else ``timeout_s``. ``timeout_s`` must be longer than ``INGEST_TIMEOUT_S`` of the server (10 s
    by default). ``verify``: ``False``, the path of a CA file (for instance the ``ca.pem`` of a
    private CA) or an ``ssl.SSLContext``; default: the system's CAs.
    ``max_attempts``: rounds over the addresses of an idempotent call, and tries of a batch of
    events with ``retry_events=True`` without ``deadline_s`` (1 = no retries). ``sleep`` and
    ``monotonic``: replace ``time.sleep`` and ``time.monotonic`` (tests).
    """

    def __init__(
        self,
        base_url: str | Sequence[str],
        token: str,
        *,
        timeout_s: float = 15.0,
        http: httpx.Client | None = None,
        verify: bool | str | ssl.SSLContext | None = None,
        max_attempts: int = 3,
        backoff_s: float = 0.25,
        max_backoff_s: float = 10.0,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._bases = _addresses(base_url)
        printable = isinstance(token, str) and token.isascii() and token.isprintable()
        if not printable or not token:  # httpx would raise an error that contains the header
            raise ValueError("token must be a non-empty string of printable ASCII characters")
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if http is not None and verify is not None:
            raise ValueError("verify configures the own client only; set it on your httpx.Client")
        if verify is not None and all(url.startswith("http://") for url in self._bases):
            raise ValueError("verify is for https addresses; these are all http")
        if verify is False:
            warnings.warn(
                "verify=False: the certificate of the API is not checked, so anyone on the way "
                "can read the token",
                UserWarning,
                stacklevel=2,
            )
        self._auth = {"Authorization": f"Bearer {token}"}
        self._token = token
        self._timeout_s = timeout_s
        self._max_attempts = max_attempts
        self._backoff_s = backoff_s
        self._max_backoff_s = max_backoff_s
        self._sleep = sleep
        self._monotonic = monotonic
        self._lock = threading.Lock()
        self._current = 0  # index in ``_bases`` of the address in use
        self._position: int | None = None
        self._local = threading.local()
        self._owns_http = http is None
        self._http = (
            http
            if http is not None
            # no proxy from the environment: the token goes to the addresses given, nowhere else
            else httpx.Client(timeout=timeout_s, verify=_verify(verify), trust_env=False)
        )
        self._limits: tuple[int, int] | None = None
        self.rules = Rules(self)
        self.streams = Streams(self)
        self.webhooks = Webhooks(self)

    # ------------------------------------------------------------------ lifecycle
    def __repr__(self) -> str:
        shown: str | list[str] = self._bases[0] if len(self._bases) == 1 else list(self._bases)
        return f"Client(base_url={shown!r})"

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

    @property
    def base_url(self) -> str:
        """The address in use."""
        with self._lock:
            return self._bases[self._current]

    @property
    def config_position(self) -> int | None:
        """The highest ``PatternStudio-Config-Position`` seen in an answer, sent with every
        request: an instance answers a read only once it has the changes up to there."""
        with self._lock:
            return self._position

    def reset_config_position(self) -> None:
        """Forget the config position, for instance after the config topic was created again
        or restored: no instance would ever reach the old one."""
        with self._lock:
            self._position = None

    def _drop_position(self, position: int | None) -> None:
        with self._lock:
            if self._position == position:
                self._position = None

    @property
    def stale_s(self) -> int | None:
        """``PatternStudio-Stale`` of the last answer in this thread: the instance could not
        confirm its state for so many seconds. ``None``: it could."""
        out: int | None = getattr(self._local, "stale_s", None)
        return out

    # ------------------------------------------------------------------ transport
    def _at(self) -> int:
        with self._lock:
            return self._current

    def _leave(self, index: int) -> int:
        """The address after ``index``, which becomes the one in use unless another thread has
        moved on already."""
        following = (index + 1) % len(self._bases)
        with self._lock:
            if self._current == index:
                self._current = following
        return following

    def _settle(self, index: int) -> None:
        with self._lock:
            self._current = index

    def _note(self, response: httpx.Response) -> None:
        position = _number(response, CONFIG_POSITION)
        if position is not None and position <= MAX_POSITION:
            with self._lock:
                if self._position is None or position > self._position:
                    self._position = position

    def _build(
        self,
        index: int,
        method: str,
        path: str,
        params: Mapping[str, Any] | None,
        body: Any,
        headers: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        position = self.config_position
        own = {} if position is None else {CONFIG_POSITION: str(position)}
        kwargs: dict[str, Any] = {
            "method": method,
            "url": self._bases[index] + path,
            "headers": {**self._auth, "Accept": "application/json", **own, **(headers or {})},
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

    def _call(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        body: Any = None,
        retry: bool | None = None,
        unknown: list[bool] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> tuple[httpx.Response, bool]:
        """The answer, and whether an earlier try of this call may have been carried out.

        ``unknown``, when given, gets ``True`` appended when an earlier try may truly have been
        carried out: its answer was lost after it was sent, or it was 503 ``outcome_unknown``.
        Other 502 and 503 answers set ``maybe_done`` too, but most say that nothing was done.

        ``retry`` (default: for idempotent methods): go on at the next address after a timeout,
        a broken connection, 502 or 503, for ``max_attempts`` rounds over the addresses. A
        refused connection goes on in any case, within one round. A GET answered by a stale
        instance is asked of at most ``STALE_ASKED`` others, until one of them fails, and the
        freshest answer is kept. When every address of a round answers ``not_caught_up``, the
        config position that was sent is dropped and that answer is returned."""
        method = method.upper()
        if retry is None:
            retry = method in IDEMPOTENT
        count = len(self._bases)
        rounds = self._max_attempts if retry else 1
        maybe_done = False
        failure: httpx.Response | None = None  # the last answer, if it was a 502 or 503
        broken = "ConnectError"
        index = self._at()
        for attempt in range(rounds):
            retry_after: float | None = None
            stale: list[tuple[int, int, httpx.Response]] = []
            behind = 0  # answers ``not_caught_up`` in this round
            sent = self.config_position

            for _ in range(count):
                kwargs = self._build(index, method, path, params, body, headers)
                try:
                    response = self._http.request(**kwargs)
                except NOT_SENT as exc:
                    failure, broken = None, type(exc).__name__
                    index = self._leave(index)
                    continue
                except httpx.TransportError as exc:
                    failure, broken, maybe_done = None, type(exc).__name__, True
                    if unknown is not None:
                        unknown.append(True)
                    index = self._leave(index)
                    if stale:
                        return self._freshest(stale), maybe_done
                    if not retry:
                        raise ApiConnectionError(f"could not reach the API ({broken})") from None
                    continue
                except (httpx.DecodingError, httpx.InvalidURL) as exc:
                    raise _no_answer(exc) from None
                self._note(response)
                if response.status_code in RETRY_STATUSES:
                    index = self._leave(index)
                    if stale:
                        return self._freshest(stale), maybe_done
                    self._local.stale_s = _number(response, STALE)
                    if not retry:
                        return response, maybe_done
                    failure, maybe_done = response, True
                    if unknown is not None and _code(response) == "outcome_unknown":
                        unknown.append(True)
                    if response.status_code == 503 and _code(response) == "not_caught_up":
                        behind += 1
                    after = _retry_after(response)
                    if after is not None:
                        retry_after = max(after, retry_after or 0.0)
                    continue
                age = _number(response, STALE)
                if age is not None and method == "GET" and count > 1:
                    stale.append((age, index, response))
                    index = self._leave(index)
                    if len(stale) > STALE_ASKED:
                        return self._freshest(stale), maybe_done
                    continue
                self._settle(index)
                self._local.stale_s = age
                return response, maybe_done
            if stale:
                return self._freshest(stale), maybe_done
            if behind == count and sent is not None and failure is not None:
                # no instance has that position: a topic made again, or another deployment
                self._drop_position(sent)
                return failure, maybe_done
            if attempt < rounds - 1:
                self._sleep(self._delay(attempt, retry_after))
        if failure is not None:
            return failure, maybe_done
        raise ApiConnectionError(f"could not reach the API ({broken})")

    def _freshest(self, stale: list[tuple[int, int, httpx.Response]]) -> httpx.Response:
        """The stale answer with the lowest age, whose address becomes the one in use."""
        age, index, found = min(stale, key=lambda item: item[0])
        self._settle(index)
        self._local.stale_s = age
        return found

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        body: Any = None,
    ) -> Any:
        response, _ = self._call(method, path, params=params, body=body)
        return self._decode(response)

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

    def whoami(self) -> JsonDict:
        """``GET /v2/whoami``: the name and the scopes of the token (any valid token may ask).
        ``admin`` implies every other scope; a 403 of another call names the scope it lacks."""
        out: JsonDict = self._request("GET", "/v2/whoami")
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

    def ingest(
        self,
        events: Iterable[JsonDict],
        stream: str = "default",
        *,
        retry_events: bool = True,
        deadline_s: float | None = None,
    ) -> JsonDict:
        """Send events in as many batches as the server limits need (read once from
        ``/v2/health``). Returns ``{"accepted": n, "rejected": [{"index", "reason"}], "failed":
        [index], "warnings": [text]}`` with indexes relative to ``events``. ``failed`` lists those
        of ``rejected`` that were valid but not stored: send them again.

        With ``retry_events=True`` (the default) each batch gets a fresh ``Idempotency-Key``, and
        after a timeout, a broken connection, 502 or 503, or a 202 with ``failed``, the whole batch
        is sent again, in the same order and with the same key, at the next address after a
        failure: the server counts the events that it stored already once, within 10 minutes. The
        answer of the last try counts for the batch. Tries stop after ``max_attempts``, or, with
        ``deadline_s``, once no further try could start within ``deadline_s`` seconds of the call
        (then ``max_attempts`` does not count); the pause between tries grows from ``backoff_s``
        up to ``max_backoff_s``.

        A server older than 3.0 ignores the key. Its 202 does not echo the key
        (``idempotency_key``), so from then on only the events of ``failed`` go again, without a
        key, as in 2.1. After a timeout, a lost connection, 502 or 503 there is no answer to tell,
        and the whole batch goes again: such a server stores again what it stored before.

        With ``retry_events=False`` each batch is sent once, without a key (to the next address
        only if the connection was refused). If a batch fails, :class:`IngestError` tells how many
        events were accepted before and where the failing batch starts; nothing is dropped
        silently.
        """
        if deadline_s is not None and not (math.isfinite(deadline_s) and deadline_s > 0):
            raise ValueError("deadline_s must be a finite number > 0")
        ends_at = None if deadline_s is None else self._monotonic() + deadline_s
        max_batch, max_body = self._server_limits()
        budget = max_body - BODY_OVERHEAD_BYTES - len(stream)
        accepted = 0
        rejected: list[JsonDict] = []
        failed: list[int] = []
        warnings: list[str] = []
        chunk: list[JsonDict] = []
        size = 0
        start = 0  # index of the first event of ``chunk``

        def pause(attempt: int, retry_after: float | None) -> bool:
            """Wait before the next try of a batch; false when there is none."""
            if not retry_events:
                return False
            delay = self._delay(attempt, retry_after)
            if ends_at is None:
                if attempt >= self._max_attempts - 1:
                    return False
            elif self._monotonic() + delay >= ends_at:
                return False
            self._sleep(delay)
            return True

        def flush() -> None:
            nonlocal accepted, chunk, size, start
            everything = list(range(len(chunk)))
            key = uuid.uuid4().hex if retry_events else None
            pending = everything  # positions in ``chunk`` of the events sent
            confirmed = 0  # of this batch, by the 202 answers
            decided: dict[int, JsonDict] = {}  # position in ``chunk`` -> its rejection
            attempt = 0
            while True:
                retry_after: float | None = None
                headers = None if key is None else {IDEMPOTENCY_KEY: key}
                body = {"stream": stream, "events": [chunk[p] for p in pending]}
                try:
                    response, _ = self._call(
                        "POST", "/v2/events", body=body, retry=False, headers=headers
                    )
                    retry_after = _retry_after(response)
                    out, done, refused, again = self._ingested(self._decode(response), pending)
                except ApiClientError as exc:
                    named = _failed_of(exc, len(pending))
                    unsure = isinstance(exc, ApiConnectionError) or exc.status in RETRY_STATUSES
                    if unsure and pause(attempt, retry_after):
                        attempt += 1
                        if key is None and named is not None:  # as 2.1: only those named
                            for j in sorted(set(range(len(pending))) - set(named)):
                                decided[pending[j]] = {
                                    "index": start + pending[j],
                                    "reason": NO_REASON,
                                }
                            pending = [pending[j] for j in named]
                        continue  # with a key: the whole batch again
                    # after a 503 that names the events to send again, the others have no reason
                    gone = {
                        pending[j]: {"index": start + pending[j], "reason": NO_REASON}
                        for j in range(len(pending))
                        if named is not None and j not in named
                    }
                    raise IngestError(
                        exc,
                        accepted=accepted + confirmed,
                        rejected=rejected
                        + sorted({**gone, **decided}.values(), key=lambda r: int(r["index"])),
                        failed_from=start,
                        failed=failed + [start + pending[j] for j in named or ()],
                    ) from exc
                if key is not None and out.get("idempotency_key") != key:
                    # a server older than 3.0 ignores the key: a whole batch again would store
                    # its events twice, so from here on only ``failed`` goes again, as in 2.1
                    key = None
                if len(pending) == len(chunk):  # this answer is about the whole batch
                    confirmed, decided = 0, {}
                confirmed += done
                for text in out.get("warnings") or []:
                    if text not in warnings:
                        warnings.append(text)
                for p, r in refused:
                    decided[p] = {**r, "index": start + p}
                if again and pause(attempt, retry_after):
                    attempt += 1
                    if key is None:
                        for p in again:
                            decided.pop(p, None)
                        pending = again
                    continue  # with a key: the whole batch again
                failed.extend(start + p for p in again)
                break
            accepted += confirmed
            rejected.extend(sorted(decided.values(), key=lambda r: int(r["index"])))
            start += len(chunk)
            chunk, size = [], 0

        for event in events:
            try:
                cost = len(_encode(event)) + 1
            except (ValueError, TypeError):
                bad = ApiClientError(0, "invalid_event", "an event is not JSON serialisable")
                raise IngestError(
                    bad, accepted=accepted, rejected=rejected, failed_from=start, failed=failed
                ) from None
            if chunk and (len(chunk) >= max_batch or size + cost > budget):
                flush()
            chunk.append(event)
            size += cost
        if chunk:
            flush()
        return {"accepted": accepted, "rejected": rejected, "failed": failed, "warnings": warnings}

    @staticmethod
    def _ingested(
        out: Any, pending: list[int]
    ) -> tuple[JsonDict, int, list[tuple[int, JsonDict]], list[int]]:
        """A 202 of a request with the events at ``pending``, checked: the answer, the number
        accepted, the rejections by position and the positions of ``failed``."""
        bad = ApiClientError(202, "invalid_response", "the answer of the events is not valid")
        if not isinstance(out, dict):
            raise bad
        done = out.get("accepted", 0)
        rejected = out.get("rejected") or []
        failed = out.get("failed") or []
        if not isinstance(done, int) or isinstance(done, bool) or not isinstance(rejected, list):
            raise bad
        if not isinstance(failed, list) or not all(isinstance(r, dict) for r in rejected):
            raise bad
        count = len(pending)
        refused = [(pending[_index(r.get("index"), count)], r) for r in rejected]
        again = [pending[_index(j, count)] for j in failed]
        return out, done, refused, again

    # ------------------------------------------------------------------ SSE
    def stream_alerts(
        self,
        last_event_id: int | str | None = None,
        *,
        rule_id: str | None = None,
        reconnect: bool = True,
        max_reconnects: int = 5,
        read_timeout_s: float = 60.0,
        dedup_window_ms: int = DEFAULT_WINDOW_MS,
    ) -> Generator[JsonDict, None, None]:
        """Live alerts as dicts (``GET /v2/alerts/stream``). Close it (``.close()`` or leaving a
        ``contextlib.closing`` block) to end the connection.

        ``last_event_id``: where to go on from, a number (single server) or a cursor such as
        ``"v1.<topic id>.120-88-301"`` (with ``--config-topic``), sent as it is. A gap dict is
        yielded when alerts were lost: ``{"event": "gap", "cursor": "..."}`` with a config topic,
        else ``{"event": "gap", "oldest_seq": n}``.

        With ``reconnect`` (default) a dropped or ended stream is reopened with ``Last-Event-ID``
        set to the last id received (of an alert, or of a frame with only an id), at the next
        address if the connection failed, up to ``max_reconnects`` times in a row without
        progress (exponential backoff; a refused address is passed at once); then
        :class:`ApiConnectionError` is raised. Progress is an alert, a gap, an id that moved, or
        a second frame on one connection. Without ``reconnect`` the generator ends with the
        connection; only opening it goes through the addresses once. ``read_timeout_s`` must
        exceed the server heartbeat (15 s). HTTP errors on connect (401, 429, ...) are raised;
        502 and 503 count as failures.

        An alert whose ``match_id`` came before in this stream with a ``ts_ms`` within
        ``dedup_window_ms`` (15 min, the default of the server) is a repeat and not yielded, also
        when the server sends it with another ``seq`` or after a reconnection (R24).
        """
        repeats = AlertDedup(dedup_window_ms)  # a bad window raises here, not at the first alert
        return self._stream_alerts(
            last_event_id, rule_id, reconnect, max_reconnects, read_timeout_s, repeats
        )

    def _stream_alerts(
        self,
        last_event_id: int | str | None,
        rule_id: str | None,
        reconnect: bool,
        max_reconnects: int,
        read_timeout_s: float,
        repeats: AlertDedup,
    ) -> Generator[JsonDict, None, None]:
        last = _last_id(last_event_id)
        count = len(self._bases)
        failures = 0
        tries = 0
        opened = False
        index = self._at()
        timeout = httpx.Timeout(self._timeout_s, read=read_timeout_s)
        while True:
            headers = {"Accept": "text/event-stream", "Cache-Control": "no-cache"}
            if last is not None:
                headers["Last-Event-ID"] = last
            kwargs = self._build(
                index, "GET", "/v2/alerts/stream", {"rule_id": rule_id}, None, headers
            )
            progressed = failed = refused = False
            retry_after: float | None = None
            frames = 0
            try:
                with self._http.stream(timeout=timeout, **kwargs) as response:
                    self._note(response)
                    if response.status_code >= 300:
                        response.read()
                        if response.status_code not in RETRY_STATUSES:
                            raise self._error(response)
                        retry_after = _retry_after(response)
                        failed = True
                    else:
                        opened = True
                        self._settle(index)
                        for frame in _frames(response.iter_lines()):
                            frames += 1
                            if frame.id is not None:
                                if frame.id != last or frames > 1:
                                    progressed = True
                                last = frame.id or None
                            event = _event_of(frame)
                            if event is not None:
                                progressed = True
                                if not _repeat(repeats, event):
                                    yield event
                            elif frame.name == "dropped":
                                break
            except NOT_SENT:
                failed = refused = True
            except httpx.TransportError:
                failed = True
            except (httpx.DecodingError, httpx.InvalidURL) as exc:
                raise _no_answer(exc) from None
            tries += 1
            if failed:
                index = self._leave(index)
            if not reconnect:
                if failed and not opened and tries < count:
                    continue
                return
            failures = 0 if progressed else failures + 1
            if failures > max_reconnects:
                raise ApiConnectionError("the alert stream could not be kept open")
            if not (refused and failures < count):
                self._sleep(self._delay(max(failures - 1, 0), retry_after))


def _repeat(repeats: AlertDedup, event: JsonDict) -> bool:
    """Whether ``event`` is an alert that came before (a gap is none)."""
    match_id, ts_ms = event.get("match_id"), event.get("ts_ms")
    if event.get("event") == "gap" or not isinstance(match_id, str) or type(ts_ms) is not int:
        return False
    return repeats.seen(0, match_id, ts_ms)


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
        elif field == "id" and (value == "" or (value.isascii() and value.isprintable())):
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
        rule that has changed since stays as it is, and the error is ``version_conflict``.

        If a try was retried (its answer was lost) and the next one gets ``version_conflict``,
        the stored rule is read: when it is this one, the earlier try was carried out, and its
        answer (``GET /v2/rules/{id}``, without ``rules_position``) is returned."""
        payload = _rule_payload(rule)
        rid = rule_id if rule_id is not None else payload.get("id")
        if not isinstance(rid, str) or not rid:
            raise ValueError("replace needs a rule_id, or a rule with an id")
        response, maybe_done = self._c._call(
            "PUT",
            f"/v2/rules/{_id(rid)}",
            params={
                "expected_version": expected_version,
                "expected_updated_at_ms": expected_updated_at_ms,
            },
            body=payload,
        )
        expected = expected_version is not None or expected_updated_at_ms is not None
        if response.status_code == 409 and maybe_done and expected:
            error = self._c._error(response)
            if error.code == "version_conflict":
                try:
                    stored = self.get(rid)
                except ApiClientError as exc:
                    raise error from exc  # the conflict is the answer; the read failed after it
                if _canonical(stored.get("rule")) == _canonical(payload):
                    return stored
            raise error
        out: JsonDict = self._c._decode(response)
        return out

    def delete(self, rule_id: str) -> None:
        """Delete a stored rule; ``rule_not_found`` when there is none.

        If an earlier try may have deleted it (its answer was lost after it was sent, or it was
        503 ``outcome_unknown``) and the next one gets ``rule_not_found``, that counts as done.
        Another client's delete in the meantime looks the same. After answers that say nothing
        was done (``not_caught_up``, a 502 of a load balancer, ...) ``rule_not_found`` is raised."""
        unknown: list[bool] = []
        response, _ = self._c._call("DELETE", f"/v2/rules/{_id(rule_id)}", unknown=unknown)
        if response.status_code == 404 and unknown:
            error = self._c._error(response)
            if error.code == "rule_not_found":
                return
            raise error
        self._c._decode(response)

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
        """The webhook, with its signing ``secret``: the only time it is shown (check deliveries
        with :func:`patternstudio.sdk.verify_webhook`)."""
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

    def rotate_secret(self, webhook_id: str) -> JsonDict:
        """A new signing secret (scope ``admin``): ``{"secret", "previous_valid_until_ms"}``. The
        old one signs too until then. Sent once, like every POST."""
        out: JsonDict = self._c._request("POST", f"/v2/webhooks/{_id(webhook_id)}/secret")
        return out

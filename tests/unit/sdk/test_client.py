from __future__ import annotations

import copy
import json
import logging
import pickle
import re
import subprocess
import sys
from collections.abc import Callable, Iterator
from contextlib import closing
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.embedded import EmbeddedBackend
from patternstudio.api.settings import Settings
from patternstudio.ir import Rule, upgrade
from patternstudio.sdk import (
    ApiClientError,
    ApiConnectionError,
    AuthError,
    Client,
    IngestError,
    RateLimited,
)
from tests.unit.api.conftest import TOKEN
from tests.unit.api.fakes import GOOD_RULE, Fake, FakeDeployer, v2
from tests.unit.api.live_rules import rule as live_rule
from tests.unit.api.live_rules import threshold
from tests.unit.api.serving import serving

Handler = Callable[[httpx.Request], httpx.Response]


class Sleeps:
    def __init__(self) -> None:
        self.calls: list[float] = []

    def __call__(self, s: float) -> None:
        self.calls.append(s)


@pytest.fixture
def sleeps() -> Sleeps:
    return Sleeps()


def make_app(**settings: Any) -> TestClient:
    s = Settings(tokens=(TOKEN,), **settings)
    return TestClient(create_app(s, deployer=FakeDeployer(), nl=Fake()))


@pytest.fixture
def api(sleeps: Sleeps) -> Iterator[Client]:
    http = make_app()
    with Client("http://testserver", TOKEN, http=http, sleep=sleeps) as c:
        yield c


def test_versions_are_read_page_by_page(api: Client) -> None:
    api.rules.create(v2("r1"))
    for i in range(44):
        api.rules.replace(v2("r1", description=str(i)))
    assert [v["version"] for v in api.rules.versions("r1")] == list(range(45, 0, -1))
    assert [v["version"] for v in api.rules.versions("r1", limit=3)] == [45, 44, 43]
    assert len(api.rules.versions("r1", limit=25)) == 25
    with pytest.raises(ValueError, match="limit"):
        api.rules.versions("r1", limit=0)


def test_a_token_that_cannot_be_a_header_is_refused_without_showing_it() -> None:
    for token in ("", "a\nb", "clé-secrète"):
        with pytest.raises(ValueError, match="printable ASCII") as info:
            Client("http://api.test", token)
        assert not token or token not in str(info.value)


def test_a_repeated_version_cursor_is_an_error(sleeps: Sleeps) -> None:
    page = {"versions": [{"version": 3}], "next_before": 3}
    client = mock_client(lambda _: json_response(200, page), sleeps)
    with pytest.raises(ApiClientError) as info:
        client.rules.versions("r1")
    assert info.value.code == "pagination_loop"


def mock_client(handler: Handler, sleeps: Sleeps, **kw: Any) -> Client:
    http = httpx.Client(transport=httpx.MockTransport(handler))
    return Client("http://api.test", TOKEN, http=http, sleep=sleeps, **kw)


def json_response(status: int, body: Any, **headers: str) -> httpx.Response:
    return httpx.Response(status, json=body, headers=headers)


def err_body(code: str = "x", message: str = "m") -> dict[str, Any]:
    return {"error": {"code": code, "message": message, "details": None}}


# ------------------------------------------------------------------ roundtrips
def test_rules_roundtrip(api: Client) -> None:
    created = api.rules.create(v2("r1", tags=["a"]))
    assert created["rule"]["id"] == "r1" and created["version"] == 1
    assert api.rules.get("r1")["rule"]["name"] == "name-r1"
    replaced = api.rules.replace(v2("r1", name="new"))
    assert replaced["version"] == 2 and replaced["rule"]["name"] == "new"
    assert [v["version"] for v in api.rules.versions("r1")] == [2, 1]
    assert api.rules.version("r1", 1)["rule"]["name"] == "name-r1"
    restored = api.rules.restore("r1", 1)
    assert restored["rule"]["name"] == "name-r1" and restored["version"] == 3
    assert api.rules.disable("r1")["rule"]["enabled"] is False
    assert api.rules.enable("r1")["rule"]["enabled"] is True
    assert api.rules.validate(v2("zz"))["valid"] is True
    assert api.rules.validate({"nope": 1})["valid"] is False
    assert api.rules.delete("r1") is None
    with pytest.raises(ApiClientError) as exc:
        api.rules.get("r1")
    assert exc.value.status == 404


def test_rule_model_is_accepted_through_model_dump(api: Client) -> None:
    rule = Rule.model_validate(v2("m1"))
    assert api.rules.create(rule)["rule"]["id"] == "m1"
    with pytest.raises(TypeError):
        api.rules.create("not a rule")


def test_ids_are_quoted_in_the_path(api: Client) -> None:
    with pytest.raises(ApiClientError) as exc:
        api.rules.get("../health")
    assert exc.value.status in (404, 422)


def test_explain_dry_run_ai_and_alerts(api: Client) -> None:
    api.rules.create(v2("r1"))
    assert api.explain("r1", lang="es")["summary"]
    assert api.explain(v2("r2"))["steps"]
    out = api.dry_run("r1", [{"t": 5}, {"t": 2}], final_watermark_ms=10)
    assert isinstance(out, dict) and out
    assert api.dry_run(v2("r2"), [{"t": 5}], stream="s")
    split = api.dry_run(v2("r2"), [{"t": 5}, {"t": 5}], streams=iter(["default", "other"]))
    assert len(split["matches"]) == 1
    gen = api.ai_generate("alert when t > 80")
    assert gen["valid"] is True and gen["rule"]["id"] == GOOD_RULE["id"]
    assert api.alerts(limit=5) == {"alerts": [], "latest_seq": 0, "latest_cursor": "0"}


def test_ai_generate_sends_the_rule_to_change_only_when_given(sleeps: Sleeps) -> None:
    bodies: list[Any] = []

    def handler(request: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json={"valid": True})

    http = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://t")
    with http, Client("http://t", TOKEN, http=http, sleep=sleeps) as c:
        c.ai_generate("x")
        c.ai_generate("x", rule=GOOD_RULE)
        c.ai_generate("x", "es", rule=Rule.model_validate(GOOD_RULE))
    assert bodies[0] == {"text": "x", "lang": "en"}
    assert bodies[1] == {"text": "x", "lang": "en", "rule": GOOD_RULE}
    assert bodies[2]["lang"] == "es" and bodies[2]["rule"]["id"] == GOOD_RULE["id"]


def test_streams_and_webhooks_roundtrip(sleeps: Sleeps) -> None:
    http = make_app(allow_private_webhooks=True)
    with Client("http://testserver", TOKEN, http=http, sleep=sleeps) as api:
        _streams_and_webhooks(api)


def _streams_and_webhooks(api: Client) -> None:
    api.streams.put("s1", {"t": "number"}, "temps")
    assert api.streams.get("s1")["fields"] == {"t": "number"}
    assert [s["name"] for s in api.streams.list()] == ["s1"]
    api.streams.delete("s1")
    assert api.streams.list() == []
    hook = api.webhooks.create("https://hooks.example.com/x", headers={"X-A": "b"})
    assert hook["secret"].startswith("whsec_") and "secret" not in api.webhooks.get(hook["id"])
    assert api.webhooks.get(hook["id"])["header_names"] == ["X-A"]
    rotated = api.webhooks.rotate_secret(hook["id"])
    assert rotated["secret"].startswith("whsec_") and rotated["secret"] != hook["secret"]
    assert rotated["previous_valid_until_ms"] > hook["created_at_ms"]
    assert [h["id"] for h in api.webhooks.list()] == [hook["id"]]
    api.webhooks.delete(hook["id"])
    assert api.webhooks.list() == []


def test_health_is_open_and_has_limits(api: Client) -> None:
    h = api.health()
    assert h["status"] == "ok" and h["limits"]["max_ingest_batch"] == 1000


def test_sdk_whoami(sleeps: Sleeps) -> None:
    s = Settings(tokens=(TOKEN, "feed:ingest:fake-feed-secret"))
    http = TestClient(create_app(s, deployer=FakeDeployer(), nl=Fake()))
    with Client("http://testserver", TOKEN, http=http, sleep=sleeps) as c:
        assert c.whoami()["scopes"] == ["admin"]
    with Client("http://testserver", "fake-feed-secret", http=http, sleep=sleeps) as c:
        assert c.whoami() == {"name": "feed", "scopes": ["ingest"]}
        with pytest.raises(AuthError) as raised:
            c.rules.list().__next__()
        assert (raised.value.status, raised.value.code) == (403, "forbidden")
        assert "fake-feed-secret" not in str(raised.value)


# ------------------------------------------------------------------ pagination
def test_list_auto_paginates(api: Client) -> None:
    for i in range(7):
        api.rules.create(v2(f"r{i}"))
    got = [r["rule"]["id"] for r in api.rules.list(page_size=3)]
    assert got == [f"r{i}" for i in range(7)]
    assert [r["rule"]["id"] for r in api.rules.list(enabled=False)] == []


def test_list_stops_on_a_repeated_cursor(sleeps: Sleeps) -> None:
    pages = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal pages
        pages += 1
        return json_response(200, {"rules": [{"rule": {"id": "x"}}], "next_after": "same"})

    with mock_client(handler, sleeps) as c, pytest.raises(ApiClientError) as exc:
        list(c.rules.list())
    assert exc.value.code == "pagination_loop" and pages == 2


# ------------------------------------------------------------------ ingest
def test_ingest_roundtrip_and_alert_query() -> None:
    backend = EmbeddedBackend()
    backend.apply_rule(live_rule(threshold("hot", 30)))
    app = create_app(Settings(tokens=(TOKEN,)), backend=backend)
    with Client("http://testserver", TOKEN, http=TestClient(app)) as c:
        out = c.ingest([{"t": 50}, {"t": 1}, {"t": 70}])
        assert out == {"accepted": 3, "rejected": [], "failed": [], "warnings": []}
        assert [a["rule_id"] for a in c.alerts()["alerts"]] == ["hot", "hot"]


def test_ingest_splits_batches(sleeps: Sleeps) -> None:
    app = make_app(max_ingest_batch=4)
    seen: list[int] = []
    inner = app

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v2/events":
            seen.append(len(json.loads(request.content)["events"]))
        r = inner.request(
            request.method, str(request.url), content=request.content, headers=request.headers
        )
        return httpx.Response(r.status_code, content=r.content, headers=r.headers)

    with mock_client(handler, sleeps) as c:
        events = [{"t": i} for i in range(6)] + [{"t": float("inf")}]
        with pytest.raises(IngestError) as bad:  # not serialisable: reported, nothing lost silently
            c.ingest(events)
        assert (bad.value.accepted, bad.value.failed_from) == (4, 4) and seen == [4]
        seen.clear()
        out = c.ingest([{"t": i} for i in range(10)])
        assert seen == [4, 4, 2] and out["accepted"] == 10
        assert c.ingest([]) == {"accepted": 0, "rejected": [], "failed": [], "warnings": []}
        health_calls = len(seen)
        c.ingest([{"t": 1}])
        assert len(seen) == health_calls + 1  # the limits were read once and cached


def test_ingest_splits_by_body_size_and_offsets_rejection_indexes(sleeps: Sleeps) -> None:
    sizes: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v2/health":
            limits = {"max_ingest_batch": 1000, "max_body_bytes": 3000}
            return json_response(200, {"status": "ok", "version": "x", "limits": limits})
        body = json.loads(request.content)
        sizes.append(len(request.content))
        rejected = [{"index": 0, "reason": "bad"}]
        return json_response(202, {"accepted": len(body["events"]) - 1, "rejected": rejected})

    with mock_client(handler, sleeps) as c:
        out = c.ingest([{"p": "x" * 500} for _ in range(10)])
    assert max(sizes) < 3000 and len(sizes) > 2
    assert out["accepted"] == 10 - len(sizes)
    assert [r["index"] for r in out["rejected"]] == sorted({r["index"] for r in out["rejected"]})
    assert out["rejected"][0]["index"] == 0 and out["rejected"][1]["index"] > 0


def test_ingest_falls_back_to_safe_limits_when_health_has_none(sleeps: Sleeps) -> None:
    sizes: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v2/health":
            return json_response(200, {"status": "ok", "version": "old"})
        n = len(json.loads(request.content)["events"])
        sizes.append(n)
        return json_response(202, {"accepted": n, "rejected": []})

    with mock_client(handler, sleeps) as c:
        assert c.ingest([{"t": i} for i in range(250)])["accepted"] == 250
    assert sizes == [100, 100, 50]


def test_ingest_partial_failure_reports_what_was_accepted(sleeps: Sleeps) -> None:
    posts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal posts
        if request.url.path == "/v2/health":
            limits = {"max_ingest_batch": 3, "max_body_bytes": 1_000_000}
            return json_response(200, {"status": "ok", "version": "x", "limits": limits})
        posts += 1
        if posts == 3:
            return json_response(503, err_body("backend_unavailable"))
        n = len(json.loads(request.content)["events"])
        return json_response(202, {"accepted": n, "rejected": [{"index": 1, "reason": "r"}]})

    with mock_client(handler, sleeps) as c, pytest.raises(IngestError) as exc:
        c.ingest([{"t": i} for i in range(10)], retry_events=False)
    e = exc.value
    assert (e.accepted, e.failed_from, posts) == (6, 6, 3)  # the POST is not retried
    assert [r["index"] for r in e.rejected] == [1, 4]
    assert isinstance(e.cause, ApiClientError) and e.cause.status == 503
    assert sleeps.calls == []


# ------------------------------------------------------------------ errors
def test_error_mapping_401_404_409_422_429(sleeps: Sleeps) -> None:
    app = make_app(max_rules=1, ai_rate_per_min=1, ai_burst=1)
    with Client("http://testserver", TOKEN, http=app, sleep=sleeps) as c:
        c.rules.create(v2("r1"))
        with pytest.raises(ApiClientError) as e404:
            c.rules.get("nope")
        assert (e404.value.status, e404.value.code) == (404, "rule_not_found")
        with pytest.raises(ApiClientError) as e409:
            c.rules.create(v2("r2"))
        assert (e409.value.status, e409.value.code) == (409, "rule_limit")
        with pytest.raises(ApiClientError) as e422:
            c.rules.replace(v2("r1"), rule_id="other")
        assert e422.value.status == 422 and e422.value.code == "id_mismatch"
        with pytest.raises(ApiClientError) as e422b:
            c.dry_run("r1", [], final_watermark_ms=2**70)
        assert e422b.value.status == 422 and e422b.value.details
        c.ai_generate("alert when t > 80")
        with pytest.raises(RateLimited) as e429:
            c.ai_generate("alert when t > 80")
        assert e429.value.status == 429 and (e429.value.retry_after_s or 0) >= 1
        assert isinstance(e429.value, ApiClientError)
    with Client("http://testserver", "wrong-token", http=app, sleep=sleeps) as bad:
        with pytest.raises(AuthError) as e401:
            bad.rules.get("r1")
        assert e401.value.status == 401 and e401.value.code
    assert sleeps.calls == []  # no 4xx is retried


def test_403_is_an_auth_error_and_429_is_not_retried(sleeps: Sleeps) -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if request.url.path == "/v2/rules/a":
            return json_response(403, err_body("forbidden"))
        return json_response(429, err_body("rate_limited"), **{"Retry-After": "7"})

    with mock_client(handler, sleeps) as c:
        with pytest.raises(AuthError):
            c.rules.get("a")
        with pytest.raises(RateLimited) as exc:
            c.rules.get("b")
        assert exc.value.retry_after_s == 7.0
    assert calls == 2 and sleeps.calls == []


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(502, text="<html><body>Bad gateway" + "x" * 5000 + "</body></html>"),
        httpx.Response(500, content=b"\xff\xfe\x00binary"),
        httpx.Response(418, json=["not", "an", "error", "object"]),
        httpx.Response(500, json={"error": "a string"}),
        httpx.Response(500, json={"error": {"code": "c" * 1000, "message": "m" * 5000}}),
        httpx.Response(500, text=""),
    ],
)
def test_non_standard_error_bodies_do_not_crash(response: httpx.Response, sleeps: Sleeps) -> None:
    with (
        mock_client(lambda r: response, sleeps, max_attempts=1) as c,
        pytest.raises(ApiClientError) as exc,
    ):
        c.rules.get("a")
    e = exc.value
    assert e.status == response.status_code
    assert 0 < len(e.message) <= 500 and len(e.code) <= 100


def test_success_with_a_non_json_body_is_an_error(sleeps: Sleeps) -> None:
    with (
        mock_client(lambda r: httpx.Response(200, text="<html>"), sleeps) as c,
        pytest.raises(ApiClientError) as exc,
    ):
        c.health()
    assert exc.value.code == "invalid_response"


def test_retry_after_with_non_ascii_digits_is_ignored(sleeps: Sleeps) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        status = 503 if request.method == "GET" else 429
        return httpx.Response(status, headers=[(b"retry-after", b"\xb2")], json=err_body())

    with mock_client(handler, sleeps) as c:
        with pytest.raises(ApiClientError) as exc:
            c.health()
        assert exc.value.status == 503
        with pytest.raises(RateLimited) as limited:
            c.ai_generate("x")
        assert limited.value.retry_after_s is None


CAUSE = RateLimited("busy", "slow down", {"a": [1]}, 3.0)


@pytest.mark.parametrize(
    "error",
    [
        ApiClientError(422, "invalid_rule", "bad", [{"path": "$"}]),
        AuthError(401, "unauthorized", "no", None),
        CAUSE,
        ApiConnectionError("could not reach the API"),
        IngestError(CAUSE, accepted=5, rejected=[{"index": 1, "reason": "r"}], failed_from=6),
    ],
    ids=lambda e: type(e).__name__,
)
def test_exceptions_survive_pickle_and_copy(error: Exception) -> None:
    for clone in (pickle.loads(pickle.dumps(error)), copy.copy(error), copy.deepcopy(error)):
        assert type(clone) is type(error)
        assert str(clone) == str(error) and clone.args == error.args
        want, got = dict(vars(error)), dict(vars(clone))
        cause, cloned_cause = want.pop("cause", None), got.pop("cause", None)
        assert got == want
        assert type(cloned_cause) is type(cause)
        if cause is not None:
            assert vars(cloned_cause) == vars(cause) and str(cloned_cause) == str(cause)


@pytest.mark.parametrize("bad", ["", ".", ".."])
def test_ids_that_would_change_the_path_are_refused(bad: str, sleeps: Sleeps) -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(request.url.path)
        return json_response(200, {"versions": []})

    with mock_client(handler, sleeps) as c:
        for call in (
            c.rules.get,
            c.rules.delete,
            c.rules.enable,
            c.rules.versions,
            c.explain,
            c.streams.delete,
            c.webhooks.delete,
            c.webhooks.rotate_secret,
            lambda rid: c.rules.replace(v2("a"), rule_id=rid),
        ):
            with pytest.raises(ValueError):
                call(bad)
    assert sent == []


@pytest.mark.parametrize("rule", [{}, {"id": None}, {"id": ""}, {"id": 5}])
def test_replace_needs_an_id(rule: dict[str, Any], sleeps: Sleeps) -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(request.url.path)
        return json_response(200, {})

    with mock_client(handler, sleeps) as c:
        with pytest.raises(ValueError):
            c.rules.replace(rule)
        assert sent == []
        c.rules.replace(rule, rule_id="a")
    assert sent == ["/v2/rules/a"]


def test_replace_can_name_the_version_it_starts_from(sleeps: Sleeps) -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(request.url.query.decode())
        return json_response(200, {})

    with mock_client(handler, sleeps) as c:
        c.rules.replace({"id": "a"})
        c.rules.replace({"id": "a"}, expected_version=3, expected_updated_at_ms=1000)
    assert sent == ["", "expected_version=3&expected_updated_at_ms=1000"]


def test_undecodable_response_is_an_error_and_never_retried(sleeps: Sleeps) -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        # a stream: the body is decoded when the client reads it, as with a real server
        return httpx.Response(
            200, headers={"content-encoding": "gzip"}, stream=httpx.ByteStream(b"zzz")
        )

    with mock_client(handler, sleeps) as c:
        for call in (c.health, lambda: next(c.stream_alerts())):
            calls = 0
            with pytest.raises(ApiClientError) as exc:
                call()
            assert exc.value.code == "invalid_response"
            assert not isinstance(exc.value, ApiConnectionError)
            assert calls == 1 and sleeps.calls == []


def test_invalid_url_is_a_clean_error_and_never_retried(sleeps: Sleeps) -> None:
    http = httpx.Client(transport=httpx.MockTransport(lambda r: json_response(200, {})))
    with Client("http://api.test/a\x7fb", TOKEN, http=http, sleep=sleeps) as c:
        for call in (c.health, lambda: next(c.stream_alerts())):
            with pytest.raises(ApiClientError) as exc:
                call()
            assert exc.value.code == "invalid_url" and exc.value.__cause__ is None
    assert sleeps.calls == []


def test_token_is_redacted_in_code_and_details(sleeps: Sleeps) -> None:
    details = {"a": [f"x {TOKEN} y", 1, None, {TOKEN: TOKEN}], "ok": "text"}
    body = {"error": {"code": f"c {TOKEN}", "message": TOKEN, "details": details}}
    with (
        mock_client(lambda r: json_response(400, body), sleeps) as c,
        pytest.raises(ApiClientError) as exc,
    ):
        c.health()
    e = exc.value
    assert e.code == "c ***" and e.message == "***"
    assert e.details == {"a": ["x *** y", 1, None, {"***": "***"}], "ok": "text"}
    deep = b"[" * 990 + b"1" + b"]" * 990  # json reads it, a recursive walk does not
    raw = b'{"error":{"code":"x","message":"m","details":' + deep + b"}}"
    with (
        mock_client(lambda r: httpx.Response(400, content=raw), sleeps) as c,
        pytest.raises(ApiClientError) as exc,
    ):
        c.health()
    assert exc.value.code == "x" and exc.value.details is None


# ------------------------------------------------------------------ retries
def test_retry_get_on_503_but_not_post_events(sleeps: Sleeps) -> None:
    calls: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        if request.url.path == "/v2/health":
            return json_response(200, {"status": "ok", "version": "x"})
        if request.method == "GET" and calls.count(("GET", request.url.path)) < 3:
            return json_response(503, err_body("shutting_down"), **{"Retry-After": "1"})
        if request.method == "GET":
            return json_response(200, {"rule": {"id": "a"}})
        return json_response(503, err_body("backend_unavailable"))

    with mock_client(handler, sleeps) as c:
        assert c.rules.get("a")["rule"]["id"] == "a"
        assert calls.count(("GET", "/v2/rules/a")) == 3 and len(sleeps.calls) == 2
        assert all(0 < s <= 10.0 for s in sleeps.calls)
        for call in (
            lambda: c.rules.create(v2("a")),
            lambda: c.ai_generate("x"),
            lambda: c.dry_run("a", []),
            lambda: c.rules.enable("a"),
            lambda: c.explain(v2("a")),
        ):
            before = len(calls)
            with pytest.raises(ApiClientError):
                call()
            assert len(calls) == before + 1
        with pytest.raises(IngestError):
            c.ingest([{"t": 1}], retry_events=False)
        assert calls.count(("POST", "/v2/events")) == 1


def test_retries_are_bounded_and_backoff_grows_and_is_capped(sleeps: Sleeps) -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return json_response(503, err_body(), **{"Retry-After": "86400"})

    with (
        mock_client(handler, sleeps, max_attempts=4, max_backoff_s=5.0) as c,
        pytest.raises(ApiClientError) as exc,
    ):
        c.rules.delete("a")
    assert exc.value.status == 503 and calls == 4
    assert len(sleeps.calls) == 3 and max(sleeps.calls) <= 5.0  # Retry-After is capped


def test_idempotent_calls_retry_connection_errors_then_raise(sleeps: Sleeps) -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ConnectError(f"boom {request.headers['authorization']}")

    with mock_client(handler, sleeps) as c:
        with pytest.raises(ApiConnectionError) as exc:
            next(c.rules.list())
        assert calls == 3 and len(sleeps.calls) == 2
        assert TOKEN not in str(exc.value) and exc.value.__cause__ is None
        calls = 0
        with pytest.raises(ApiConnectionError):
            c.rules.create(v2("a"))
        assert calls == 1


def test_put_and_delete_are_retried(sleeps: Sleeps) -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.method)
        if seen.count(request.method) == 1:
            return json_response(502, err_body("deploy_failed"))
        return httpx.Response(204) if request.method == "DELETE" else json_response(200, {})

    with mock_client(handler, sleeps) as c:
        c.rules.delete("a")
        c.rules.replace(v2("a"))
    assert seen == ["DELETE", "DELETE", "PUT", "PUT"]


# ------------------------------------------------------------------ token handling
def test_token_never_in_repr_or_exceptions(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    secret = "sup3r-secret-token-value"
    echo = json_response(401, err_body("unauthorized", f"bad token {secret}"))
    c = mock_client(lambda r: echo, Sleeps())
    c = Client("http://api.test", secret, http=c._http, sleep=Sleeps())
    shown = [repr(c), str(c), repr(c.rules), repr(c.webhooks)]
    with pytest.raises(AuthError) as auth:
        c.rules.get("a")
    shown += [repr(auth.value), str(auth.value), auth.value.message, repr(auth.value.details)]
    down = Client("http://x.test", secret, http=httpx.Client(transport=_Down()), sleep=Sleeps())
    with pytest.raises(ApiConnectionError) as conn:
        down.health()
    shown += [repr(conn.value), str(conn.value)]
    with pytest.raises(ApiConnectionError) as ing:  # the limits cannot be read: nothing sent
        down.ingest([{"a": 1}])
    shown += [repr(ing.value), str(ing.value)]
    assert all(secret not in text for text in shown)
    assert secret not in caplog.text
    assert secret not in repr(vars(c).get("_http", ""))


class _Down(httpx.BaseTransport):
    def handle_request(self, request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("down", request=request)


@pytest.mark.parametrize(
    ("base", "token"),
    [
        ("ftp://x", "t"),
        ("http://user:pw@x", "t"),
        ("nonsense", "t"),
        ("http://x", ""),
        ("http://x", "bad\nheader"),
    ],
)
def test_constructor_rejects_unsafe_arguments(base: str, token: str) -> None:
    with pytest.raises(ValueError) as exc:
        Client(base, token)
    assert "pw" not in str(exc.value)


def test_redirects_are_never_followed_so_the_token_stays_on_the_origin(sleeps: Sleeps) -> None:
    hosts: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        hosts.append(request.url.host)
        return httpx.Response(302, headers={"Location": "http://evil.example/steal"})

    with mock_client(handler, sleeps) as c:
        with pytest.raises(ApiClientError) as exc:
            c.rules.get("a")
        assert exc.value.status == 302
        with pytest.raises(ApiClientError):
            list(c.stream_alerts(reconnect=False))
    assert set(hosts) == {"api.test"}


def test_token_only_in_the_authorization_header(sleeps: Sleeps) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return json_response(200, {"rules": [], "next_after": None})

    with mock_client(handler, sleeps) as c:
        list(c.rules.list(tag="x"))
    (r,) = requests
    assert r.headers["authorization"] == f"Bearer {TOKEN}"
    assert TOKEN not in str(r.url) and TOKEN not in r.content.decode()


# ------------------------------------------------------------------ lifecycle
def test_close_semantics_owned_vs_injected() -> None:
    http = httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(200)))
    with Client("http://x.test", "t", http=http):
        pass
    assert not http.is_closed
    own = Client("http://x.test", "t")
    inner = own._http
    with own:
        assert not inner.is_closed
    assert inner.is_closed
    http.close()


# ------------------------------------------------------------------ SSE
def sse(*frames: str) -> httpx.Response:
    return httpx.Response(
        200, headers={"content-type": "text/event-stream"}, content="".join(frames).encode()
    )


def alert_frame(seq: int) -> str:
    return f"id: {seq}\nevent: alert\ndata: {json.dumps({'seq': seq, 'rule_id': 'r'})}\n\n"


def test_stream_alerts_resumes_with_last_event_id(sleeps: Sleeps) -> None:
    seen: list[str | None] = []
    script = [
        sse(alert_frame(1), alert_frame(2)),  # then the connection ends
        sse(alert_frame(3)),
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers.get("last-event-id"))
        assert request.headers["accept"] == "text/event-stream"
        assert request.headers["authorization"] == f"Bearer {TOKEN}"
        return script.pop(0) if script else httpx.Response(503, json=err_body("shutting_down"))

    with (
        mock_client(handler, sleeps) as c,
        closing(c.stream_alerts(last_event_id=0, max_reconnects=1)) as stream,
    ):
        assert [next(stream)["seq"] for _ in range(3)] == [1, 2, 3]
    assert seen == ["0", "2"]  # 0 given, then the last id received (2)


def match_frame(seq: int, match_id: str, ts_ms: int = 1_000) -> str:
    alert = {"seq": seq, "rule_id": "r", "match_id": match_id, "ts_ms": ts_ms}
    return f"id: {seq}\nevent: alert\ndata: {json.dumps(alert)}\n\n"


def test_sdk_stream_drops_repeats(sleeps: Sleeps) -> None:
    """The server sends m1 twice, with another seq (as a server of 2.1 does after a worker
    restart, or another one after a reconnection)."""
    script = [sse(match_frame(1, "m1"), match_frame(2, "m1")), sse(match_frame(3, "m2"))]
    script.append(sse(match_frame(4, "m1"), match_frame(5, "m1", 1_000 + 900_001)))

    def handler(request: httpx.Request) -> httpx.Response:
        return script.pop(0) if script else httpx.Response(503, json=err_body("shutting_down"))

    with mock_client(handler, sleeps) as c, closing(c.stream_alerts(max_reconnects=1)) as stream:
        got = [next(stream) for _ in range(3)]
    assert [a["match_id"] for a in got] == ["m1", "m2", "m1"]
    assert [a["seq"] for a in got] == [1, 3, 5]  # the last is further from the first than 15 min


@pytest.mark.parametrize("bad", [0, -5, 1.5])
def test_a_bad_dedup_window_is_refused_at_the_call(sleeps: Sleeps, bad: Any) -> None:
    with mock_client(lambda request: sse(), sleeps) as c, pytest.raises(ValueError, match="window"):
        c.stream_alerts(dedup_window_ms=bad)  # not iterated


def test_stream_alerts_does_not_loop_forever(sleeps: Sleeps) -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return sse(": keepalive\n\n")

    with mock_client(handler, sleeps) as c:
        with pytest.raises(ApiConnectionError):
            list(c.stream_alerts(max_reconnects=3))
        assert calls == 4 and len(sleeps.calls) == 3
        calls = 0
        assert list(c.stream_alerts(reconnect=False)) == [] and calls == 1


def test_stream_alerts_resets_the_retry_budget_on_progress(sleeps: Sleeps) -> None:
    script = [sse(alert_frame(n)) for n in (1, 2, 3, 4)] + [sse(": nothing\n\n")] * 2

    def handler(request: httpx.Request) -> httpx.Response:
        return script.pop(0) if script else sse()

    with mock_client(handler, sleeps) as c:
        got: list[int] = []
        with pytest.raises(ApiConnectionError):
            for a in c.stream_alerts(max_reconnects=1):
                got.append(a["seq"])
    assert got == [1, 2, 3, 4]


def test_stream_alerts_parses_multiline_data_comments_gap_and_dropped(sleeps: Sleeps) -> None:
    body = (
        ": hello\n\n"
        'event: gap\ndata: {"oldest_seq": 5}\n\n'
        'id: 5\nevent: alert\ndata: {"seq": 5,\ndata: "rule_id": "r"}\n\n'
        "event: other\ndata: {}\n\n"
        "event: alert\ndata: not json\n\n"
        "event: dropped\ndata: {}\n\n"
        'id: 9\nevent: alert\ndata: {"seq": 9}\n\n'  # after dropped: never read
    )
    seen: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers.get("last-event-id"))
        return sse(body)

    with mock_client(handler, sleeps) as c:
        got = list(c.stream_alerts(reconnect=False))
    assert got == [{"event": "gap", "oldest_seq": 5}, {"seq": 5, "rule_id": "r"}]
    assert seen == [None]


def test_stream_alerts_connect_errors(sleeps: Sleeps) -> None:
    def unauthorized(request: httpx.Request) -> httpx.Response:
        return json_response(401, err_body("unauthorized"))

    with mock_client(unauthorized, sleeps) as c, pytest.raises(AuthError):
        next(c.stream_alerts())
    assert sleeps.calls == []
    with (
        mock_client(lambda r: json_response(429, err_body("busy")), sleeps) as c,
        pytest.raises(RateLimited),
    ):
        next(c.stream_alerts())


def test_stream_alerts_closes_the_response_when_closed(sleeps: Sleeps) -> None:
    closed: list[bool] = []

    class Body(httpx.SyncByteStream):
        def __iter__(self) -> Iterator[bytes]:
            yield alert_frame(1).encode()
            yield alert_frame(2).encode()

        def close(self) -> None:
            closed.append(True)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=Body())

    with mock_client(handler, sleeps) as c:
        with closing(c.stream_alerts()) as stream:
            assert next(stream)["seq"] == 1
        assert closed == [True]


def test_stream_alerts_against_the_real_server_with_resume() -> None:
    backend = EmbeddedBackend()
    backend.apply_rule(live_rule(threshold("hot", 30)))
    backend.ingest("default", [{"t": v} for v in (41, 42, 43, 44)])
    app = create_app(Settings(tokens=(TOKEN,)), backend=backend)
    with serving(app) as s, Client(f"http://127.0.0.1:{s.port}", TOKEN) as c:
        with closing(c.stream_alerts(last_event_id=2, reconnect=False)) as stream:
            assert [next(stream)["seq"] for _ in range(2)] == [3, 4]
            backend.ingest("default", [{"t": 99}])
            assert next(stream)["seq"] == 5
        with closing(c.stream_alerts(last_event_id=99, reconnect=False)) as stream:
            first = next(stream)  # an id from a previous server life: gap, then replay
            assert first["event"] == "gap"
            assert next(stream)["seq"] == 1


# ------------------------------------------------------------------ imports
def test_sdk_imports_without_fastapi() -> None:
    code = """
import sys
class Block:
    def find_spec(self, name, path=None, target=None):
        if name.split(".")[0] in {"fastapi", "starlette", "uvicorn", "confluent_kafka"}:
            raise ImportError("blocked: " + name)
sys.meta_path.insert(0, Block())
import patternstudio.sdk as sdk
from patternstudio.sdk import Client
assert not any(m.split(".")[0] in {"fastapi", "starlette", "uvicorn"} for m in sys.modules)
Client("http://x", "t").close()
print("ok")
"""
    r = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=False, timeout=60
    )
    assert r.returncode == 0, r.stderr
    assert r.stdout.strip() == "ok"


# ------------------------------------------------------------------ several addresses
HOSTS = ("a.test", "b.test", "c.test")
RULE_PATH = "/v2/rules/r1"


def multi_client(
    handler: Handler, sleeps: Sleeps, hosts: tuple[str, ...] = HOSTS, **kw: Any
) -> Client:
    http = httpx.Client(transport=httpx.MockTransport(handler))
    return Client([f"http://{h}" for h in hosts], TOKEN, http=http, sleep=sleeps, **kw)


def health_or(request: httpx.Request) -> httpx.Response | None:
    if request.url.path == "/v2/health":
        limits = {"max_ingest_batch": 1000, "max_body_bytes": 1_000_000}
        return json_response(200, {"status": "ok", "version": "x", "limits": limits})
    return None


def ok_answer(request: httpx.Request) -> httpx.Response:
    """What a working instance answers to the calls of these tests."""
    health = health_or(request)
    if health is not None:
        return health
    if request.url.path == "/v2/events":
        n = len(json.loads(request.content)["events"])
        return json_response(202, {"accepted": n, "rejected": [], "failed": [], "warnings": []})
    if request.url.path == "/v2/alerts/stream":
        return sse(alert_frame(1))
    if request.method == "DELETE":
        return httpx.Response(204)
    return json_response(200, {"rule": {"id": "r1"}, "version": 1, "rules": [], "next_after": None})


CALLS: dict[str, Callable[[Client], Any]] = {
    "GET": lambda c: c.rules.get("r1"),
    "PUT": lambda c: c.rules.replace(v2("r1")),
    "DELETE": lambda c: c.rules.delete("r1"),
    "POST rule": lambda c: c.rules.create(v2("r1")),
    "POST ai": lambda c: c.ai_generate("x"),
    "POST events": lambda c: c.ingest([{"t": 1}], retry_events=False),
    "stream": lambda c: next(c.stream_alerts(reconnect=False)),
    "POST dry-run": lambda c: c.dry_run(v2("r1"), [{"t": 1}]),
    "POST enable": lambda c: c.rules.enable("r1"),
    "POST disable": lambda c: c.rules.disable("r1"),
    "POST webhook": lambda c: c.webhooks.create("https://hooks.example.com/x"),
    "PUT stream": lambda c: c.streams.put("s1", {"t": "number"}),
}


def test_a_client_stays_on_one_address_while_it_works(sleeps: Sleeps) -> None:
    hosts: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        hosts.append(request.url.host)
        return ok_answer(request)

    with multi_client(handler, sleeps) as c:
        for call in CALLS.values():
            call(c)
        assert c.base_url == "http://a.test"
    assert set(hosts) == {"a.test"} and sleeps.calls == []


@pytest.mark.parametrize("name", list(CALLS))
def test_a_refused_connection_goes_to_the_next_address_for_every_method(
    name: str, sleeps: Sleeps
) -> None:
    hosts: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        hosts.append(request.url.host)
        if request.url.host == "a.test":
            raise httpx.ConnectError("refused", request=request)
        return ok_answer(request)

    with multi_client(handler, sleeps) as c:
        CALLS[name](c)
        assert c.base_url == "http://b.test"
        hosts.clear()
        CALLS[name](c)
    assert set(hosts) == {"b.test"} and sleeps.calls == []  # it stays on the one that works


def test_every_address_refused_is_a_connection_error(sleeps: Sleeps) -> None:
    hosts: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        hosts.append(request.url.host)
        raise httpx.ConnectError("refused", request=request)

    with multi_client(handler, sleeps) as c:
        with pytest.raises(ApiConnectionError):
            c.rules.create(v2("r1"))
        assert hosts == list(HOSTS)  # each once: nothing was sent
        hosts.clear()
        with pytest.raises(ApiConnectionError):
            c.rules.get("r1")
    assert len(hosts) == 9 and len(sleeps.calls) == 2  # 3 rounds, a pause between rounds


def failing(kind: str) -> Handler:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "a.test" and health_or(request) is None:
            if kind == "timeout":
                raise httpx.ReadTimeout("slow", request=request)
            if kind == "disconnected":  # the API closed the idle connection as the request went out
                raise httpx.RemoteProtocolError(
                    "Server disconnected without sending a response.", request=request
                )
            return json_response(int(kind), err_body("backend_unavailable"))
        return ok_answer(request)

    return handler


@pytest.mark.parametrize("kind", ["timeout", "disconnected", "502", "503"])
@pytest.mark.parametrize("name", list(CALLS))
def test_timeout_502_and_503_go_to_the_next_address_only_for_get_put_delete(
    name: str, kind: str, sleeps: Sleeps
) -> None:
    """Task 44: "Server disconnected without sending a response" (both sides keep an idle connection
    for 5 s) is no proof that nothing was done, so a POST, events included, is not sent again.
    ``retry_events=True`` (the default) sends events again with their Idempotency-Key (below)."""
    hosts: list[tuple[str, str]] = []
    inner = failing(kind)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path != "/v2/health":
            hosts.append((request.method, request.url.host))
        return inner(request)

    with multi_client(handler, sleeps) as c:
        if name in ("GET", "PUT", "DELETE", "stream", "PUT stream"):
            CALLS[name](c)
            assert [h for _, h in hosts] == ["a.test", "b.test"]
        else:
            with pytest.raises((ApiClientError, IngestError)):
                CALLS[name](c)
            assert [h for _, h in hosts] == ["a.test"]  # sent once: it may have been done
    assert sleeps.calls == []


def events_answer(
    accepted: int, rejected: list[dict[str, Any]], failed: list[int], key: str | None = None
) -> httpx.Response:
    """A 202; with ``key`` it echoes it, as a server of 3.0 does."""
    body: dict[str, Any] = {"accepted": accepted, "rejected": rejected, "failed": failed}
    body["warnings"] = []
    if key is not None:
        body["idempotency_key"] = key
    return json_response(202, body)


def late(*indexes: int) -> list[dict[str, Any]]:
    return [{"index": i, "reason": "not confirmed by the broker in time"} for i in indexes]


KEY_RE = re.compile(r"[A-Za-z0-9_.:-]{1,128}")


def test_events_are_sent_again_with_retry_events_as_the_whole_batch_with_its_key(
    sleeps: Sleeps,
) -> None:
    sent: list[tuple[str, list[int], str | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        health = health_or(request)
        if health is not None:
            return health
        events = [e["n"] for e in json.loads(request.content)["events"]]
        key = request.headers.get("Idempotency-Key")
        sent.append((request.url.host, events, key))
        bad = [{"index": 4, "reason": "invalid"}]
        if len(sent) == 1:
            refused = sorted(late(1, 3) + bad, key=lambda r: r["index"])
            return events_answer(2, refused, [1, 3], key)
        return events_answer(4, bad, [], key)  # 0 and 2 again: the server counts them once

    events = [{"n": n} for n in range(5)]
    with multi_client(handler, sleeps) as c:
        out = c.ingest(events, retry_events=False)
        assert sent == [("a.test", [0, 1, 2, 3, 4], None)]  # once, and without a key
        assert out["failed"] == [1, 3] and [r["index"] for r in out["rejected"]] == [1, 3, 4]
        assert out["accepted"] == 2 and out["warnings"] == []
        sent.clear()
        out = c.ingest(events)  # retry_events=True is the default
    (key,) = {k for _, _, k in sent}
    assert key is not None and KEY_RE.fullmatch(key)
    assert [(h, e) for h, e, _ in sent] == [("a.test", [0, 1, 2, 3, 4])] * 2  # a 202: it stays
    assert out == {
        "accepted": 4,
        "rejected": [{"index": 4, "reason": "invalid"}],
        "failed": [],
        "warnings": [],
    }


def test_retry_events_after_a_503_and_a_timeout_sends_the_whole_batch_elsewhere(
    sleeps: Sleeps,
) -> None:
    sent: list[tuple[str, list[int], str | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        health = health_or(request)
        if health is not None:
            return health
        events = [e["n"] for e in json.loads(request.content)["events"]]
        sent.append((request.url.host, events, request.headers.get("Idempotency-Key")))
        if request.url.host == "a.test":
            body = {
                "error": {
                    "code": "backend_unavailable",
                    "message": "m",
                    "details": {"failed": [0, 2]},
                }
            }
            return json_response(503, body)
        if request.url.host == "b.test":
            raise httpx.ReadTimeout("slow", request=request)
        return events_answer(len(events), [], [])

    with multi_client(handler, sleeps) as c:
        out = c.ingest([{"n": n} for n in range(3)], retry_events=True)
    assert [(h, e) for h, e, _ in sent] == [(h, [0, 1, 2]) for h in ("a.test", "b.test", "c.test")]
    assert len({k for _, _, k in sent}) == 1 and len(sleeps.calls) == 2
    assert out == {"accepted": 3, "rejected": [], "failed": [], "warnings": []}


def test_sdk_retries_with_the_same_key(sleeps: Sleeps) -> None:
    """A timeout, a 503, then a 202: three tries of one batch, with one key and the same body."""
    sent: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        health = health_or(request)
        if health is not None:
            return health
        sent.append(request)
        if len(sent) == 1:
            raise httpx.ReadTimeout("slow", request=request)
        if len(sent) == 2:
            return json_response(503, err_body("backend_unavailable"))
        n = len(json.loads(request.content)["events"])
        return events_answer(n, [], [])

    with mock_client(handler, sleeps) as c:
        out = c.ingest([{"n": n} for n in range(4)])
    assert len({r.headers["Idempotency-Key"] for r in sent}) == 1 and len(sent) == 3
    assert len({r.content for r in sent}) == 1  # the same batch in the same order
    assert out["accepted"] == 4 and len(sleeps.calls) == 2


def test_sdk_retries_a_502_and_a_lost_connection_but_not_a_4xx(sleeps: Sleeps) -> None:
    answers: list[Any] = [
        json_response(502, err_body("bad_gateway")),
        httpx.RemoteProtocolError("Server disconnected without sending a response."),
        None,
    ]
    sent: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        health = health_or(request)
        if health is not None:
            return health
        sent.append(request)
        answer = answers.pop(0) if answers else json_response(409, err_body("conflict"))
        if isinstance(answer, Exception):
            raise answer
        if answer is None:
            return json_response(422, err_body("validation_error"))
        return answer

    with mock_client(handler, sleeps) as c, pytest.raises(IngestError) as exc:
        c.ingest([{"n": 1}])
    assert len(sent) == 3 and exc.value.cause.status == 422  # a 4xx is not tried again


def test_sdk_uses_a_fresh_key_per_batch(sleeps: Sleeps) -> None:
    keys: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v2/health":
            limits = {"max_ingest_batch": 2, "max_body_bytes": 1_000_000}
            return json_response(200, {"status": "ok", "version": "x", "limits": limits})
        keys.append(request.headers["Idempotency-Key"])
        n = len(json.loads(request.content)["events"])
        return events_answer(n, [], [])

    with mock_client(handler, sleeps) as c:
        assert c.ingest([{"n": n} for n in range(5)])["accepted"] == 5
        c.ingest([{"n": 0}])
    assert len(keys) == 4 and len(set(keys)) == 4
    assert all(KEY_RE.fullmatch(k) for k in keys)


def test_sdk_without_retries(sleeps: Sleeps) -> None:
    sent: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        health = health_or(request)
        if health is not None:
            return health
        sent.append(request)
        return json_response(503, err_body("backend_unavailable"))

    with mock_client(handler, sleeps) as c, pytest.raises(IngestError):
        c.ingest([{"n": 1}], retry_events=False)
    assert len(sent) == 1 and "Idempotency-Key" not in sent[0].headers
    assert sleeps.calls == []


class Clock:
    """A monotonic clock that the pauses and the requests move."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.pauses: list[float] = []

    def sleep(self, s: float) -> None:
        self.pauses.append(s)
        self.now += s

    def __call__(self) -> float:
        return self.now


def test_sdk_stops_at_its_deadline() -> None:
    clock = Clock()
    sent: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        health = health_or(request)
        if health is not None:
            return health
        sent.append(clock.now)
        clock.now += 1.0  # each try takes a second
        return json_response(503, err_body("backend_unavailable"))

    http = httpx.Client(transport=httpx.MockTransport(handler))
    start = clock.now
    with (
        Client(
            "http://api.test",
            TOKEN,
            http=http,
            sleep=clock.sleep,
            monotonic=clock,
            max_attempts=3,
            backoff_s=0.5,
            max_backoff_s=4.0,
        ) as c,
        pytest.raises(IngestError) as exc,
    ):
        c.ingest([{"n": 1}], deadline_s=30.0)
    assert exc.value.cause.status == 503
    assert len(sent) > 3  # the deadline, not max_attempts, bounds the tries
    assert all(t < start + 30.0 for t in sent)  # no try starts after it
    assert clock.now <= start + 30.0 + 1.0  # no pause goes past it either
    assert max(clock.pauses) <= 4.0 and clock.pauses[1] > clock.pauses[0] * 0.5


@pytest.mark.parametrize("bad", [0, -1.0, float("inf"), float("nan")])
def test_a_bad_deadline_is_refused(bad: float, sleeps: Sleeps) -> None:
    with mock_client(ok_answer, sleeps) as c, pytest.raises(ValueError):
        c.ingest([{"n": 1}], deadline_s=bad)


def test_ingest_error_lists_the_failed_positions(sleeps: Sleeps) -> None:
    posts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal posts
        if request.url.path == "/v2/health":
            limits = {"max_ingest_batch": 3, "max_body_bytes": 1_000_000}
            return json_response(200, {"status": "ok", "version": "x", "limits": limits})
        posts += 1
        if posts == 1:
            return events_answer(2, late(1), [1])
        body = {
            "error": {"code": "backend_unavailable", "message": "m", "details": {"failed": [0, 2]}}
        }
        return json_response(503, body)

    with mock_client(handler, sleeps) as c, pytest.raises(IngestError) as exc:
        c.ingest([{"t": i} for i in range(6)], retry_events=False)
    e = exc.value
    assert (e.accepted, e.failed_from, e.failed, posts) == (2, 3, [1, 3, 5], 2)
    assert e.cause.status == 503


def test_ingest_returns_the_warnings(sleeps: Sleeps) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        health = health_or(request)
        if health is not None:
            return health
        body = {
            "accepted": 1,
            "rejected": [],
            "failed": [],
            "warnings": ["stream 'x' is not registered"],
        }
        return json_response(202, body)

    with mock_client(handler, sleeps) as c:
        out = c.ingest([{"t": 1}], stream="x")
    assert out["warnings"] == ["stream 'x' is not registered"]


def conflict_on_retry(stored: dict[str, Any], seen: list[tuple[str, str]]) -> Handler:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.method, request.url.host))
        if request.method == "PUT" and request.url.host == "a.test":
            raise httpx.ReadTimeout("slow", request=request)  # it was applied, the answer lost
        if request.method == "PUT":
            body = {
                "error": {"code": "version_conflict", "message": "m", "details": {"version": 2}}
            }
            return json_response(409, body)
        return json_response(200, {"rule": stored, "version": 2, "updated_at_ms": 5})

    return handler


def test_a_retried_put_with_expected_version_that_meets_its_own_change_is_a_success(
    sleeps: Sleeps,
) -> None:
    seen: list[tuple[str, str]] = []
    stored = Rule.model_validate(v2("r1", name="new")).model_dump(mode="json")  # with defaults
    with multi_client(conflict_on_retry(stored, seen), sleeps) as c:
        out = c.rules.replace(v2("r1", name="new"), expected_version=1)
    assert out["version"] == 2 and out["rule"]["name"] == "new"
    assert seen == [("PUT", "a.test"), ("PUT", "b.test"), ("GET", "b.test")]


def test_a_retried_put_of_a_2_rule_that_meets_its_own_upgraded_change_is_a_success(
    sleeps: Sleeps,
) -> None:
    """The server stores a body of format 2 upgraded (D1): the SDK compares it upgraded too."""
    seen: list[tuple[str, str]] = []
    document = v2("r1", name="new") | {
        "ir_version": 2,
        "pattern": {
            "kind": "window",
            "window": {"type": "tumbling", "size_ms": 1000},
            "field": "t",
            "agg": "count",
            "op": ">",
            "value": 2,
        },
    }
    stored = upgrade(document).model_dump(mode="json")
    assert stored["pattern"]["emit"] == "every_event"
    with multi_client(conflict_on_retry(stored, seen), sleeps) as c:
        out = c.rules.replace(document, expected_version=1)
    assert out["version"] == 2 and out["rule"] == stored


def test_a_retried_put_that_meets_another_change_is_the_conflict(sleeps: Sleeps) -> None:
    seen: list[tuple[str, str]] = []
    other = Rule.model_validate(v2("r1", name="other")).model_dump(mode="json")
    with (
        multi_client(conflict_on_retry(other, seen), sleeps) as c,
        pytest.raises(ApiClientError) as exc,
    ):
        c.rules.replace(v2("r1", name="new"), expected_version=1)
    assert (exc.value.status, exc.value.code) == (409, "version_conflict")


def test_a_conflict_on_the_first_try_is_never_compared(sleeps: Sleeps) -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.method)
        return json_response(409, err_body("version_conflict"))

    with multi_client(handler, sleeps) as c, pytest.raises(ApiClientError):
        c.rules.replace(v2("r1"), expected_version=1)
    assert seen == ["PUT"]


@pytest.mark.parametrize("first", ["timeout", "outcome_unknown"])
def test_a_retried_delete_that_finds_no_rule_is_a_success(sleeps: Sleeps, first: str) -> None:
    """The first try may have deleted it: its answer was lost, or the server did not know."""
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.host)
        if request.url.host == "a.test":
            if first == "timeout":
                raise httpx.ReadTimeout("slow", request=request)
            return json_response(503, err_body("outcome_unknown"))
        return json_response(404, err_body("rule_not_found"))

    with multi_client(handler, sleeps) as c:
        assert c.rules.delete("r1") is None
    assert seen == ["a.test", "b.test"]


@pytest.mark.parametrize(
    "first",
    [(503, "not_caught_up"), (503, "backend_unavailable"), (502, "bad_gateway")],
    ids=lambda f: f[1],
)
def test_a_delete_retried_after_an_answer_that_did_nothing_is_not_found(
    sleeps: Sleeps, first: tuple[int, str]
) -> None:
    """A misspelled id during a failover: the first instance did nothing, the next one has no such rule.
    The caller must hear it, not believe that the rule it meant is gone."""
    status, code = first

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "a.test":
            return json_response(status, err_body(code))
        return json_response(404, err_body("rule_not_found"))

    with multi_client(handler, sleeps) as c, pytest.raises(ApiClientError) as exc:
        c.rules.delete("temp-sensr")
    assert (exc.value.status, exc.value.code) == (404, "rule_not_found")


def test_a_delete_of_no_rule_on_the_first_try_is_not_found(sleeps: Sleeps) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return json_response(404, err_body("rule_not_found"))

    with multi_client(handler, sleeps) as c, pytest.raises(ApiClientError) as exc:
        c.rules.delete("r1")
    assert (exc.value.status, exc.value.code) == (404, "rule_not_found")


def test_the_highest_config_position_is_sent_and_never_lowered(sleeps: Sleeps) -> None:
    sent: list[str | None] = []
    answers = iter(["7", "5", None, "abc", "9"])

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(request.headers.get("patternstudio-config-position"))
        position = next(answers, None)
        headers = {} if position is None else {"PatternStudio-Config-Position": position}
        return httpx.Response(200, json={"rule": {"id": "r1"}}, headers=headers)

    with multi_client(handler, sleeps) as c:
        assert c.config_position is None
        for _ in range(6):
            c.rules.get("r1")
        assert c.config_position == 9
    assert sent == [None, "7", "7", "7", "7", "9"]


def test_not_caught_up_goes_to_the_next_address(sleeps: Sleeps) -> None:
    hosts: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        hosts.append(request.url.host)
        if request.url.host == "a.test":
            return json_response(503, err_body("not_caught_up"), **{"Retry-After": "1"})
        return json_response(200, {"rule": {"id": "r1"}})

    with multi_client(handler, sleeps) as c:
        assert c.rules.get("r1")["rule"]["id"] == "r1"
    assert hosts == ["a.test", "b.test"] and sleeps.calls == []


def test_a_fresh_instance_is_preferred_to_a_stale_one(sleeps: Sleeps) -> None:
    hosts: list[str] = []
    stale = {"a.test": "40", "b.test": "35", "c.test": None}

    def handler(request: httpx.Request) -> httpx.Response:
        hosts.append(request.url.host)
        age = stale[request.url.host]
        headers = {} if age is None else {"PatternStudio-Stale": age}
        return httpx.Response(200, json={"rule": {"host": request.url.host}}, headers=headers)

    with multi_client(handler, sleeps) as c:
        assert c.rules.get("r1")["rule"]["host"] == "c.test"
        assert c.stale_s is None and c.base_url == "http://c.test"
        stale["c.test"] = "50"
        hosts.clear()
        assert c.rules.get("r1")["rule"]["host"] == "b.test"  # all stale: the freshest answer
        assert c.stale_s == 35 and hosts == ["c.test", "a.test", "b.test"]
    with mock_client(handler, sleeps) as one:
        stale["api.test"] = "12"
        assert one.rules.get("r1")["rule"]["host"] == "api.test"
        assert one.stale_s == 12


def test_id_only_frames_move_the_position_and_count_as_progress(sleeps: Sleeps) -> None:
    seen: list[str | None] = []
    ids = iter([f"v1.x.{n}" for n in range(1, 6)])

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers.get("last-event-id"))
        nxt = next(ids, None)
        if nxt is None:
            return sse(f"id: {seen[-1]}\n\n")  # the same id again: no progress
        return sse(f"id: {nxt}\n\n")

    with (
        multi_client(handler, sleeps, hosts=("a.test",)) as c,
        pytest.raises(ApiConnectionError),
    ):
        list(c.stream_alerts(last_event_id="v1.x.0", max_reconnects=1))
    assert seen == ["v1.x.0", "v1.x.1", "v1.x.2", "v1.x.3", "v1.x.4", "v1.x.5", "v1.x.5"]


def test_an_id_frame_after_the_first_one_of_a_connection_is_progress(sleeps: Sleeps) -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls > 4:
            return sse("id: 3\n\n")
        return sse("id: 3\n\n", "id: 3\n\n")  # the heartbeat of a connection that stayed open

    with mock_client(handler, sleeps) as c, pytest.raises(ApiConnectionError):
        list(c.stream_alerts(last_event_id=3, max_reconnects=1))
    assert calls == 6


@pytest.mark.parametrize(("given", "header"), [("v1.x.1-2", "v1.x.1-2"), (5, "5"), ("7", "7")])
def test_last_event_id_is_sent_as_text(given: int | str, header: str, sleeps: Sleeps) -> None:
    seen: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers.get("last-event-id"))
        return sse(alert_frame(1))

    with mock_client(handler, sleeps) as c:
        next(c.stream_alerts(last_event_id=given, reconnect=False))
    assert seen == [header]


@pytest.mark.parametrize("bad", ["a\nb", "a\rb", "", "é", "a\0b", True])
def test_a_last_event_id_that_cannot_be_a_header_is_refused(bad: Any, sleeps: Sleeps) -> None:
    with mock_client(lambda r: sse(), sleeps) as c, pytest.raises(ValueError):
        next(c.stream_alerts(last_event_id=bad))


def test_a_gap_with_a_cursor_is_yielded(sleeps: Sleeps) -> None:
    body = 'event: gap\ndata: {"cursor": "v1.x.9"}\n\nid: v1.x.9\n\n' + alert_frame(10)
    with mock_client(lambda r: sse(body), sleeps) as c:
        got = list(c.stream_alerts(reconnect=False))
    assert got == [{"event": "gap", "cursor": "v1.x.9"}, {"seq": 10, "rule_id": "r"}]


def test_the_stream_goes_on_at_the_next_address_with_its_cursor(sleeps: Sleeps) -> None:
    seen: list[tuple[str, str | None]] = []

    class Cut(httpx.SyncByteStream):
        def __iter__(self) -> Iterator[bytes]:
            yield b'id: v1.x.1\nevent: alert\ndata: {"seq": 1}\n\n'
            raise httpx.ReadError("killed")

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.url.host, request.headers.get("last-event-id")))
        if request.url.host == "a.test":
            return httpx.Response(200, stream=Cut())
        if request.url.host == "b.test":
            raise httpx.ConnectError("refused", request=request)
        return sse('id: v1.x.2\nevent: alert\ndata: {"seq": 2}\n\n')

    with multi_client(handler, sleeps) as c, closing(c.stream_alerts()) as stream:
        assert [next(stream)["seq"] for _ in range(2)] == [1, 2]
    assert seen == [("a.test", None), ("b.test", "v1.x.1"), ("c.test", "v1.x.1")]
    assert len(sleeps.calls) == 1  # after the cut; the refused address is passed at once


@pytest.mark.parametrize(
    "bases",
    [
        [],
        ["http://a.test", "https://b.test"],
        ["http://a.test", "http://user:pw@b.test"],
        ["http://a.test", "ftp://b.test"],
    ],
)
def test_a_list_of_addresses_is_checked(bases: list[Any]) -> None:
    with pytest.raises(ValueError) as exc:
        Client(bases, TOKEN)
    assert "pw" not in str(exc.value)


def test_addresses_may_be_any_sequence_and_one_address_is_as_before() -> None:
    for bad in (["http://a.test", 5], None, {"http://a.test"}):
        with pytest.raises(TypeError):
            Client(bad, TOKEN)  # type: ignore[arg-type]
    with Client(("https://a.test", "https://b.test/"), TOKEN) as c:
        assert c.base_url == "https://a.test" and "b.test" in repr(c)
    with Client("http://a.test/", TOKEN) as one:
        assert one.base_url == "http://a.test" and repr(one) == "Client(base_url='http://a.test')"


def test_a_private_ca_can_be_trusted() -> None:
    import ssl

    context = ssl.create_default_context()
    with Client("https://a.test", TOKEN, verify=context) as c:
        assert c._http._transport._pool._ssl_context is context  # type: ignore[attr-defined]
    with pytest.warns(UserWarning), Client("https://a.test", TOKEN, verify=False):
        pass
    own = httpx.Client()
    with pytest.raises(ValueError, match="verify"):
        Client("https://a.test", TOKEN, http=own, verify=False)
    own.close()


def test_the_default_timeout_is_longer_than_the_servers_ingest_timeout() -> None:
    import inspect

    default = inspect.signature(Client).parameters["timeout_s"].default
    assert default > Settings().ingest_timeout_s


def test_a_client_can_be_shared_between_threads(sleeps: Sleeps) -> None:
    import threading

    counter = iter(range(1, 10_000))
    lock = threading.Lock()

    def handler(request: httpx.Request) -> httpx.Response:
        with lock:
            n = next(counter)
        if n % 7 == 0:
            raise httpx.ConnectError("refused", request=request)
        headers = {"PatternStudio-Config-Position": str(n)}
        return httpx.Response(200, json={"rule": {}}, headers=headers)

    with multi_client(handler, sleeps) as c:
        threads = [
            threading.Thread(target=lambda: [c.rules.get("r1") for _ in range(50)])
            for _ in range(8)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        highest = c.config_position
    assert highest is not None and highest >= 390


# ------------------------------------------------------------------ review fixes
def not_caught_up(request: httpx.Request) -> httpx.Response:
    return json_response(503, err_body("not_caught_up"), **{"Retry-After": "1"})


def test_a_position_above_the_servers_limit_is_ignored(sleeps: Sleeps) -> None:
    sent: list[str | None] = []
    answers = iter(["9999999999999999999", str(2**63 - 1), str(2**63)])

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(request.headers.get("patternstudio-config-position"))
        headers = {"PatternStudio-Config-Position": next(answers, "1")}
        return httpx.Response(200, json={"rule": {}}, headers=headers)

    with mock_client(handler, sleeps) as c:
        for _ in range(4):
            c.rules.get("r1")
    assert sent == [None, None, str(2**63 - 1), str(2**63 - 1)]


def test_a_position_that_no_instance_reaches_is_dropped(sleeps: Sleeps) -> None:
    sent: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        position = request.headers.get("patternstudio-config-position")
        sent.append(position)
        if request.method == "PUT":
            return httpx.Response(
                200, json={"rule": {}}, headers={"PatternStudio-Config-Position": "500"}
            )
        if position is not None:
            return not_caught_up(request)
        return json_response(200, {"rule": {"id": "r1"}})

    with multi_client(handler, sleeps) as c:
        c.rules.replace(v2("r1"))
        assert c.config_position == 500
        with pytest.raises(ApiClientError) as exc:
            c.rules.get("r1")
        assert (exc.value.status, exc.value.code) == (503, "not_caught_up")
        assert sent[1:] == ["500"] * 3 and sleeps.calls == []  # one round, then given up
        assert c.config_position is None
        assert c.rules.get("r1")["rule"]["id"] == "r1"  # the next call starts clean
        c.rules.replace(v2("r1"))
        c.reset_config_position()
        assert c.config_position is None


def test_a_malformed_202_is_an_ingest_error(sleeps: Sleeps) -> None:
    bodies = [
        {"accepted": 0, "rejected": [{"index": 5, "reason": "x"}], "failed": []},
        {"accepted": 0, "rejected": [{"reason": "x"}], "failed": []},
        {"accepted": 0, "rejected": [], "failed": [7]},
        {"accepted": 0, "rejected": [], "failed": ["a"]},
        {"accepted": "many", "rejected": [], "failed": []},
        ["not", "a", "dict"],
    ]
    for body in bodies:

        def handler(request: httpx.Request, body: Any = body) -> httpx.Response:
            return health_or(request) or json_response(202, body)

        with mock_client(handler, sleeps) as c, pytest.raises(IngestError) as exc:
            c.ingest([{"t": 1}], retry_events=True)
        assert exc.value.cause.code == "invalid_response", body


def test_all_stale_asks_at_most_two_others(sleeps: Sleeps) -> None:
    hosts: list[str] = []
    names = ("a.test", "b.test", "c.test", "d.test", "e.test")

    def handler(request: httpx.Request) -> httpx.Response:
        hosts.append(request.url.host)
        return httpx.Response(200, json={"rule": {}}, headers={"PatternStudio-Stale": "40"})

    with multi_client(handler, sleeps, hosts=names) as c:
        c.rules.get("r1")
        assert hosts == ["a.test", "b.test", "c.test"] and c.stale_s == 40


def test_a_failing_other_ends_the_search_for_a_fresh_answer(sleeps: Sleeps) -> None:
    hosts: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        hosts.append(request.url.host)
        if request.url.host == "b.test":
            raise httpx.ReadTimeout("slow", request=request)
        return httpx.Response(200, json={"rule": {}}, headers={"PatternStudio-Stale": "40"})

    with multi_client(handler, sleeps) as c:
        c.rules.get("r1")
    assert hosts == ["a.test", "b.test"] and sleeps.calls == []


def test_the_own_client_ignores_proxies_of_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HTTP_PROXY", "http://proxy.test:3128")
    monkeypatch.setenv("HTTPS_PROXY", "http://proxy.test:3128")
    with Client("http://a.test", TOKEN) as c:
        assert c._http._mounts == {}  # type: ignore[attr-defined]
        assert c._http.trust_env is False


def test_verify_false_warns_and_verify_with_http_only_is_refused() -> None:
    with (
        pytest.warns(UserWarning, match="verify=False"),
        Client("https://a.test", TOKEN, verify=False),
    ):
        pass
    with pytest.raises(ValueError, match="verify"):
        Client(["http://a.test", "http://b.test"], TOKEN, verify="ca.pem")


def test_a_failing_read_in_the_409_compare_raises_the_409(sleeps: Sleeps) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "PUT" and request.url.host == "a.test":
            raise httpx.ReadTimeout("slow", request=request)
        if request.method == "PUT":
            return json_response(409, err_body("version_conflict"))
        return json_response(404, err_body("rule_not_found"))

    with multi_client(handler, sleeps) as c, pytest.raises(ApiClientError) as exc:
        c.rules.replace(v2("r1"), expected_version=1)
    assert (exc.value.status, exc.value.code) == (409, "version_conflict")
    assert isinstance(exc.value.__cause__, ApiClientError) and exc.value.__cause__.status == 404


def test_a_server_that_does_not_echo_the_key_gets_only_failed_again(sleeps: Sleeps) -> None:
    """A 202 without ``idempotency_key`` comes from a server older than 3.0, which ignores the key:
    a whole batch again would store its events twice, so only ``failed`` goes again, without a
    key, as in 2.1."""
    sent: list[tuple[list[int], str | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        health = health_or(request)
        if health is not None:
            return health
        events = [e["n"] for e in json.loads(request.content)["events"]]
        sent.append((events, request.headers.get("Idempotency-Key")))
        bad = [{"index": 4, "reason": "invalid"}]
        if len(sent) == 1:
            return events_answer(2, sorted(late(1, 3) + bad, key=lambda r: r["index"]), [1, 3])
        if len(sent) == 2:
            return events_answer(1, late(1), [1])  # of [1, 3]: 3 stored, 1 not yet
        return events_answer(1, [], [])

    with mock_client(handler, sleeps) as c:
        out = c.ingest([{"n": n} for n in range(5)])
    assert [events for events, _ in sent] == [[0, 1, 2, 3, 4], [1, 3], [3]]
    assert sent[0][1] is not None and [k for _, k in sent[1:]] == [None, None]
    assert out == {
        "accepted": 4,
        "rejected": [{"index": 4, "reason": "invalid"}],
        "failed": [],
        "warnings": [],
    }


def test_after_a_timeout_the_whole_batch_goes_again_whatever_the_server(sleeps: Sleeps) -> None:
    """Without an answer the client cannot tell an old server: the batch goes again whole, with
    its key. A server older than 3.0 then stores what it stored before twice (the residual risk
    of the docs); the next 202, without the echo, ends the whole resends."""
    sent: list[tuple[list[int], str | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        health = health_or(request)
        if health is not None:
            return health
        events = [e["n"] for e in json.loads(request.content)["events"]]
        sent.append((events, request.headers.get("Idempotency-Key")))
        if len(sent) == 1:
            raise httpx.ReadTimeout("slow", request=request)
        if len(sent) == 2:
            return events_answer(2, late(1), [1])
        return events_answer(1, [], [])

    with mock_client(handler, sleeps) as c:
        out = c.ingest([{"n": n} for n in range(3)])
    assert [events for events, _ in sent] == [[0, 1, 2], [0, 1, 2], [1]]
    assert sent[0][1] == sent[1][1] is not None and sent[2][1] is None
    assert out == {"accepted": 3, "rejected": [], "failed": [], "warnings": []}


def test_an_ingest_error_counts_what_a_202_of_the_failing_batch_confirmed(sleeps: Sleeps) -> None:
    posts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal posts
        health = health_or(request)
        if health is not None:
            return health
        posts += 1
        key = request.headers["Idempotency-Key"]
        if posts == 1:
            return events_answer(2, late(1), [1], key)
        return json_response(400, err_body("bad_request"))

    with mock_client(handler, sleeps) as c, pytest.raises(IngestError) as exc:
        c.ingest([{"n": n} for n in range(3)])
    assert (exc.value.accepted, exc.value.failed_from, posts) == (2, 0, 2)

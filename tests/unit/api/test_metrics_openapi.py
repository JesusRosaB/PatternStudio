from __future__ import annotations

import json
import logging
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.settings import Settings
from patternstudio.api.store import MemoryRuleStore

from .conftest import TOKEN
from .fakes import GOOD, Fake, FakeDeployer

H = {"Authorization": f"Bearer {TOKEN}"}
ROOT = Path(__file__).resolve().parents[3]
SPEC = ROOT / "docs" / "api" / "openapi.json"


def mk(**kw: Any) -> TestClient:
    app = create_app(Settings(tokens=(TOKEN,)), deployer=FakeDeployer(), **kw)
    return TestClient(app, raise_server_exceptions=False)


def metric(text: str, name: str, **labels: str) -> float:
    """Value of the sample ``name{labels}`` (0.0 when absent)."""
    want = ",".join(f'{k}="{v}"' for k, v in sorted(labels.items()))
    for line in text.splitlines():
        if line.startswith("#"):
            continue
        head, _, value = line.rpartition(" ")
        got_name, _, rest = head.partition("{")
        got_labels = ",".join(sorted(rest.rstrip("}").split(","))) if rest else ""
        if got_name == name and got_labels == want:
            return float(value)
    return 0.0


def test_metrics_requires_token() -> None:
    c = mk()
    r = c.get("/v2/metrics")
    assert r.status_code == 401
    assert c.get("/v2/metrics", headers={"Authorization": "Bearer nope"}).status_code == 401
    ok = c.get("/v2/metrics", headers=H)
    assert ok.status_code == 200
    assert ok.headers["content-type"].startswith("text/plain")
    assert "# TYPE patternstudio_http_requests_total counter" in ok.text


def test_metrics_route_label_is_template_not_raw_path() -> None:
    c = mk()
    c.get("/v2/rules/secret-rule-id-123", headers=H)
    c.get("/v2/streams/my-private-stream", headers=H)
    c.get("/v2/does/not/exist/abc", headers=H)
    c.get("/v2/rules/anything", headers={"Authorization": "Bearer wrong"})  # 401 before routing
    text = c.get("/v2/metrics", headers=H).text
    assert "secret-rule-id-123" not in text
    assert "my-private-stream" not in text
    assert "does/not/exist" not in text
    assert (
        metric(
            text,
            "patternstudio_http_requests_total",
            route="/v2/rules/{rule_id}",
            method="GET",
            status="4xx",
        )
        == 2
    )  # 404 and 401
    assert (
        metric(
            text,
            "patternstudio_http_requests_total",
            route="/v2/streams/{name}",
            method="GET",
            status="4xx",
        )
        == 1
    )
    assert (
        metric(
            text, "patternstudio_http_requests_total", route="unmatched", method="GET", status="4xx"
        )
        == 1
    )
    # histogram buckets exist for the template and are cumulative
    assert 'patternstudio_http_request_duration_seconds_bucket{route="/v2/rules/{rule_id}"' in text
    assert (
        metric(
            text, "patternstudio_http_request_duration_seconds_count", route="/v2/rules/{rule_id}"
        )
        == 2
    )


def test_label_cardinality_is_bounded_under_hostile_requests() -> None:
    c = mk()
    for i in range(50):
        c.get(f"/v2/rules/id{i}?token=abc{i}", headers=H)
        c.request(f"X{i}", f"/junk/{i}", headers=H)
    text = c.get("/v2/metrics", headers=H).text
    routes = set(re.findall(r'route="([^"]*)"', text))
    assert routes <= {"/v2/rules/{rule_id}", "unmatched", "/v2/metrics"}
    assert 'method="OTHER"' in text
    assert "abc" not in text


def test_counters_move_after_ingest_and_ai_generate() -> None:
    c = mk(nl=Fake(GOOD))
    before = c.get("/v2/metrics", headers=H).text
    r = c.post("/v2/events", headers=H, json={"events": [{"t": 1}, {"t": 2}, "bad"]})
    assert r.status_code == 202
    assert c.post("/v2/ai-generate", headers=H, json={"text": "when t > 80"}).status_code == 200
    after = c.get("/v2/metrics", headers=H).text
    assert (
        metric(after, "patternstudio_ingest_events_total", outcome="accepted")
        - metric(before, "patternstudio_ingest_events_total", outcome="accepted")
        == 2
    )
    assert (
        metric(after, "patternstudio_ingest_events_total", outcome="rejected")
        - metric(before, "patternstudio_ingest_events_total", outcome="rejected")
        == 1
    )
    assert metric(after, "patternstudio_ai_generate_attempts_total") == 1
    assert metric(after, "patternstudio_ai_generate_failures_total", reason="provider_error") == 0
    assert "patternstudio_alerts_emitted_total" in after
    assert 'patternstudio_rules{deploy_status="pending"}' in after
    assert "patternstudio_sse_subscribers" in after


def test_ai_generate_failures_are_counted_by_fixed_reason() -> None:
    c = mk(nl=Fake(error=RuntimeError("boom secret")))
    assert c.post("/v2/ai-generate", headers=H, json={"text": "x"}).status_code == 502
    text = c.get("/v2/metrics", headers=H).text
    assert metric(text, "patternstudio_ai_generate_failures_total", reason="provider_error") == 1
    assert "secret" not in text


def test_rules_by_deploy_status_and_webhooks_are_exposed() -> None:
    c = mk()
    rule = {
        "ir_version": 3,
        "id": "hot",
        "name": "Hot",
        "pattern": {"kind": "event", "where": {"kind": "cmp", "field": "t", "op": ">", "value": 1}},
    }
    assert c.post("/v2/rules", headers=H, json=rule).status_code == 201
    text = c.get("/v2/metrics", headers=H).text
    assert metric(text, "patternstudio_rules", deploy_status="deployed") == 1
    assert metric(text, "patternstudio_rules", deploy_status="failed") == 0
    assert "patternstudio_webhook_events" in text


def test_rules_are_absent_not_zero_when_the_store_cannot_be_read() -> None:
    class Broken(MemoryRuleStore):
        def deploy_status_counts(self) -> dict[str, int]:
            raise RuntimeError("disk")

    r = mk(store=Broken()).get("/v2/metrics", headers=H)
    lines = r.text.splitlines()
    assert r.status_code == 200
    assert not [x for x in lines if x.startswith("patternstudio_rules")]
    assert "# TYPE patternstudio_rules gauge" in lines
    assert any(x.startswith("patternstudio_sse_subscribers") for x in lines)


@pytest.mark.parametrize("sent", ["abc-DEF_123", "a" * 64])
def test_request_id_accepted_when_well_formed(sent: str) -> None:
    c = mk()
    r = c.get("/v2/health", headers={"X-Request-ID": sent})
    assert r.headers["x-request-id"] == sent


def test_request_id_generated_when_absent_and_unique() -> None:
    c = mk()
    a = c.get("/v2/health").headers["x-request-id"]
    b = c.get("/v2/health").headers["x-request-id"]
    assert a != b
    assert re.fullmatch(r"[A-Za-z0-9_-]{1,64}", a)


def test_request_id_echoed_or_replaced_when_hostile() -> None:
    c = mk()
    bad: str | bytes
    for bad in ("a" * 500, "a" * 65, "has space", "semi;colon", b"caf\xe9", "x/y", ""):
        got = c.get("/v2/health", headers={"X-Request-ID": bad}).headers["x-request-id"]
        assert got != (bad if isinstance(bad, str) else bad.decode("latin-1"))
        assert re.fullmatch(r"[A-Za-z0-9_-]{1,64}", got)
    # a raw newline cannot be sent through httpx, so drive the ASGI app directly
    import asyncio

    sent: list[dict[str, Any]] = []

    async def run() -> None:
        scope = {
            "type": "http",
            "method": "GET",
            "path": "/v2/health",
            "raw_path": b"/v2/health",
            "query_string": b"",
            "headers": [(b"x-request-id", b"abc\r\nSet-Cookie: x=1")],
            "http_version": "1.1",
            "scheme": "http",
            "server": ("t", 80),
            "client": ("c", 1),
            "root_path": "",
        }

        async def receive() -> dict[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(message: dict[str, Any]) -> None:
            sent.append(message)

        await c.app(scope, receive, send)  # type: ignore[arg-type]

    asyncio.run(run())
    start = next(m for m in sent if m["type"] == "http.response.start")
    hdrs = {k.lower(): v for k, v in start["headers"]}
    assert re.fullmatch(rb"[A-Za-z0-9_-]{1,64}", hdrs[b"x-request-id"])
    assert b"set-cookie" not in hdrs


def test_request_id_on_error_responses() -> None:
    app = create_app(Settings(tokens=(TOKEN,), max_body_bytes=100), deployer=FakeDeployer())

    @app.get("/v2/_boom")
    async def boom() -> None:
        raise RuntimeError("secret detail")

    c = TestClient(app, raise_server_exceptions=False)
    rid = {"X-Request-ID": "req-1"}
    assert c.get("/v2/rules", headers=rid).status_code == 401
    r401 = c.get("/v2/rules", headers=rid)
    assert r401.headers["x-request-id"] == "req-1"
    r413 = c.post("/v2/events", headers={**H, **rid}, content=b"x" * 500)
    assert (r413.status_code, r413.headers["x-request-id"]) == (413, "req-1")
    r404 = c.get("/v2/nope", headers={**H, **rid})
    assert (r404.status_code, r404.headers["x-request-id"]) == (404, "req-1")
    r422 = c.post("/v2/events", headers={**H, **rid}, json={"events": 3})
    assert (r422.status_code, r422.headers["x-request-id"]) == (422, "req-1")
    r500 = c.get("/v2/_boom", headers={**H, **rid})
    assert (r500.status_code, r500.headers["x-request-id"]) == (500, "req-1")
    assert r500.json()["error"]["code"] == "internal_error"
    assert "secret" not in r500.text
    assert c.get("/v2/_boom", headers=H).headers["x-request-id"]  # generated for a 500 too


def test_access_log_is_one_json_line_with_template_route(caplog: pytest.LogCaptureFixture) -> None:
    c = mk()
    with caplog.at_level(logging.INFO, logger="patternstudio.api"):
        c.get("/v2/rules/some-id?secret=1", headers={**H, "X-Request-ID": "rid-7"})
    lines = [json.loads(r.getMessage()) for r in caplog.records if r.getMessage().startswith("{")]
    assert len(lines) == 1
    line = lines[0]
    assert set(line) == {"request_id", "method", "route", "status", "duration_ms"}
    assert line["request_id"] == "rid-7"
    assert line["method"] == "GET"
    assert line["route"] == "/v2/rules/{rule_id}"
    assert line["status"] == 404
    assert isinstance(line["duration_ms"], (int, float)) and line["duration_ms"] >= 0
    assert all(
        r.name == "patternstudio.api.access" for r in caplog.records if r.getMessage()[0] == "{"
    )


def test_logs_contain_no_authorization_or_body(caplog: pytest.LogCaptureFixture) -> None:
    c = mk()
    marker = "BODY-MARKER-xyz"
    with caplog.at_level(logging.DEBUG):
        c.post(
            "/v2/events?token=QUERY-MARKER",
            headers={**H, "X-Custom": "HEADER-MARKER"},
            json={"events": [{"v": marker}]},
        )
        c.post("/v2/events", headers={"Authorization": "Bearer WRONG-TOKEN"}, json={"a": marker})
    # the test client's own httpx logger shows its URLs: only the server's loggers count
    text = "\n".join(
        r.getMessage() for r in caplog.records if r.name.startswith(("patternstudio", "uvicorn"))
    )
    for leaked in (TOKEN, "WRONG-TOKEN", marker, "QUERY-MARKER", "HEADER-MARKER", "Bearer"):
        assert leaked not in text
    assert text.count('"request_id"') == 2


def test_hostile_request_id_never_reaches_the_log(caplog: pytest.LogCaptureFixture) -> None:
    c = mk()
    with caplog.at_level(logging.INFO, logger="patternstudio.api"):
        c.get("/v2/health", headers={"X-Request-ID": "evil" + "a" * 100})
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert "evil" not in text


def test_serve_formatter_keeps_json_lines_intact(caplog: pytest.LogCaptureFixture) -> None:
    from patternstudio.api.__main__ import SafeFormatter

    c = mk()
    with caplog.at_level(logging.INFO, logger="patternstudio.api"):
        c.get("/v2/health")
    rec = next(r for r in caplog.records if r.getMessage().startswith("{"))
    formatted = SafeFormatter().format(rec)
    assert "\n" not in formatted
    json.loads(formatted[formatted.index("{") :])


# ---------------------------------------------------------------------------------- OpenAPI


def _spec() -> dict[str, Any]:
    return create_app(Settings(tokens=(TOKEN,))).openapi()


def test_committed_openapi_is_current() -> None:
    from patternstudio.api.openapi import render_openapi

    current = render_openapi(create_app(Settings(tokens=(TOKEN,))))
    assert SPEC.exists(), "docs/api/openapi.json is missing: run python scripts/export_openapi.py"
    assert SPEC.read_text(encoding="utf-8") == current, (
        "docs/api/openapi.json is out of date: run `python scripts/export_openapi.py` "
        "and commit the result"
    )


def test_openapi_is_deterministic_and_independent_of_settings() -> None:
    from patternstudio.api.openapi import render_openapi

    a = render_openapi(create_app(Settings(tokens=(TOKEN,))))
    b = render_openapi(create_app(Settings(tokens=("other",), cors_origins=("http://x",))))
    assert a == b
    assert a.endswith("\n") and "\r" not in a


def test_export_script_matches_committed_file(tmp_path: Path) -> None:
    out = tmp_path / "o.json"
    done = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "export_openapi.py"), "--output", str(out)],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    assert out.read_text(encoding="utf-8") == SPEC.read_text(encoding="utf-8")


def test_every_route_has_summary_and_error_responses_documented() -> None:
    spec = _spec()
    assert "/v2/metrics" in spec["paths"]
    assert spec["components"]["schemas"]["ErrorResponse"]["required"] == ["error"]
    count = 0
    for path, item in spec["paths"].items():
        for method, op in item.items():
            count += 1
            where = f"{method.upper()} {path}"
            assert op.get("summary"), where
            responses = op["responses"]
            assert "500" in responses, where
            if path not in ("/v2/health", "/v2/ready"):
                assert "401" in responses, where
                assert responses["401"]["headers"]["WWW-Authenticate"], where
            for code, resp in responses.items():
                if code[0] in "45":
                    ref = resp["content"]["application/json"]["schema"]["$ref"]
                    assert ref == "#/components/schemas/ErrorResponse", (where, code)
            has_input = op.get("parameters") or op.get("requestBody")
            if has_input:
                assert "422" in responses, where
    assert count >= 28
    assert "HTTPValidationError" not in spec["components"]["schemas"]
    assert spec["paths"]["/v2/health"]["get"]["security"] == []


def _raised(*files: str) -> set[str]:
    """Statuses a module raises through ``ApiError(<literal>, ...)`` (found in its source)."""
    found: set[str] = set()
    for name in files:
        text = (ROOT / "patternstudio" / "api" / name).read_text(encoding="utf-8")
        found |= set(re.findall(r"ApiError\(\s*(\d{3})\b", text))
    return found


# route group -> (path predicate, source files whose ApiError statuses the routes can answer)
GROUPS: dict[str, tuple[Any, tuple[str, ...]]] = {
    "rules": (
        lambda p: p.startswith(("/v2/rules", "/v2/explain")),
        ("routes_rules.py", "context.py", "schemas.py", "shape.py"),
    ),
    "validate": (lambda p: p == "/v2/templates", ("routes_validate.py",)),
    "streams": (lambda p: p.startswith("/v2/streams"), ("routes_streams.py",)),
    "dryrun": (
        lambda p: p == "/v2/dry-run",
        ("routes_dryrun.py", "sandbox.py", "schemas.py", "shape.py"),
    ),
    "events": (
        lambda p: p in ("/v2/events", "/v2/events/{stream}", "/v2/alerts"),
        ("routes_events.py",),
    ),
    "alerts_stream": (lambda p: p == "/v2/alerts/stream", ("routes_alerts_stream.py",)),
    "webhooks": (lambda p: p.startswith("/v2/webhooks"), ("routes_webhooks.py",)),
    "ai": (lambda p: p == "/v2/ai-generate", ("routes_ai.py", "schemas.py")),
}


def test_every_status_the_code_raises_is_documented_for_its_route_group() -> None:
    paths = _spec()["paths"]
    for group, (belongs, files) in GROUPS.items():
        documented = {
            code
            for path, item in paths.items()
            if belongs(path)
            for op in item.values()
            for code in op["responses"]
        }
        missing = _raised(*files) - documented
        assert not missing, f"{group}: statuses raised but not documented: {sorted(missing)}"
    grouped = {p for p in paths if any(b(p) for b, _ in GROUPS.values())}
    ungrouped = {"/v2/health", "/v2/ready", "/v2/metrics", "/v2/whoami"}
    assert grouped >= set(paths) - ungrouped, "a route belongs to no group"


@pytest.mark.parametrize(
    "value",
    [b"[" * 200_000 + b"]" * 200_000, b"1" + b"0" * 5000, b'"\xff"'],
    ids=["nesting", "huge integer", "not utf-8"],
)
def test_unparseable_bodies_answer_400_and_every_body_route_documents_it(value: bytes) -> None:
    c = mk()
    headers = {**H, "Content-Type": "application/json"}
    count = 0
    for path, item in _spec()["paths"].items():
        for method, op in item.items():
            assert ("400" in op["responses"]) == ("requestBody" in op), (method, path)
            if "requestBody" not in op:
                continue
            count += 1
            url = re.sub(r"{\w+}", "a", path)
            r = c.request(method, url, headers=headers, content=b'{"x":' + value + b"}")
            assert (r.status_code, r.json()["error"]["code"]) == (400, "bad_request"), (
                method,
                path,
            )
    assert count >= 9


def test_dry_run_documents_busy_and_failed() -> None:
    responses = _spec()["paths"]["/v2/dry-run"]["post"]["responses"]
    for code in ("404", "413", "422", "429", "502"):
        assert code in responses


def test_put_stream_documents_created_and_replaced() -> None:
    responses = _spec()["paths"]["/v2/streams/{name}"]["put"]["responses"]
    schemas = [responses[c]["content"]["application/json"]["schema"] for c in ("200", "201")]
    assert schemas[0] == schemas[1] == {"$ref": "#/components/schemas/StreamOut"}
    c = mk()
    statuses = [c.put("/v2/streams/s", headers=H, json={}).status_code for _ in range(2)]
    assert statuses == [201, 200]


def test_served_access_log_line_is_bare_json_and_other_records_stay_prefixed() -> None:
    import io

    from patternstudio.api.__main__ import _configure_logging

    api_log = logging.getLogger("patternstudio.api")
    access_log = logging.getLogger("patternstudio.api.access")
    saved = (access_log.handlers[:], access_log.propagate)
    root = logging.getLogger()
    root_saved = root.handlers[:]
    try:
        _configure_logging()
        access_buf, root_buf = io.StringIO(), io.StringIO()
        (access,) = access_log.handlers
        assert isinstance(access, logging.StreamHandler)
        access.setStream(access_buf)
        (main,) = root.handlers
        assert isinstance(main, logging.StreamHandler)
        main.setStream(root_buf)
        c = mk()
        c.get("/v2/rules/x?secret=1", headers={**H, "X-Request-ID": "rid-9"})
        try:
            raise ValueError("secret exception text")
        except ValueError:
            api_log.error("something failed", exc_info=True)
        api_log.error("odd record Traceback (most recent call last) secret")
        access_lines = access_buf.getvalue().splitlines()
        root_lines = root_buf.getvalue().splitlines()
    finally:
        access_log.handlers[:], access_log.propagate = saved
        root.handlers[:] = root_saved
    assert len(access_lines) == 1
    line = json.loads(access_lines[0])
    assert line["request_id"] == "rid-9" and line["route"] == "/v2/rules/{rule_id}"
    assert not any(ln.startswith("{") for ln in root_lines)  # not logged twice
    errors = [ln for ln in root_lines if "ERROR patternstudio.api:" in ln]
    assert len(errors) == 2
    assert errors[0].endswith("something failed [ValueError]")
    assert all("secret" not in ln and "Traceback" not in ln for ln in errors)


def test_ready_is_open_and_documented() -> None:
    op = _spec()["paths"]["/v2/ready"]["get"]
    assert op["security"] == []
    assert "401" not in op["responses"]
    assert "503" in op["responses"]


def test_reads_of_the_config_document_the_position_they_wait_for() -> None:
    paths = _spec()["paths"]
    reads = [
        "/v2/rules",
        "/v2/rules/{rule_id}",
        "/v2/rules/{rule_id}/versions",
        "/v2/streams",
        "/v2/streams/{name}",
        "/v2/webhooks",
        "/v2/webhooks/{webhook_id}",
    ]
    for path in reads:
        op = paths[path]["get"]
        names = [p["name"] for p in op.get("parameters", []) if p["in"] == "header"]
        assert "PatternStudio-Config-Position" in names, path
        assert {"422", "503"} <= set(op["responses"]), path
    for path, method in [
        ("/v2/rules", "post"),
        ("/v2/rules/{rule_id}", "put"),
        ("/v2/rules/{rule_id}/enable", "post"),
    ]:
        out = paths[path][method]["responses"][
            "200" if method == "put" or "enable" in path else "201"
        ]
        ref = out["content"]["application/json"]["schema"]["$ref"].rsplit("/", 1)[1]
        assert "rules_position" in _spec()["components"]["schemas"][ref]["properties"], path
    for path, method in [("/v2/streams/{name}", "put"), ("/v2/streams/{name}", "delete")]:
        assert "503" in paths[path][method]["responses"], (method, path)


def test_the_position_headers_of_answers_are_documented() -> None:
    paths = _spec()["paths"]
    changes = [
        ("post", "/v2/rules", "201"),
        ("put", "/v2/rules/{rule_id}", "200"),
        ("delete", "/v2/rules/{rule_id}", "204"),
        ("post", "/v2/rules/{rule_id}/enable", "200"),
        ("post", "/v2/rules/{rule_id}/disable", "200"),
        ("post", "/v2/rules/{rule_id}/versions/{version}/restore", "200"),
        ("put", "/v2/streams/{name}", "200"),
        ("put", "/v2/streams/{name}", "201"),
        ("delete", "/v2/streams/{name}", "204"),
        ("post", "/v2/webhooks", "201"),
        ("delete", "/v2/webhooks/{webhook_id}", "204"),
    ]
    for method, path, code in changes:
        headers = paths[path][method]["responses"][code].get("headers", {})
        assert "PatternStudio-Config-Position" in headers, (method, path)
        assert headers["PatternStudio-Config-Position"]["schema"] == {"type": "integer"}
        assert ("PatternStudio-Rules-Position" in headers) == (
            (method, path) == ("delete", "/v2/rules/{rule_id}")
        ), (method, path)
    for path, item in paths.items():
        op = item.get("get")
        if op and any(
            p["name"] == "PatternStudio-Config-Position" for p in op.get("parameters", [])
        ):
            headers = op["responses"]["200"].get("headers", {})
            assert "PatternStudio-Stale" in headers, path
            for code in ("404", "503"):
                if code in op["responses"]:
                    assert "PatternStudio-Stale" in op["responses"][code]["headers"], (path, code)

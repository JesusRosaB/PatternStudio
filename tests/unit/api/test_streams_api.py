from __future__ import annotations

from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.settings import Settings

from .conftest import TOKEN

H = {"Authorization": f"Bearer {TOKEN}"}


def _c(settings: Settings | None = None) -> TestClient:
    app = create_app(settings or Settings(tokens=(TOKEN,)))
    return TestClient(app, raise_server_exceptions=False, headers=H)


def test_streams_crud() -> None:
    c = _c()
    assert c.get("/v2/streams").json() == {"streams": []}
    body = {"fields": {"temp": "number", "name": "string", "ok": "boolean", "x": "any"}}
    r = c.put("/v2/streams/sensors", json={**body, "description": "d"})
    assert r.status_code == 201
    assert r.json() == {"name": "sensors", "fields": body["fields"], "description": "d"}
    r = c.put("/v2/streams/sensors", json={"fields": {"temp": "number"}})
    assert r.status_code == 200
    assert c.get("/v2/streams/sensors").json() == {
        "name": "sensors",
        "fields": {"temp": "number"},
        "description": "",
    }
    assert [s["name"] for s in c.get("/v2/streams").json()["streams"]] == ["sensors"]
    assert c.delete("/v2/streams/sensors").status_code == 204
    r = c.get("/v2/streams/sensors")
    assert r.status_code == 404 and r.json()["error"]["code"] == "stream_not_found"
    assert c.delete("/v2/streams/sensors").status_code == 404


def test_stream_validation() -> None:
    c = _c()
    for bad in ("a b", "x" * 65, "a/b", "a%20b"):
        assert c.put(f"/v2/streams/{bad}", json={"fields": {}}).status_code in (404, 422), bad
    assert c.put("/v2/streams/ok", json={"fields": {"a": "date"}}).status_code == 422
    assert c.put("/v2/streams/ok", json={"fields": {"a": "number"}, "extra": 1}).status_code == 422
    assert c.put("/v2/streams/ok", json={"fields": {"": "number"}}).status_code == 422
    big = {f"f{i}": "number" for i in range(501)}
    r = c.put("/v2/streams/ok", json={"fields": big})
    assert r.status_code == 422
    ok = {f"f{i}": "number" for i in range(500)}
    assert c.put("/v2/streams/ok", json={"fields": ok}).status_code == 201
    assert c.put("/v2/streams/A_b.c-1", json={"fields": {}}).status_code == 201


def test_stream_count_limit() -> None:
    c = _c()
    for i in range(200):
        assert c.put(f"/v2/streams/s{i}", json={"fields": {}}).status_code == 201
    r = c.put("/v2/streams/one-more", json={"fields": {}})
    assert r.status_code == 409 and r.json()["error"]["code"] == "stream_limit"
    assert c.put("/v2/streams/s0", json={"fields": {"a": "any"}}).status_code == 200


def test_streams_persist_in_sqlite_file(tmp_path) -> None:  # type: ignore[no-untyped-def]
    path = str(tmp_path / "ps.db")
    s = Settings(tokens=(TOKEN,), db_path=path)
    c1 = _c(s)
    c1.put("/v2/streams/a", json={"fields": {"t": "number"}})
    c1.post(
        "/v2/rules",
        json={
            "ir_version": 2,
            "id": "r",
            "name": "r",
            "pattern": {"kind": "event"},
        },
    )
    c2 = _c(s)
    assert c2.get("/v2/streams/a").json()["fields"] == {"t": "number"}
    assert c2.get("/v2/rules/r").status_code == 200

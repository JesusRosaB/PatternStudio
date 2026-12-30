"""``scripts/console_demo.py --replicated``: its wiring over the fakes, which the browser tests use."""

from __future__ import annotations

import time

from fastapi.testclient import TestClient

from scripts import console_demo as demo

AUTH = {"Authorization": f"Bearer {demo.TOKEN}"}


def test_the_replicated_demo_starts_and_follows_alerts_on_both_sides() -> None:
    app = demo.replicated_app(0.5, None)
    with TestClient(app, headers=AUTH) as client:
        sides = set()
        deadline = time.monotonic() + 5
        while len(sides) < 2:
            answer = client.get("/v2/rules")
            assert answer.status_code == 200
            assert {r["rule"]["id"] for r in answer.json()["rules"]} == {
                "oven-too-hot",
                "order-without-payment",
            }
            sides.add(answer.headers["PatternStudio-Demo-Instance"])
            assert time.monotonic() < deadline, sides
            time.sleep(0.05)
        assert sides == {"a", "b"}

        start = client.get("/v2/alerts").json()["latest_cursor"]
        sent = client.post("/v2/events/logins", json={"user": "u1", "status": "failure"})
        assert sent.status_code == 202
        deadline = time.monotonic() + 5
        while not (found := client.get("/v2/alerts").json()["alerts"]):
            assert time.monotonic() < deadline
            time.sleep(0.05)
        assert [(a["match_id"], a["partition_key"]) for a in found] == [("demo-1", ["u1"])]

        # a stream ends when the address changes sides; the alert frames that went out are counted
        began = time.monotonic()
        stream = client.get("/v2/alerts/stream", headers={"Last-Event-ID": start})
        assert time.monotonic() - began < 2
        assert "event: alert" in stream.text and '"match_id": "demo-1"' in stream.text
        assert client.get(demo.FRAMES_PATH).json() == {"alerts": ["demo-1"]}

from __future__ import annotations

import threading
from typing import Any

import pytest

from patternstudio.api.alerts import MAX_QUERY_LIMIT, AlertBuffer, TooManySubscribers


def alert(ts: int, rule_id: str = "r") -> dict[str, Any]:
    return {"rule_id": rule_id, "ts_ms": ts}


def seqs(items: list[dict[str, Any]]) -> list[int]:
    return [a["seq"] for a in items]


def test_alert_buffer_ring_drops_oldest_and_since_ms_filters() -> None:
    buf = AlertBuffer(3)
    assert buf.latest_seq == 0 and buf.oldest_seq is None and buf.query() == []
    for ts in (10, 20, 30, 40, 50):
        buf.publish(alert(ts))
    assert seqs(buf.query()) == [3, 4, 5]  # ascending, oldest two dropped
    assert buf.latest_seq == 5 and buf.oldest_seq == 3
    assert seqs(buf.query(since_ms=40)) == [4, 5]
    assert seqs(buf.query(limit=2)) == [4, 5]  # the newest ones
    assert buf.query(since_ms=51) == []


def test_query_filters_by_rule_and_clamps_limit() -> None:
    buf = AlertBuffer(5000)
    for i in range(2500):
        buf.publish(alert(i, "even" if i % 2 == 0 else "odd"))
    assert len(buf.query(limit=10**9)) == MAX_QUERY_LIMIT == 1000
    assert seqs(buf.query(limit=0)) == [2500]
    assert {a["rule_id"] for a in buf.query(rule_id="odd")} == {"odd"}
    assert len(buf.query(rule_id="odd")) == 100
    assert buf.query(rule_id="nope") == []


def test_publish_does_not_mutate_the_callers_dict() -> None:
    buf = AlertBuffer(3)
    doc = alert(1)
    assert buf.publish(doc) == 1
    assert "seq" not in doc


def test_events_after_replays_from_the_ring() -> None:
    buf = AlertBuffer(3)
    for ts in range(5):
        buf.publish(alert(ts))
    assert seqs(buf.events_after(4)) == [5]
    assert seqs(buf.events_after(0)) == [3, 4, 5]  # 1 and 2 are gone
    assert buf.events_after(5) == [] and buf.events_after(99) == []


def test_subscriber_receives_alerts_in_order_and_close_unsubscribes() -> None:
    buf = AlertBuffer(10)
    buf.publish(alert(0))
    sub = buf.subscribe()
    buf.publish(alert(1))
    buf.publish(alert(2))
    first, second = sub.get(0), sub.get(0)
    assert first is not None and second is not None
    assert (first["seq"], second["seq"]) == (2, 3)  # only alerts after subscribing
    assert sub.get(0) is None and sub.dropped is False
    sub.close()
    sub.close()  # idempotent
    buf.publish(alert(3))
    assert sub.get(0) is None and buf.subscriber_count == 0


def test_close_and_publish_wake_a_blocked_get() -> None:
    buf = AlertBuffer(10)
    for wake in ("close", "publish"):
        sub = buf.subscribe()
        got: list[Any] = []
        t = threading.Thread(target=lambda s=sub, g=got: g.append(s.get(30)))
        t.start()
        sub.close() if wake == "close" else buf.publish(alert(1))
        t.join(5)
        assert not t.is_alive()
        assert (got[0] is None) == (wake == "close")


def test_slow_subscriber_dropped_not_blocking() -> None:
    buf = AlertBuffer(5000)
    slow, fast = buf.subscribe(), buf.subscribe()
    seen = 0
    done = threading.Event()

    def publish() -> None:
        nonlocal seen
        for i in range(1001):
            buf.publish(alert(i))
            seen += fast.get(0) is not None
        done.set()

    t = threading.Thread(target=publish, daemon=True)
    t.start()
    assert done.wait(10)  # the publisher never waits for the slow one
    assert slow.dropped is True and slow.get(0) is None
    assert fast.dropped is False and seen == 1001
    assert buf.subscribers_dropped == 1 and buf.subscriber_count == 1


def test_too_many_subscribers() -> None:
    buf = AlertBuffer(10)
    subs = [buf.subscribe() for _ in range(100)]
    with pytest.raises(TooManySubscribers):
        buf.subscribe()
    subs[0].close()
    buf.subscribe()  # the slot is free again


def test_byte_bound_drops_oldest_big_alerts() -> None:
    buf = AlertBuffer(100, max_bytes=10_000)
    big = {**alert(1), "blob": "x" * 3_000}
    for _ in range(5):
        buf.publish(big)
    assert seqs(buf.query()) == [3, 4, 5]  # three of ~3 kB fit in 10 kB
    assert 9_000 < buf.size_bytes <= 10_000
    for _ in range(200):
        buf.publish(alert(1))
    assert len(buf.query(limit=1000)) == 100  # the count bound still holds
    assert buf.size_bytes < 10_000


def test_alert_larger_than_the_buffer_leaves_a_stub_in_the_ring(
    caplog: pytest.LogCaptureFixture,
) -> None:
    buf = AlertBuffer(100, max_bytes=1_000)
    sub = buf.subscribe()
    ident = {"match_id": "m", "rule_id": "r", "rule_name": "R", "severity": "low", "ts_ms": 7}
    ident["emitted_at_ms"] = 9
    buf.publish(alert(1))
    buf.publish({**ident, "events": {"e": ["x" * 2_000]}})
    buf.publish(alert(3))
    live = [sub.get(0) for _ in range(3)]
    assert live[1] is not None and live[1]["events"] and "truncated" not in live[1]
    stub = {**ident, "seq": 2, "truncated": True}
    assert buf.events_after(1)[0] == stub and buf.query(since_ms=7) == [stub]
    assert seqs(buf.events_after(0)) == [1, 2, 3]  # no hole, and the older alert survived
    assert 0 < buf.size_bytes < 1_000
    assert "'r'" in caplog.text and "xxx" not in caplog.text


def test_invalid_size_rejected() -> None:
    with pytest.raises(ValueError, match="max_bytes"):
        AlertBuffer(1, max_bytes=0)
    with pytest.raises(ValueError, match="alert buffer"):
        AlertBuffer(0)

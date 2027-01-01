"""Rules change, and workers come and go, while events flow, against a real broker.

Skipped unless ``PATTERNSTUDIO_KAFKA`` names a bootstrap server, like ``test_kafka_worker.py``.

The API runs in this process, the workers are processes that share nothing but the broker (their
state is in a topic). A thread sends about 350 events a second: for each order an ``A``, three
``C``, a ``P`` and, for four orders out of five, a ``B`` 1.5 s later. Four rules that nobody touches
watch them: ``each`` (every ``A``), ``pair`` (``A`` then ``B``), ``absent`` (``A`` without ``B``) and
``three`` (a window that counts the ``C``). At the end their alerts must be exactly the ones that
follow from what was sent. Run with ``-s`` to see the times.
"""

from __future__ import annotations

import heapq
import json
import os
import signal
import subprocess
import sys
import threading
import time
from collections import Counter
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

pytestmark = pytest.mark.integration

BOOTSTRAP = os.environ.get("PATTERNSTUDIO_KAFKA", "")
if not BOOTSTRAP:
    pytest.skip("PATTERNSTUDIO_KAFKA is not set", allow_module_level=True)
ck: Any = pytest.importorskip("confluent_kafka")
pytest.importorskip("fastapi")

from fastapi.testclient import TestClient
from test_kafka_time import _pair, _Run, _wait
from test_kafka_worker import STATE_TOPIC

from patternstudio.api.app import create_app
from patternstudio.api.kafka_backend import KafkaBackend
from patternstudio.api.settings import Settings
from patternstudio.ir import upgrade

ORDERS_PER_S = 60
WITHIN_MS = 8000
PAID_AFTER_S = 1.5
LAG_S = 1.0  # an event is read at most this long after it was stored, while no worker moves
APPLIED_S = 5.0


def _rule(rule_id: str, pattern: dict[str, Any], **extra: Any) -> dict[str, Any]:
    head = {"ir_version": 3, "id": rule_id, "name": rule_id, "partition_by": ["o"]}
    return {**head, "pattern": pattern, **extra}


def _cmp(field: str, value: Any) -> dict[str, Any]:
    return {"kind": "cmp", "field": field, "op": "==", "value": value}


def _on(t: str, v: int | None = None) -> dict[str, Any]:
    where = _cmp("t", t)
    if v is not None:
        where = {"kind": "and", "items": [where, _cmp("v", v)]}
    return {"kind": "event", "where": where}


THREE = {
    "kind": "window",
    "where": _cmp("t", "C"),
    "window": {"type": "sliding", "size_ms": 600_000},
    "field": "n",
    "agg": "count",
    "op": "==",
    "value": 3,
}
STABLE = {
    "each": _on("A"),
    "pair": _pair(WITHIN_MS),
    "absent": _pair(WITHIN_MS, "not"),
    "three": THREE,
}


class _Load(threading.Thread):
    """Sends the events of one order after another until :meth:`finish`."""

    def __init__(self, topic: str) -> None:
        super().__init__(daemon=True)
        self.topic = topic
        # idempotent: across a broker restart (test_broker_restart.py) a plain producer may write
        # an event twice, and each copy is an alert of its own
        self.producer = ck.Producer(
            {"bootstrap.servers": BOOTSTRAP, "acks": "all", "enable.idempotence": True}
        )
        self.stopping = threading.Event()
        self.orders = 0
        self.probes: dict[int, tuple[int, float, float]] = {}  # order -> v, sent, stored
        self.errors: list[Any] = []

    def _send(self, order: int, t: str, on_stored: Callable[[], None] | None, **extra: Any) -> None:
        def report(err: Any, msg: Any) -> None:
            if err is not None:
                self.errors.append(err)
            elif on_stored is not None:
                on_stored()

        value = json.dumps({"t": t, "o": order, **extra})
        self.producer.produce(self.topic, key=str(order), value=value, on_delivery=report)

    def _probe(self, order: int) -> None:
        v, sent = 1 + order % 2, time.monotonic()

        def stored() -> None:
            self.probes[order] = (v, sent, time.monotonic())

        self._send(order, "P", stored, v=v)

    def run(self) -> None:
        payments: list[tuple[float, int]] = []
        started = time.monotonic()
        while not self.stopping.is_set() or payments:
            now = time.monotonic()
            if not self.stopping.is_set() and self.orders < (now - started) * ORDERS_PER_S:
                order = self.orders
                self.orders += 1
                self._send(order, "A", None)
                for n in range(3):
                    self._send(order, "C", None, n=n)
                self._probe(order)
                if order % 5:
                    heapq.heappush(payments, (now + PAID_AFTER_S, order))
            while payments and payments[0][0] <= now:
                self._send(heapq.heappop(payments)[1], "B", None)
            self.producer.poll(0.002)

    def finish(self) -> None:
        self.stopping.set()
        self.join(30)
        assert not self.is_alive() and self.producer.flush(30) == 0 and not self.errors, self.errors


class _Hot(_Run):
    """The workers, the API and the load of one test."""

    def __init__(self, tmp_path: Path) -> None:
        super().__init__(tmp_path)
        self.topics = {
            "events": self.topic("hot-events", 6),
            "rules": self.topic("hot-rules", **{"cleanup.policy": "compact"}),
            "alerts": self.topic("hot-alerts"),
            "state": self.topic("hot-state", 6, **STATE_TOPIC),
            "group": f"ps-hot-{self.id}",
        }
        self.workers: list[subprocess.Popen[bytes]] = []
        backend = KafkaBackend(
            BOOTSTRAP,
            events_topic=self.topics["events"],
            rules_topic=self.topics["rules"],
            alerts_topic=self.topics["alerts"],
            event_key_fields=("o",),
        )
        settings = Settings(tokens=("t",), db_path=str(tmp_path / "rules.db"))
        self.api = TestClient(
            create_app(settings, backend=backend), headers={"Authorization": "Bearer t"}
        )
        self.load = _Load(self.topics["events"])
        self.times: list[tuple[str, float, float]] = []  # change, answered, applied everywhere

    def add_worker(self) -> subprocess.Popen[bytes]:
        proc = self.start(
            None,
            *("--snapshot-every-events", "1000", "--snapshot-every-ms", "5000"),
            *("--metrics-interval-ms", "50"),
        )
        self.workers.append(proc)
        return proc

    def settled(self, workers: int) -> None:
        """Until the partitions are divided among that many workers."""

        def owned() -> bool:
            counts = [self.metrics(w).get("partitions_owned", 0) for w in self.workers]
            return sum(counts) == 6 and all(counts) and len(counts) == workers

        _wait(owned, f"{workers} workers with partitions")

    def request(self, method: str, path: str, body: Any = None) -> None:
        r = self.api.request(method, f"/v2/rules{path}", json=body)
        assert r.status_code < 300, r.text

    def position(self) -> int:
        for line in self.api.get("/v2/metrics").text.splitlines():
            if line.startswith("patternstudio_rules_position "):
                return int(line.split()[1])
        raise AssertionError("no rules_position")

    def change(self, what: str, method: str, path: str, body: Any = None) -> tuple[float, float]:
        """Change a rule and wait until every worker has it; when it began and when it was so."""
        began = time.monotonic()
        self.request(method, path, body)
        answered = time.monotonic()
        target = self.position()
        for worker in self.workers:
            while self.metrics(worker).get("rule_feed_position", 0) < target:
                assert time.monotonic() < answered + APPLIED_S, f"{what} did not reach a worker"
                time.sleep(0.01)
        applied = time.monotonic()
        self.times.append((what, answered - began, applied - answered))
        return began, applied

    def found(self) -> dict[str, Counter[int]]:
        """rule -> order -> how many alert messages; also that no order has two different ones."""
        out: dict[str, Counter[int]] = {}
        ids: dict[tuple[str, int], str] = {}
        for key, value in self.read(self.topics["alerts"]):
            assert value is not None
            alert = json.loads(value)
            rule, [order] = alert["rule_id"], alert["partition_key"]
            # match ids name the records: two ids are two records of the same event
            assert ids.setdefault((rule, order), key) == key, f"two alerts of {rule} for {order}"
            out.setdefault(rule, Counter())[order] += 1
        return out

    def finish(self, patience: float = 90) -> dict[str, Counter[int]]:
        """Stop the load, wait for the last absence, and check the rules that nobody touched."""
        self.load.finish()
        n = self.load.orders
        unpaid = set(range(0, n, 5))
        _wait(lambda: unpaid <= set(self.found().get("absent", ())), "the last absence", patience)
        time.sleep(3)  # nothing unexpected arrives late
        found = self.found()
        everyone = set(range(n))
        expected = {
            "each": everyone,
            "three": everyone,
            "pair": everyone - unpaid,
            "absent": unpaid,
        }
        for rule, orders in expected.items():
            got = set(found[rule])
            missing, extra = sorted(orders - got), sorted(got - orders)
            assert not missing and not extra, f"{rule}: missing {missing}, unexpected {extra}"
        again = {rule: sum(c.values()) - len(c) for rule, c in found.items()}
        print(f"\n{n} orders, {6 * n - len(unpaid)} events; alerts sent more than once: {again}")
        for what, answered, applied in self.times:
            print(
                f"  {what:<22} API {answered * 1000:4.0f} ms, all workers {applied * 1000:4.0f} ms"
            )
        return found


@pytest.fixture
def hot(tmp_path: Path) -> Iterator[_Hot]:
    h = _Hot(tmp_path)
    try:
        with h.api:
            yield h
            assert not h.load.is_alive()
    finally:
        h.load.stopping.set()
        h.close()


def test_rules_change_while_events_flow(hot: _Hot) -> None:
    for rule_id, pattern in STABLE.items():
        hot.request("POST", "", _rule(rule_id, pattern))
    for _ in range(3):
        hot.add_worker()
    hot.settled(3)
    hot.load.start()
    time.sleep(2)
    # which value of ``v`` the rule ``x`` alerts for, from when every worker had it until when the
    # next change began
    spans: list[tuple[float, float, int | None]] = []
    now: tuple[float, int | None] = (0.0, None)

    def change(what: str, v: int | None, method: str, path: str, body: Any = None) -> None:
        nonlocal now
        began, applied = hot.change(what, method, path, body)
        spans.append((now[0], began, now[1]))
        now = (applied, v)
        time.sleep(1.5)

    for _ in range(3):
        change("add", 1, "POST", "", _rule("x", _on("P", 1)))
        change("change", 2, "PUT", "/x", _rule("x", _on("P", 2)))
        change("disable", None, "POST", "/x/disable")
        change("enable", 2, "POST", "/x/enable")
        change("delete", None, "DELETE", "/x")
    spans.append((now[0], float("inf"), None))
    time.sleep(1)
    found = hot.finish()

    sure = 0
    for order, (v, sent, stored) in hot.load.probes.items():
        for start, end, alerts_for in spans:
            if start < sent and stored + LAG_S < end:
                sure += 1
                assert found["x"][order] == (v == alerts_for), (order, v, alerts_for)
    print(f"  {sure} of {len(hot.load.probes)} probes were sent between two changes")
    assert sure > 300 and len(found["x"]) > 100
    # no worker came or went, so no alert is repeated either
    assert all(n == 1 for orders in found.values() for n in orders.values())


def test_what_a_change_does_to_open_sequences(hot: _Hot) -> None:
    """Publishing the same rule again keeps them; a rule that differs starts anew."""
    rule = _rule("open", _pair(60_000))
    hot.request("POST", "", rule)
    hot.add_worker()
    hot.add_worker()
    hot.settled(2)

    def send(t: str, orders: range) -> None:
        events = [{"t": t, "o": order} for order in orders]
        r = hot.api.post("/v2/events", json={"events": events})
        assert r.json() == {"accepted": len(events), "rejected": [], "failed": [], "warnings": []}
        time.sleep(LAG_S)

    same, changed, after = range(20), range(20, 40), range(40, 60)
    send("A", same)
    hot.change("the same again", "PUT", "/open", rule)
    send("B", same)
    send("A", changed)
    hot.change("another name", "PUT", "/open", {**rule, "name": "renamed"})
    send("B", changed)
    send("A", after)
    send("B", after)
    _wait(lambda: set(after) <= set(hot.found().get("open", ())), "the alerts")
    assert sorted(hot.found()["open"]) == [*same, *after]


def test_republished_equal_rule_keeps_windows(hot: _Hot) -> None:
    """R37: rules of 2.1 run with open windows and sequences; the same rules come again as 3, in
    other bytes, as the first API of 3.0 republishes them. The next alerts come as if nothing
    happened."""
    workers = [hot.add_worker(), hot.add_worker()]
    hot.settled(2)
    producer = ck.Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all"})

    def publish(documents: dict[str, bytes]) -> None:
        """Write the records into the rules topic, as the API of 2.1 or of 3.0 would, and wait
        until every worker has read them."""
        offsets: list[int] = []
        for rule_id, value in documents.items():
            producer.produce(
                hot.topics["rules"],
                key=rule_id,
                value=value,
                on_delivery=lambda err, msg: offsets.append(-1 if err else msg.offset()),
            )
        assert producer.flush(30) == 0 and len(offsets) == len(documents) and min(offsets) >= 0
        for worker in workers:
            hot.wait_metric(worker, "rule_feed_position", max(offsets) + 1)

    def send(events: list[dict[str, Any]]) -> None:
        r = hot.api.post("/v2/events", json={"events": events})
        assert r.json() == {"accepted": len(events), "rejected": [], "failed": [], "warnings": []}
        time.sleep(LAG_S)

    two = {
        rule_id: {**_rule(rule_id, pattern), "ir_version": 2, "output": None}
        for rule_id, pattern in (("pair", _pair(600_000)), ("three", THREE))
    }
    publish({rule_id: json.dumps(doc).encode() for rule_id, doc in two.items()})
    orders = range(20)
    send([{"t": "A", "o": order} for order in orders])
    send([{"t": "C", "o": order, "n": n} for order in orders for n in range(2)])
    three = {rule_id: upgrade(doc).model_dump(mode="json") for rule_id, doc in two.items()}
    assert all(doc["ir_version"] == 3 for doc in three.values())
    again = {rule_id: json.dumps(doc, sort_keys=True).encode() for rule_id, doc in three.items()}
    publish(again)
    send([{"t": "B", "o": order} for order in orders])
    send([{"t": "C", "o": order, "n": 2} for order in orders])

    def complete() -> bool:
        found = hot.found()
        return all(set(orders) <= set(found.get(rule_id, ())) for rule_id in two)

    _wait(complete, "the alerts of the windows and sequences opened before")
    time.sleep(2)
    found = hot.found()
    assert {rule_id: sorted(found[rule_id].items()) for rule_id in two} == {
        rule_id: [(order, 1) for order in orders] for rule_id in two
    }
    for worker in workers:
        metrics = hot.metrics(worker)
        assert (metrics["rules"], metrics["rule_feed_invalid"]) == (2, 0)


def test_workers_come_and_go_while_events_flow_and_rules_change(hot: _Hot) -> None:
    for rule_id, pattern in STABLE.items():
        hot.request("POST", "", _rule(rule_id, pattern))
    first, second = hot.add_worker(), hot.add_worker()
    hot.settled(2)
    hot.load.start()
    time.sleep(6)
    hot.request("POST", "", _rule("gone", _on("P")))
    hot.add_worker()
    hot.settled(3)
    time.sleep(4)
    hot.request("DELETE", "/gone")
    hot.request("POST", "", _rule("late", _on("P", 1)))
    time.sleep(3)

    hot.workers.remove(first)
    hot.kill(first)  # no last checkpoint; the others get its partitions after the session timeout
    hot.settled(2)
    time.sleep(3)
    late = hot.add_worker()  # it starts with nothing and joins when all of this has happened
    hot.settled(3)
    metrics = hot.metrics(late)
    assert metrics["rules"] == 5 and metrics["rule_feed_position"] == hot.position()
    joined = time.monotonic()
    time.sleep(3)

    hot.workers.remove(second)
    _stop(second)
    hot.settled(2)
    for _ in range(2):
        hot.change("change", "PUT", "/late", _rule("late", _on("P", 1), name=str(time.time())))
    time.sleep(3)
    found = hot.finish()
    wanted = {o for o, (v, sent, _) in hot.load.probes.items() if sent > joined and v == 1}
    assert len(wanted) > 100 and wanted <= set(found["late"])
    assert all(hot.load.probes[order][0] == 1 for order in found["late"])
    failures = {name: [hot.metrics(w)[name] for w in hot.workers] for name in
                ("snapshot_corrupt_total", "partition_resets_total")}  # fmt: skip
    assert failures == {"snapshot_corrupt_total": [0, 0], "partition_resets_total": [0, 0]}


def test_batch_resent_across_a_worker_kill(hot: _Hot) -> None:
    """R25: a client sends a batch again with its ``Idempotency-Key``, once while both workers
    live and once right after one of them was killed. The copies go to the partitions of both, and
    the other worker takes those of the dead one over from their snapshots: every event alerts
    once, and every copy is dropped before the engine."""
    hot.request("POST", "", _rule("each", _on("A")))
    first, second = hot.add_worker(), hot.add_worker()
    hot.settled(2)
    orders = range(120)
    batch = {"events": [{"t": "A", "o": order} for order in orders]}
    key = f"t26-{hot.id}"

    def send() -> None:
        r = hot.api.post("/v2/events", json=batch, headers={"Idempotency-Key": key})
        assert r.status_code == 202, r.text
        assert r.json()["accepted"] == len(orders) and r.json()["idempotency_key"] == key

    def repeats(*workers: subprocess.Popen[bytes]) -> int:
        return sum(int(hot.metrics(w).get("event_repeats_dropped_total", 0)) for w in workers)

    def saved() -> bool:
        """The group committed every partition to its end: a commit follows the snapshot."""
        c = ck.Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": hot.topics["group"]})
        try:
            parts = [ck.TopicPartition(hot.topics["events"], p) for p in range(6)]
            ends = [c.get_watermark_offsets(part, timeout=10)[1] for part in parts]
            done = c.committed(parts, timeout=10)
            return all(d.offset >= end for d, end in zip(done, ends, strict=True))
        finally:
            c.close()

    send()
    _wait(lambda: set(orders) <= set(hot.found().get("each", ())), "the alerts of the batch")
    send()  # the answer was lost: the same batch again, both workers alive
    _wait(lambda: repeats(first, second) >= len(orders), "the first copies dropped")
    _wait(saved, "the snapshots of the partitions")
    assert repeats(first, second) == len(orders)
    before = repeats(second)
    hot.workers.remove(first)
    hot.kill(first)  # no last checkpoint
    send()  # and once more, while the partitions of the dead worker have no owner
    hot.settled(1)
    _wait(lambda: repeats(second) >= before + len(orders), "the copies after the kill dropped")
    time.sleep(3)  # nothing unexpected arrives late
    found = hot.found()
    alerts = found["each"]
    expected = Counter(dict.fromkeys(orders, 1))
    repeated = repeats(second) - before
    assert alerts == expected and repeated == len(orders)
    again = sum(alerts.values()) - len(alerts)
    assert again == 0  # every order alerted once: no copy reached an engine
    assert hot.metrics(second)["event_ids_invalid_total"] == 0


def _stop(proc: subprocess.Popen[bytes]) -> None:
    """A clean stop: the worker saves its partitions and leaves the group."""
    if sys.platform == "win32":
        proc.send_signal(signal.CTRL_BREAK_EVENT)
    else:
        proc.terminate()
    assert proc.wait(timeout=30) == 0

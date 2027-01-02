"""What ``test_upgrade_from_2_1.py`` runs inside the network of the three nodes, in a container of the runtime image of
this tree: the brokers are reached there only. It reads one JSON object from stdin and prints one line
``said: <JSON>``. The test copies it with ``scripts/`` to ``/tmp/tools``; the connection comes from the variables
``PATTERNSTUDIO_KAFKA_*`` of the ``docker exec``.

Commands (``"command"`` of the object):

``send``
    Events to the events topic as a producer without the API writes them (key of the API, partitioner
    ``consistent``, the stream header); prints ``topic:partition:offset`` of each.
``ends``
    The end of each partition of a topic, as a reader with ``read_committed`` sees it.
``committed``
    The committed offsets of a group on the events topic.
``config``
    Of every record of a topic, also of transactions that were aborted: how many there are, how many hold
    ``"url"`` (a webhook as format 1 writes it, secrets in plain text), and how many hold a given text.
``check``
    The alerts topic against a replay of the events topic up to its end now, while events still arrive. Each turn
    judges one moment: it reads the receiver, the end of the events topic, the events up to it, the alerts, and then
    the clock, and replays afresh. An alert that binds an event after that end is judged at a later turn or check (so
    every rule binds each of its events under its own alias: ``event_ids`` then name them all). Alerts that are due by
    the clock and that no record of the events topic passed yet may have come or not (``compare_alerts.py``,
    "overdue"): an absence whose limit passed after the last record. With ``overdue_settled_ms`` those due that long
    before the clock of the turn must have come (once no events arrive, the workers fire them by their clock). Nothing
    of an older turn is kept, so an alert
    written after the events were read is never judged against them. ``until``: judge up to these offsets instead of
    the end (no worker reads on). ``resets``: per partition, the offsets at which a worker began again without its
    open state (the way back to 2.1). The webhooks are judged the same way against what the receiver got, and the
    alerts that are missing are waited for, up to ``limit_s``, turn after turn.
"""

from __future__ import annotations

import json
import sys
import time
import urllib.request
import uuid
from collections import Counter
from typing import Any

sys.path.insert(0, "/tmp/tools")

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition

from patternstudio.api.kafka_backend import event_key
from patternstudio.runtime.kafka_config import connection_config
from scripts import compare_alerts as cmp

_COORDINATOR_MOVES = frozenset(
    {
        KafkaError.NOT_COORDINATOR,
        KafkaError.COORDINATOR_NOT_AVAILABLE,
        KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
    }
)


def _consumer(bootstrap: str, isolation: str = "read_committed") -> Any:
    return Consumer(
        {
            **connection_config(),
            "bootstrap.servers": bootstrap,
            "group.id": f"patternstudio-upgrade-judge-{uuid.uuid4().hex}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": isolation,
            "auto.offset.reset": "error",
        }
    )


def ends(bootstrap: str, topic: str) -> dict[int, int]:
    consumer = _consumer(bootstrap)
    try:
        meta = consumer.list_topics(topic, timeout=30).topics[topic]
        return {
            p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=30, cached=False)[1]
            for p in meta.partitions
        }
    finally:
        consumer.close()


def dump(
    bootstrap: str,
    topic: str,
    upto: dict[int, int] | None = None,
    isolation: str = "read_committed",
) -> list[cmp.DumpRecord]:
    consumer = _consumer(bootstrap, isolation)
    try:
        records = list(cmp.dump_topic(consumer, topic, tp=TopicPartition))
    finally:
        consumer.close()
    if upto is None:
        return records
    return [r for r in records if r.offset < upto.get(r.partition, 0)]


def send(
    bootstrap: str,
    topic: str,
    events: list[dict[str, Any]],
    key_field: str,
    stream: str = "default",
) -> list[str]:
    producer = Producer(
        {
            **connection_config(),
            "bootstrap.servers": bootstrap,
            "acks": "all",
            "enable.idempotence": True,
            "partitioner": "consistent",
        }
    )
    said: list[Any] = [None] * len(events)

    def report(index: int, err: Any, msg: Any) -> None:
        said[index] = err.name() if err else f"{msg.topic()}:{msg.partition()}:{msg.offset()}"

    for index, event in enumerate(
        events
    ):  # one after the other: their order in the partition is theirs
        producer.produce(
            topic,
            key=event_key(event, [key_field]),
            value=json.dumps(event).encode(),
            headers=[("patternstudio-stream", stream.encode())],
            on_delivery=lambda err, msg, i=index: report(i, err, msg),
        )
        producer.flush(30)
    return [str(s) for s in said]


def committed(bootstrap: str, group: str, topic: str) -> dict[int, int]:
    consumer = Consumer({**connection_config(), "bootstrap.servers": bootstrap, "group.id": group})
    try:
        partitions = consumer.list_topics(topic, timeout=30).topics[topic].partitions
        asked = [TopicPartition(topic, p) for p in partitions]
        limit = time.monotonic() + 60
        while True:
            try:
                done = consumer.committed(asked, timeout=30)
                return {tp.partition: tp.offset for tp in done}
            except KafkaException as exc:
                # the coordinator of the group moves while brokers restart or load: ask it again
                if not exc.args[0].retriable() and exc.args[0].code() not in _COORDINATOR_MOVES:
                    raise
                if time.monotonic() > limit:
                    raise
                time.sleep(1)
    finally:
        consumer.close()


def config(bootstrap: str, topic: str, text: str) -> dict[str, int]:
    records = dump(bootstrap, topic, isolation="read_uncommitted")
    return {
        "records": len(records),
        "plain_webhooks": sum(b'"url"' in r.value for r in records),
        "holding_text": sum(text.encode() in r.value for r in records) if text else 0,
    }


class _Replay(cmp.Replay):
    """A replay whose engine of a partition begins again, empty, at given offsets (the state that a worker of 2.1
    cannot read, after the way back)."""

    def __init__(self, rules: list[cmp.RuleChange], resets: dict[int, list[int]]) -> None:
        super().__init__(rules)
        self._resets = {p: sorted(o) for p, o in resets.items()}

    def feed(self, record: cmp.LogRecord) -> None:
        waiting = self._resets.get(record.partition)
        key = (record.topic, record.partition)
        if waiting and record.offset >= waiting[0]:
            while waiting and record.offset >= waiting[0]:
                waiting.pop(0)
            old = self._partitions.get(key)
            fresh = cmp._Partition(record.partition, self._rules)
            if old is not None:
                fresh.time, fresh.last_offset = old.time, old.last_offset
            self._partitions[key] = fresh
        super().feed(record)


def _place(event_id: str, topic: str) -> tuple[int, int] | None:
    found, _, rest = event_id.rpartition(":")
    name, _, partition = found.rpartition(":")
    return (int(partition), int(rest)) if name == topic else None


def _receiver(url: str) -> list[dict[str, Any]]:
    with urllib.request.urlopen(url, timeout=30) as answer:
        return list(json.loads(answer.read()))


def check(a: dict[str, Any]) -> dict[str, Any]:
    bootstrap, events_topic, alerts_topic = a["bootstrap"], a["events"], a["alerts"]
    began = time.monotonic()
    until = a.get("until")  # offsets up to which to judge, instead of the ends
    settled_ms = a.get("overdue_settled_ms")  # overdue alerts due so long ago are expected
    rules = cmp.read_rules(json.dumps(a["rules"]))
    resets = {int(p): list(o) for p, o in a.get("resets", {}).items()}
    names: dict[str, set[str]] = {c.rule_id: set() for c in rules if c.version_only}
    for change in rules:
        if change.rule is not None and change.rule_id in names:
            names[change.rule_id].add(change.rule.name)
    while True:
        # One moment for all (module doc): the receiver first, so each alert it got is in the dump of the topic;
        # then the end of the events, the events, the alerts, and the time, in that order, at every turn.
        got = _receiver(a["receiver"]) if a.get("webhooks") else []
        events_end = (
            {int(p): int(o) for p, o in until.items()} if until else ends(bootstrap, events_topic)
        )
        records = dump(bootstrap, events_topic, events_end)
        alert_records = dump(bootstrap, alerts_topic)
        now_ms = int(time.time() * 1000)
        replay = _Replay(rules, resets)
        for record in sorted(records, key=lambda r: (r.partition, r.offset)):
            replay.feed(record)
        overdue = replay.finish(now_ms)
        expected = replay.expected
        if settled_ms is not None:
            due = {k: v for k, v in overdue.items() if int(v["ts_ms"]) <= now_ms - settled_ms}
            expected = {**expected, **due}
            overdue = {k: v for k, v in overdue.items() if k not in due}
        judged: list[dict[str, Any]] = []
        placed: list[
            tuple[int, int, dict[str, Any]]
        ] = []  # partition and offset in the alerts topic
        junk = 0
        for record in alert_records:
            try:
                alert = json.loads(record.value)
            except ValueError:
                junk += 1
                continue
            if not isinstance(alert, dict) or "match_id" not in alert:
                junk += 1
                continue
            places = [_place(str(i), events_topic) for i in alert.get("event_ids") or []]
            if any(p is not None and p[1] >= events_end.get(p[0], 0) for p in places):
                continue  # binds an event after the end: the next turn or check
            judged.append(alert)
            placed.append((record.partition, record.offset, alert))
        report = cmp.compare(
            expected, judged, 60_000, version_only=names, also_allowed=overdue.keys()
        )
        every = {
            str(alert["match_id"]): str(alert.get("rule_id")) for alert in _alerts(alert_records)
        }
        hooks = _hooks(a, placed, every, got) if a.get("webhooks") else {}
        waiting = bool(report.missing) or any(h["missing"] for h in hooks.values())
        wrong = report.false or report.differs or any(h["false"] for h in hooks.values())
        if wrong or not waiting or time.monotonic() - began > a.get("limit_s", 240):
            break
        time.sleep(5)
    by_rule = Counter(str(x["rule_id"]) for x in expected.values())
    return {
        "events": len(records),
        "expected": len(expected),
        "expected_by_rule": dict(sorted(by_rule.items())),
        "alerts": len(judged),
        "missing": report.missing[:20],
        "missing_count": len(report.missing),
        "false": report.false[:20],
        # what a false or missing alert is, for whoever reads the report
        "false_alerts": [
            {**x, "context": _context(x, records, expected, resets)}
            for x in judged
            if str(x.get("match_id")) in set(report.false[:5])
        ],
        "missing_alerts": [
            {**expected[m], "context": _context(expected[m], records, {}, resets)}
            for m in report.missing[:5]
        ],
        "overdue": sorted(str(m) for m in overdue)[:20],
        "differs": report.differs[:20],
        "repeated": report.repeated,
        "junk": junk,
        "overdue_allowed": len(overdue),
        "overdue_expected": len(expected) - len(replay.expected),
        "webhooks": hooks,
        "ends": {str(p): o for p, o in events_end.items()},
        "took_s": round(time.monotonic() - began, 1),
    }


def _context(
    alert: dict[str, Any],
    records: list[cmp.DumpRecord],
    expected: dict[str, dict[str, Any]],
    resets: dict[int, list[int]],
) -> dict[str, Any]:
    """The events of the key of a false alert around it, and what the replay expected of its rule and key."""
    key = [str(k) for k in alert.get("partition_key") or []]
    at = int(alert.get("ts_ms") or 0)
    near = []
    for r in records:
        try:
            event = json.loads(r.value)
        except ValueError:
            continue
        if str(event.get("sensor_id")) in key and at - 150_000 <= r.ts_ms <= at + 10_000:
            stream = dict(r.headers).get("patternstudio-stream") or b""
            near.append(
                [
                    r.partition,
                    r.offset,
                    r.ts_ms,
                    event.get("type"),
                    event.get("number"),
                    stream.decode(errors="replace"),
                ]
            )
    wanted = [
        {"match_id": m, "ts_ms": x.get("ts_ms"), "event_ids": x.get("event_ids")}
        for m, x in expected.items()
        if x.get("rule_id") == alert.get("rule_id")
        and [str(k) for k in x.get("partition_key") or []] == key
    ]
    return {"events": near, "expected": wanted[-5:], "resets": resets}


def _alerts(records: list[cmp.DumpRecord]) -> list[dict[str, Any]]:
    out = []
    for record in records:
        try:
            alert = json.loads(record.value)
        except ValueError:
            continue
        if isinstance(alert, dict) and "match_id" in alert:
            out.append(alert)
    return out


def _hooks(
    a: dict[str, Any],
    placed: list[tuple[int, int, dict[str, Any]]],
    every: dict[str, str],
    got: list[dict[str, Any]],
) -> dict[str, Any]:
    """For each webhook: the alerts of its rules that the alerts topic holds from its ``from`` offsets on (and
    before ``until``), against what the receiver ``got`` for it. ``every``: each alert of the topic, with its rule."""
    out: dict[str, Any] = {}
    for hook in a["webhooks"]:
        rules = set(hook["rule_ids"])
        start = {int(p): o for p, o in hook["from"].items()}
        stop = {int(p): o for p, o in (hook.get("until") or {}).items()}
        wanted = set()
        for partition, offset, alert in placed:
            if rules and alert.get("rule_id") not in rules:
                continue
            if offset < start.get(partition, 0):
                continue
            if stop and offset >= stop.get(partition, 0):
                continue
            wanted.add(str(alert["match_id"]))
        mine = [d for d in got if d["hook"] == hook["name"] and d["accepted"]]
        ids = Counter(str(d["match_id"]) for d in mine)
        out[hook["name"]] = {
            "wanted": len(wanted),
            "delivered": len(ids),
            "missing": sorted(wanted - set(ids))[:20],
            # delivered, but not an alert of the topic, or not of its rules
            "false": sorted(m for m in ids if m not in every or (rules and every[m] not in rules))[
                :20
            ],
            "repeats": sum(ids.values()) - len(ids),
            "refused": sum(1 for d in got if d["hook"] == hook["name"] and not d["accepted"]),
            "without_header": sum(1 for d in mine if not d["header_ok"]),
            "key_differs": sum(1 for d in mine if d["idempotency_key"] != d["match_id"]),
            "signed": sum(1 for d in mine if d["signed"]),
        }
    return out


def pins(bootstrap: str, topic: str, users: list[str]) -> dict[str, list[str]]:
    """``"RULE USER" -> event ids`` of the alerts of ``topic`` whose partition key is one of ``users``."""
    wanted = set(users)
    out: dict[str, list[str]] = {}
    for alert in _alerts(dump(bootstrap, topic)):
        key = alert.get("partition_key")
        user = key[0] if isinstance(key, list) and key else key
        if user in wanted:
            out.setdefault(f"{alert.get('rule_id')} {user}", []).extend(
                str(i) for i in alert.get("event_ids") or []
            )
    return out


def lost(bootstrap: str, topic: str, journal: str) -> dict[str, Any]:
    """The events that the journal of ``event_generator.py`` says were stored, and that are not in ``topic``."""
    with open(journal, encoding="utf-8") as lines:
        entries = [json.loads(line) for line in lines if line.strip()]
    records = dump(bootstrap, topic)
    return {
        "stored": sum(1 for e in entries if e.get("outcome") == "stored"),
        "outcomes": dict(Counter(str(e.get("outcome")) for e in entries)),
        "lost": cmp.lost_events(entries, records)[:20],
    }


def main() -> None:
    a = json.loads(sys.stdin.read())
    command = a["command"]
    if command == "send":
        said: Any = send(
            a["bootstrap"], a["topic"], a["events"], a["key_field"], a.get("stream", "default")
        )
    elif command == "ends":
        said = ends(a["bootstrap"], a["topic"])
    elif command == "committed":
        said = committed(a["bootstrap"], a["group"], a["topic"])
    elif command == "config":
        said = config(a["bootstrap"], a["topic"], a.get("text", ""))
    elif command == "check":
        said = check(a)
    elif command == "pins":
        said = pins(a["bootstrap"], a["topic"], a["users"])
    elif command == "lost":
        said = lost(a["bootstrap"], a["topic"], a["journal"])
    else:
        raise SystemExit(f"unknown command {command}")
    print("said: " + json.dumps(said), flush=True)


if __name__ == "__main__":
    main()
